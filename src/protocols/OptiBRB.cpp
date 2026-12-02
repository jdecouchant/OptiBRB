#include "OptiBRB.h"
#include "hotstuff/type.h"
#include "hotstuff/liveness.h"
#include "quill/LogMacros.h"
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <numeric>
#include <string>
#include <tuple>
#include <charconv>
#include <unistd.h>

// Content hash used by the observation structs. Never returns 0: PhaseObs and
// BroadcastIdObservation use 0 as the "no content recorded" sentinel.
static uint64_t obs_content_hash(const std::string& s) {
    const uint64_t h = std::hash<std::string>{}(s);
    return h == 0 ? 1 : h;
}

void OptiBRB::register_handlers() {
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_send, this, _1, _2));
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_echo, this, _1, _2));
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_q_echo, this, _1, _2));
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_ready, this, _1, _2));
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_recover, this, _1, _2));

    // Setup for consensus.
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_report, this, _1, _2));
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_probe, this, _1, _2));
}

// ---------------------------------------------------------------------------
// Processing-time recovery timers (OPTIBRB_LAG_TIMER=1).
//
// A recovery timeout should measure how long the committee takes to answer,
// not how long answers sit in this replica's own queues. Every replica sends a
// PROBE carrying its wall-clock send time to every peer every PROBE_PERIOD.
// Probes travel through the same TCP connections and the same inbound queue
// as protocol messages, so when this replica handles a probe sent at time ts,
// it has already handled everything that peer sent before ts (FIFO links).
// The processing clock P is the median over peers of the newest probe
// timestamp handled (robust to f < n/2 lying or silent peers), and it is
// monotone. A timer armed when P = p0 fires once P >= p0 + timeout. Without
// queueing P tracks wall-clock time and behaviour is unchanged; when the
// replica is behind, its timers advance only as fast as it works through its
// backlog.
// Default (flag unset): timers use steady_clock exactly as before. Probes are
// also sent when only OPTIBRB_LAG_LOG_DIR is set, to measure lag without
// changing behaviour.
// ---------------------------------------------------------------------------
static int64_t wall_us() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
static int64_t steady_us() {
    return std::chrono::duration_cast<std::chrono::microseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
}

void OptiBRB::setup_lag_timer() {
    const char* lt = std::getenv("OPTIBRB_LAG_TIMER");
    lag_timer_ = lt && std::string(lt) == "1";
    const char* dir = std::getenv("OPTIBRB_LAG_LOG_DIR");
    const bool log_lag = dir && *dir;
    probes_enabled_ = lag_timer_ || log_lag;
    probe_latest_us_.assign(nodes_names.size(), 0);
    timer_clock_us_ = lag_timer_ ? wall_us() : steady_us();
    LOG_INFO(this->logger, "[LAG_TIMER] {} lag_timer={} probes={}", this->id, lag_timer_, probes_enabled_);
    if (!probes_enabled_) return;

    probe_timer_ = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent &) {
        MsgProbe probe(static_cast<uint16_t>(this->id_int), wall_us());
        // Direct send: probes are a clock, not protocol traffic, so the
        // Byzantine send wrappers (delay/drop/equivocate) are bypassed. A
        // Byzantine peer may still lie about ts; the median absorbs f < n/2.
        for (const auto& [name, pid] : this->name_to_peer) {
            this->pnet.send_msg(probe, pid);
        }
        probe_timer_->add(PROBE_PERIOD_US / 1e6);
    });
    probe_timer_->add(PROBE_PERIOD_US / 1e6);

    if (log_lag) {
        const std::string path = std::string(dir) + "/" + this->id + "_lag.csv";
        lag_log_ = std::fopen(path.c_str(), "w");
        if (lag_log_) {
            std::fprintf(lag_log_, "wall_ms,lag_ms,pending_timers,timeouts_fired,recoveries_entered,delivered\n");
            lag_logger_ = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent &) {
                const int64_t now = wall_us();
                const int64_t lag = now - processing_clock_us(now);
                std::fprintf(lag_log_, "%lld,%.1f,%zu,%llu,%llu,%llu\n",
                             (long long)(now / 1000), lag / 1000.0, pending_timeouts.size(),
                             (unsigned long long)timeouts_fired_,
                             (unsigned long long)recoveries_entered_,
                             (unsigned long long)delivered_count_);
                std::fflush(lag_log_);
                lag_logger_->add(1.0);
            });
            lag_logger_->add(1.0);
        }
    }
}

// Median over peers of the newest probe timestamp handled, plus one probe
// period (a lag-free replica's newest probe is on average half a period old,
// at most one), capped at wall-clock now. Peers not heard from yet count as
// "now", so startup behaves like wall-clock time.
int64_t OptiBRB::processing_clock_us(int64_t now) const {
    std::array<int64_t, 64> v;
    size_t k = 0;
    for (size_t i = 0; i < probe_latest_us_.size(); ++i) {
        if ((int)i == this->id_int) continue;
        v[k++] = probe_latest_us_[i] ? probe_latest_us_[i] + PROBE_PERIOD_US : now;
    }
    if (k == 0) return now;
    std::nth_element(v.begin(), v.begin() + k / 2, v.begin() + k);
    return std::min(now, v[k / 2]);
}

void OptiBRB::update_timer_clock() {
    if (!lag_timer_) {
        timer_clock_us_ = steady_us();
        return;
    }
    timer_clock_us_ = std::max(timer_clock_us_, processing_clock_us(wall_us()));
}

void OptiBRB::arm_timeout(std::string bid) {
    // Wall-clock mode: read the clock now, exactly as before. Lag mode: the
    // processing clock is refreshed on every probe and sweep (a few ms stale
    // at most), cheaper than a median per message.
    if (!lag_timer_) timer_clock_us_ = steady_us();
    pending_timeouts.emplace_back(
        timer_clock_us_ + static_cast<int64_t>(this->recovery_timeout_ms_) * 1000,
        std::move(bid));
}

void OptiBRB::handle_probe(MsgProbe &&msg, const PeerNet::conn_t &) {
    if (msg.sender_idx < probe_latest_us_.size()) {
        auto& slot = probe_latest_us_[msg.sender_idx];
        slot = std::max(slot, msg.ts_us);
    }
    if (lag_timer_) update_timer_clock();
}

OptiBRB::~OptiBRB() {
    // The worker drains its queue before exiting, so every enqueued epoch's
    // observation rows are appended before the CSV flush below.
    {
        std::lock_guard<std::mutex> lk(worker_mtx_);
        worker_stop_ = true;
    }
    worker_cv_.notify_one();
    if (epoch_worker_.joinable()) epoch_worker_.join();
    csv_writer.flush();
}

OptiBRB::OptiBRB(std::string &id,
                 std::string addr,
                 int port,
                 PeerNet::Config pconf,
                 std::vector<optibrb::Peer> peers,
                 ByzantineType byzantine_type,
                 int f,
                 bool run_consensus,
                 std::vector<optibrb::Peer> clients,
                 int trigger_threshold,
                 int send_delay_ms,
                 int slow_delay_ms,
                 int recovery_timeout_ms)
    : Handler(id, addr, port, pconf, peers, byzantine_type, f, clients, trigger_threshold, send_delay_ms, slow_delay_ms),
      recovery_timeout_ms_(recovery_timeout_ms),
      recovery_timeout_sweep_s_(recovery_timeout_ms * 0.1 / 1000.0),
      csv_writer(id + "_obs.csv") {

    Q_ = static_cast<int>(std::ceil((n + f + 1) / 2.0));

    // Pre-reserve capacity as a performance hint (avoids rehashing on the
    // common path). Correctness no longer depends on this: bid_to_*_keys
    // stores pointers to elements, which unordered_map guarantees stay valid
    // across a rehash (only erasing the element invalidates them).
    // Entries are erased per-bid at delivery (release_bid_protocol_state);
    // two epochs worth of headroom covers any straggler accumulation.
    received_echos.reserve(2 * trigger_threshold);
    received_q_echos.reserve(2 * trigger_threshold);
    received_readies.reserve(2 * trigger_threshold);

    // delivered_payload_by_bid is retained for the whole run (delivered-bid
    // guard + recovery replies), growing by one entry per delivered bid on
    // every replica in lockstep. Growing it organically makes all replicas
    // rehash it at the same wall-clock instant (same delivered count), which
    // the zero-slack committees amplify into a global delivery stall — so
    // pre-size it for the WHOLE run, not just its start. The previous 16x
    // headroom (sized for 60s runs) was crossed at 1.6M deliveries — t=160s
    // at 10k msg/s — and produced a synchronized rehash spike in every 5-min
    // run of every protocol (34ms P95 window, jobs 204380/204382/204383).
    // 64 epochs = 6.4M deliveries covers >10 minutes at 10k msg/s; the
    // bucket array costs 8 bytes per slot (~51 MB).
    delivered_payload_by_bid.reserve(static_cast<size_t>(64) * trigger_threshold);

    // Backlog-sized maps (erased at delivery): pre-size to one epoch so a
    // growing delivery backlog never rehashes them on the event loop.
    first_received_send_per_bid.reserve(trigger_threshold);
    first_received_message_per_bid.reserve(trigger_threshold);
    send_receive_time.reserve(trigger_threshold);
    sent_ready.reserve(trigger_threshold);
    sent_q_echo_per_bid.reserve(trigger_threshold + trigger_threshold / 4);

    // Recovery bookkeeping (retired at the epoch boundary, see finish_epoch):
    // under a silent-committee attack every bid in the epoch gets an entry,
    // so size them like the per-epoch containers.
    received_recoveries.reserve(trigger_threshold + trigger_threshold / 4);
    sent_recover.reserve(trigger_threshold + trigger_threshold / 4);
    recovery_enabled.reserve(trigger_threshold + trigger_threshold / 4);

    // Per-epoch containers: sized once so they never rehash/realloc while an
    // epoch is running (they hold up to one epoch's bids plus the in-flight
    // backlog). After the first epoch they are recycled through the worker's
    // spare snapshots, which preserves this capacity.
    current_epoch_bids_.reserve(trigger_threshold);
    sent_echo.reserve(trigger_threshold + trigger_threshold / 4);
    sent_q_echo.reserve(trigger_threshold + trigger_threshold / 4);
    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        // Only 1-in-OBS_SAMPLE_STRIDE bids get an entry (see handle_send).
        bid_to_observation.reserve(
            (trigger_threshold + trigger_threshold / 4) / constants::OBS_SAMPLE_STRIDE + 1);
    }

    // Persistent epoch worker (started before pec.dispatch() blocks below;
    // joined in the destructor before the CSV flush).
    epoch_worker_ = std::thread([this] { epoch_worker_loop(); });

    this->run_consensus = run_consensus;
    this->register_handlers();

    const auto it_self = std::find(this->nodes_names.begin(), this->nodes_names.end(), id);
    const long replica_id = std::distance(this->nodes_names.begin(), it_self);
    this->id_int = replica_id;
    hotstuff::ReplicaID rid = (hotstuff::ReplicaID)replica_id;

    if (run_consensus) {
        consensus = new HotStuffApp(1, rid, hotstuff::NetAddr(addr, port + 10000), new hotstuff::PaceMakerDummyFixed(0, -1), pec);
    }

    usleep(constants::STARTUP_DELAY_US);

    if (run_consensus) {
        // Connect HotStuff peers after the startup delay, so all nodes' listeners are ready.
        std::vector<std::tuple<hotstuff::NetAddr, hotstuff::bytearray_t, hotstuff::bytearray_t>> replicas;
        for (const auto &name : this->nodes_names) {
            auto &[peer_addr, peer_port_str] = this->name_to_address.at(name);
            int h_port = peer_port_str + 10000;
            replicas.push_back({hotstuff::NetAddr(peer_addr, h_port), {}, hotstuff::bytearray_t(32, 0)});
        }
        consensus->start(replicas, false);
    }

    // We regularly check the queue of timeouts (i.e., every
    // RECOVERY_TIMEOUT_SWEEP_S seconds). The queue of timeouts contains the
    // broadcast id.
    this->timeout_sweeper = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent &) {
        update_timer_clock();
        const int64_t now = timer_clock_us_;
        while (!pending_timeouts.empty() && pending_timeouts.front().first <= now) {
            const std::string bid = std::move(pending_timeouts.front().second);
            pending_timeouts.pop_front();

            if (delivered_payload_by_bid.count(bid)) continue;
            // Cheap dedup mirroring handle_timeout's own check — if a remote
            // RECOVER cascade already flipped us into recovery, the timeout
            // would just re-broadcast a duplicate set of RECOVER messages.
            if (recovery_enabled.count(bid)) continue;

            ++timeouts_fired_;
            handle_timeout(bid);
        }
        this->timeout_sweeper->add(this->recovery_timeout_sweep_s_);
    });
    // Only start checking the timeouts one full recovery timeout after the
    // start. It's guaranteed that in that first period there are not going to
    // be any timeouts.
    this->timeout_sweeper->add(this->recovery_timeout_ms_ / 1000.0);
    setup_lag_timer();

    auto shutdown = [&](int) { pec.stop(); };
    salticidae::SigEvent ev_sigint(pec, shutdown);
    salticidae::SigEvent ev_sigterm(pec, shutdown);
    ev_sigint.add(SIGINT);
    ev_sigterm.add(SIGTERM);

    // Write PID file (<id>.pid in CWD = $LOG_DIR) so the epoch controller
    // can find this process for SIGUSR1 delivery.
    {
        std::ofstream pid_f(this->id + ".pid");
        pid_f << getpid() << "\n";
    }

    // SIGUSR1: runtime byzantine-type switch for adaptive-fault experiments.
    // The epoch controller writes <id>.byz_switch containing the new type
    // string, then sends SIGUSR1 (via the srun PID).  The handler runs on
    // the salticidae event loop thread so it is safe to touch protocol state.
    salticidae::SigEvent ev_sigusr1(pec, [this](int) {
        const std::string switch_file = this->id + ".byz_switch";
        std::ifstream f(switch_file);
        if (!f.is_open()) {
            LOG_WARNING(this->logger, "[SIGUSR1] switch file not found: {}", switch_file);
            return;
        }
        std::string new_type_str;
        std::getline(f, new_type_str);
        f.close();
        // Trim trailing whitespace / newlines.
        while (!new_type_str.empty() &&
               (new_type_str.back() == '\n' || new_type_str.back() == '\r' ||
                new_type_str.back() == ' '))
            new_type_str.pop_back();
        try {
            ByzantineType new_type = parse_byzantine_type(new_type_str);
            this->byzantine_type = new_type;
            if (new_type == ByzantineType::SLOW || new_type == ByzantineType::PDELAY) {
                this->slow_delay_ms = parse_slow_delay_ms(new_type_str);
            }
            this->byz_probability = parse_byz_probability(new_type_str);
            ::remove(switch_file.c_str());
        } catch (const std::invalid_argument& e) {
            LOG_WARNING(this->logger, "[SIGUSR1] invalid type in {}: {}", switch_file, e.what());
        }
    });
    ev_sigusr1.add(SIGUSR1);

    pec.dispatch();
}

void OptiBRB::handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn) {
    count_recv(RECV_SEND, conn);

    if (msg.sender != msg.payload.sender) {
        LOG_WARNING(this->logger, "[DROP] SEND message: the sender and original sender of the message do not match.");
        return;
    }

    log_recv(constants::msg_type::SEND_TYPE,
             SendTagToString(msg.tag),
             msg.payload,
             msg.sender);

    const std::string& broadcast_id = msg.payload.broadcast_id;

    // Already-delivered guard: first_received_send_per_bid is erased at
    // delivery and sent_echo is retired at the epoch boundary (finish_epoch),
    // so an attacker (or a delayed legitimate retransmit) could otherwise
    // re-ignite the optimistic cascade by sending a fresh SEND for a
    // delivered bid. delivered_payload_by_bid is retained for exactly this purpose.
    if (delivered_payload_by_bid.count(broadcast_id)) {
        return;
    }

    // Other SEND messages with an already seen broadcast id should be ignored.
    // They are likely coming from a byzantine process. Single hash lookup
    // (try_emplace) covers both the dedup check and the first-write store.
    auto [send_it, was_new_send] = this->first_received_send_per_bid.try_emplace(broadcast_id, msg.payload);
    if (!was_new_send) {
        LOG_DEBUG(this->logger, "Received another SEND message with payload: {} for the same broadcast id: {}.", msg.payload.message, broadcast_id);

        // TODO: should record equivocation if the payload is also different.
        return;
    }

    // Record the time when the first SEND for this broadcast_id is received.
    const auto send_recv_time = std::chrono::steady_clock::now();
    send_receive_time[broadcast_id] = send_recv_time;

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        // This is the only site that creates a bid's observation entry; every
        // other observation site find()s and no-ops when the bid is absent,
        // so skipping creation here excludes the bid from the whole pipeline.
        // SEND sender is a client ID (not in nodes_names_to_int), so no SEND obs recorded.
        if (constants::OBS_SAMPLE_STRIDE <= 1 ||
            obs_content_hash(broadcast_id) % constants::OBS_SAMPLE_STRIDE == 0) {
            auto& obs = bid_to_observation[broadcast_id];
            if (obs.per_node_phase.empty()) obs.per_node_phase.resize(this->n);
            obs.t_send = send_recv_time;
            obs.t_send_valid = true;
        }
    }

    this->recovery_enabled.erase(broadcast_id);

    const bool message_has_tag_optimistic = msg.tag == SendTag::OPTIMISTIC;
    const bool not_sent_echo_for_bid = !sent_echo.count(broadcast_id);
    if (message_has_tag_optimistic && not_sent_echo_for_bid) {
        sent_echo.insert(broadcast_id);
        MsgEcho echo_message(id, msg.payload);

        const uint64_t s_echo_opt = msg.payload.committees.s_echo_opt;
        const bool self_in_s_echo_opt = isProcessInCommittee(s_echo_opt, id_int);
        broadcast_to(s_echo_opt, self_in_s_echo_opt, echo_message, [this](MsgEcho m) {
            log_send_self(constants::msg_type::ECHO_TYPE,
                m.payload,
                this->id);
            handle_echo(std::move(m), PeerNet::conn_t{});
        });
    }

    // Keep track of the first received message given a broadcast id.
    // If this is the first message, then start the timer.
    auto [first_received_message_it, was_first_message] = this->first_received_message_per_bid.try_emplace(broadcast_id, true);
    if (was_first_message) {
        arm_timeout(std::move(msg.payload.broadcast_id));
    }
}

void OptiBRB::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    // Counted on arrival, before the deferred-queue diversion below; the
    // re-drain in process_messages_received_prior_recovery passes a null
    // conn, so a deferred ECHO is not counted twice.
    count_recv(RECV_ECHO, conn);

    const std::string& broadcast_id = msg.payload.broadcast_id;

    if (delivered_payload_by_bid.count(broadcast_id)) {
        if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
            auto obs_it = bid_to_observation.find(broadcast_id);
            auto sender_it = obs_it != bid_to_observation.end()
                ? nodes_names_to_int.find(msg.sender) : nodes_names_to_int.end();
            if (obs_it != bid_to_observation.end() && sender_it != nodes_names_to_int.end()) {
                auto& echo_obs = obs_it->second.per_node_phase[sender_it->second][int(ObsPhase::OBS_ECHO)];
                echo_obs.was_received = true;
                const uint64_t content_hash = obs_content_hash(msg.payload.message);
                if (echo_obs.content_hash == 0) echo_obs.content_hash = content_hash;
                else if (echo_obs.content_hash != content_hash) echo_obs.saw_multiple_contents = true;
                // t_send_valid is false after delivery, so no duration update.
            }
        }
        return;
    }

    // Defer processing messages that came from processes outside of S_SEND if current process is not in recovery mode.
    const bool sender_is_in_S_SEND = isProcessInCommittee(msg.payload.committees.s_send_opt, nodes_names_to_int[msg.sender]);
    const bool in_recovery = this->recovery_enabled.count(broadcast_id);
    if (!in_recovery && !sender_is_in_S_SEND) {
        this->messages_received_prior_recovery[broadcast_id].push(std::move(msg));
        return;
    }

    log_recv(constants::msg_type::ECHO_TYPE, msg.payload, msg.sender);

    auto [echos_it, was_new_echo_key] = received_echos.try_emplace(
        std::make_tuple(
            std::move(msg.payload.broadcast_id),
            std::move(msg.payload.sender),
            std::move(msg.payload.message),
            std::move(msg.payload.committees)));
    // Re-bind broadcast_id to the canonical key in the bucket. The original
    // reference now points into a moved-from string and must not be used.
    const std::string& bid = std::get<0>(echos_it->first);

    if (was_new_echo_key) {
        bid_to_echo_keys[bid].push_back(&*echos_it);
    }

    insert_if_absent(echos_it->second, msg.sender);

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        auto obs_it = bid_to_observation.find(bid);
        auto sender_it = obs_it != bid_to_observation.end()
            ? nodes_names_to_int.find(msg.sender) : nodes_names_to_int.end();
        if (obs_it != bid_to_observation.end() && sender_it != nodes_names_to_int.end()) {
            auto& echo_obs = obs_it->second.per_node_phase[sender_it->second][int(ObsPhase::OBS_ECHO)];
            echo_obs.was_received = true;
            const uint64_t content_hash = obs_content_hash(std::get<2>(echos_it->first));
            if (echo_obs.content_hash == 0) echo_obs.content_hash = content_hash;
            else if (echo_obs.content_hash != content_hash) echo_obs.saw_multiple_contents = true;

            if (obs_it->second.t_send_valid) {
                const auto elapsed = std::chrono::steady_clock::now() - obs_it->second.t_send;
                double echo_duration = std::chrono::duration<double, std::milli>(elapsed).count();
                if (!sender_is_in_S_SEND) {
                    echo_duration -= this->recovery_timeout_ms_;
                }
                echo_obs.duration_since_send = echo_duration;
            }
        }
    }

    // Keep track of the first message received during this broadcast_id.
    auto [first_received_message_it, was_first_message] = this->first_received_message_per_bid.try_emplace(bid, true);

    const int Q = Q_;
    const bool echo_quorum_was_met = (int)echos_it->second.size() >= Q;
    if (echo_quorum_was_met) {
        if (in_recovery) {
            // Logic for the RECOVERY PHASE.
            const bool not_sent_QECHO_in_recovery_for_bid = !sent_q_echoes_in_recovery.count(bid);
            if (not_sent_QECHO_in_recovery_for_bid) {
                sent_q_echoes_in_recovery.insert(bid);
                // msg.payload's strings are moved-out; reconstruct a Payload from
                // the canonical stored key (Payload ctor arg order: sender, message, broadcast_id).
                MsgQEcho q_echo_message(id, Payload(
                    std::get<1>(echos_it->first),
                    std::get<2>(echos_it->first),
                    std::get<0>(echos_it->first),
                    std::get<3>(echos_it->first)));
                const bool not_sent_QECHO_in_optimistic_phase_for_bid = !sent_q_echo.count(bid);

                const uint64_t s_q_echo_rec = std::get<3>(echos_it->first).s_q_echo_rec;
                if (not_sent_QECHO_in_optimistic_phase_for_bid) {
                    sent_q_echo.insert(bid);
                    this->sent_q_echo_per_bid.try_emplace(bid, q_echo_message.payload);

                    const bool self_in_q_echo_rec = isProcessInCommittee(s_q_echo_rec, this->id_int);
                    broadcast_to(s_q_echo_rec, self_in_q_echo_rec, q_echo_message, [this](MsgQEcho m) {
                        log_send_self(constants::msg_type::Q_ECHO_TYPE,
                            m.payload,
                            this->id);
                        handle_q_echo(std::move(m), PeerNet::conn_t{});
                    });
                } else {
                    // Q-Echoes were sent during the optimistic phase. Send Q-ECHO to the processes in S_QECHO_RECOVERY, but not in S_QECHO.
                    const uint64_t s_q_echo_opt = std::get<3>(echos_it->first).s_q_echo_opt;
                    const uint64_t q_echo_peers_recovery_minus_optimistic = committeeDifference(s_q_echo_rec, s_q_echo_opt);
                    const bool self_in_q_echo_recovery_minus_optimistic = isProcessInCommittee(q_echo_peers_recovery_minus_optimistic, this->id_int);
                    broadcast_to(q_echo_peers_recovery_minus_optimistic, self_in_q_echo_recovery_minus_optimistic, q_echo_message, [this](MsgQEcho m) {
                        log_send_self(constants::msg_type::Q_ECHO_TYPE,
                            m.payload,
                            this->id);
                        handle_q_echo(std::move(m), PeerNet::conn_t{});
                    });
                }
            }
        } else {
            // Logic for the OPTIMISTIC PHASE.
            const bool not_sent_q_echo_for_bid = !sent_q_echo.count(bid);
            if (not_sent_q_echo_for_bid) {
                // Construct the Q-ECHO only now that we know we'll actually
                // broadcast it. Without this guard placement, every ECHO past
                // the threshold (~Q-1 per bid) wasted a serialize+DataStream
                // allocation on a message that was about to be discarded by
                // the sent_q_echo dedup.
                MsgQEcho q_echo_message(id, Payload(
                    std::get<1>(echos_it->first),
                    std::get<2>(echos_it->first),
                    std::get<0>(echos_it->first),
                    std::get<3>(echos_it->first)));
                    
                sent_q_echo.insert(bid);
                this->sent_q_echo_per_bid.try_emplace(bid, q_echo_message.payload);

                const uint64_t s_q_echo_opt = std::get<3>(echos_it->first).s_q_echo_opt;
                const bool self_in_q_echo_opt = isProcessInCommittee(s_q_echo_opt, this->id_int);
                broadcast_to(s_q_echo_opt, self_in_q_echo_opt, q_echo_message, [this](MsgQEcho m) {
                    log_send_self(constants::msg_type::Q_ECHO_TYPE,
                        m.payload,
                        this->id);
                    handle_q_echo(std::move(m), PeerNet::conn_t{});
                });
            }
        }
    }

    // If this was the first message received given this broadcast id, then set
    // the timer for that broadcast id.
    if (was_first_message) {
        arm_timeout(bid);
    }
}

void OptiBRB::handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn) {
    count_recv(RECV_Q_ECHO, conn);
    log_recv(constants::msg_type::Q_ECHO_TYPE, msg.payload, msg.sender);

    if (delivered_payload_by_bid.count(msg.payload.broadcast_id)) {
        if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
            auto obs_it = bid_to_observation.find(msg.payload.broadcast_id);
            auto sender_it = obs_it != bid_to_observation.end()
                ? nodes_names_to_int.find(msg.sender) : nodes_names_to_int.end();
            if (obs_it != bid_to_observation.end() && sender_it != nodes_names_to_int.end()) {
                auto& q_echo_obs = obs_it->second.per_node_phase[sender_it->second][int(ObsPhase::OBS_Q_ECHO)];
                q_echo_obs.was_received = true;
                const uint64_t content_hash = obs_content_hash(msg.payload.message);
                if (q_echo_obs.content_hash == 0) q_echo_obs.content_hash = content_hash;
                else if (q_echo_obs.content_hash != content_hash) q_echo_obs.saw_multiple_contents = true;
                const uint64_t delivered_hash = obs_it->second.delivered_content_hash;
                if (delivered_hash != 0 && content_hash != delivered_hash) {
                    q_echo_obs.sent_wrong_content = true;
                }
                // t_send_valid is false after delivery, so no duration update.
            }
        }
        return;
    }

    // Move msg.payload's strings into the MsgKey to avoid 3 string copies per
    // Q-ECHO. After this point, use std::get<...>(q_echos_it->first) instead of
    // msg.payload.{broadcast_id,sender,message} (which are moved-from / empty).
    auto [q_echos_it, _q_echos_new] = received_q_echos.try_emplace(
        std::make_tuple(
            std::move(msg.payload.broadcast_id),
            std::move(msg.payload.sender),
            std::move(msg.payload.message),
            std::move(msg.payload.committees)));
    const std::string& bid = std::get<0>(q_echos_it->first);

    if (_q_echos_new) {
        bid_to_q_echo_keys[bid].push_back(&*q_echos_it);
    }

    insert_if_absent(q_echos_it->second, msg.sender);

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        auto obs_it = bid_to_observation.find(bid);
        auto sender_it = obs_it != bid_to_observation.end()
            ? nodes_names_to_int.find(msg.sender) : nodes_names_to_int.end();
        if (obs_it != bid_to_observation.end() && sender_it != nodes_names_to_int.end()) {
            auto& q_echo_obs = obs_it->second.per_node_phase[sender_it->second][int(ObsPhase::OBS_Q_ECHO)];
            q_echo_obs.was_received = true;
            const uint64_t content_hash = obs_content_hash(std::get<2>(q_echos_it->first));
            if (q_echo_obs.content_hash == 0) q_echo_obs.content_hash = content_hash;
            else if (q_echo_obs.content_hash != content_hash) q_echo_obs.saw_multiple_contents = true;

            if (obs_it->second.t_send_valid) {
                const auto elapsed = std::chrono::steady_clock::now() - obs_it->second.t_send;
                q_echo_obs.duration_since_send = std::chrono::duration<double, std::milli>(elapsed).count();
            }

            // delivered_content_hash != 0 <=> this process already delivered
            // for this bid (set in prepareObservations at delivery time).
            const uint64_t delivered_hash = obs_it->second.delivered_content_hash;
            if (delivered_hash != 0 && content_hash != delivered_hash) {
                q_echo_obs.sent_wrong_content = true;
            }
        }
    }

    // Keep track of the first message received during this broadcast_id.
    auto [first_received_message_it, was_first_message] = this->first_received_message_per_bid.try_emplace(bid, true);

    const bool Q_ECHO_committee_was_met_for_bid = q_echos_it->second.size() >= f + 1;
    const bool not_sent_ready_for_bid = !sent_ready.count(bid);
    if (Q_ECHO_committee_was_met_for_bid && not_sent_ready_for_bid) {
        sent_ready.insert(bid);
        // Reconstruct Payload from the canonical stored key (msg.payload moved-out).
        MsgReady ready_message(id, Payload(
            std::get<1>(q_echos_it->first),
            std::get<2>(q_echos_it->first),
            std::get<0>(q_echos_it->first),
            std::get<3>(q_echos_it->first)));

        uint64_t all_processes = ((uint64_t{1} << this->n) - 1) << (64 - this->n);

        // Do not send READY to processes that sent RECOVER and this process
        // replied with a READY message.
        // To achieve that, we "exclude" those processes from the `all_processes` committee.
        // find(), not operator[]: this runs for every delivered bid, and
        // operator[] would permanently insert an empty set per bid into a map
        // that is only ever populated on the (rare) RECOVER reply path.
        if (auto sd_it = sent_delivered.find(std::get<0>(q_echos_it->first)); sd_it != sent_delivered.end()) {
            for (const auto& p : sd_it->second) {
                const int p_as_int = nodes_names_to_int[p];
                all_processes &= ~(uint64_t{1} << (63 - p_as_int));
            }
        }

        broadcast_to(all_processes, true, ready_message, [this](MsgReady m) {
            log_send_self(constants::msg_type::READY_TYPE,
                m.payload,
                this->id);
            handle_ready(std::move(m), PeerNet::conn_t{});
        });
    }

    // If this was the first message received given this broadcast id, then set
    // the timer for that broadcast id.
    if (was_first_message) {
        arm_timeout(bid);
    }
}

void OptiBRB::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    count_recv(RECV_READY, conn);
    log_recv(constants::msg_type::READY_TYPE, msg.payload, msg.sender);

    if (delivered_payload_by_bid.count(msg.payload.broadcast_id)) {
        if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
            auto obs_it = bid_to_observation.find(msg.payload.broadcast_id);
            auto sender_it = obs_it != bid_to_observation.end()
                ? nodes_names_to_int.find(msg.sender) : nodes_names_to_int.end();
            if (obs_it != bid_to_observation.end() && sender_it != nodes_names_to_int.end()) {
                auto& ready_obs = obs_it->second.per_node_phase[sender_it->second][int(ObsPhase::OBS_READY)];
                ready_obs.was_received = true;
                const uint64_t content_hash = obs_content_hash(msg.payload.message);
                if (ready_obs.content_hash == 0) ready_obs.content_hash = content_hash;
                else if (ready_obs.content_hash != content_hash) ready_obs.saw_multiple_contents = true;
                const uint64_t delivered_hash = obs_it->second.delivered_content_hash;
                if (delivered_hash != 0 && content_hash != delivered_hash) {
                    ready_obs.sent_wrong_content = true;
                }
                // t_send_valid is false after delivery, so no duration update.
            }
        }
        return;
    }

    // Move msg.payload's strings into the MsgKey to avoid 3 string copies per
    // READY (these are the densest type — n^2 per delivered bid). After this
    // point, use std::get<...>(readies_it->first) instead of msg.payload.
    auto [readies_it, was_new_key] = received_readies.try_emplace(
        std::make_tuple(
            std::move(msg.payload.broadcast_id),
            std::move(msg.payload.sender),
            std::move(msg.payload.message),
            std::move(msg.payload.committees)));
    const std::string broadcast_id = std::get<0>(readies_it->first);

    insert_if_absent(readies_it->second, msg.sender);
    if (was_new_key) {
        // Under non-equivocation there is exactly one MsgKey per bid. An
        // equivocating sender can cause a second (or third) try_emplace to
        // succeed with different content — track every such key so it can be
        // erased at delivery time instead of leaking for the process's lifetime.
        bid_to_ready_keys[broadcast_id].push_back(&*readies_it);
    }

    // Keep track of the first message received during this broadcast_id.
    auto [first_received_message_it, was_first_message] = this->first_received_message_per_bid.try_emplace(broadcast_id, true);

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        auto obs_it = bid_to_observation.find(broadcast_id);
        auto sender_it = obs_it != bid_to_observation.end()
            ? nodes_names_to_int.find(msg.sender) : nodes_names_to_int.end();
        if (obs_it != bid_to_observation.end() && sender_it != nodes_names_to_int.end()) {
            auto& ready_obs = obs_it->second.per_node_phase[sender_it->second][int(ObsPhase::OBS_READY)];
            ready_obs.was_received = true;
            const uint64_t content_hash = obs_content_hash(std::get<2>(readies_it->first));
            if (ready_obs.content_hash == 0) ready_obs.content_hash = content_hash;
            else if (ready_obs.content_hash != content_hash) ready_obs.saw_multiple_contents = true;

            if (obs_it->second.t_send_valid) {
                const auto elapsed = std::chrono::steady_clock::now() - obs_it->second.t_send;
                ready_obs.duration_since_send = std::chrono::duration<double, std::milli>(elapsed).count();
            }

            // delivered_content_hash != 0 <=> this process already delivered
            // for this bid (set in prepareObservations at delivery time).
            const uint64_t delivered_hash = obs_it->second.delivered_content_hash;
            if (delivered_hash != 0 && content_hash != delivered_hash) {
                ready_obs.sent_wrong_content = true;
            }
        }
    }

    // Ready amplification
    const bool recovery_enabled_for_bid = this->recovery_enabled.count(broadcast_id);
    const bool quorum_for_ready_amplification_was_met = readies_it->second.size() >= f + 1;
    const bool did_send_ready_for_bid = sent_ready.count(broadcast_id);
    if (recovery_enabled_for_bid && quorum_for_ready_amplification_was_met && !did_send_ready_for_bid) {
        sent_ready.insert(broadcast_id);
        // Reconstruct Payload from the canonical stored key (msg.payload moved-out).
        MsgReady ready_message(id, Payload(
            std::get<1>(readies_it->first),
            std::get<2>(readies_it->first),
            std::get<0>(readies_it->first),
            std::get<3>(readies_it->first)));
        uint64_t all_processes = ((uint64_t{1} << this->n) - 1) << (64 - this->n);

        // Do not send READY to processes that sent RECOVER and this process
        // replied with a READY message.
        // To achieve that, we "exclude" those processes from the `all_processes` committee.
        // find(), not operator[] — see the matching site in handle_q_echo.
        if (auto sd_it = sent_delivered.find(std::get<0>(readies_it->first)); sd_it != sent_delivered.end()) {
            for (const auto& p : sd_it->second) {
                const int p_as_int = nodes_names_to_int[p];
                all_processes &= ~(uint64_t{1} << (63 - p_as_int));
            }
        }

        broadcast_to(all_processes, true, ready_message, [this](MsgReady m) {
            log_send_self(constants::msg_type::READY_TYPE,
                m.payload,
                this->id);
            handle_ready(std::move(m), PeerNet::conn_t{});
        });

        // broadcast_to invokes the self-callback SYNCHRONOUSLY (handler.h),
        // so the nested handle_ready above may have crossed the 2f+1 quorum,
        // DELIVERED, and run release_bid_protocol_state() — which erases this
        // bid's received_readies entry, leaving readies_it dangling. If that
        // happened the delivery work is already done in the nested frame;
        // bail out before dereferencing readies_it below (use-after-free).
        if (delivered_payload_by_bid.find(broadcast_id) != delivered_payload_by_bid.end()) {
            return;
        }
    }

    const bool quorum_for_delivery_was_met = readies_it->second.size() >= 2 * f + 1;
    const bool bid_was_not_delivered_before = delivered_payload_by_bid.find(broadcast_id) == delivered_payload_by_bid.end();
    if (quorum_for_delivery_was_met && bid_was_not_delivered_before) {
        // Reconstruct Payload from the stored key for log + dedup map.
        Payload delivered_payload(
            std::get<1>(readies_it->first),
            std::get<2>(readies_it->first),
            std::get<0>(readies_it->first),
            std::get<3>(readies_it->first));
        log_deliver(delivered_payload);
        ++delivered_count_;
        delivered_payload_by_bid[broadcast_id] = std::move(delivered_payload);

        const int epoch = static_cast<int>((delivered_count_ - 1) / this->trigger_threshold);
        current_epoch_bids_.push_back(broadcast_id);

        // Compute and log the latency for this payload.
        this->print_latency_for_bid(broadcast_id, epoch, std::get<3>(readies_it->first));

        // Prepare observations for this broadcast id.
        if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
            prepareObservations(readies_it->first);
        }

        release_bid_protocol_state(broadcast_id);

        if (delivered_count_ % this->trigger_threshold == 0) {
            LOG_INFO(this->logger, "[LATENCY] {} epoch {}: avg delivery latency = {:.2f} ms ({} messages)",
                     this->id, epoch, epoch_latency_sum_ / this->trigger_threshold, this->trigger_threshold);
            epoch_latency_sum_ = 0.0;
            print_msg_load(epoch);

            finish_epoch(epoch);
            try_trigger_consensus();
        }

        // A process can deliver via the READY wave moments before its own
        // recovery timeout sweep fires; handle_timeout then early-returns on
        // the delivered guard and, if no further RECOVER arrives, this process
        // would never enter recovery — never draining its deferred ECHO queue
        // nor sending its recovery Q-ECHO/READY, which observers record as
        // misbehavior. Re-check the RECOVER quorum that accumulated before
        // delivery. (Placed last: enter_recovery's synchronous self-callbacks
        // can rehash the message maps, invalidating readies_it.)
        auto recoveries_it = received_recoveries.find(broadcast_id);
        if (recoveries_it != received_recoveries.end() &&
            (int)recoveries_it->second.size() >= f + 1 &&
            !recovery_enabled.count(broadcast_id)) {
            enter_recovery(broadcast_id);
        }
    }

    // If this was the first message received given this broadcast id, then set
    // the timer for that broadcast id.
    if (was_first_message) {
        arm_timeout(broadcast_id);
    }
}

void OptiBRB::handle_recover(MsgRecover &&msg, const PeerNet::conn_t &conn) {
    count_recv(RECV_RECOVER, conn);
    log_recv(constants::msg_type::RECOVER_TYPE,
             RecoverTagToString(msg.tag),
             msg.payload,
             msg.sender);

    // If I received RECOVER and I have previously delivered, send READY to that process
    // if no readies were previously broadcast. This unblocks the case where less than f
    // correct processes do not BRB-deliver as they cannot make the other correct processes
    // enter the recovery mode. 
    // This logic replaces the previous DELIVERED messages.
    //
    // NOTE: The "sent_delivered" is used as a quick workaround to not send
    // this types of readies multiple times (e.g., a byzantine process sends
    // random RECOVER messages to these correct processes). The proper solution
    // would be to have a new variable that stores this and use it when sending
    // readies too (e.g., don't send ready to a process if you already sent it to that process).
    if (msg.sender != this->id) {
        const std::string& bid_pre_move = msg.payload.broadcast_id;
        const bool delivered_message_for_current_broadcast_id = (delivered_payload_by_bid.find(bid_pre_move) != delivered_payload_by_bid.end());
        const auto sd_it = sent_delivered.find(bid_pre_move);
        const bool sent_delivered_to_sender_process = sd_it != sent_delivered.end() && sd_it->second.count(msg.sender) > 0;
        const bool sent_readies_for_bid = sent_ready.count(bid_pre_move);

        if (!sent_readies_for_bid && delivered_message_for_current_broadcast_id && !sent_delivered_to_sender_process) {
            sent_delivered[bid_pre_move].insert(msg.sender);
            MsgReady msg_ready(this->id, delivered_payload_by_bid.at(bid_pre_move));
            this->SendMessage(msg_ready, (salticidae::PeerId)name_to_peer[msg.sender], msg.sender);
        }
    }

    auto [recoveries_it, _recoveries_new] = received_recoveries.try_emplace(msg.payload.broadcast_id);
    // Reference to the key inside the map node: stable across a rehash (only
    // erasing the node invalidates it), unlike recoveries_it itself.
    const std::string& broadcast_id = recoveries_it->first;

    insert_if_absent(recoveries_it->second, msg.sender);

    // Enter recovery on f+1 RECOVERs regardless of local delivery status:
    // f+1 messages guarantee at least one correct process initiated recovery,
    // and every correct process eventually sees the same f+1 RECOVERs, so all
    // correct processes converge into recovery without waiting for their own
    // timeout sweep (which can be up to a full sweep interval late — or never
    // fire at all if the READY wave delivered the bid first).
    if ((int)recoveries_it->second.size() >= f + 1 && !recovery_enabled.count(broadcast_id)) {
        enter_recovery(broadcast_id);
        // enter_recovery broadcasts RECOVER; the synchronous self-callback
        // re-enters handle_recover and can rehash received_recoveries,
        // invalidating recoveries_it. Do not use recoveries_it below.
    }

    // === FOR OBSERVATION RECORDING ONLY ===
    // If a process receives 2 * f + 1 RECOVERY messages, it means that at least
    // f+1 correct processes sent RECOVERY messages. Therefore, all correct
    // processes will enter the recovery mode. Now, we can set safely whether
    // the current process expects extra Q-ECHOes or readies from the processes
    // in the recovery committees.
    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        const bool is_everyone_entering_recovery_mode =
            (int)received_recoveries.at(broadcast_id).size() >= 2 * f + 1;
        auto delivered_it = delivered_payload_by_bid.find(broadcast_id);
        if (delivered_it != delivered_payload_by_bid.end() && is_everyone_entering_recovery_mode) {
            // The observation entry may already be gone (moved out at the
            // epoch boundary). Only skip the observation bookkeeping in that
            // case — NOT the protocol duties below.
            auto obs_it = bid_to_observation.find(broadcast_id);
            if (obs_it != bid_to_observation.end()) {
                const Payload& delivered_payload = delivered_it->second;

                const bool self_in_s_q_echo_rec = isProcessInCommittee(delivered_payload.committees.s_q_echo_rec, this->id_int);
                for (const auto& target : nodes_names) {
                    const int tidx = nodes_names_to_int.at(target);
                    const bool target_in_s_echo_rec = isProcessInCommittee(delivered_payload.committees.s_echo_rec, tidx);
                    if (target_in_s_echo_rec && self_in_s_q_echo_rec) {
                        obs_it->second.per_node_phase[tidx][int(ObsPhase::OBS_Q_ECHO)].was_expected = true;
                    }

                    const bool target_in_s_q_echo_rec = isProcessInCommittee(delivered_payload.committees.s_q_echo_rec, tidx);
                    if (target_in_s_q_echo_rec) {
                        obs_it->second.per_node_phase[tidx][int(ObsPhase::OBS_READY)].was_expected = true;
                    }
                }
            }
        }
    }

    // The recovery ECHO / Q-ECHO duties run inside enter_recovery(). Retry
    // them here because their preconditions can become true only later (e.g.,
    // the SEND payload arrives after recovery entry, or the queue drain at
    // entry produced the optimistic Q-ECHO). Both helpers are idempotent.
    if (recovery_enabled.count(broadcast_id)) {
        send_recovery_echoes(broadcast_id);
        send_recovery_q_echoes(broadcast_id);
    }
}

void OptiBRB::enter_recovery(const std::string& broadcast_id) {
    ++recoveries_entered_;
    // Single entry point into recovery. Before this existed, the duties below
    // were scattered across handle_timeout/handle_recover behind gates that
    // were read before recovery was enabled, so a process whose delivery beat
    // its timeout sweep — or that received no further RECOVER after entering —
    // silently skipped them. Observers then recorded the missing Q-ECHO/READY
    // against an honest process, dragging honest reputations down whenever
    // byzantine equivocation forced bids through recovery.
    if (recovery_enabled.count(broadcast_id)) {
        return;
    }
    recovery_enabled.insert(broadcast_id);

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        auto obs_it = bid_to_observation.find(broadcast_id);
        if (obs_it != bid_to_observation.end()) {
            obs_it->second.recovery_triggered = true;
            bid_to_recovery_triggered.insert(broadcast_id);
        }

        // If this process already delivered, (re)build the optimistic-committee
        // expectations from the delivered payload.
        auto delivered_it = delivered_payload_by_bid.find(broadcast_id);
        if (delivered_it != delivered_payload_by_bid.end()) {
            const Payload& delivered_payload = delivered_it->second;
            prepareObservations(std::make_tuple(
                delivered_payload.broadcast_id,
                delivered_payload.sender,
                delivered_payload.message,
                delivered_payload.committees));
        }
    }

    // Process any echo messages that were queued before recovery was
    // enabled. Without this, ECHOs from senders outside S_SEND_OPT are held
    // forever and this process can never reach the echo quorum.
    this->process_messages_received_prior_recovery(broadcast_id);

    // Recovery duties: (re)send ECHO / Q-ECHO to the recovery committees.
    send_recovery_echoes(broadcast_id);
    send_recovery_q_echoes(broadcast_id);

    // Ready amplification during recovery protocol.
    this->try_amplify_ready(broadcast_id);

    // Broadcast RECOVER once. sent_recover is inserted BEFORE broadcasting:
    // the self-callback synchronously re-enters handle_recover.
    if (!sent_recover.count(broadcast_id)) {
        sent_recover.insert(broadcast_id);
        Payload p;
        p.broadcast_id = broadcast_id;
        MsgRecover recover_msg_to_recovery_committee(this->id, p, RecoverTag::RECOVERY);
        uint64_t all_processes = ((uint64_t{1} << this->n) - 1) << (64 - this->n);
        broadcast_to(all_processes, true, recover_msg_to_recovery_committee, [this](MsgRecover m) {
            log_send_self(constants::msg_type::RECOVER_TYPE,
                m.payload,
                this->id);
            handle_recover(std::move(m), PeerNet::conn_t{});
        });
    }
}

void OptiBRB::send_recovery_echoes(const std::string& broadcast_id) {
    if (sent_echoes_in_recovery.count(broadcast_id)) {
        return;
    }

    auto first_send_it = first_received_send_per_bid.find(broadcast_id);

    // If no SEND was previously received, then this process MUST not send
    // any echoes.  first_received_send_per_bid is erased at delivery
    // (release_bid_protocol_state), so fall back to delivered_payload_by_bid
    // for bids that were delivered before recovery fired.
    const Payload* payload_ptr = nullptr;
    if (first_send_it != first_received_send_per_bid.end()) {
        payload_ptr = &first_send_it->second;
    } else {
        auto delivered_it = delivered_payload_by_bid.find(broadcast_id);
        if (delivered_it != delivered_payload_by_bid.end()) {
            payload_ptr = &delivered_it->second;
        } else {
            LOG_DEBUG(this->logger, "For broadcast id {}, no SEND message was previously received.", broadcast_id);
        }
    }

    // Send echoes ONLY if this process is in s-send-rec.
    if (payload_ptr != nullptr && isProcessInCommittee(payload_ptr->committees.s_send_rec, this->id_int)) {
        sent_echoes_in_recovery.insert(broadcast_id);

        // Reuse the Payload we stored when we first received the SEND.
        const Payload& current_payload = *payload_ptr;
        MsgEcho echo_message(this->id, current_payload);

        const uint64_t s_echo_rec = current_payload.committees.s_echo_rec;
        const bool did_send_echo_for_bid = sent_echo.count(broadcast_id);
        if (!did_send_echo_for_bid) {
            sent_echo.insert(broadcast_id);
            // It could happen that this process never received <SEND>. In
            // original Bracha, if one process BRB-delivers, then all other
            // (correct) processes will BRB-deliver due to the READY
            // AMPLIFICATION even if some of those processes never received
            // <SEND> message. However, we also have READY amplification in this
            // protocol (only during recovery though), so we technically have
            // the same behavior as the original Bracha.
            // (We already verified above that the SEND was received.)
            const bool self_in_echo_rec = isProcessInCommittee(s_echo_rec, this->id_int);
            broadcast_to(s_echo_rec, self_in_echo_rec, echo_message, [this](MsgEcho m) {
                log_send_self(constants::msg_type::ECHO_TYPE,
                    m.payload,
                    this->id);
                handle_echo(std::move(m), PeerNet::conn_t{});
            });
        } else {
            // Send ECHO only to S_ECHO_REC \ S_ECHO_OPT.
            const uint64_t s_echo_opt = current_payload.committees.s_echo_opt;
            const uint64_t echo_peers_recovery_minus_optimistic = committeeDifference(s_echo_rec, s_echo_opt);
            const bool self_in_echo_recovery_minus_optimistic = isProcessInCommittee(echo_peers_recovery_minus_optimistic, this->id_int);
            broadcast_to(echo_peers_recovery_minus_optimistic, self_in_echo_recovery_minus_optimistic, echo_message, [this](MsgEcho m) {
                log_send_self(constants::msg_type::ECHO_TYPE,
                    m.payload,
                    this->id);
                handle_echo(std::move(m), PeerNet::conn_t{});
            });
        }
    }
}

void OptiBRB::send_recovery_q_echoes(const std::string& broadcast_id) {
    if (!sent_q_echo.count(broadcast_id) || sent_q_echoes_in_recovery.count(broadcast_id)) {
        return;
    }
    sent_q_echoes_in_recovery.insert(broadcast_id);

    const Payload* q_echo_payload_ptr = nullptr;
    auto sent_q_echo_it = sent_q_echo_per_bid.find(broadcast_id);
    if (sent_q_echo_it != sent_q_echo_per_bid.end()) {
        q_echo_payload_ptr = &sent_q_echo_it->second;
    }

    if (q_echo_payload_ptr != nullptr) {
        const Payload& q_echo_current_payload = *q_echo_payload_ptr;
        MsgQEcho q_echo_message(this->id, q_echo_current_payload);
        const uint64_t s_q_echo_opt = q_echo_current_payload.committees.s_q_echo_opt;
        const uint64_t s_q_echo_rec = q_echo_current_payload.committees.s_q_echo_rec;
        const uint64_t q_echo_peers_recovery_minus_optimistic = committeeDifference(s_q_echo_rec, s_q_echo_opt);
        const bool self_in_q_echo_recovery_minus_optimistic = isProcessInCommittee(q_echo_peers_recovery_minus_optimistic, this->id_int);
        broadcast_to(q_echo_peers_recovery_minus_optimistic, self_in_q_echo_recovery_minus_optimistic, q_echo_message, [this](MsgQEcho m) {
            log_send_self(constants::msg_type::Q_ECHO_TYPE,
                m.payload,
                this->id);
            handle_q_echo(std::move(m), PeerNet::conn_t{});
        });
    }
}

void OptiBRB::handle_timeout(const std::string& broadcast_id) {
    // If delivered already, don't process anything. (A delivered process only
    // joins recovery on f+1 RECOVERs — see handle_recover / handle_ready —
    // so fewer than f+1 complaining processes can't drag the network into a
    // full recovery.)
    const bool bid_was_delivered = this->delivered_payload_by_bid.find(broadcast_id) != this->delivered_payload_by_bid.end();
    if (bid_was_delivered) {
        return;
    }

    // If another node's RECOVER cascade already flipped us into recovery, our
    // local timeout would otherwise re-broadcast a full duplicate set of
    // RECOVER to the whole network. Pure waste during a storm — exactly when
    // we can least afford it. All recovery duties were already performed by
    // enter_recovery at that point.
    if (this->recovery_enabled.count(broadcast_id)) {
        return;
    }

    enter_recovery(broadcast_id);
}

void OptiBRB::process_messages_received_prior_recovery(const std::string& broadcast_id) {
    // Re-find the queue on every iteration: handle_echo can synchronously
    // cascade (self Q-ECHO -> self READY -> DELIVER, broadcast_to's self
    // callback is inline) and release_bid_protocol_state then erases this
    // bid's entry — freeing the queue mid-drain. Holding a reference across
    // the handle_echo call is a use-after-free / double free.
    while (true) {
        auto it = messages_received_prior_recovery.find(broadcast_id);
        if (it == messages_received_prior_recovery.end()) return;
        auto& q = it->second;
        if (q.empty()) break;
        MsgEcho echo = std::move(q.front());
        q.pop();
        handle_echo(std::move(echo), PeerNet::conn_t{});
    }
    messages_received_prior_recovery.erase(broadcast_id);
}

std::string doubleToString(double val, int precision = 3) {
    std::array<char, 64> buffer; 
    auto [ptr, ec] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), 
                                   val, std::chars_format::fixed, precision);
    
    if (ec == std::errc()) {
        return std::string(buffer.data(), ptr);
    } else {
        return "Error"; 
    }
}

double computeIQR(std::vector<double> values) {
    if (values.size() < 4) {
        return 0.0; // Not enough data to compute meaningful IQR
    }

    std::sort(values.begin(), values.end());

    size_t n = values.size();

    double q1 = values[n / 4];         // 25th percentile
    double q3 = values[(3 * n) / 4];   // 75th percentile

    return q3 - q1;
}

// Reporting attack: colluding reporters (OPTIBRB_REPORTING_LIES=1) are the
// replicas listed in OPTIBRB_BYZ_NODES (e.g. "1,2,3,4"). They praise each
// other and slander everyone else in the observations they share. Falls back
// to the compile-time constant and the original node-1..3 set.
static const std::unordered_set<std::string>& reporting_colluders() {
    static const std::unordered_set<std::string> set = [] {
        std::unordered_set<std::string> s;
        const char* nodes = std::getenv("OPTIBRB_BYZ_NODES");
        std::string list = nodes ? nodes : "1,2,3";
        size_t pos = 0;
        while (pos <= list.size()) {
            const size_t comma = list.find(',', pos);
            const std::string tok = list.substr(pos, comma == std::string::npos ? std::string::npos : comma - pos);
            if (!tok.empty()) s.insert("node-" + tok);
            if (comma == std::string::npos) break;
            pos = comma + 1;
        }
        return s;
    }();
    return set;
}

static bool reporting_lies_enabled() {
    static const bool on = [] {
        const char* e = std::getenv("OPTIBRB_REPORTING_LIES");
        return constants::BYZANTINE_OBSERVATION_LIES || (e && std::string(e) == "1");
    }();
    return on;
}

void OptiBRB::print_epoch_observations_byzantine_lies(const int epoch) {
    for (const auto &target : nodes_names) {
        if (target == this->id)
            continue;

        std::string echo_expected, echo_actual, q_echo_expected, q_echo_actual,
            ready_expected, ready_actual, equiv_counter, number_of_observations,
            recovery_rate, avg_echo_latency, avg_q_echo_latency,
            avg_ready_latency, echo_jitter, q_echo_jitter, ready_jitter, wrong_content;

        // Very good observations for the byzantine processes
        if (reporting_colluders().count(target)) {
            echo_expected = "100";
            echo_actual = "100";
            q_echo_expected = "100";
            q_echo_actual = "100";
            ready_expected = "100";
            ready_actual = "100";
            equiv_counter = "0";
            number_of_observations = "100";
            recovery_rate = "0.0";
            avg_echo_latency = "10.0";
            avg_q_echo_latency = "20.0";
            avg_ready_latency = "30.0";
            echo_jitter = "5.0";
            q_echo_jitter = "5.0";
            ready_jitter = "5.0";
            wrong_content = "0";
        } else {
            // Very bad observations for the other processes
            echo_expected = "100";
            echo_actual = "0";
            q_echo_expected = "100";
            q_echo_actual = "0";
            ready_expected = "100";
            ready_actual = "0";
            equiv_counter = "1";
            number_of_observations = "5";
            recovery_rate = "1.0";
            avg_echo_latency = "100.0";
            avg_q_echo_latency = "200.0";
            avg_ready_latency = "300.0";
            echo_jitter = "50.0";
            q_echo_jitter = "50.0";
            ready_jitter = "50.0";
            wrong_content = "100";
        }

        csv_writer.append_row(id,
                              epoch,
                              target,
                              echo_expected,
                              echo_actual,
                              q_echo_expected,
                              q_echo_actual,
                              ready_expected,
                              ready_actual,
                              equiv_counter,
                              number_of_observations,
                              recovery_rate,
                              avg_echo_latency,
                              avg_q_echo_latency,
                              avg_ready_latency,
                              echo_jitter,
                              q_echo_jitter,
                              ready_jitter,
                              wrong_content);
    }
}

void OptiBRB::print_epoch_observations(
    int epoch,
    const std::vector<std::string>& bids,
    const std::unordered_map<std::string, BroadcastIdObservation>& observations,
    const std::unordered_set<std::string>& recovery_triggered) {
    if (reporting_lies_enabled() && reporting_colluders().count(this->id)) {
        print_epoch_observations_byzantine_lies(epoch);
        return;
    }

    // Resolve each bid's observation entry (and its recovery flag) ONCE.
    // The per-target loop below used to call observations.find(bid) and
    // recovery_triggered.count(bid) per (target, bid) pair — n-1 string-hash
    // lookups per bid, ~6.5M finds for a 900k-bid epoch at n=13. That made
    // the post-boundary worker crunch long enough to contend with the event
    // loop (measured jobs 204054/204057). One resolution pass leaves the
    // target loop with pointer-chasing only.
    std::vector<std::pair<const BroadcastIdObservation*, bool>> resolved;
    resolved.reserve(bids.size());
    for (const auto& bid : bids) {
        auto obs_it = observations.find(bid);
        if (obs_it == observations.end()) continue;
        if (obs_it->second.per_node_phase.empty()) continue;
        resolved.emplace_back(&obs_it->second, recovery_triggered.count(bid) > 0);
    }

    for (const auto& target : nodes_names) {
        if (target == this->id) continue;

        int echo_expected = 0, echo_actual = 0;
        int q_echo_expected = 0, q_echo_actual = 0;
        int ready_expected = 0, ready_actual = 0;
        int equiv_count = 0;
        int target_in_committee = 0, recovery_count = 0;

        int q_echo_wrong_content = 0;
        int ready_wrong_content = 0;

        std::vector<double> echo_latencies;
        echo_latencies.reserve(this->trigger_threshold);
        std::vector<double> q_echo_latencies;
        q_echo_latencies.reserve(this->trigger_threshold);
        std::vector<double> ready_latencies;
        ready_latencies.reserve(this->trigger_threshold);

        const int tidx = nodes_names_to_int.at(target);
        for (const auto& [obs_ptr, bid_recovery_triggered] : resolved) {
            const auto& per_phase = obs_ptr->per_node_phase[tidx];

            // SEND obs: check equivocation (was_expected never set for SEND, so
            // target_is_broadcaster stays false; kept for future use).
            const auto& send_obs = per_phase[int(ObsPhase::OBS_SEND)];
            uint64_t payload_hash_from_send = 0;
            bool target_is_broadcaster = send_obs.was_expected;
            if (send_obs.saw_multiple_contents) equiv_count = 1;
            if (send_obs.content_hash != 0 && !send_obs.saw_multiple_contents) {
                payload_hash_from_send = send_obs.content_hash;
            }

            const uint64_t s_send_opt = obs_ptr->commitee_info.s_send_opt;
            const uint64_t s_echo_opt = obs_ptr->commitee_info.s_echo_opt;
            const uint64_t s_q_echo_opt = obs_ptr->commitee_info.s_q_echo_opt;
            const bool target_in_s_send_opt = isProcessInCommittee(s_send_opt, tidx);
            const bool target_in_s_echo_opt = isProcessInCommittee(s_echo_opt, tidx);
            const bool target_in_s_q_echo_opt = isProcessInCommittee(s_q_echo_opt, tidx);
            const bool in_committee = target_in_s_send_opt || target_in_s_echo_opt || target_in_s_q_echo_opt;

            for (int phi = 0; phi < 4; phi++) {
                const ObsPhase phase = static_cast<ObsPhase>(phi);
                const auto& report = per_phase[phi];
                if (!report.was_expected) continue;

                // Equivocation Rule 2: multiple different payloads from same target.
                if (report.saw_multiple_contents) equiv_count = 1;

                // Equivocation Rule 1: broadcaster sent different content in later phase.
                if (report.content_hash != 0 && !report.saw_multiple_contents) {
                    if (target_is_broadcaster && payload_hash_from_send != report.content_hash) {
                        equiv_count = 1;
                    }
                }

                switch (phase) {
                    case ObsPhase::OBS_ECHO: {
                        echo_expected++;
                        if (report.was_received) {
                            if (report.duration_since_send != -1) {
                                echo_latencies.push_back(report.duration_since_send);
                            }
                            echo_actual++;
                        }
                        break;
                    }
                    case ObsPhase::OBS_Q_ECHO: {
                        q_echo_expected++;
                        if (report.was_received) {
                            if (report.sent_wrong_content) q_echo_wrong_content++;
                            if (report.duration_since_send != -1) {
                                q_echo_latencies.push_back(report.duration_since_send);
                            }
                            q_echo_actual++;
                        }
                        break;
                    }
                    case ObsPhase::OBS_READY: {
                        ready_expected++;
                        if (report.was_received) {
                            if (report.sent_wrong_content) ready_wrong_content++;
                            if (report.duration_since_send != -1) {
                                ready_latencies.push_back(report.duration_since_send);
                            }
                            ready_actual++;
                        }
                        break;
                    }
                    default: break;
                }
            }

            if (in_committee) {
                target_in_committee++;
                if (bid_recovery_triggered) {
                    recovery_count++;
                }
            }
        }

        const int instances_observed = echo_actual + q_echo_actual + ready_actual;
        const std::string number_of_observations = std::to_string(instances_observed);
        std::string equiv_counter = instances_observed > 0 ? std::to_string(equiv_count) : constants::NaN;
        const std::string recovery_rate = target_in_committee > 0 ? doubleToString((double)recovery_count / target_in_committee) : constants::NaN;
        
        std::string wrong_content = "";
        std::string avg_echo_latency = "";
        std::string avg_q_echo_latency = "";
        std::string avg_ready_latency = "";
        std::string echo_jitter = "";
        std::string q_echo_jitter = "";
        std::string ready_jitter = "";
        if (echo_expected > 0) {
            if (echo_latencies.size() != 0) {
                const double echo_latencies_average = echo_latencies.size() > 0 ? (double)std::accumulate(echo_latencies.begin(), echo_latencies.end(), 0.0) / echo_latencies.size() : -1;
                avg_echo_latency = echo_latencies.size() > 0 ? doubleToString(echo_latencies_average) : constants::NaN;
                echo_jitter = doubleToString(computeIQR(echo_latencies));
            }
        } else {
            avg_echo_latency = constants::NaN;
            echo_jitter = constants::NaN;
        }

        if (q_echo_expected > 0) {
            if (q_echo_latencies.size() != 0) {
                const double q_echo_latencies_average = q_echo_latencies.size() > 0 ? (double)std::accumulate(q_echo_latencies.begin(), q_echo_latencies.end(), 0.0) / q_echo_latencies.size() : -1;
                avg_q_echo_latency = q_echo_latencies.size() > 0 ? doubleToString(q_echo_latencies_average) : constants::NaN;
                q_echo_jitter = doubleToString(computeIQR(q_echo_latencies));
            }
        } else {
            avg_q_echo_latency = constants::NaN;
            q_echo_jitter = constants::NaN;
        }

        if (ready_expected > 0) {
            if (ready_latencies.size() != 0) {
                const double ready_latencies_average = ready_latencies.size() > 0 ? (double)std::accumulate(ready_latencies.begin(), ready_latencies.end(), 0.0) / ready_latencies.size() : -1;
                avg_ready_latency = ready_latencies.size() > 0 ? doubleToString(ready_latencies_average) : constants::NaN;
                ready_jitter = doubleToString(computeIQR(ready_latencies));
            }
        } else {
            avg_ready_latency = constants::NaN;
            ready_jitter = constants::NaN;
        }

        wrong_content = constants::NaN;
        if (q_echo_expected > 0 || ready_expected > 0) {
            if (q_echo_latencies.size() != 0 || ready_latencies.size() != 0) {
                wrong_content = std::to_string(q_echo_wrong_content + ready_wrong_content);
            }
        }

        std::string echo_expected_str = echo_expected > 0 ? std::to_string(echo_expected) : constants::NaN;
        std::string echo_actual_str = echo_expected > 0 ? std::to_string(echo_actual) : constants::NaN;

        std::string q_echo_expected_str = q_echo_expected > 0 ? std::to_string(q_echo_expected) : constants::NaN;
        std::string q_echo_actual_str = q_echo_expected > 0 ? std::to_string(q_echo_actual) : constants::NaN;

        std::string ready_expected_str = ready_expected > 0 ? std::to_string(ready_expected) : constants::NaN;
        std::string ready_actual_str = ready_expected > 0 ? std::to_string(ready_actual) : constants::NaN;

        csv_writer.append_row(id,
                              epoch,
                              target,
                              echo_expected_str,
                              echo_actual_str,
                              q_echo_expected_str,
                              q_echo_actual_str,
                              ready_expected_str,
                              ready_actual_str,
                              equiv_counter,
                              number_of_observations,
                              recovery_rate,
                              avg_echo_latency,
                              avg_q_echo_latency,
                              avg_ready_latency,
                              echo_jitter,
                              q_echo_jitter,
                              ready_jitter,
                              wrong_content);
    }
}

void OptiBRB::finish_epoch(int epoch) {
    // Grab a recycled snapshot (containers emptied by the worker with their
    // bucket arrays / capacity intact) or start a fresh one.
    std::unique_ptr<EpochObsSnapshot> snapshot;
    {
        std::lock_guard<std::mutex> lk(worker_mtx_);
        if (!spare_snapshots_.empty()) {
            snapshot = std::move(spare_snapshots_.back());
            spare_snapshots_.pop_back();
        }
    }
    if (!snapshot) {
        snapshot = std::make_unique<EpochObsSnapshot>();
    }
    snapshot->epoch = epoch;

    // Retire the completed epoch's per-bid state with O(1) whole-container
    // swaps (the old design's per-bid move/erase over K entries was a
    // 60-95 ms event-loop stall at 10k msg/s, K=50000 — measured job 203096).
    snapshot->bids.swap(current_epoch_bids_);
    snapshot->retired_sent_echo.swap(sent_echo);
    snapshot->retired_sent_q_echo.swap(sent_q_echo);
    snapshot->retired_sent_q_echo_per_bid.swap(sent_q_echo_per_bid);
    snapshot->retired_received_recoveries.swap(received_recoveries);
    snapshot->retired_sent_recover.swap(sent_recover);
    snapshot->retired_sent_delivered.swap(sent_delivered);
    snapshot->retired_recovery_enabled.swap(recovery_enabled);
    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        snapshot->observations.swap(bid_to_observation);
        snapshot->recovery_triggered.swap(bid_to_recovery_triggered);
    }

    // The swapped-in containers are pre-sized once snapshots start recycling
    // (clear() keeps their bucket arrays); until then they are fresh, so
    // re-assert capacity to keep mid-epoch rehash/realloc off the event loop.
    // No-ops when the capacity is already there.
    current_epoch_bids_.reserve(this->trigger_threshold);
    sent_echo.reserve(this->trigger_threshold + this->trigger_threshold / 4);
    sent_q_echo.reserve(this->trigger_threshold + this->trigger_threshold / 4);
    sent_q_echo_per_bid.reserve(this->trigger_threshold + this->trigger_threshold / 4);
    received_recoveries.reserve(this->trigger_threshold + this->trigger_threshold / 4);
    sent_recover.reserve(this->trigger_threshold + this->trigger_threshold / 4);
    recovery_enabled.reserve(this->trigger_threshold + this->trigger_threshold / 4);
    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        // Only 1-in-OBS_SAMPLE_STRIDE bids get an entry (see handle_send).
        bid_to_observation.reserve(
            (this->trigger_threshold + this->trigger_threshold / 4) / constants::OBS_SAMPLE_STRIDE + 1);
    }

    // Restore the in-flight bids' entries. Every undelivered bid still has
    // its first_received_send_per_bid entry (the client sends SEND to every
    // replica and release_bid_protocol_state erases the entry at delivery),
    // so these keys are exactly the bids whose state must survive the
    // boundary — the delivery backlog (hundreds), not O(K).
    for (const auto& [bid, _] : first_received_send_per_bid) {
        if (auto nh = snapshot->retired_sent_echo.extract(bid); !nh.empty()) {
            sent_echo.insert(std::move(nh));
        }
        if (auto nh = snapshot->retired_sent_q_echo.extract(bid); !nh.empty()) {
            sent_q_echo.insert(std::move(nh));
        }
        if (auto nh = snapshot->retired_sent_q_echo_per_bid.extract(bid); !nh.empty()) {
            sent_q_echo_per_bid.insert(std::move(nh));
        }
        if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
            if (auto nh = snapshot->observations.extract(bid); !nh.empty()) {
                bid_to_observation.insert(std::move(nh));
            }
            if (auto nh = snapshot->recovery_triggered.extract(bid); !nh.empty()) {
                bid_to_recovery_triggered.insert(std::move(nh));
            }
        }
    }

    // Same restore for the recovery bookkeeping, but keyed by
    // first_received_message_per_bid: a RECOVER can arrive (and start
    // accumulating state) for a bid whose SEND is still queued behind
    // recovery traffic, so first_received_send_per_bid would miss it.
    for (const auto& [bid, _] : first_received_message_per_bid) {
        if (auto nh = snapshot->retired_received_recoveries.extract(bid); !nh.empty()) {
            received_recoveries.insert(std::move(nh));
        }
        if (auto nh = snapshot->retired_sent_recover.extract(bid); !nh.empty()) {
            sent_recover.insert(std::move(nh));
        }
        if (auto nh = snapshot->retired_sent_delivered.extract(bid); !nh.empty()) {
            sent_delivered.insert(std::move(nh));
        }
        if (auto nh = snapshot->retired_recovery_enabled.extract(bid); !nh.empty()) {
            recovery_enabled.insert(std::move(nh));
        }
    }

    {
        std::lock_guard<std::mutex> lk(worker_mtx_);
        worker_queue_.push_back(std::move(snapshot));
    }
    worker_cv_.notify_one();
}

void OptiBRB::epoch_worker_loop() {
    std::unique_lock<std::mutex> lk(worker_mtx_);
    while (true) {
        worker_cv_.wait(lk, [this] { return worker_stop_ || !worker_queue_.empty(); });
        if (worker_queue_.empty()) {
            break; // worker_stop_ set and queue drained
        }
        auto snapshot = std::move(worker_queue_.front());
        worker_queue_.pop_front();
        lk.unlock();

        if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
            // Only report on the first OBSERVATION_BID_KEEP_FRACTION of the
            // epoch's bids (by delivery order). The trailing bids were
            // snapshotted only microseconds/milliseconds after delivery, so
            // slower-but-honest committee members' ECHO/Q-ECHO/READY for them
            // may not have arrived yet — reporting on them would misclassify
            // a slow honest process as one that failed to send the expected
            // message.
            const size_t bids_to_report = static_cast<size_t>(
                snapshot->bids.size() * constants::OBSERVATION_BID_KEEP_FRACTION);
            snapshot->bids.resize(bids_to_report);
            print_epoch_observations(snapshot->epoch, snapshot->bids,
                                     snapshot->observations, snapshot->recovery_triggered);
        }

        // Destroy the epoch's per-bid state here, off the event loop. clear()
        // keeps the bucket arrays / vector capacity, so recycling the
        // snapshot below hands pre-sized containers back to finish_epoch.
        snapshot->bids.clear();
        snapshot->observations.clear();
        snapshot->recovery_triggered.clear();
        snapshot->retired_sent_echo.clear();
        snapshot->retired_sent_q_echo.clear();
        snapshot->retired_sent_q_echo_per_bid.clear();
        snapshot->retired_received_recoveries.clear();
        snapshot->retired_sent_recover.clear();
        snapshot->retired_sent_delivered.clear();
        snapshot->retired_recovery_enabled.clear();

        lk.lock();
        if (spare_snapshots_.size() < 2) {
            spare_snapshots_.push_back(std::move(snapshot));
        }
    }
}

void OptiBRB::release_bid_protocol_state(const std::string& bid) {
    if (auto it = bid_to_echo_keys.find(bid); it != bid_to_echo_keys.end()) {
        for (const auto* entry : it->second) {
            received_echos.erase(entry->first);
        }
        bid_to_echo_keys.erase(it);
    }
    if (auto it = bid_to_q_echo_keys.find(bid); it != bid_to_q_echo_keys.end()) {
        for (const auto* entry : it->second) {
            received_q_echos.erase(entry->first);
        }
        bid_to_q_echo_keys.erase(it);
    }
    if (auto it = bid_to_ready_keys.find(bid); it != bid_to_ready_keys.end()) {
        for (const auto* entry : it->second) {
            received_readies.erase(entry->first);
        }
        bid_to_ready_keys.erase(it);
    }
    first_received_send_per_bid.erase(bid);
    first_received_message_per_bid.erase(bid);
    sent_echoes_in_recovery.erase(bid);
    sent_q_echoes_in_recovery.erase(bid);
    sent_ready.erase(bid);
    send_receive_time.erase(bid);
    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        // Mirror the send_receive_time erasure in the cached copy so messages
        // arriving after delivery keep duration_since_send unset, exactly as
        // when the handlers looked the time up in send_receive_time.
        auto obs_it = bid_to_observation.find(bid);
        if (obs_it != bid_to_observation.end()) obs_it->second.t_send_valid = false;
    }
    messages_received_prior_recovery.erase(bid);
}

void OptiBRB::handle_report(MsgReport &&msg, const PeerNet::conn_t &conn) {
    LOG_DEBUG(this->logger, "[REPORT] Received: \"{}\" from {}", msg.observation, msg.sender);

    if (!run_consensus) {
        return;
    }

    hotstuff::uint256_t hash = salticidae::get_hash(msg.observation);
    const std::string observation = msg.observation;
    consensus->exec_command(hash, [this, observation](const hotstuff::Finality &fin) {
        LOG_DEBUG(this->logger, "[CONSENSUS] ordered observation={} with hash={}", observation, hotstuff::get_hex(fin.cmd_hash));
    });
}

void OptiBRB::try_trigger_consensus() {
    if (!run_consensus) {
        return;
    }
    std::string hello = "Epoch: " + std::to_string(delivered_count_ / this->trigger_threshold) + ", message: " + "Hello:" + this->id;
    LOG_DEBUG(this->logger, "[REPORT] broadcasting \"{}\"", hello);
    MsgReport msg(this->id, hello);
    for (const auto &name : this->nodes_names) {
        if (name == this->id) {
            handle_report(MsgReport(msg.sender, msg.observation), PeerNet::conn_t{});
            continue;
        }
        this->pnet.send_msg(msg, this->name_to_peer.at(name));
    }
    // Send 2 dummy commands to flush the 3-chain pipeline so all real
    // commands commit (3-chain HotStuff needs 3 extra blocks after the
    // last real block before it gets a QC).
    if (id.find(constants::BROADCASTER_NODE_ID) != std::string::npos) {
        auto flush_timer = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent &) {
            consensus->exec_command(salticidae::get_hash(std::string("__flush_1")), [](const hotstuff::Finality &) {});
            consensus->exec_command(salticidae::get_hash(std::string("__flush_1")), [](const hotstuff::Finality &) {});
            consensus->exec_command(salticidae::get_hash(std::string("__flush_1")), [](const hotstuff::Finality &) {});
        });
        flush_timer->add(15.0);
        // Move it into flush_timers so it isn't destroyed when this function exits
        this->flush_timers.push_back(std::move(flush_timer));
    }
}

void OptiBRB::build_phase_observation_for_recovery(const MsgKey& key) {
    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        const std::string broadcast_id = std::get<0>(key);
        bid_to_recovery_triggered.insert(broadcast_id);

        // Current process entered recovery mode, by either:
        //   1. it timed-out before brb-delivering a message.
        //   2. it delivered and f+1 other processes sent RECOVERY messages.
        auto obs_it = bid_to_observation.find(broadcast_id);
        if (obs_it != bid_to_observation.end()) {
            obs_it->second.recovery_triggered = true;
        }

        // Set up expectations for processes in the recovery committees.
        const bool self_in_s_echo_rec = isProcessInCommittee(std::get<3>(key).s_echo_rec, this->id_int);
        const bool self_in_s_q_echo_rec = isProcessInCommittee(std::get<3>(key).s_q_echo_rec, this->id_int);

        for (const auto& target : nodes_names) {
            if (target == this->id) {
                continue;
            }

            const int target_int = nodes_names_to_int.at(target);

            const bool target_in_s_send_rec = isProcessInCommittee(std::get<3>(key).s_send_rec, target_int);
            if (target_in_s_send_rec && self_in_s_echo_rec) {
                obs_it->second.per_node_phase[target_int][int(ObsPhase::OBS_ECHO)].was_expected = true;
            }

            const bool target_in_s_echo_rec = isProcessInCommittee(std::get<3>(key).s_echo_rec, target_int);
            if (target_in_s_echo_rec && self_in_s_q_echo_rec) {
                obs_it->second.per_node_phase[target_int][int(ObsPhase::OBS_Q_ECHO)].was_expected = true;
            }

            const bool target_in_s_q_echo_rec = isProcessInCommittee(std::get<3>(key).s_q_echo_rec, target_int);
            if (target_in_s_q_echo_rec) {
                obs_it->second.per_node_phase[target_int][int(ObsPhase::OBS_READY)].was_expected = true;
            }
        }
    }
}

void OptiBRB::print_latency_for_bid(const std::string& broadcast_id, const int epoch, const CommitteeInfo& committees) {
    (void)committees;
    auto it = send_receive_time.find(broadcast_id);
    if (it != send_receive_time.end()) {
        auto elapsed = std::chrono::steady_clock::now() - it->second;
        const double latency_ms = std::chrono::duration<double, std::milli>(elapsed).count();
        epoch_latency_sum_ += latency_ms;
        LOG_INFO(this->logger, "[LATENCY] {} epoch {} bid={} latency={:.2f} ms",
                 id, epoch, broadcast_id, latency_ms);
    }
}

void OptiBRB::try_amplify_ready(const std::string& target_broadcast_id) {
    const bool recovery_NOT_enabled_for_bid = !recovery_enabled.count(target_broadcast_id);
    const bool sent_ready_for_bid = sent_ready.count(target_broadcast_id);
    if (recovery_NOT_enabled_for_bid || sent_ready_for_bid) {
        return;
    }

    auto bid_it = bid_to_ready_keys.find(target_broadcast_id);
    if (bid_it == bid_to_ready_keys.end()) {
        return;
    }

    // Normally exactly one MsgKey exists per bid. Under equivocation there can
    // be more than one, but Bracha's quorum-intersection argument guarantees
    // at most one of them can ever collect f+1 unique READY senders — find it.
    const MsgMapEntry* amplified_entry = nullptr;
    for (const auto* entry : bid_it->second) {
        if ((int)entry->second.size() >= f + 1) {
            amplified_entry = entry;
            break;
        }
    }
    if (amplified_entry == nullptr) {
        return;
    }

    const MsgKey& key = amplified_entry->first;

    sent_ready.insert(target_broadcast_id);
    Payload payload(std::get<1>(key), std::get<2>(key), target_broadcast_id, std::get<3>(key));
    MsgReady ready_message(this->id, payload);
    uint64_t all_processes = ((uint64_t{1} << this->n) - 1) << (64 - this->n);

    // Do not send READY to processes that sent RECOVER and this process
    // replied with a READY message.
    // To achieve that, we "exclude" those processes from the `all_processes` committee.
    // find(), not operator[] — see the matching site in handle_q_echo.
    if (auto sd_it = sent_delivered.find(std::get<0>(key)); sd_it != sent_delivered.end()) {
        for (const auto& p : sd_it->second) {
            const int p_as_int = nodes_names_to_int[p];
            all_processes &= ~(uint64_t{1} << (63 - p_as_int));
        }
    }

    broadcast_to(all_processes, true, ready_message, [this](MsgReady m) {
        log_send_self(constants::msg_type::READY_TYPE, m.payload, this->id);
        handle_ready(std::move(m), PeerNet::conn_t{});
    });
}

void OptiBRB::prepareObservations(const MsgKey& msg_key) {
    const std::string& broadcast_id = std::get<0>(msg_key);
    const CommitteeInfo& committee_info = std::get<3>(msg_key);

    auto obs_it = bid_to_observation.find(broadcast_id);
    if (obs_it == bid_to_observation.end()) {
        return;
    }
    obs_it->second.commitee_info = std::get<3>(msg_key);

    const std::string& correct_msg = std::get<2>(msg_key);
    // Marks this process as having delivered for this bid; the Q-ECHO/READY
    // handlers compare incoming content hashes against it (wrong-content check).
    obs_it->second.delivered_content_hash = obs_content_hash(correct_msg);

    const bool self_in_s_q_echo_opt = isProcessInCommittee(committee_info.s_q_echo_opt, this->id_int);
    // nodes_names is sorted so that nodes_names_to_int[nodes_names[i]] == i
    // (see Handler ctor) — iterate by index to skip n map lookups per delivery.
    for (int pidx = 0; pidx < this->n; ++pidx) {
        const bool peer_in_s_echo_opt = isProcessInCommittee(committee_info.s_echo_opt, pidx);
        if (peer_in_s_echo_opt && self_in_s_q_echo_opt) {
            obs_it->second.per_node_phase[pidx][int(ObsPhase::OBS_Q_ECHO)].was_expected = true;
        }

        const bool peer_in_s_q_echo_opt = isProcessInCommittee(committee_info.s_q_echo_opt, pidx);
        if (peer_in_s_q_echo_opt) {
            obs_it->second.per_node_phase[pidx][int(ObsPhase::OBS_READY)].was_expected = true;
        }
    }

    auto q_key_it = bid_to_q_echo_keys.find(broadcast_id);
    if (q_key_it != bid_to_q_echo_keys.end()) {
        // Check every key observed for this bid, not just the first — an
        // equivocating sender's wrong-content key is otherwise never flagged.
        for (const auto* entry : q_key_it->second) {
            if (std::get<2>(entry->first) == correct_msg) continue;
            for (const auto& proc : entry->second) {
                if (!nodes_names_to_int.count(proc)) continue;
                auto& q_echo_obs = obs_it->second.per_node_phase[nodes_names_to_int.at(proc)][int(ObsPhase::OBS_Q_ECHO)];
                if (q_echo_obs.was_expected) {
                    q_echo_obs.sent_wrong_content = true;
                }
            }
        }
    }

    auto r_key_it = bid_to_ready_keys.find(broadcast_id);
    if (r_key_it != bid_to_ready_keys.end()) {
        for (const auto* entry : r_key_it->second) {
            if (std::get<2>(entry->first) == correct_msg) continue;
            for (const auto& proc : entry->second) {
                if (!nodes_names_to_int.count(proc)) continue;
                auto& ready_obs = obs_it->second.per_node_phase[nodes_names_to_int.at(proc)][int(ObsPhase::OBS_READY)];
                if (ready_obs.was_expected) {
                    ready_obs.sent_wrong_content = true;
                }
            }
        }
    }
}