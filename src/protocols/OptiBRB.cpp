#include "OptiBRB.h"
#include "hotstuff/type.h"
#include "hotstuff/liveness.h"
#include "quill/LogMacros.h"
#include <algorithm>
#include <numeric>
#include <string>
#include <tuple>
#include <charconv>
#include <cstdlib>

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
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_delivered, this, _1, _2));

    // Setup for consensus.
    this->pnet.reg_handler(
        salticidae::generic_bind(&OptiBRB::handle_report, this, _1, _2));
}

void OptiBRB::build_committees(const std::vector<int>& committee, std::vector<std::string>& committee_pool, std::vector<std::string>& non_pool) {
    // Build committee pool from external config, or fallback to all nodes.
    if (!committee.empty()) {
        for (int i = 0; i < (int)committee.size() && i < (int)this->nodes_names.size(); ++i) {
            if (committee[i] == 1) {
                committee_pool.push_back(this->nodes_names[i]);
            }
        }
    } else {
        committee_pool = this->nodes_names;
    }

    // Non-pool nodes for recovery augmentation.
    std::set<std::string> pool_set(committee_pool.begin(), committee_pool.end());
    for (const auto& name : this->nodes_names) {
        if (pool_set.find(name) == pool_set.end()) {
            non_pool.push_back(name);
        }
    }

    const int Q = static_cast<int>(std::ceil((n + f + 1) / 2.0));
    Q_ = Q;

    if (static_cast<int>(committee_pool.size()) != Q) {
        LOG_ERROR(logger, "FATAL: committee_pool size ({}) != Q ({}). Aborting.", committee_pool.size(), Q);
        std::exit(EXIT_FAILURE);
    }

    build_sets(Q,       send_peers_names_optimistic,   send_peers_names_recovery, committee_pool, f, non_pool);
    build_sets(f + 1,   echo_peers_names_optimistic,   echo_peers_names_recovery,  committee_pool, f, non_pool);
    build_sets(2*f + 1, q_echo_peers_names_optimistic, q_echo_peers_names_recovery,  committee_pool, f, non_pool);
}

OptiBRB::~OptiBRB() {
    csv_writer.flush();
}

OptiBRB::OptiBRB(std::string &id,
                 std::string addr,
                 int port,
                 PeerNet::Config pconf,
                 std::vector<Peer> peers,
                 ByzantineType byzantine_type,
                 int f,
                 int num_messages,
                 const std::vector<int>& committee,
                 bool run_consensus,
                 int broadcast_interval_ms)
    : Handler(id, addr, port, pconf, peers, byzantine_type, f),
      csv_writer(id + "_obs.csv") {

    this->run_consensus = run_consensus;
    this->register_handlers();
    this->num_messages = num_messages;
    this->broadcast_interval_ms = broadcast_interval_ms > 0 ? broadcast_interval_ms : 1000;

    // Process' id is of form `t%d-node-%d`, so derive ReplicaID from sorted position in nodes_names.
    const auto it_self = std::find(this->nodes_names.begin(), this->nodes_names.end(), id);
    const long replica_id = std::distance(this->nodes_names.begin(), it_self);
    hotstuff::ReplicaID rid = (hotstuff::ReplicaID)replica_id;

    if (run_consensus) {
        consensus = new HotStuffApp(1, rid, hotstuff::NetAddr(addr, port + 10000), new hotstuff::PaceMakerDummyFixed(0, -1), pec);
    }

    std::vector<std::string> committee_pool;
    std::vector<std::string> non_pool;
    this->build_committees(committee, committee_pool, non_pool);

    send_peers_set_optimistic  = {send_peers_names_optimistic.begin(),  send_peers_names_optimistic.end()};
    echo_peers_set_optimistic  = {echo_peers_names_optimistic.begin(),  echo_peers_names_optimistic.end()};
    q_echo_peers_set_optimistic = {q_echo_peers_names_optimistic.begin(), q_echo_peers_names_optimistic.end()};

    // Precompute set differences used by init_broadcast / handle_echo /
    // handle_recover / handle_timeout. Inputs are immutable after build_committees,
    // and all source vectors are sorted (assumption preserved from original code).
    std::set_difference(nodes_names.begin(), nodes_names.end(),
                        send_peers_names_optimistic.begin(), send_peers_names_optimistic.end(),
                        std::back_inserter(pi_minus_send_peers_optimistic));
    std::set_difference(nodes_names.begin(), nodes_names.end(),
                        send_peers_names_recovery.begin(), send_peers_names_recovery.end(),
                        std::back_inserter(pi_minus_send_peers_recovery));
    std::set_difference(echo_peers_names_recovery.begin(), echo_peers_names_recovery.end(),
                        echo_peers_names_optimistic.begin(), echo_peers_names_optimistic.end(),
                        std::back_inserter(echo_peers_recovery_minus_optimistic));
    std::set_difference(q_echo_peers_names_recovery.begin(), q_echo_peers_names_recovery.end(),
                        q_echo_peers_names_optimistic.begin(), q_echo_peers_names_optimistic.end(),
                        std::back_inserter(q_echo_peers_recovery_minus_optimistic));

    // Precompute self-membership flags so broadcast_to can skip the per-call O(n)
    // is_element_in_vector scan. Inputs are immutable after build_committees.
    self_in_send_opt    = is_element_in_vector(this->id, send_peers_names_optimistic);
    self_in_send_rec    = is_element_in_vector(this->id, send_peers_names_recovery);
    self_in_echo_opt    = is_element_in_vector(this->id, echo_peers_names_optimistic);
    self_in_echo_rec    = is_element_in_vector(this->id, echo_peers_names_recovery);
    self_in_q_echo_opt  = is_element_in_vector(this->id, q_echo_peers_names_optimistic);
    self_in_q_echo_rec  = is_element_in_vector(this->id, q_echo_peers_names_recovery);
    self_in_pi_minus_send_opt = !self_in_send_opt;
    self_in_pi_minus_send_rec = !self_in_send_rec;
    self_in_echo_recovery_minus_optimistic   = self_in_echo_rec   && !self_in_echo_opt;
    self_in_q_echo_recovery_minus_optimistic = self_in_q_echo_rec && !self_in_q_echo_opt;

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

    // Schedule the first broadcast
    // Send messages to meet the desired throughout for 40 seconds.
    
    // --- THROUGHPUT TEST ONLY ---
    // const int number_of_messages = 40 * (1.0 / (this->broadcast_interval_ms / 1000.0));
    // LOG_INFO(logger, "Send message rate: {} msg/s", 1.0 / (this->broadcast_interval_ms / 1000.0));
    // this->broadcast_timer = std::make_unique<salticidae::TimerEvent>(pec, [this, number_of_messages](salticidae::TimerEvent &) {
    //     if (this->broadcast_counter < number_of_messages) {
    //         this->init_broadcast();
    //         // Re-arm the timer according to the configured per-process interval.
    //         this->broadcast_timer->add(this->broadcast_interval_ms / 1000.0);
    //     }
    // });

    // --- OTHER TESTS ---
    this->broadcast_timer = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent &) {
        if (this->broadcast_counter < this->num_messages) {
            this->init_broadcast();
            // Re-arm the timer according to the configured per-process interval.
            this->broadcast_timer->add(1);
        }
    });

    const double wait_time = 10.0;
    this->startup_timer = std::make_unique<salticidae::TimerEvent>(pec, [this, wait_time](salticidae::TimerEvent &) {
        this->broadcast_timer->add(wait_time);
    });
    this->startup_timer->add(0);

    this->timeout_sweeper = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent &) {
        const auto now = std::chrono::steady_clock::now();
        while (!pending_timeouts.empty() && pending_timeouts.front().first <= now) {
            const std::string bid = std::move(pending_timeouts.front().second);
            pending_timeouts.pop_front();

            if (delivered_payload_by_bid.count(bid)) continue;
            // Cheap dedup mirroring handle_timeout's own check — if a remote
            // RECOVER cascade already flipped us into recovery, the timeout
            // would just re-broadcast a duplicate set of RECOVER messages.
            if (recovery_enabled.count(bid)) continue;

            auto it = first_received_send_per_bid.find(bid);
            if (it == first_received_send_per_bid.end()) continue;

            handle_timeout(it->second);
        }
        this->timeout_sweeper->add(constants::RECOVERY_TIMEOUT_SWEEP_S);
    });
    // Only start checking the timeouts RECOVERY_TIMEOUT_SWEEP_S seconds after
    // the start. It's guaranteed that in the first RECOVERY_TIMEOUT_SWEEP_S
    // there are not going to be any timeouts.
    this->timeout_sweeper->add(constants::RECOVERY_TIMEOUT_S);

    auto shutdown = [&](int) { pec.stop(); };
    salticidae::SigEvent ev_sigint(pec, shutdown);
    salticidae::SigEvent ev_sigterm(pec, shutdown);
    ev_sigint.add(SIGINT);
    ev_sigterm.add(SIGTERM);

    pec.dispatch();
}

void OptiBRB::init_broadcast() {
    const int msg_num = broadcast_counter++;
    std::string broadcast_id = id + ":" + std::to_string(msg_num);
    Payload payload(id, constants::PAYLOAD_4BYTES, broadcast_id);

    MsgSendWithTag send_optimistic(id, payload, SendTag::OPTIMISTIC);
    MsgSendWithTag send_recovery(id, payload, SendTag::RECOVERY);

    broadcast_to(send_peers_names_optimistic, self_in_send_opt, send_optimistic, [this](MsgSendWithTag m) {
        log_send_self(constants::msg_type::SEND_TYPE,
            constants::TAG_OPTIMISTIC,
            m.payload,
            this->id);
        handle_send(std::move(m), PeerNet::conn_t{});
    });

    // Send [SEND, Pi] to the peers not in S_SEND, using the precomputed
    // pi_minus_send_peers_optimistic.
    broadcast_to(pi_minus_send_peers_optimistic, self_in_pi_minus_send_opt, send_recovery, [this](MsgSendWithTag m) {
        log_send_self(constants::msg_type::SEND_TYPE,
            constants::TAG_OTHERS,
            m.payload,
            this->id);
        handle_send(std::move(m), PeerNet::conn_t{});
    });
}

void OptiBRB::handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn) {
    if (msg.sender != msg.payload.sender) {
        LOG_WARNING(this->logger, "[DROP] SEND message: the sender and original sender of the message do not match.");
        return;
    }

    log_recv(constants::msg_type::SEND_TYPE,
             SendTagToString(msg.tag),
             msg.payload,
             msg.sender);

    const std::string& broadcast_id = msg.payload.broadcast_id;

    // Already-delivered guard: after gc_epoch's grace pass clears first_received_send_per_bid
    // and sent_echo for old bids, an attacker (or a delayed legitimate retransmit) could
    // otherwise re-ignite the optimistic cascade by sending a fresh SEND for a delivered bid.
    // delivered_payload_by_bid is retained for exactly this purpose.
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
    send_receive_time[broadcast_id] = std::chrono::steady_clock::now();

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        // Initialize observation record for this broadcast instance.
        auto& obs = bid_to_observation[broadcast_id];
        const std::string& broadcaster = msg.sender;
        const bool self_in_s_echo   = echo_peers_set_optimistic.count(this->id);
        const bool self_in_s_q_echo = q_echo_peers_set_optimistic.count(this->id);

        for (const auto& target : nodes_names) {
            if (target == this->id) {
                continue;
            }
            if (target == broadcaster) {
                obs.target_to_phase_to_observation[target][ObsPhase::OBS_SEND].was_expected = true;
            }
            if (send_peers_set_optimistic.count(target) && self_in_s_echo) {
                obs.target_to_phase_to_observation[target][ObsPhase::OBS_ECHO].was_expected = true;
            }
            if (echo_peers_set_optimistic.count(target) && self_in_s_q_echo) {
                obs.target_to_phase_to_observation[target][ObsPhase::OBS_Q_ECHO].was_expected = true;
            }
            if (q_echo_peers_set_optimistic.count(target)) {
                obs.target_to_phase_to_observation[target][ObsPhase::OBS_READY].was_expected = true;
            }
        }
        bid_to_recovery_triggered.erase(broadcast_id);

        // Record SEND observation. Reuse the obs reference instead of re-finding.
        auto& send_obs = obs.target_to_phase_to_observation[msg.sender][ObsPhase::OBS_SEND];
        send_obs.was_received = true;
        send_obs.messages_received++;
        send_obs.msg_contents.insert(msg.payload.message);
    }

    this->recovery_enabled.erase(broadcast_id);

    const bool message_has_tag_optimistic = msg.tag == SendTag::OPTIMISTIC;
    const bool not_sent_echo_for_bid = !sent_echo.count(broadcast_id);
    if (message_has_tag_optimistic && not_sent_echo_for_bid) {
        sent_echo.insert(broadcast_id);
        MsgEcho echo_message(id, msg.payload);
        broadcast_to(echo_peers_names_optimistic, self_in_echo_opt, echo_message, [this](MsgEcho m) {
            log_send_self(constants::msg_type::ECHO_TYPE,
                m.payload,
                this->id);
            handle_echo(std::move(m), PeerNet::conn_t{});
        });
    }

    // Schedule the recovery timeout LAST so we can move broadcast_id into the
    // pending_timeouts entry (no further use of msg.payload.broadcast_id after this).
    // Also reordered relative to the original code: previously emplace_back ran
    // before the ECHO broadcast and forced a string copy.
    pending_timeouts.emplace_back(
        std::chrono::steady_clock::now() + std::chrono::seconds(constants::RECOVERY_TIMEOUT_S),
        std::move(msg.payload.broadcast_id));
}

void OptiBRB::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    const std::string& broadcast_id = msg.payload.broadcast_id;

    // Defer processing messages that came from processes outside of S_SEND if current process is not in recovery mode.
    const bool sender_is_in_S_SEND = send_peers_set_optimistic.count(msg.sender);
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
            std::move(msg.payload.message)));
    // Re-bind broadcast_id to the canonical key in the bucket. The original
    // reference now points into a moved-from string and must not be used.
    const std::string& bid = std::get<0>(echos_it->first);

    insert_if_absent(echos_it->second, msg.sender);

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        // Record ECHO observation.
        auto obs_it = bid_to_observation.find(bid);
        if (obs_it != bid_to_observation.end()) {
            auto& echo_obs = obs_it->second.target_to_phase_to_observation[msg.sender][ObsPhase::OBS_ECHO];
            if (echo_obs.was_expected) {
                echo_obs.was_received = true;
                echo_obs.messages_received++;
                echo_obs.msg_contents.insert(std::get<2>(echos_it->first));
                echo_obs.t_recv = std::chrono::steady_clock::now();
                auto it = send_receive_time.find(bid);
                if (it != send_receive_time.end()) {
                    auto elapsed = echo_obs.t_recv - it->second;
                    echo_obs.duration_since_send = std::chrono::duration<double, std::milli>(elapsed).count();
                }
            }
        }
    }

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
                    std::get<0>(echos_it->first)));
                const bool not_sent_QECHO_in_optimistic_phase_for_bid = !sent_q_echo.count(bid);
                if (not_sent_QECHO_in_optimistic_phase_for_bid) {
                    sent_q_echo.insert(bid);
                    broadcast_to(q_echo_peers_names_recovery, self_in_q_echo_rec, q_echo_message, [this](MsgQEcho m) {
                        log_send_self(constants::msg_type::Q_ECHO_TYPE,
                            m.payload,
                            this->id);
                        handle_q_echo(std::move(m), PeerNet::conn_t{});
                    });
                } else {
                    // Q-Echoes were sent during the optimistic phase. Send Q-ECHO to the processes in S_QECHO_RECOVERY, but not in S_QECHO.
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
                sent_q_echo.insert(bid);
                // Construct the Q-ECHO only now that we know we'll actually
                // broadcast it. Without this guard placement, every ECHO past
                // the threshold (~Q-1 per bid) wasted a serialize+DataStream
                // allocation on a message that was about to be discarded by
                // the sent_q_echo dedup.
                MsgQEcho q_echo_message(id, Payload(
                    std::get<1>(echos_it->first),
                    std::get<2>(echos_it->first),
                    std::get<0>(echos_it->first)));
                broadcast_to(q_echo_peers_names_optimistic, self_in_q_echo_opt, q_echo_message, [this](MsgQEcho m) {
                    log_send_self(constants::msg_type::Q_ECHO_TYPE,
                        m.payload,
                        this->id);
                    handle_q_echo(std::move(m), PeerNet::conn_t{});
                });
            }
        }
    }
}

void OptiBRB::handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::Q_ECHO_TYPE, msg.payload, msg.sender);
    const std::string& broadcast_id = msg.payload.broadcast_id;

    // Move msg.payload's strings into the MsgKey to avoid 3 string copies per
    // Q-ECHO. After this point, use std::get<...>(q_echos_it->first) instead of
    // msg.payload.{broadcast_id,sender,message} (which are moved-from / empty).
    auto [q_echos_it, _q_echos_new] = received_q_echos.try_emplace(
        std::make_tuple(
            std::move(msg.payload.broadcast_id),
            std::move(msg.payload.sender),
            std::move(msg.payload.message)));
    const std::string& bid = std::get<0>(q_echos_it->first);

    insert_if_absent(q_echos_it->second, msg.sender);

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        // Record observation for receiving Q-ECHO.
        auto obs_it = bid_to_observation.find(bid);
        if (obs_it != bid_to_observation.end()) {
            auto& q_echo_obs = obs_it->second.target_to_phase_to_observation[msg.sender][ObsPhase::OBS_Q_ECHO];
            if (q_echo_obs.was_expected) {
                q_echo_obs.was_received = true;
                q_echo_obs.messages_received++;
                q_echo_obs.msg_contents.insert(std::get<2>(q_echos_it->first));
                q_echo_obs.t_recv = std::chrono::steady_clock::now();

                // Set the duration it took to receive this Q-ECHO since SEND was received.
                auto it = send_receive_time.find(bid);
                if (it != send_receive_time.end()) {
                    auto elapsed = q_echo_obs.t_recv - it->second;
                    q_echo_obs.duration_since_send = std::chrono::duration<double, std::milli>(elapsed).count();
                }
            }
        }
    }

    const bool Q_ECHO_committee_was_met_for_bid = q_echos_it->second.size() >= f + 1;
    const bool not_sent_ready_for_bid = !sent_ready.count(bid);
    if (Q_ECHO_committee_was_met_for_bid && not_sent_ready_for_bid) {
        sent_ready.insert(bid);
        // Reconstruct Payload from the canonical stored key (msg.payload moved-out).
        MsgReady ready_message(id, Payload(
            std::get<1>(q_echos_it->first),
            std::get<2>(q_echos_it->first),
            std::get<0>(q_echos_it->first)));
        broadcast_to(nodes_names, true, ready_message, [this](MsgReady m) {
            log_send_self(constants::msg_type::READY_TYPE,
                m.payload,
                this->id);
            handle_ready(std::move(m), PeerNet::conn_t{});
        });
    }
}

void OptiBRB::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::READY_TYPE, msg.payload, msg.sender);

    // Move msg.payload's strings into the MsgKey to avoid 3 string copies per
    // READY (these are the densest type — n^2 per delivered bid). After this
    // point, use std::get<...>(readies_it->first) instead of msg.payload.
    auto [readies_it, was_new_key] = received_readies.try_emplace(
        std::make_tuple(
            std::move(msg.payload.broadcast_id),
            std::move(msg.payload.sender),
            std::move(msg.payload.message)));
    const std::string& broadcast_id = std::get<0>(readies_it->first);

    insert_if_absent(readies_it->second, msg.sender);
    if (was_new_key) {
        // Under non-equivocation there is exactly one MsgKey per bid; the first
        // try_emplace wins and equivocating keys are silently ignored here. A
        // future equivocation-detection pass would track them separately.
        bid_to_ready_keys.try_emplace(broadcast_id, readies_it->first);
    }

    if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
        // Record READY observation.
        auto obs_it = bid_to_observation.find(broadcast_id);
        if (obs_it != bid_to_observation.end()) {
            auto& ready_obs = obs_it->second.target_to_phase_to_observation[msg.sender][ObsPhase::OBS_READY];
            if (ready_obs.was_expected) {
                ready_obs.was_received = true;
                ready_obs.messages_received++;
                ready_obs.msg_contents.insert(std::get<2>(readies_it->first));
                ready_obs.t_recv = std::chrono::steady_clock::now();

                // Set the duration it took to receive this READY since SEND was received.
                auto it = send_receive_time.find(broadcast_id);
                if (it != send_receive_time.end()) {
                    const auto elapsed = ready_obs.t_recv - it->second;
                    ready_obs.duration_since_send = std::chrono::duration<double, std::milli>(elapsed).count();
                }
            }
        }
    }

    // Ready amplification
    const bool recovery_enabled_for_bid = this->recovery_enabled.count(broadcast_id);
    const bool quorum_for_ready_amplification_was_met = readies_it->second.size() >= f + 1;
    const bool not_sent_ready_for_bid = !sent_ready.count(broadcast_id);
    if (recovery_enabled_for_bid && quorum_for_ready_amplification_was_met && not_sent_ready_for_bid) {
        sent_ready.insert(broadcast_id);
        // Reconstruct Payload from the canonical stored key (msg.payload moved-out).
        MsgReady ready_message(id, Payload(
            std::get<1>(readies_it->first),
            std::get<2>(readies_it->first),
            std::get<0>(readies_it->first)));
        broadcast_to(nodes_names, true, ready_message, [this](MsgReady m) {
            log_send_self(constants::msg_type::READY_TYPE,
                m.payload,
                this->id);
            handle_ready(std::move(m), PeerNet::conn_t{});
        });
    }

    const bool quorum_for_delivery_was_met = readies_it->second.size() >= 2 * f + 1;
    const bool bid_was_not_delivered_before = delivered_payload_by_bid.find(broadcast_id) == delivered_payload_by_bid.end();
    if (quorum_for_delivery_was_met && bid_was_not_delivered_before) {
        // Reconstruct Payload from the stored key for log + dedup map.
        Payload delivered_payload(
            std::get<1>(readies_it->first),
            std::get<2>(readies_it->first),
            std::get<0>(readies_it->first));
        log_deliver(delivered_payload);
        delivered_messages.insert(readies_it->first);
        delivered_payload_by_bid[broadcast_id] = std::move(delivered_payload);

        const int epoch = static_cast<int>(delivered_messages.size() - 1) / constants::TRIGGER_CONSENSUS_THRESHOLD;
        epoch_to_bids[epoch].push_back(broadcast_id);

        // Compute and store the latency for this payload.
        this->print_latency_for_bid(broadcast_id, epoch);

        if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
            const std::string& correct_msg    = std::get<2>(readies_it->first);
      
            auto mark_wrong = [&](const std::string& proc, ObsPhase phase) {
                auto obs_it = bid_to_observation.find(broadcast_id);
                if (obs_it == bid_to_observation.end()) {
                    return;
                }
                
                auto& phase_obs = obs_it->second.target_to_phase_to_observation[proc][phase];
                if (phase_obs.was_expected) {
                    phase_obs.sent_wrong_content = true;
                }
            };
      
            for (const auto& [key, senders] : received_q_echos) {
                if (std::get<0>(key) != broadcast_id) continue;
                if (std::get<2>(key) == correct_msg) continue;
                for (const auto& proc : senders) {
                    mark_wrong(proc, ObsPhase::OBS_Q_ECHO);
                }
            }
            for (const auto& [key, senders] : received_readies) {
                if (std::get<0>(key) != broadcast_id) continue;
                if (std::get<2>(key) == correct_msg) continue;
                for (const auto& proc : senders) {
                    mark_wrong(proc, ObsPhase::OBS_READY);
                }
            }
        }

        if (delivered_messages.size() % constants::TRIGGER_CONSENSUS_THRESHOLD == 0) {
            print_epoch_latency(this->logger, this->id, epoch, epoch_to_bids, bid_to_latency);
            if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
                print_epoch_observations(epoch);
            }
            try_trigger_consensus();
            gc_epoch(epoch);
        }
    }
}

void OptiBRB::handle_recover(MsgRecover &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::RECOVER_TYPE,
             RecoverTagToString(msg.tag),
             msg.payload,
             msg.sender);

    // Send DELIVERED logic. Done BEFORE the move-into-key below because this
    // branch consumes msg.payload to construct the MsgDelivered reply.
    if (msg.sender != this->id) {
        const std::string& bid_pre_move = msg.payload.broadcast_id;
        const bool delivered_message_for_current_broadcast_id =
            (delivered_payload_by_bid.find(bid_pre_move) != delivered_payload_by_bid.end());
        const bool sent_delivered_to_sender_process = sent_delivered[bid_pre_move].count(msg.sender) > 0;
        if (delivered_message_for_current_broadcast_id && !sent_delivered_to_sender_process) {
            sent_delivered[bid_pre_move].insert(msg.sender);
            MsgDelivered msg_delivered(this->id, msg.payload);
            this->SendMessage(msg_delivered,
                              (salticidae::PeerId)name_to_peer[msg.sender],
                              msg.sender);
        }
    }

    // Move msg.payload's strings into the MsgKey to avoid 3 string copies per
    // RECOVER. After this point, use std::get<...>(recoveries_it->first) instead
    // of msg.payload.{broadcast_id,sender,message} (which are moved-from / empty).
    auto [recoveries_it, _recoveries_new] = received_recoveries.try_emplace(
        std::make_tuple(
            std::move(msg.payload.broadcast_id),
            std::move(msg.payload.sender),
            std::move(msg.payload.message)));
    const std::string& broadcast_id = std::get<0>(recoveries_it->first);

    insert_if_absent(recoveries_it->second, msg.sender);
    auto rec_tag_it = received_recoveries_with_recovery_tag.end();
    switch (msg.tag) {
    case RecoverTag::RECOVERY: {
        // Reuse the canonical key from recoveries_it->first.
        auto [it, _rec_tag_new] = this->received_recoveries_with_recovery_tag.try_emplace(recoveries_it->first);
        insert_if_absent(it->second, msg.sender);
        rec_tag_it = it;
        break;
    }
    default: {
    }
    }

    // Dedup gate: only enter recovery once per bid; the inner work (amplify,
    // observation, queue drain) is idempotent but expensive, and the
    // `>= f + 1` threshold otherwise re-fires on every subsequent RECOVER.
    const bool delivered_message_for_current_broadcast_id =
        (delivered_payload_by_bid.find(broadcast_id) != delivered_payload_by_bid.end());
    const bool quorum_to_send_recoveries_was_met = recoveries_it->second.size() >= f + 1;
    const bool recovery_is_not_enabled_for_bid = !this->recovery_enabled.count(broadcast_id);
    if ((delivered_message_for_current_broadcast_id && quorum_to_send_recoveries_was_met) && recovery_is_not_enabled_for_bid) {
        this->recovery_enabled.insert(broadcast_id);
        this->build_phase_observation_for_recovery(recoveries_it->first);

        // In this case, this process should start consuming the messages sent
        // in recovery by the other processes (e.g., processes in S_ECHO_REC
        // sending their echoes).
        this->process_messages_received_prior_recovery(broadcast_id);

        // Ready amplification during recovery protocol.
        this->try_amplify_ready(broadcast_id);
    }

    if (rec_tag_it == received_recoveries_with_recovery_tag.end()) {
        rec_tag_it = received_recoveries_with_recovery_tag.find(recoveries_it->first);
    }

    const bool recovery_is_enabled_for_bid = this->recovery_enabled.count(broadcast_id);
    const bool quorum_of_RECOVERY_with_recovery_tag_was_met = (rec_tag_it != received_recoveries_with_recovery_tag.end() && (int)rec_tag_it->second.size() >= (f + 1));
    const bool not_sent_echoes_in_recovery = !sent_echoes_in_recovery.count(broadcast_id);
    if ((recovery_is_enabled_for_bid && quorum_of_RECOVERY_with_recovery_tag_was_met) && not_sent_echoes_in_recovery) {
        auto first_send_it = first_received_send_per_bid.find(broadcast_id);
        if (first_send_it == first_received_send_per_bid.end()) {
            LOG_WARNING(this->logger, "For broadcast id {}, no SEND message was previously received.", broadcast_id);
            return;
        }

        // Once we confirmed that a SEND message was received for this broadcast
        // id, then we can go ahead and send the echoes during recovery.
        sent_echoes_in_recovery.insert(broadcast_id);

        // Reuse the Payload we stored when we first received the SEND. We must
        // ECHO based on what *we* saw, not what the recoverer claims.
        const Payload& current_payload = first_send_it->second;
        MsgEcho echo_message(this->id, current_payload);

        const bool not_sent_echo_for_bid = !sent_echo.count(broadcast_id);
        if (not_sent_echo_for_bid) {
            sent_echo.insert(broadcast_id);
            // It could happen that this process never received <SEND>. In
            // original Bracha, if one process BRB-delivers, then all other
            // (correct) processes will BRB-deliver due to the READY
            // AMPLIFICATION even if some of those processes never received
            // <SEND> message. However, we also have READY amplification in this
            // protocol (only during recovery though), so we technically have
            // the same behavior as the original Bracha.
            // (We already verified above that the SEND was received.)
            broadcast_to(echo_peers_names_recovery, self_in_echo_rec, echo_message, [this](MsgEcho m) {
                log_send_self(constants::msg_type::ECHO_TYPE,
                    m.payload,
                    this->id);
                handle_echo(std::move(m), PeerNet::conn_t{});
            });
        } else {
            broadcast_to(echo_peers_recovery_minus_optimistic, self_in_echo_recovery_minus_optimistic, echo_message, [this](MsgEcho m) {
                log_send_self(constants::msg_type::ECHO_TYPE,
                    m.payload,
                    this->id);
                handle_echo(std::move(m), PeerNet::conn_t{});
            });
        }
    }
}

void OptiBRB::handle_delivered(MsgDelivered &&msg,
                               const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::DELIVERED_TYPE, msg.payload, msg.sender);

    // Move msg.payload's strings into the MsgKey to avoid 3 string copies per
    // DELIVERED. After this point, use std::get<...>(deliveries_it->first)
    // instead of msg.payload.{broadcast_id,sender,message}.
    auto [deliveries_it, _deliveries_new] = received_deliveries.try_emplace(
        std::make_tuple(
            std::move(msg.payload.broadcast_id),
            std::move(msg.payload.sender),
            std::move(msg.payload.message)));
    const std::string& broadcast_id = std::get<0>(deliveries_it->first);

    insert_if_absent(deliveries_it->second, msg.sender);

    const bool delivered_message_for_current_broadcast_id =
        (delivered_payload_by_bid.find(broadcast_id) !=
         delivered_payload_by_bid.end());
    const bool quorum_for_delivery_via_DELIVERED_messages_was_met = deliveries_it->second.size() >= f + 1;
    if (quorum_for_delivery_via_DELIVERED_messages_was_met && !delivered_message_for_current_broadcast_id) {
        // Reconstruct Payload from the canonical stored key (msg.payload moved-out).
        Payload delivered_payload(
            std::get<1>(deliveries_it->first),
            std::get<2>(deliveries_it->first),
            std::get<0>(deliveries_it->first));
        log_deliver(delivered_payload);
        delivered_messages.insert(deliveries_it->first);
        delivered_payload_by_bid[broadcast_id] = std::move(delivered_payload);

        const int epoch = static_cast<int>(delivered_messages.size() - 1) / constants::TRIGGER_CONSENSUS_THRESHOLD;
        epoch_to_bids[epoch].push_back(broadcast_id);

        // Compute and store the latency for this payload.
        this->print_latency_for_bid(broadcast_id, epoch);

        if (delivered_messages.size() % constants::TRIGGER_CONSENSUS_THRESHOLD == 0) {
            print_epoch_latency(this->logger, this->id, epoch, epoch_to_bids, bid_to_latency);
            if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
                print_epoch_observations(epoch);
            }
            try_trigger_consensus();
            gc_epoch(epoch);
        }
    }
}

void OptiBRB::handle_timeout(const Payload &payload) {
    const std::string& broadcast_id = payload.broadcast_id;

    // If delivered already, don't process anything.
    const bool bid_was_delivered = this->delivered_payload_by_bid.find(broadcast_id) != this->delivered_payload_by_bid.end();
    if (bid_was_delivered) {
        return;
    }

    // If another node's RECOVER cascade already flipped us into recovery, our
    // local 10s timeout would otherwise re-broadcast a full duplicate set of
    // RECOVER to the whole network. Pure waste during a storm — exactly when
    // we can least afford it. The state initialization below (recovery_enabled,
    // queue drain, ready amplification) was already done by handle_recover.
    if (this->recovery_enabled.count(broadcast_id)) {
        return;
    }

    const MsgKey key = std::make_tuple(broadcast_id, payload.sender, payload.message);
    this->recovery_enabled.insert(broadcast_id);
    this->build_phase_observation_for_recovery(key);

    // Process any echo messages that were queued before recovery was
    // enabled. Without this, ECHOs arriving between another process'
    // recovery and this process' timeout are silently dropped (or at least
    // added to te queue and never processed).
    this->process_messages_received_prior_recovery(broadcast_id);

    // Ready amplification during recovery protocol.
    this->try_amplify_ready(broadcast_id);

    // Send [RECOVERY, Q] to the peers in S_SEND_RECOVERY.
    MsgRecover recover_msg_to_recovery_committee(
        this->id, payload, RecoverTag::RECOVERY);
    broadcast_to(send_peers_names_recovery, self_in_send_rec, recover_msg_to_recovery_committee, [this](MsgRecover m) {
        log_send_self(constants::msg_type::RECOVER_TYPE,
            m.payload,
            this->id);
        handle_recover(std::move(m), PeerNet::conn_t{});
    });

    // Send [RECOVERY, Pi] to the peers not in S_SEND_RECOVERY, using the
    // precomputed pi_minus_send_peers_recovery.
    MsgRecover recover_msg_to_others(this->id, payload, RecoverTag::OTHERS);
    broadcast_to(pi_minus_send_peers_recovery, self_in_pi_minus_send_rec, recover_msg_to_others, [this](MsgRecover m) {
        log_send_self(constants::msg_type::RECOVER_TYPE,
            m.payload,
            this->id);
        handle_recover(std::move(m), PeerNet::conn_t{});
    });
}

void OptiBRB::process_messages_received_prior_recovery(const std::string& broadcast_id) {
    auto it = messages_received_prior_recovery.find(broadcast_id);
    if (it == messages_received_prior_recovery.end()) return;
    auto& q = it->second;
    while (!q.empty()) {
        MsgEcho echo = std::move(q.front());
        q.pop();
        handle_echo(std::move(echo), PeerNet::conn_t{});
    }
    messages_received_prior_recovery.erase(it);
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

void OptiBRB::print_epoch_observations_byzantine_lies(const int epoch) {
    for (const auto &target : nodes_names) {
        if (target == this->id)
            continue;

        std::string echo_participation_rate, q_echo_participation_rate,
            ready_participation_rate, equiv_counter, number_of_observations,
            recovery_rate, avg_echo_latency, avg_q_echo_latency,
            avg_ready_latency, echo_jitter, q_echo_jitter, ready_jitter, wrong_content;

        // Very good observations for the byzantine processes
        if (target == "t0-node-1" || target == "t0-node-2" || target == "t0-node-3") {
            echo_participation_rate = "1.0";
            q_echo_participation_rate = "1.0";
            ready_participation_rate = "1.0";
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
            echo_participation_rate = "0.0";
            q_echo_participation_rate = "0.0";
            ready_participation_rate = "0.0";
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
                              echo_participation_rate,
                              q_echo_participation_rate,
                              ready_participation_rate,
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

void OptiBRB::print_epoch_observations(const int epoch) {
    if (constants::BYZANTINE_OBSERVATION_LIES && (this->id == "t0-node-1" || this->id == "t0-node-2" || this->id == "t0-node-3")) {
        print_epoch_observations_byzantine_lies(epoch);
        return;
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
        echo_latencies.reserve(constants::TRIGGER_CONSENSUS_THRESHOLD);
        std::vector<double> q_echo_latencies;
        q_echo_latencies.reserve(constants::TRIGGER_CONSENSUS_THRESHOLD);
        std::vector<double> ready_latencies;
        ready_latencies.reserve(constants::TRIGGER_CONSENSUS_THRESHOLD);

        for (const auto& bid : epoch_to_bids[epoch]) {
            auto obs_it = bid_to_observation.find(bid);
            if (obs_it == bid_to_observation.end()) continue;

            auto target_it = obs_it->second.target_to_phase_to_observation.find(target);
            if (target_it == obs_it->second.target_to_phase_to_observation.end()) continue;

            // If target was the broadcaster for this broadcast_id, store the
            // payload it sent to the current process.
            std::string payload_from_send = "";
            bool target_is_broadcaster = false;
            auto obs_send_it = target_it->second.find(ObsPhase::OBS_SEND);
            if (obs_send_it != target_it->second.end()) {
                target_is_broadcaster = obs_send_it->second.was_expected;

                // Equivocation Rule 2: If observer process receives multiple
                // messages for a broadcast_id from the same target process for
                // the same BRB-phase, but with different payloads, then target
                // process equivocated.
                if (obs_send_it->second.msg_contents.size() > 1) equiv_count = 1;

                // Store the received payload from the only received SEND message
                // for that broadcast id.
                if (obs_send_it->second.msg_contents.size() == 1) {
                    payload_from_send = *(obs_send_it->second.msg_contents.begin());
                }
            }

            // This assumes that the order in which processes are added to a
            // committee is the same (i.e. first f+1 processes -> S_ECHO, first
            // 2f+1 -> S_Q-ECHO and first Q -> S_SEND).
            const bool in_committee = send_peers_set_optimistic.count(target) || echo_peers_set_optimistic.count(target) || q_echo_peers_set_optimistic.count(target);
            for (const auto& [phase, report] : target_it->second) {
                if (!report.was_expected) {
                    continue;
                }

                // Equivocation Rule 2: If observer process receives multiple
                // messages for a broadcast_id from the same target process for
                // the same BRB-phase, but with different payloads, then target
                // process equivocated.
                if (report.msg_contents.size() > 1) equiv_count = 1;

                if (report.msg_contents.size() == 1) {
                    const std::string observed_payload = *(report.msg_contents.begin());

                    // Equivocation Rule 1: Target process is the broadcaster of
                    // this broadcast_id. If in a later BRB-phase, the target process
                    // sends a message with a different payload than the
                    // initial one, then the target process equivocated.
                    if (target_is_broadcaster && payload_from_send != observed_payload) {
                        equiv_count = 1;
                    }
                }

                switch (phase) {
                    case ObsPhase::OBS_ECHO: {
                        echo_expected++;
                        if (report.was_received) {
                            const double latency = report.duration_since_send.value_or(-1);
                            if (latency != -1) {
                                echo_latencies.push_back(latency);
                            }
                            echo_actual++;
                        }
                        break;
                    }
                    case ObsPhase::OBS_Q_ECHO: {
                        q_echo_expected++;
                        if (report.was_received) {
                            if (report.sent_wrong_content) {
                                q_echo_wrong_content++;
                            }
                            const double latency = report.duration_since_send.value_or(-1);
                            if (latency != -1) {
                                q_echo_latencies.push_back(latency);
                            }
                            q_echo_actual++;
                        }
                        break;
                    }
                    case ObsPhase::OBS_READY: {
                        ready_expected++;
                        if (report.was_received) {
                            if (report.sent_wrong_content) {
                                ready_wrong_content++;
                            }
                            const double latency = report.duration_since_send.value_or(-1);
                            if (latency != -1) {
                                ready_latencies.push_back(latency);
                            }
                            ready_actual++;
                        }
                        break;
                    }
                    default: {
                        // We don't care yet about SEND or ECHO phases.
                    }
                }
            }

            if (in_committee) {
                target_in_committee++;
                if (bid_to_recovery_triggered.count(bid)) {
                    recovery_count++;
                }
            }
        }

        const int instances_observed = echo_actual + q_echo_actual + ready_actual;
        const std::string number_of_observations = std::to_string(instances_observed);
        const std::string equiv_counter = instances_observed > 0 ? std::to_string(equiv_count) : constants::NaN;
        const std::string echo_participation_rate = echo_expected > 0 ? doubleToString((double)echo_actual / echo_expected) : constants::NaN;
        const std::string q_echo_participation_rate = q_echo_expected > 0 ? doubleToString((double)q_echo_actual / q_echo_expected) : constants::NaN;
        const std::string ready_participation_rate = ready_expected > 0 ? doubleToString((double)ready_actual / ready_expected) : constants::NaN;
        const std::string recovery_rate = target_in_committee > 0 ? doubleToString((double)recovery_count / target_in_committee) : constants::NaN;
        
        std::string wrong_content = "";
        std::string avg_echo_latency = "";
        std::string avg_q_echo_latency = "";
        std::string avg_ready_latency = "";
        std::string echo_jitter = "";
        std::string q_echo_jitter = "";
        std::string ready_jitter = "";
        if (echo_expected > 0) {
            if (echo_latencies.size() == 0) {
                avg_echo_latency = "9999999";
                echo_jitter = "9999999";
            } else {
                const double echo_latencies_average = echo_latencies.size() > 0 ? (double)std::accumulate(echo_latencies.begin(), echo_latencies.end(), 0.0) / echo_latencies.size() : -1;
                avg_echo_latency = echo_latencies.size() > 0 ? doubleToString(echo_latencies_average) : constants::NaN;
                echo_jitter = doubleToString(computeIQR(echo_latencies));
            }
        } else {
            avg_echo_latency = constants::NaN;
            echo_jitter = constants::NaN;
        }

        if (q_echo_expected > 0) {
            if (q_echo_latencies.size() == 0) {
                avg_q_echo_latency = "9999999";
                q_echo_jitter = "9999999";
            } else {
                const double q_echo_latencies_average = q_echo_latencies.size() > 0 ? (double)std::accumulate(q_echo_latencies.begin(), q_echo_latencies.end(), 0.0) / q_echo_latencies.size() : -1;
                avg_q_echo_latency = q_echo_latencies.size() > 0 ? doubleToString(q_echo_latencies_average) : constants::NaN;
                q_echo_jitter = doubleToString(computeIQR(q_echo_latencies));
            }
        } else {
            avg_q_echo_latency = constants::NaN;
            q_echo_jitter = constants::NaN;
        }

        if (ready_expected > 0) {
            if (ready_latencies.size() == 0) {
                avg_ready_latency = "9999999";
                ready_jitter = "9999999";
            } else {
                const double ready_latencies_average = ready_latencies.size() > 0 ? (double)std::accumulate(ready_latencies.begin(), ready_latencies.end(), 0.0) / ready_latencies.size() : -1;
                avg_ready_latency = ready_latencies.size() > 0 ? doubleToString(ready_latencies_average) : constants::NaN;
                ready_jitter = doubleToString(computeIQR(ready_latencies));
            }
        } else {
            avg_ready_latency = constants::NaN;
            ready_jitter = constants::NaN;
        }

        if (q_echo_expected > 0 || ready_expected > 0) {
            if (q_echo_latencies.size() == 0 && ready_latencies.size() == 0) {
                wrong_content = "9999999";
            } else {
                wrong_content = std::to_string(q_echo_wrong_content + ready_wrong_content);
            }
        } else {
            wrong_content = constants::NaN;
        }

        csv_writer.append_row(id,
                              epoch,
                              target,
                              echo_participation_rate,
                              q_echo_participation_rate,
                              ready_participation_rate,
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

        // LOG_DEBUG(this->logger, "[OBSERVATION] {} epoch {} target={} echo_participation_rate={} q_echo_participation_rate={} ready_participation_rate={}  equiv={} observed={} recovery_rate={} avg_echo_latency={} avg_q_echo_latency={} avg_ready_latency={}",
        //        id, epoch, target, echo_participation_rate, q_echo_participation_rate, ready_participation_rate, equiv_counter,
        //        number_of_observations, recovery_rate, avg_echo_latency, avg_q_echo_latency, avg_ready_latency);
    }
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
    std::string hello = "Epoch: " + std::to_string(delivered_messages.size() / constants::TRIGGER_CONSENSUS_THRESHOLD) + ", message: " + "Hello:" + this->id;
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
        const bool self_in_s_echo_rec = std::find(echo_peers_names_recovery.begin(), echo_peers_names_recovery.end(), this->id) != echo_peers_names_recovery.end();
        const bool self_in_s_q_echo_rec = std::find(q_echo_peers_names_recovery.begin(), q_echo_peers_names_recovery.end(), this->id) != q_echo_peers_names_recovery.end();

        for (const auto& target : nodes_names) {
            if (target == this->id) {
                continue;
            }
            
            const bool target_in_s_send_rec = std::find(send_peers_names_recovery.begin(), send_peers_names_recovery.end(), target) != send_peers_names_recovery.end();
            if (target_in_s_send_rec && self_in_s_echo_rec) {
                obs_it->second.target_to_phase_to_observation[target][ObsPhase::OBS_ECHO].was_expected = true;
            }
            
            const bool target_in_s_echo_rec = std::find(echo_peers_names_recovery.begin(), echo_peers_names_recovery.end(), target) != echo_peers_names_recovery.end();
            if (target_in_s_echo_rec && self_in_s_q_echo_rec) {
                obs_it->second.target_to_phase_to_observation[target][ObsPhase::OBS_Q_ECHO].was_expected = true;
            }

            const bool target_in_s_q_echo_rec = std::find(q_echo_peers_names_recovery.begin(), q_echo_peers_names_recovery.end(), target) != q_echo_peers_names_recovery.end();
            if (target_in_s_q_echo_rec) {
                obs_it->second.target_to_phase_to_observation[target][ObsPhase::OBS_READY].was_expected = true;
            }
        }
    }
}

void OptiBRB::print_latency_for_bid(const std::string& broadcast_id, const int epoch) {
    auto it = send_receive_time.find(broadcast_id);
    if (it != send_receive_time.end()) {
        auto elapsed = std::chrono::steady_clock::now() - it->second;
        const double latency_ms = std::chrono::duration<double, std::milli>(elapsed).count();
        bid_to_latency[broadcast_id] = latency_ms;
        LOG_INFO(this->logger, "[LATENCY] {} epoch {} bid={} latency={:.2f} ms", id, epoch, broadcast_id, latency_ms);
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

    const MsgKey& key = bid_it->second;
    auto readies_it = received_readies.find(key);
    const bool no_readies_were_received = readies_it == received_readies.end();
    if (no_readies_were_received) {
        return;
    }
    
    const bool ready_amplification_quorum_was_NOT_met = (int)readies_it->second.size() < f + 1;
    if (ready_amplification_quorum_was_NOT_met) {
        return;
    }

    sent_ready.insert(target_broadcast_id);
    Payload payload(std::get<1>(key), std::get<2>(key), target_broadcast_id);
    MsgReady ready_message(this->id, payload);
    broadcast_to(nodes_names, true, ready_message, [this](MsgReady m) {
        log_send_self(constants::msg_type::READY_TYPE, m.payload, this->id);
        handle_ready(std::move(m), PeerNet::conn_t{});
    });
}

// This method should be called at the end of each epoch.
//
// Two passes:
//
// (1) Immediate: drop per-bid state that's only consumed before/at this point
// in the epoch boundary (latency tracking, observation hooks).
//
// (2) Grace pass for `epoch - 2`: drop the recovery-relevant per-bid state
// (first_received_send_per_bid, received_*, sent_*, recovery_enabled,
// bid_to_ready_keys, sent_delivered, messages_received_prior_recovery) for
// bids whose epoch was finalized two epochs ago. Without this, every map
// listed above grows linearly with total broadcasts ever processed, which
// under sustained load tanks throughput via rehash storms, allocator pressure,
// and lost cache locality.
//
// `delivered_payload_by_bid` is INTENTIONALLY NOT GC'd: it is the dedup source
// for `bid_was_not_delivered_before` in handle_ready/handle_delivered. Erasing
// it would let a future 2f+1-READY flood (byzantine or legitimately delayed)
// re-deliver the same bid. It is also still useful for replying with DELIVERED
// to RECOVER messages that arrive past the grace window.
//
// The pending_timeouts sweeper is already safe under this GC: it skips any bid
// for which first_received_send_per_bid has been erased.
void OptiBRB::gc_epoch(int epoch) {
    auto bids_it = epoch_to_bids.find(epoch);
    if (bids_it == epoch_to_bids.end()) return;

    for (const auto& bid : bids_it->second) {
        // send_receive_time is only consumed by print_latency_for_bid (called
        // before this) and by ENABLE_EPOCH_OBSERVATIONS hooks; safe to drop.
        send_receive_time.erase(bid);
        bid_to_latency.erase(bid);
        if constexpr (constants::ENABLE_EPOCH_OBSERVATIONS) {
            bid_to_observation.erase(bid);
            bid_to_recovery_triggered.erase(bid);
        }
    }
    // Note: epoch_to_bids[epoch] is intentionally NOT erased here. The grace
    // pass below needs the bid list when we revisit this epoch as `epoch - 2`.

    const int grace_target = epoch - 2;
    if (grace_target < 0) return;

    auto grace_it = epoch_to_bids.find(grace_target);
    if (grace_it == epoch_to_bids.end()) return;

    for (const auto& bid : grace_it->second) {
        // Use the canonical Payload from first_received_send_per_bid to build
        // the MsgKey used by all received_* maps. Under non-equivocation this
        // is the only key present per bid. Under equivocation, equivocating-key
        // entries leak — acceptable, since equivocation is bounded and the
        // protocol does not yet act on it.
        auto fs_it = first_received_send_per_bid.find(bid);
        if (fs_it != first_received_send_per_bid.end()) {
            const Payload& p = fs_it->second;
            const MsgKey k = std::make_tuple(bid, p.sender, p.message);
            received_echos.erase(k);
            received_q_echos.erase(k);
            received_readies.erase(k);
            received_recoveries.erase(k);
            received_recoveries_with_recovery_tag.erase(k);
            received_deliveries.erase(k);
            first_received_send_per_bid.erase(fs_it);
        }
        sent_echo.erase(bid);
        sent_echoes_in_recovery.erase(bid);
        sent_q_echo.erase(bid);
        sent_q_echoes_in_recovery.erase(bid);
        sent_ready.erase(bid);
        sent_delivered.erase(bid);
        recovery_enabled.erase(bid);
        bid_to_ready_keys.erase(bid);
        messages_received_prior_recovery.erase(bid);
        // delivered_payload_by_bid is intentionally NOT erased here — see
        // method-level comment for the reason.
    }
    epoch_to_bids.erase(grace_it);
}