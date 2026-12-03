#include "client.h"

#include "message.h"

#include <unistd.h>
#include <math.h>
#include <chrono>
#include <functional>
#include <cstdlib>
#include <algorithm>
#include <fstream>
#include <sstream>
#include <vector>
#include <utility>
#include "utils.h"

#include "quill/Frontend.h"
#include "constants.h"
#include "quill/LogMacros.h"
#include "salticidae/event.h"

Client::Client(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, int f, ClientConstructor params) : pnet(pec, pconf), params(params) {
    this->id = id;
    this->address = addr;
    this->port = port;
    this->f = f;
    this->n = peers.size();

    // Bonomi mode: the SEND committee is static — the first Q + f processes on
    // the id ring after this client's index (client-k is co-located with
    // process k). Replicas outside the ring get nothing (no recovery fallback).
    if (this->params.bonomi_mode) {
        const size_t dash = this->id.rfind('-');
        const std::string idx_str = (dash != std::string::npos) ? this->id.substr(dash + 1) : "0";
        const int self_idx = std::stoi(idx_str) % this->n;
        const int Q = (int)ceil((this->n + this->f + 1) / 2.0);
        const int num_targets = std::min(Q + this->f, this->n);
        uint64_t ring = 0;
        for (int k = 1; k <= num_targets; ++k) {
            ring |= uint64_t{1} << (63 - ((self_idx + k) % this->n));
        }
        this->params.committee_info.s_send_opt = ring;
    }

    usage_s_send_opt.assign(this->n, 0);
    usage_s_send_rec.assign(this->n, 0);
    usage_s_echo_opt.assign(this->n, 0);
    usage_s_echo_rec.assign(this->n, 0);
    usage_s_q_echo_opt.assign(this->n, 0);
    usage_s_q_echo_rec.assign(this->n, 0);

    // TODO: Check if this is needed since no replica will send messages to the client.
    // Start listening to the address.
    this->pnet.start();
    const std::string full_address = this->address + ":" + std::to_string(this->port);
    salticidae::NetAddr net_addr(full_address);
    this->pnet.listen(net_addr);
    logger = quill::Frontend::get_logger("root");
    LOG_DEBUG(logger, "Started listening.");

    // Replicas should be started first. After some delay, the clients should be started.
    usleep(constants::STARTUP_DELAY_US);

    // Flow control: see window_ in client.h. Default off (open loop).
    if (const char* w = std::getenv("OPTIBRB_CLIENT_WINDOW"); w && std::atol(w) > 0) {
        this->window_ = std::atol(w);
    }
    this->acked_.assign(this->n, 0);
    this->pnet.reg_handler(salticidae::generic_bind(&Client::handle_delivered_ack, this, _1, _2));

    // Connect to the replicas.
    for (int i = 0; i < peers.size(); ++i) {
        this->replica_index_[peers[i].id] = i;
        const std::string peer_addr_str = peers[i].address + ":" + std::to_string(peers[i].port);
        salticidae::NetAddr peer_addr(peer_addr_str);
        salticidae::PeerId other{peer_addr};
        this->pnet.add_peer(other);
        this->pnet.set_peer_addr(other, peer_addr);
        this->pnet.conn_peer(other);
        
        this->name_to_peer[peers[i].id] = other;
        this->name_to_address[peers[i].id] = std::make_pair(peers[i].address, peers[i].port);
        this->address_to_name[peers[i].address] = peers[i].id;
        this->nodes_names.push_back(peers[i].id);
    }

    if (this->window_ > 0) {
        LOG_INFO(logger, "[FLOW] {} window={} completion quorum={} of {}", this->id, this->window_, this->n - this->f, this->n);
    }

    // Start broadcasting messages.
    if (!this->params.committee_dir.empty()) {
        startEpochLoop();
    } else if (this->params.throughput_test) {
        // Fixed-committee continuous throughput (e.g., Bracha): no epoch polling,
        // just send at broadcast_interval_ms rate. A 10-second startup delay lets
        // replicas connect before the first message.
        this->current_committee = this->params.committee_info;
        this->startup_timer = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent&) {
            startContinuousSend();
        });
        this->startup_timer->add(10.0);
    } else {
        startBroacast(params.committee_info);
    }

    auto shutdown = [&](int) { pec.stop(); };
    salticidae::SigEvent ev_sigint(pec, shutdown);
    salticidae::SigEvent ev_sigterm(pec, shutdown);
    ev_sigint.add(SIGINT);
    ev_sigterm.add(SIGTERM);
    pec.dispatch();
}

void Client::startBroacast(const CommitteeInfo& committee_info) {
    if (this->params.throughput_test) {
        const double broadcast_interval_ms = this->params.throughput_test->broadcast_interval_ms;
        const int duration_s = this->params.throughput_test->duration_s;
        const int number_of_messages = (int)(duration_s * (1.0 / (broadcast_interval_ms / 1000.0)));
        LOG_INFO(logger, "Send message rate: {} msg/s", 1.0 / (broadcast_interval_ms / 1000.0));
        this->broadcast_timer = std::make_unique<salticidae::TimerEvent>(pec, [this, broadcast_interval_ms, number_of_messages, committee_info](salticidae::TimerEvent &) {
            if (this->broadcast_counter < number_of_messages) {
                this->broadcastMessage(committee_info);
                // Re-arm the timer according to the configured per-process interval.
                this->broadcast_timer->add(broadcast_interval_ms / 1000.0);
            }
        });
    } else if (this->params.normal_test) {
        const int num_messages = this->params.normal_test->num_messages;
        this->broadcast_timer = std::make_unique<salticidae::TimerEvent>(pec, [this, num_messages, committee_info](salticidae::TimerEvent &) {
            if (this->broadcast_counter < num_messages) {
                this->broadcastMessage(committee_info);
                // Re-arm the timer according to the configured per-process interval.
                this->broadcast_timer->add(1);
            }
        });
    } else {
        LOG_ERROR(logger, "Neither `ThroughputTest` nor `NormalTest` params were set. Failing close.");
        return;
    }

    const double wait_time = 10.0;
    this->startup_timer = std::make_unique<salticidae::TimerEvent>(pec, [this, wait_time](salticidae::TimerEvent &) {
        this->broadcast_timer->add(wait_time);
    });
    this->startup_timer->add(0);
}

bool Client::parseCommitteeLine(const std::string& line, CommitteeInfo& out) {
    std::vector<uint64_t> sets;
    std::stringstream ss(line);
    std::string token;
    while (std::getline(ss, token, ',')) {
        try {
            // std::stoull skips leading whitespace, so "010, 011, ..." parses.
            sets.push_back(std::stoull(token, nullptr, 2));
        } catch (...) {
            return false;
        }
    }
    if (sets.size() != 6) return false;

    out.s_send_opt   = sets[0];
    out.s_send_rec   = sets[1];
    out.s_echo_opt   = sets[2];
    out.s_echo_rec   = sets[3];
    out.s_q_echo_opt = sets[4];
    out.s_q_echo_rec = sets[5];
    return true;
}

bool Client::tryLoadNewestCommittee(const std::string& path, int min_epoch, CommitteeInfo& out, int& out_epoch) {
    std::ifstream file(path);
    if (!file.is_open()) return false;

    std::stringstream buf;
    buf << file.rdbuf();
    const std::string content = buf.str();

    int newest_index = -1;
    std::string newest_line;
    int line_index = 0;
    size_t line_start = 0;
    for (size_t i = 0; i < content.size(); ++i) {
        if (content[i] != '\n') continue;
        newest_index = line_index;
        newest_line = content.substr(line_start, i - line_start);
        ++line_index;
        line_start = i + 1;
    }

    if (newest_index < min_epoch) return false;  // no new complete epoch yet
    if (!parseCommitteeLine(newest_line, out)) return false;
    out_epoch = newest_index;
    return true;
}

void Client::startEpochLoop() {
    // All committee-file I/O runs on this thread; see the comment on
    // committee_poll_thread_ in client.h for why it must never run on the
    // event loop. The thread parses each new epoch's pool into a local
    // object and hands it over under pool_mtx_.
    committee_poll_thread_ = std::thread([this] {
        const size_t dash = this->id.rfind('-');
        const std::string idx_str = (dash != std::string::npos) ? this->id.substr(dash + 1) : "0";
        const std::string path = this->params.committee_dir + "/committees_p_" + idx_str + ".txt";
        int next_epoch = 0;
        while (!poll_stop_.load(std::memory_order_relaxed)) {
            int newest_epoch = -1;
            CommitteeInfo rep;
            if (tryLoadNewestCommittee(path, next_epoch, rep, newest_epoch)) {
                PhasePool pool;
                if (tryLoadCommitteePool(this->params.committee_dir, idx_str,
                                         constants::NUM_PHASE_COMMITTEES, pool)) {
                    // Compact references: replicas resolve (epoch, idx) against
                    // their own copy of this pool, so give them a grace period
                    // to load it before the first broadcast references it
                    // (in the protocol: switch only once the epoch's
                    // generator inputs have been BRB-delivered).
                    if (Payload::compact_committees) {
                        static const int grace_ms = [] {
                            const char* g = std::getenv("OPTIBRB_POOL_GRACE_MS");
                            return g ? std::atoi(g) : 1000;
                        }();
                        for (int w = 0; w < grace_ms / 50 && !poll_stop_.load(std::memory_order_relaxed); ++w)
                            std::this_thread::sleep_for(std::chrono::milliseconds(50));
                    }
                    {
                        std::lock_guard<std::mutex> lk(pool_mtx_);
                        pending_pool_ = std::make_unique<PhasePool>(std::move(pool));
                        pending_epoch_ = newest_epoch;
                    }
                    next_epoch = newest_epoch + 1;
                }
            }
            // Sleep in short slices so shutdown joins promptly.
            for (int i = 0; i < 5 && !poll_stop_.load(std::memory_order_relaxed); ++i) {
                std::this_thread::sleep_for(std::chrono::milliseconds(
                    static_cast<int>(constants::COMMITTEE_POLL_INTERVAL_S * 1000 / 5)));
            }
        }
    });

    // Event-loop side: adopt a parsed pool if one is pending. Pointer moves
    // only — no file I/O on this thread.
    poll_timer = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent&) {
        std::unique_ptr<PhasePool> adopted;
        int adopted_epoch = -1;
        {
            std::lock_guard<std::mutex> lk(pool_mtx_);
            if (pending_pool_) {
                adopted = std::move(pending_pool_);
                adopted_epoch = pending_epoch_;
            }
        }
        if (adopted) {
            this->committee_pool = std::move(*adopted);

            if (adopted_epoch > 0) {
                this->logAndResetCommitteeUsage(adopted_epoch - 1);
            }

            if (adopted_epoch == this->current_epoch) {
                LOG_INFO(this->logger, "[EPOCH] Loaded committee pool for epoch {}", adopted_epoch);
            } else {
                LOG_INFO(this->logger, "[EPOCH] Jumped to newest committee pool epoch {} (skipped {}..{})",
                         adopted_epoch, this->current_epoch, adopted_epoch - 1);
            }
            if (!this->send_timer) {
                this->startContinuousSend();
            }
            this->current_epoch = adopted_epoch + 1;
        }
        this->poll_timer->add(constants::COMMITTEE_POLL_INTERVAL_S);
    });
    poll_timer->add(10.0);
}

Client::~Client() {
    poll_stop_.store(true, std::memory_order_relaxed);
    if (committee_poll_thread_.joinable()) {
        committee_poll_thread_.join();
    }
}

void Client::startContinuousSend() {
    const double interval_s = this->params.broadcast_interval_ms / 1000.0;
    // Send for throughput_test->duration_s seconds; <= 0 (or no throughput
    // params) means continuously until SLURM tears the job down.
    long max_messages = -1;
    if (this->params.throughput_test && this->params.throughput_test->duration_s > 0) {
        max_messages = (long)(this->params.throughput_test->duration_s / interval_s);
    }
    // Pace by absolute schedule, not by timer period: salticidae's
    // TimerEvent::add truncates to whole libuv milliseconds, so re-arming at
    // interval_s turns e.g. 2.6 ms into 2 ms and overshoots the configured
    // rate by ~25%. Each tick sends however many messages the wall clock says
    // are due (elapsed/interval); timer granularity and event-loop drift then
    // only add jitter, never rate error.
    const double tick_s = interval_s > 0.001 ? interval_s : 0.001;
    const auto start = std::chrono::steady_clock::now();
    send_timer = std::make_unique<salticidae::TimerEvent>(pec, [this, interval_s, tick_s, max_messages, start](salticidae::TimerEvent&) {
        const double elapsed_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        long due = (long)(elapsed_s / interval_s);
        if (max_messages >= 0 && due > max_messages) due = max_messages;
        while ((long)this->broadcast_counter < due) {
            if (this->window_ > 0 &&
                (long)(this->broadcast_counter - this->completed_) >= this->window_) {
                ++this->window_full_ticks_;
                break;
            }
            this->broadcastMessage(this->current_committee);
        }
        if (max_messages >= 0 && (long)this->broadcast_counter >= max_messages) {
            return;
        }
        this->send_timer->add(tick_s);
    });
    send_timer->add(tick_s);

    // Once a second: how far the client lags its open-loop schedule.
    // queued = messages due but not yet sent; queue_age_ms = how late the
    // oldest of them is (latency in the analysis is measured from the actual
    // send, so this is the part of user-visible latency it does not see).
    if (this->window_ > 0) {
        flow_log_timer_ = std::make_unique<salticidae::TimerEvent>(pec, [this, interval_s, start](salticidae::TimerEvent&) {
            const double elapsed_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
            const long due = (long)(elapsed_s / interval_s);
            const long queued = std::max(0L, due - (long)this->broadcast_counter);
            const double age_ms = queued > 0 ? (elapsed_s - this->broadcast_counter * interval_s) * 1000.0 : 0.0;
            LOG_INFO(this->logger, "[FLOW] {} t={:.1f}s sent={} completed={} outstanding={} queued={} queue_age_ms={:.0f} window_full_ticks={}",
                     this->id, elapsed_s, this->broadcast_counter, this->completed_,
                     (long)(this->broadcast_counter - this->completed_), queued, age_ms, this->window_full_ticks_);
            this->flow_log_timer_->add(1.0);
        });
        flow_log_timer_->add(1.0);
    }
}

void Client::handle_delivered_ack(MsgDeliveredAck &&msg, const PeerNet::conn_t &) {
    auto it = this->replica_index_.find(msg.replica);
    if (it == this->replica_index_.end()) return;
    uint64_t &mine = this->acked_[it->second];
    if (msg.delivered <= mine) return;   // stale or duplicate
    mine = msg.delivered;
    // (n-f)-th largest reported count.
    std::vector<uint64_t> sorted(this->acked_);
    const int k = this->n - this->f - 1;
    std::nth_element(sorted.begin(), sorted.begin() + k, sorted.end(), std::greater<uint64_t>());
    // Never let completed exceed sent (lying replicas could report anything).
    this->completed_ = std::min<uint64_t>(sorted[k], this->broadcast_counter);
}

bool Client::parsePhaseFile(const std::string& path, int m,
                             std::vector<std::pair<uint64_t,uint64_t>>& out, int* epoch) {
    std::ifstream f(path);
    if (!f.is_open()) return false;

    std::vector<std::pair<uint64_t,uint64_t>> all;
    std::string line;
    while (std::getline(f, line)) {
        if (line.empty()) continue;
        size_t comma = line.find(',');
        if (comma == std::string::npos) return false;
        try {
            uint64_t opt = std::stoull(line.substr(0, comma), nullptr, 2);
            uint64_t rec = std::stoull(line.substr(comma + 1), nullptr, 2);
            all.emplace_back(opt, rec);
        } catch (...) {
            return false;
        }
    }

    if ((int)all.size() < m) return false;
    // Epoch e occupies lines [e*m, (e+1)*m); a partial epoch means the
    // controller is still writing — retry later.
    if (all.size() % m != 0) return false;
    if (epoch) *epoch = (int)(all.size() / m) - 1;
    out.assign(all.end() - m, all.end());
    return true;
}

bool Client::tryLoadCommitteePool(const std::string& dir, const std::string& idx,
                                   int m, PhasePool& out) {
    PhasePool tmp;
    int es = -1, ee = -1, eq = -1;
    if (!parsePhaseFile(dir + "/send_p_"  + idx + ".txt", m, tmp.send,  &es)) return false;
    if (!parsePhaseFile(dir + "/echo_p_"  + idx + ".txt", m, tmp.echo,  &ee)) return false;
    if (!parsePhaseFile(dir + "/qecho_p_" + idx + ".txt", m, tmp.qecho, &eq)) return false;
    if (es != ee || es != eq) return false;  // caught mid-append; retry
    tmp.epoch = es;
    out = std::move(tmp);
    return true;
}

CommitteeInfo Client::sampleFromPool() {
    CommitteeInfo info;
    if (!committee_pool.loaded()) return info;

    size_t ns = committee_pool.send.size();
    size_t ne = committee_pool.echo.size();
    size_t nq = committee_pool.qecho.size();
    // Diagnostics: OPTIBRB_FIXED_COMMITTEE=1 uses pool entry 0 for every
    // broadcast (same committees throughout, like B-BRB's static ring).
    static const bool fixed = [] {
        const char* v = std::getenv("OPTIBRB_FIXED_COMMITTEE");
        return v && std::string(v) == "1";
    }();
    const uint64_t k = fixed ? 0 : broadcast_counter;
    size_t i_s = k % ns;
    size_t i_e = k % ne;
    size_t i_q = k % nq;

    info.s_send_opt   = committee_pool.send[i_s].first;
    info.s_send_rec   = committee_pool.send[i_s].second;
    info.s_echo_opt   = committee_pool.echo[i_e].first;
    info.s_echo_rec   = committee_pool.echo[i_e].second;
    info.s_q_echo_opt = committee_pool.qecho[i_q].first;
    info.s_q_echo_rec = committee_pool.qecho[i_q].second;
    // Compact reference: one index for all three phases (pools have equal size).
    info.pool_epoch = (uint16_t)committee_pool.epoch;
    info.pool_idx   = (uint16_t)i_s;
    return info;
}

void Client::recordCommitteeUsage(const CommitteeInfo& c) {
    for (int i = 0; i < n; ++i) {
        if (isProcessInCommittee(c.s_send_opt,   i)) usage_s_send_opt[i]++;
        if (isProcessInCommittee(c.s_send_rec,   i)) usage_s_send_rec[i]++;
        if (isProcessInCommittee(c.s_echo_opt,   i)) usage_s_echo_opt[i]++;
        if (isProcessInCommittee(c.s_echo_rec,   i)) usage_s_echo_rec[i]++;
        if (isProcessInCommittee(c.s_q_echo_opt, i)) usage_s_q_echo_opt[i]++;
        if (isProcessInCommittee(c.s_q_echo_rec, i)) usage_s_q_echo_rec[i]++;
    }
}

void Client::logAndResetCommitteeUsage(int epoch) {
    auto fmt = [](const std::vector<int>& v) {
        std::string s;
        for (size_t i = 0; i < v.size(); ++i) {
            if (i) s += ',';
            s += std::to_string(v[i]);
        }
        return s;
    };
    LOG_INFO(logger,
        "[COMMITTEE_USAGE] epoch={} s_send_opt={} s_send_rec={} s_echo_opt={} s_echo_rec={} s_q_echo_opt={} s_q_echo_rec={}",
        epoch,
        fmt(usage_s_send_opt), fmt(usage_s_send_rec),
        fmt(usage_s_echo_opt), fmt(usage_s_echo_rec),
        fmt(usage_s_q_echo_opt), fmt(usage_s_q_echo_rec));

    std::fill(usage_s_send_opt.begin(),   usage_s_send_opt.end(),   0);
    std::fill(usage_s_send_rec.begin(),   usage_s_send_rec.end(),   0);
    std::fill(usage_s_echo_opt.begin(),   usage_s_echo_opt.end(),   0);
    std::fill(usage_s_echo_rec.begin(),   usage_s_echo_rec.end(),   0);
    std::fill(usage_s_q_echo_opt.begin(), usage_s_q_echo_opt.end(), 0);
    std::fill(usage_s_q_echo_rec.begin(), usage_s_q_echo_rec.end(), 0);
}

void Client::broadcastMessage(const CommitteeInfo& committee_info) {
    CommitteeInfo effective = committee_pool.loaded() ? sampleFromPool() : committee_info;

    recordCommitteeUsage(effective);
    const int msg_num = broadcast_counter++;
    std::string broadcast_id = id + ":" + std::to_string(msg_num);
    LOG_INFO(logger, "[BROADCAST] bid={}", broadcast_id);
#if defined(PAYLOAD_BYTES)
    static const std::string payload_str(PAYLOAD_BYTES, 'A');   // payload-size sweep
    Payload payload(id, payload_str, broadcast_id, effective);
#elif defined(PAYLOAD_256)
    Payload payload(id, constants::PAYLOAD_256BYTES, broadcast_id, effective);
#else
    Payload payload(id, constants::PAYLOAD_4BYTES, broadcast_id, effective);
#endif

    MsgSendWithTag send_optimistic(id, payload, SendTag::OPTIMISTIC);
    MsgSendWithTag send_recovery(id, payload, SendTag::RECOVERY);

    const uint64_t all_processes = ((uint64_t{1} << this->n) - 1) << (64 - this->n);
    const uint64_t pi_minus_send_peers_optimistic = committeeDifference(all_processes, effective.s_send_opt);
    for (int i = 0; i < nodes_names.size(); ++i) {
        const auto& target = nodes_names[i];
        auto it = name_to_peer.find(target);
        if (it == name_to_peer.end()) {
            continue;
        }

        if (isProcessInCommittee(effective.s_send_opt, i)) {
            this->pnet.send_msg(send_optimistic, it->second);
        } else if (!params.bonomi_mode && isProcessInCommittee(pi_minus_send_peers_optimistic, i)) {
            this->pnet.send_msg(send_recovery, it->second);
        }
    }
}