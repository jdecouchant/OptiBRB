#include "OptiBRB.h"
#include "hotstuff/type.h"
#include "hotstuff/liveness.h"
#include <algorithm>
#include <cstdio>
#include <tuple>

const int trigger_consensus_threshold = 5;

void build_sets(int opt_size, std::vector<std::string>& opt, std::vector<std::string>& rec, std::vector<std::string>& committee_pool, int f, std::vector<std::string>& non_pool) {
    for (int i = 0; i < opt_size && i < (int)committee_pool.size(); ++i)
        opt.push_back(committee_pool[i]);
    rec = opt;
    for (int i = 0; i < f && i < (int)non_pool.size(); ++i)
        rec.push_back(non_pool[i]);
    std::sort(rec.begin(), rec.end());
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
    build_sets(Q,       send_peers_names_optimistic,   send_peers_names_recovery, committee_pool, f, non_pool);
    build_sets(f + 1,   echo_peers_names_optimistic,   echo_peers_names_recovery,  committee_pool, f, non_pool);
    build_sets(2*f + 1, q_echo_peers_names_optimistic, q_echo_peers_names_recovery,  committee_pool, f, non_pool);
}

OptiBRB::OptiBRB(std::string &id,
                 std::string addr,
                 int port,
                 PeerNet::Config pconf,
                 std::vector<Peer> peers,
                 bool is_byzantine,
                 int f,
                 int num_messages,
                 const std::vector<int>& committee)
    : Handler(id, addr, port, pconf, peers, is_byzantine, f) {
        
    this->register_handlers();
    this->num_messages = num_messages;

    // Process' id is of form `t%d-node-%d`, so derive ReplicaID from sorted position in nodes_names.
    hotstuff::ReplicaID rid = (hotstuff::ReplicaID)std::distance(
        this->nodes_names.begin(),
        std::find(this->nodes_names.begin(), this->nodes_names.end(), id));       
    
    consensus = new HotStuffApp(1, rid, hotstuff::NetAddr(addr, port + 10000), new hotstuff::PaceMakerDummyFixed(0, -1), pec);

    std::vector<std::string> committee_pool;
    std::vector<std::string> non_pool;
    this->build_committees(committee, committee_pool, non_pool);

    usleep(constants::STARTUP_DELAY_US);

    // Connect HotStuff peers after the startup delay, so all nodes' listeners are ready.
    std::vector<std::tuple<hotstuff::NetAddr, hotstuff::bytearray_t, hotstuff::bytearray_t>> replicas;
    for (const auto &name : this->nodes_names) {
        auto &[peer_addr, peer_port_str] = this->name_to_address.at(name);
        int h_port = peer_port_str + 10000;
        replicas.push_back({hotstuff::NetAddr(peer_addr, h_port), {}, hotstuff::bytearray_t(32, 0)});
    }
    consensus->start(replicas, false);

    std::thread([this]() {
        for (int j = 0; j < this->num_messages; j++) {
            usleep(1000000); // Sleep for 1 second (1,000,000 microseconds) between broadcasts
            init_broadcast();
        }
    }).detach();

    auto shutdown = [&](int) { pec.stop(); };
    salticidae::SigEvent ev_sigint(pec, shutdown);
    salticidae::SigEvent ev_sigterm(pec, shutdown);
    ev_sigint.add(SIGINT);
    ev_sigterm.add(SIGTERM);

    pec.dispatch();
}

void OptiBRB::init_broadcast() {
    std::string node_id = id.substr(id.find("node-"));
    const int msg_num = broadcast_counter++;
    const std::string message = "Message " + std::to_string(msg_num) + " from process " + node_id;
    std::string broadcast_id = id + ":" + std::to_string(msg_num);
    Payload payload(id, message, broadcast_id);

    MsgSendWithTag send_optimistic(id, payload, SendTag::OPTIMISTIC);
    MsgSendWithTag send_recovery(id, payload, SendTag::RECOVERY);

    // Send [SEND, Q] to the peers in S_SEND.
    for (auto const &peer_name : send_peers_names_optimistic) {
        if (peer_name.compare(this->id) == 0) {
            log_send_self(constants::msg_type::SEND_TYPE,
                          constants::TAG_OPTIMISTIC,
                          payload,
                          peer_name);
            handle_send(std::move(send_optimistic), PeerNet::conn_t{});
            continue;
        }
        this->SendMessage(send_optimistic,
                          (salticidae::PeerId)name_to_peer[peer_name],
                          peer_name);
    }

    // Send [SEND, Pi] to the peers not in S_SEND.
    // Compute set difference between Pi and S_SEND. The following logic
    // requires both sets to be sorted.
    std::vector<std::string> pi_minus_S_SEND;
    std::set_difference(
        this->nodes_names.begin(),
        this->nodes_names.end(),
        send_peers_names_optimistic.begin(),
        send_peers_names_optimistic.end(),
        std::inserter(pi_minus_S_SEND, pi_minus_S_SEND.begin()));

    for (auto const &peer_name : pi_minus_S_SEND) {
        if (peer_name.compare(this->id) == 0) {
            log_send_self(constants::msg_type::SEND_TYPE,
                          constants::TAG_OTHERS,
                          payload,
                          peer_name);
            handle_send(std::move(send_recovery), PeerNet::conn_t{});
            continue;
        }
        this->SendMessage(send_recovery,
                          (salticidae::PeerId)name_to_peer[peer_name],
                          peer_name);
    }
}

void OptiBRB::handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::SEND_TYPE,
             SendTagToString(msg.tag),
             msg.payload,
             msg.sender);

    const MsgKey key = std::make_tuple(
        msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);

    // Store the first SEND message received per broadcast instance. This is
    // going to be used during recovery (if needed).
    if (this->first_received_send_per_bid.find(msg.payload.broadcast_id) ==
        this->first_received_send_per_bid.end()) {
        this->first_received_send_per_bid[msg.payload.broadcast_id] = key;
    }

    // Record the time when the first SEND for this broadcast_id is received.
    if (send_receive_time.find(msg.payload.broadcast_id) == send_receive_time.end()) {
        send_receive_time[msg.payload.broadcast_id] = std::chrono::steady_clock::now();
    }

    // Initialize observation record for this broadcast instance.
    if (epoch_observations.find(msg.payload.broadcast_id) == epoch_observations.end()) {
        auto& obs = epoch_observations[msg.payload.broadcast_id];
        const std::string& broadcaster = msg.payload.sender;
        const bool self_in_s_echo = std::find(echo_peers_names_optimistic.begin(),
            echo_peers_names_optimistic.end(), this->id) != echo_peers_names_optimistic.end();

        for (const auto& target : nodes_names) {
            if (target == this->id) {
                continue;
            }
            if (target == broadcaster) {
                obs[target][ObsPhase::OBS_SEND].was_expected = true;
            }
            const bool target_in_s_send = std::find(send_peers_names_optimistic.begin(),
                send_peers_names_optimistic.end(), target) != send_peers_names_optimistic.end();
            if (target_in_s_send && self_in_s_echo)
                obs[target][ObsPhase::OBS_ECHO].was_expected = true;

            const bool target_in_s_q_echo = std::find(q_echo_peers_names_optimistic.begin(), q_echo_peers_names_optimistic.end(), target) != q_echo_peers_names_optimistic.end();
            if (target_in_s_q_echo) {
                obs[target][ObsPhase::OBS_READY].was_expected = true;
            }
        }
        epoch_recovery_triggered[msg.payload.broadcast_id] = false;
        current_epoch_bids.push_back(msg.payload.broadcast_id);
    }

    // Record SEND observation.
    {
        auto obs_it = epoch_observations.find(msg.payload.broadcast_id);
        if (obs_it != epoch_observations.end()) {
            auto& send_obs = obs_it->second[msg.sender][ObsPhase::OBS_SEND];
            if (send_obs.was_expected) {
                send_obs.was_received = true;
                send_obs.messages_received++;
                send_obs.msg_contents.insert(msg.payload.message);
            }
        }
    }

    const Payload payload(
        msg.payload.sender, msg.payload.message, msg.payload.broadcast_id);

    this->recovery_enabled[key] = false;

    auto timer = std::make_unique<salticidae::TimerEvent>(pec, [this, key, payload](salticidae::TimerEvent &) {
        this->handle_timeout(key, payload);
    });
    timer->add(static_cast<double>(constants::RECOVERY_TIMEOUT_S));
    this->timeout_timers.push_back(std::move(timer));

    if (msg.tag == SendTag::OPTIMISTIC && !sent_echo[msg.payload.broadcast_id]) {

        sent_echo[msg.payload.broadcast_id] = true;
        MsgEcho echo_message(id, msg.payload);
        for (auto const &peer_name : echo_peers_names_optimistic) {
            if (peer_name.compare(this->id) == 0) {
                log_send_self(constants::msg_type::ECHO_TYPE,
                              echo_message.payload,
                              peer_name);
                handle_echo(std::move(echo_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(echo_message,
                              (salticidae::PeerId)name_to_peer[peer_name],
                              peer_name);
        }
    }
}

void OptiBRB::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    
    MsgKey key = std::make_tuple(
        msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    
    // Defer processing messages that came from processes outside of S_SEND if current process is not in recovery mode.
    const bool sender_is_in_S_SEND = std::find(send_peers_names_optimistic.begin(), send_peers_names_optimistic.end(), msg.sender) != send_peers_names_optimistic.end();
    if (!this->recovery_enabled[key] && !sender_is_in_S_SEND) {
        this->messages_received_prior_recovery[msg.payload.broadcast_id].push(MsgEcho(msg.sender, msg.payload));
        return;
    }
        
    log_recv(constants::msg_type::ECHO_TYPE, msg.payload, msg.sender);
    received_echos[key].insert(msg.sender);

    // Record ECHO observation.
    {
        auto obs_it = epoch_observations.find(msg.payload.broadcast_id);
        if (obs_it != epoch_observations.end()) {
            auto& echo_obs = obs_it->second[msg.sender][ObsPhase::OBS_ECHO];
            if (echo_obs.was_expected) {
                echo_obs.was_received = true;
                echo_obs.messages_received++;
                echo_obs.msg_contents.insert(msg.payload.message);
            }
        }
    }

    const double Q = ceil((n + f + 1) / 2.0);

    if (received_echos[key].size() >= Q) {
        MsgQEcho q_echo_message(id, msg.payload);
        if (recovery_enabled[key]) {
            if (!sent_q_echoes_in_recovery[msg.payload.broadcast_id]) {
                sent_q_echoes_in_recovery[msg.payload.broadcast_id] = true;
                if (!sent_q_echo[msg.payload.broadcast_id]) {
                    sent_q_echo[msg.payload.broadcast_id] = true;

                    for (auto const &peer_name : q_echo_peers_names_recovery) {
                        if (peer_name == this->id) {
                            log_send_self(constants::msg_type::Q_ECHO_TYPE,
                                          q_echo_message.payload,
                                          this->id);
                            handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                            continue;
                        }
                        this->SendMessage(q_echo_message,
                                          (salticidae::PeerId)name_to_peer[peer_name],
                                          peer_name);
                    }
                } else {
                    std::vector<std::string> S_Q_ECHO_REC_minus_S_Q_ECHO;
                    std::set_difference(this->q_echo_peers_names_recovery.begin(),
                                        this->q_echo_peers_names_recovery.end(),
                                        q_echo_peers_names_optimistic.begin(),
                                        q_echo_peers_names_optimistic.end(),
                                        std::inserter(S_Q_ECHO_REC_minus_S_Q_ECHO,
                                            S_Q_ECHO_REC_minus_S_Q_ECHO.begin()));

                    for (auto const &peer_name : S_Q_ECHO_REC_minus_S_Q_ECHO) {
                        if (peer_name == this->id) {
                            log_send_self(constants::msg_type::Q_ECHO_TYPE,
                                            q_echo_message.payload,
                                            this->id);
                            handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                            continue;
                        }
                        this->SendMessage(q_echo_message,
                                            (salticidae::PeerId)name_to_peer[peer_name],
                                            peer_name);
                    }
                }
            }
        } else {
            if (!sent_q_echo[msg.payload.broadcast_id]) {
                sent_q_echo[msg.payload.broadcast_id] = true;
        
                for (auto const &peer_name : q_echo_peers_names_optimistic) {
                    if (peer_name == this->id) {
                        log_send_self(constants::msg_type::Q_ECHO_TYPE,
                                      q_echo_message.payload,
                                      this->id);
                        handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                        continue;
                    }
                    this->SendMessage(q_echo_message,
                                      (salticidae::PeerId)name_to_peer[peer_name],
                                      peer_name);
                }
            }
        }
    }
}

void OptiBRB::handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::Q_ECHO_TYPE, msg.payload, msg.sender);

    MsgKey key = std::make_tuple(
        msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_q_echos[key].insert(msg.sender);

    if (received_q_echos[key].size() >= f + 1 &&
        !sent_ready[msg.payload.broadcast_id]) {
        sent_ready[msg.payload.broadcast_id] = true;
        MsgReady ready_message(id, msg.payload);

        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                log_send_self(constants::msg_type::READY_TYPE,
                              ready_message.payload,
                              this->id);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(ready_message,
                              (salticidae::PeerId)name_to_peer[peer_name],
                              peer_name);
        }
    }
}

void OptiBRB::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::READY_TYPE, msg.payload, msg.sender);
    MsgKey key = std::make_tuple(
        msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_readies[key].insert(msg.sender);

    // Record READY observation.
    {
        auto obs_it = epoch_observations.find(msg.payload.broadcast_id);
        if (obs_it != epoch_observations.end()) {
            auto& ready_obs = obs_it->second[msg.sender][ObsPhase::OBS_READY];
            if (ready_obs.was_expected) {
                ready_obs.was_received = true;
                ready_obs.messages_received++;
                ready_obs.msg_contents.insert(msg.payload.message);
            }
        }
    }

    // Idea/Optimization: if we get f+1 readies before going into recovery mode, we can keep track of that and once this process enters recovery mode, it first sends out readies.
    if (this->recovery_enabled[key] && received_readies[key].size() >= f + 1 && !sent_ready[msg.payload.broadcast_id]) {
        sent_ready[msg.payload.broadcast_id] = true;
        MsgReady ready_message(id, msg.payload);
        
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                log_send_self(constants::msg_type::READY_TYPE,
                              ready_message.payload,
                              this->id);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(ready_message,
                              (salticidae::PeerId)name_to_peer[peer_name],
                              peer_name);
        }
    }

    if (received_readies[key].size() >= 2 * f + 1 &&
        delivered_messages.find(key) == delivered_messages.end()) {
        log_deliver(msg.payload);
        delivered_messages.insert(key);
        delivered_payload_by_bid[msg.payload.broadcast_id] = msg.payload;

        auto it = send_receive_time.find(msg.payload.broadcast_id);
        if (it != send_receive_time.end()) {
            auto elapsed = std::chrono::steady_clock::now() - it->second;
            const double ms = std::chrono::duration<double, std::milli>(elapsed).count();
            current_epoch_latencies.push_back(ms);
            const int epoch = static_cast<int>(delivered_messages.size() - 1) / trigger_consensus_threshold + 1;
            printf("[LATENCY] %s epoch %d bid=%s latency=%.2f ms\n",
                   id.c_str(), epoch, msg.payload.broadcast_id.c_str(), ms);
            fflush(stdout);
        }

        if (delivered_messages.size() % trigger_consensus_threshold == 0) {
            if (!current_epoch_latencies.empty()) {
                double sum = 0.0;
                for (double d : current_epoch_latencies) sum += d;
                const double avg = sum / current_epoch_latencies.size();
                const int epoch = static_cast<int>(delivered_messages.size()) / trigger_consensus_threshold;
                printf("[LATENCY] %s epoch %d: avg delivery latency = %.2f ms (%zu messages)\n",
                       id.c_str(), epoch, avg, current_epoch_latencies.size());
                fflush(stdout);
                current_epoch_latencies.clear();
            }
            print_epoch_observations();
            try_trigger_consensus();
        }
    }
}

void OptiBRB::handle_recover(MsgRecover &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::RECOVER_TYPE,
             RecoverTagToString(msg.tag),
             msg.payload,
             msg.sender);
    MsgKey key = std::make_tuple(
        msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);

    received_recoveries[key].insert(msg.sender);
    switch (msg.tag) {
    case RecoverTag::RECOVERY: {
        this->received_recoveries_with_recovery_tag[key].insert(msg.sender);
    }
    default: {
    }
    }

    // Send DELIVERED logic.
    bool delivered_message_for_current_broadcast_id =
    (delivered_payload_by_bid.find(msg.payload.broadcast_id) !=
    delivered_payload_by_bid.end());
    bool sent_delivered_to_sender_process = sent_delivered[msg.payload.broadcast_id][msg.sender];
    const std::string &recover_sender = msg.sender;
    if (delivered_message_for_current_broadcast_id &&
        !sent_delivered_to_sender_process) {
        if (sent_delivered.find(msg.payload.broadcast_id) == sent_delivered.end()) {
            sent_delivered[msg.payload.broadcast_id] = std::map<std::string, bool>();
        }
        sent_delivered[msg.payload.broadcast_id][msg.sender] = true;

        MsgDelivered msg_delivered(this->id, msg.payload);
        this->SendMessage(msg_delivered,
                          (salticidae::PeerId)name_to_peer[recover_sender],
                          recover_sender);
    }

    // TODO: Is the delivered_message_for_current_broadcast_id required here? What happens if a process times-out later than other processes but it still does not deliver before timing out? Shouldn't be able to process messages sent by the other processes in the meantime?
    if (received_recoveries[key].size() >= f + 1) {
        this->recovery_enabled[key] = true;
        this->build_phase_observation_for_recovery(key);

        // In this case, this process should start consuming the messages sent
        // in recovery by the other processes (e.g., processes in S_ECHO_REC
        // sending their echoes).
        this->process_messages_received_prior_recovery(msg.payload.broadcast_id);
    }

    if (this->recovery_enabled[key] && received_recoveries_with_recovery_tag[key].size() >= (f + 1) &&
        !sent_echoes_in_recovery[msg.payload.broadcast_id]) {
        
        sent_echoes_in_recovery[msg.payload.broadcast_id] = true;
        
        const MsgKey current_key =
            first_received_send_per_bid[msg.payload.broadcast_id];
        Payload payload(std::get<1>(current_key),
                        std::get<2>(current_key),
                        std::get<0>(current_key));
        MsgEcho echo_message(this->id, payload);

        if (!sent_echo[msg.payload.broadcast_id]) {
            sent_echo[msg.payload.broadcast_id] = true;
            // It could happen that this process never received <SEND>. In
            // original Bracha, if one process BRB-delivers, then all other
            // (correct) processes will BRB-deliver due to the READY
            // AMPLIFICATION even if some of those processes never received
            // <SEND> message. However, we also have READY amplification in this
            // protocol (only during recovery though), so we technically have
            // the same behavior as the original Bracha.
            if (first_received_send_per_bid.find(msg.payload.broadcast_id) !=
                first_received_send_per_bid.end()) {
                // Send ECHO to all peers in S_ECHO_RECOVERY.
                for (const auto &peer_name : echo_peers_names_recovery) {
                    if (peer_name.compare(this->id) == 0) {
                        log_send_self(constants::msg_type::ECHO_TYPE,
                                      echo_message.payload,
                                      peer_name);
                        handle_echo(std::move(echo_message), PeerNet::conn_t{});
                        continue;
                    }
                    this->SendMessage(
                        echo_message,
                        (salticidae::PeerId)name_to_peer[peer_name],
                        peer_name);
                }
            }
        } else {
            std::vector<std::string> S_ECHO_REC_minus_S_ECHO;
            std::set_difference(this->echo_peers_names_recovery.begin(),
                                this->echo_peers_names_recovery.end(),
                                this->echo_peers_names_optimistic.begin(),
                                this->echo_peers_names_optimistic.end(),
                                std::inserter(S_ECHO_REC_minus_S_ECHO,
                                              S_ECHO_REC_minus_S_ECHO.begin()));

            for (const auto &peer_name : S_ECHO_REC_minus_S_ECHO) {
                if (peer_name.compare(this->id) == 0) {
                    log_send_self(constants::msg_type::ECHO_TYPE,
                                  echo_message.payload,
                                  peer_name);
                    handle_echo(std::move(echo_message), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(echo_message,
                                  (salticidae::PeerId)name_to_peer[peer_name],
                                  peer_name);
            }
        }
    }
}

void OptiBRB::handle_delivered(MsgDelivered &&msg,
                               const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::DELIVERED_TYPE, msg.payload, msg.sender);
    MsgKey key = std::make_tuple(
        msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_deliveries[key].insert(msg.sender);

    bool delivered_message_for_current_broadcast_id =
        (delivered_payload_by_bid.find(msg.payload.broadcast_id) !=
         delivered_payload_by_bid.end());
    if (received_deliveries[key].size() >= f + 1 &&
        !delivered_message_for_current_broadcast_id) {
        log_deliver(msg.payload);
        delivered_messages.insert(key);
        delivered_payload_by_bid[msg.payload.broadcast_id] = msg.payload;

        auto it = send_receive_time.find(msg.payload.broadcast_id);
        if (it != send_receive_time.end()) {
            auto elapsed = std::chrono::steady_clock::now() - it->second;
            const double ms = std::chrono::duration<double, std::milli>(elapsed).count();
            current_epoch_latencies.push_back(ms);
            const int epoch = static_cast<int>(delivered_messages.size() - 1) / trigger_consensus_threshold + 1;
            printf("[LATENCY] %s epoch %d bid=%s latency=%.2f ms\n",
                   id.c_str(), epoch, msg.payload.broadcast_id.c_str(), ms);
            fflush(stdout);
        }

        if (delivered_messages.size() % trigger_consensus_threshold == 0) {
            if (!current_epoch_latencies.empty()) {
                double sum = 0.0;
                for (double d : current_epoch_latencies) sum += d;
                const double avg = sum / current_epoch_latencies.size();
                const int epoch = static_cast<int>(delivered_messages.size()) / trigger_consensus_threshold;
                printf("[LATENCY] %s epoch %d: avg delivery latency = %.2f ms (%zu messages)\n",
                       id.c_str(), epoch, avg, current_epoch_latencies.size());
                fflush(stdout);
                current_epoch_latencies.clear();
            }
            print_epoch_observations();
            try_trigger_consensus();
        }
    }
}

void OptiBRB::handle_timeout(const MsgKey &key, const Payload &payload) {
    if (this->delivered_messages.find(key) == this->delivered_messages.end()) {
        this->recovery_enabled[key] = true;
        this->build_phase_observation_for_recovery(key);

        // Send [RECOVERY, Q] to the peers in S_SEND_RECOVERY.
        MsgRecover recover_msg_to_recovery_committee(
            this->id, payload, RecoverTag::RECOVERY);
        for (auto const &peer_name : send_peers_names_recovery) {
            if (peer_name.compare(this->id) == 0) {
                log_send_self(constants::msg_type::RECOVER_TYPE,
                    recover_msg_to_recovery_committee.payload,
                    this->id);
                handle_recover(std::move(recover_msg_to_recovery_committee), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(recover_msg_to_recovery_committee,
                              (salticidae::PeerId)name_to_peer[peer_name],
                              peer_name);
        }

        // Send [RECOVERY, Pi] to the peers not in S_SEND_RECOVERY.
        std::vector<std::string> pi_minus_S_SEND_REC;
        std::set_difference(
            this->nodes_names.begin(),
            this->nodes_names.end(),
            send_peers_names_recovery.begin(),
            send_peers_names_recovery.end(),
            std::inserter(pi_minus_S_SEND_REC, pi_minus_S_SEND_REC.begin()));

        MsgRecover recover_msg_to_others(this->id, payload, RecoverTag::OTHERS);

        for (auto const &peer_name : pi_minus_S_SEND_REC) {
            if (peer_name.compare(this->id) == 0) {
                log_send_self(constants::msg_type::RECOVER_TYPE,
                    recover_msg_to_others.payload,
                    this->id);
                handle_recover(std::move(recover_msg_to_others), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(recover_msg_to_others,
                              (salticidae::PeerId)name_to_peer[peer_name],
                              peer_name);
        }
    }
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

void OptiBRB::print_epoch_observations() {
    const int epoch = static_cast<int>(delivered_messages.size()) / trigger_consensus_threshold;

    for (const auto& target : nodes_names) {
        if (target == this->id) continue;

        int send_expected = 0, send_missing = 0;
        int echo_expected = 0, echo_missing = 0;
        int ready_expected = 0, ready_missing = 0;
        int equiv_count = 0;
        int target_in_committee = 0, recovery_count = 0;

        for (const auto& bid : current_epoch_bids) {
            auto obs_it = epoch_observations.find(bid);
            if (obs_it == epoch_observations.end()) continue;

            auto target_it = obs_it->second.find(target);
            if (target_it == obs_it->second.end()) continue;

            bool in_committee = false;
            for (const auto& [phase, report] : target_it->second) {
                if (!report.was_expected) continue;
                in_committee = true;

                switch (phase) {
                    case ObsPhase::OBS_SEND:
                        send_expected++;
                        if (!report.was_received) send_missing++;
                        break;
                    case ObsPhase::OBS_ECHO:
                        echo_expected++;
                        if (!report.was_received) echo_missing++;
                        break;
                    case ObsPhase::OBS_READY:
                        ready_expected++;
                        if (!report.was_received) ready_missing++;
                        break;
                }
                if (report.msg_contents.size() > 1) equiv_count++;
            }

            if (in_committee) {
                target_in_committee++;
                if (epoch_recovery_triggered.count(bid) && epoch_recovery_triggered[bid]) {
                    recovery_count++;
                }
            }
        }

        int instances_observed = send_expected + echo_expected + ready_expected;
        if (instances_observed == 0) continue;

        double send_silence = send_expected > 0 ? (double)send_missing / send_expected : 0.0;
        double echo_silence = echo_expected > 0 ? (double)echo_missing / echo_expected : 0.0;
        double ready_silence = ready_expected > 0 ? (double)ready_missing / ready_expected : 0.0;
        double recovery_corr = target_in_committee > 0 ? (double)recovery_count / target_in_committee : 0.0;

        printf("[OBSERVATION] %s epoch %d target=%s send_silence=%.4f echo_silence=%.4f ready_silence=%.4f equiv=%d observed=%d recovery_corr=%.4f\n",
               id.c_str(), epoch, target.c_str(), send_silence, echo_silence, ready_silence,
               equiv_count, instances_observed, recovery_corr);
        fflush(stdout);
    }

    // Clear epoch observation data.
    for (const auto& bid : current_epoch_bids) {
        epoch_observations.erase(bid);
        epoch_recovery_triggered.erase(bid);
    }
    current_epoch_bids.clear();
}

void OptiBRB::handle_report(MsgReport &&msg, const PeerNet::conn_t &conn) {
    printf("[REPORT] Received: \"%s\" from %s\n", msg.observation.c_str(), msg.sender.c_str());
    fflush(stdout);

    hotstuff::uint256_t hash = salticidae::get_hash(msg.observation);
    const std::string observation = msg.observation;
    consensus->exec_command(hash, [this, observation](const hotstuff::Finality &fin) {
        printf("[CONSENSUS] ordered observation=%s with hash=%s\n", observation.c_str(), hotstuff::get_hex(fin.cmd_hash).c_str());
        fflush(stdout);
    });
}

void OptiBRB::try_trigger_consensus() {
    std::string hello = "Epoch: " + std::to_string(delivered_messages.size() / trigger_consensus_threshold) + ", message: " + "Hello:" + this->id;
    printf("[REPORT] broadcasting \"%s\"\n", hello.c_str());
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
        std::thread([this]() {
            std::this_thread::sleep_for(
                std::chrono::seconds(15));
                consensus->exec_command(salticidae::get_hash(std::string("__flush_1")), [](const hotstuff::Finality &) {});
                consensus->exec_command(salticidae::get_hash(std::string("__flush_1")), [](const hotstuff::Finality &) {});
                consensus->exec_command(salticidae::get_hash(std::string("__flush_1")), [](const hotstuff::Finality &) {});
        }).detach();
    }
}

void OptiBRB::build_phase_observation_for_recovery(const MsgKey& key) {
    const std::string broadcast_id = std::get<0>(key);
    auto& obs = epoch_observations[broadcast_id];

    epoch_recovery_triggered[broadcast_id] = true;

    const bool self_in_s_echo_rec = std::find(echo_peers_names_recovery.begin(),
    echo_peers_names_recovery.end(), this->id) != echo_peers_names_recovery.end();
    for (const auto& target : nodes_names) {
        if (target == this->id) {
            continue;
        }
        const bool target_in_s_send_rec = std::find(send_peers_names_recovery.begin(),
        send_peers_names_recovery.end(), target) != send_peers_names_recovery.end();
        if (target_in_s_send_rec && self_in_s_echo_rec) {
            obs[target][ObsPhase::OBS_ECHO].was_expected = true;
        }
    }

}