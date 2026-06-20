#include "client.h"

#include "message.h"

#include <unistd.h>
#include <set>
#include <math.h>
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

    // Connect to the replicas.
    for (int i = 0; i < peers.size(); ++i) {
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

    build_committees(params.committee);
    std::set_difference(nodes_names.begin(), nodes_names.end(),
                        send_peers_names_optimistic.begin(), send_peers_names_optimistic.end(),
                        std::back_inserter(pi_minus_send_peers_optimistic));

    // Start broadcasting messages.
    startBroacast();

    auto shutdown = [&](int) { pec.stop(); };
    salticidae::SigEvent ev_sigint(pec, shutdown);
    salticidae::SigEvent ev_sigterm(pec, shutdown);
    ev_sigint.add(SIGINT);
    ev_sigterm.add(SIGTERM);
    pec.dispatch();
}

void Client::startBroacast() {
    if (this->params.throughput_test) {
        const int broadcast_interval_ms = this->params.throughput_test->broadcast_interval_ms;
        const int duration_s = this->params.throughput_test->duration_s;
        const int number_of_messages = duration_s * (1.0 / (broadcast_interval_ms / 1000.0));
        LOG_INFO(logger, "Send message rate: {} msg/s", 1.0 / (broadcast_interval_ms / 1000.0));
        this->broadcast_timer = std::make_unique<salticidae::TimerEvent>(pec, [this, broadcast_interval_ms, number_of_messages](salticidae::TimerEvent &) {
            if (this->broadcast_counter < number_of_messages) {
                this->broadcastMessage();
                // Re-arm the timer according to the configured per-process interval.
                this->broadcast_timer->add(broadcast_interval_ms / 1000.0);
            }
        });
    } else if (this->params.normal_test) {
        const int num_messages = this->params.normal_test->num_messages;
        this->broadcast_timer = std::make_unique<salticidae::TimerEvent>(pec, [this, num_messages](salticidae::TimerEvent &) {
            if (this->broadcast_counter < num_messages) {
                this->broadcastMessage();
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

void Client::broadcastMessage() {
    const int msg_num = broadcast_counter++;
    std::string broadcast_id = id + ":" + std::to_string(msg_num);
    Payload payload(id, constants::PAYLOAD_4BYTES, broadcast_id, committee_info);

    MsgSendWithTag send_optimistic(id, payload, SendTag::OPTIMISTIC);
    MsgSendWithTag send_recovery(id, payload, SendTag::RECOVERY);

    for (const auto& peer : send_peers_names_optimistic) {
        auto it = name_to_peer.find(peer);
        if (it == name_to_peer.end()) {
            continue;
        }
        this->pnet.send_msg(send_optimistic, it->second);
    }

    for (const auto& peer : pi_minus_send_peers_optimistic) {
        auto it = name_to_peer.find(peer);
        if (it == name_to_peer.end()) {
            continue;
        }
        this->pnet.send_msg(send_recovery, it->second);
    }
}

void Client::build_committees(const std::vector<int>& committee) {
    // Build committee pool from external config, or fallback to all nodes.
    std::vector<std::string> committee_pool;
    std::vector<std::string> non_pool;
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
    if (static_cast<int>(committee_pool.size()) != Q) {
        LOG_ERROR(logger, "FATAL: committee_pool size ({}) != Q ({}). Aborting.", committee_pool.size(), Q);
        std::exit(EXIT_FAILURE);
    }

    build_sets(Q,       send_peers_names_optimistic,   send_peers_names_recovery,   committee_pool, f, non_pool);
    build_sets(f + 1,   echo_peers_names_optimistic,   echo_peers_names_recovery,   committee_pool, f, non_pool);
    build_sets(2*f + 1, q_echo_peers_names_optimistic, q_echo_peers_names_recovery, committee_pool, f, non_pool);

    auto to_mask = [&](const std::vector<std::string>& names) {
        uint64_t mask = 0;
        for (const auto& name : names) {
            auto it = std::find(nodes_names.begin(), nodes_names.end(), name);
            if (it != nodes_names.end())
                mask |= 1ULL << (63 - std::distance(nodes_names.begin(), it));
        }
        return mask;
    };
    committee_info.s_send_opt   = to_mask(send_peers_names_optimistic);
    committee_info.s_send_rec   = to_mask(send_peers_names_recovery);
    committee_info.s_echo_opt   = to_mask(echo_peers_names_optimistic);
    committee_info.s_echo_rec   = to_mask(echo_peers_names_recovery);
    committee_info.s_q_echo_opt = to_mask(q_echo_peers_names_optimistic);
    committee_info.s_q_echo_rec = to_mask(q_echo_peers_names_recovery);

    // Log the committee_info masks as both hex and decimal for visibility.
    LOG_DEBUG(logger, "Committee Masks: "
        "s_send_opt: {}, s_send_rec: {}, "
        "s_echo_opt: {}, s_echo_rec: {}, "
        "s_q_echo_opt: {}, s_q_echo_rec: {}",
        to_bin(this->n, committee_info.s_send_opt),
        to_bin(this->n, committee_info.s_send_rec),
        to_bin(this->n, committee_info.s_echo_opt),
        to_bin(this->n, committee_info.s_echo_rec),
        to_bin(this->n, committee_info.s_q_echo_opt),
        to_bin(this->n, committee_info.s_q_echo_rec));
}