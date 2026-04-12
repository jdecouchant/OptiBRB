#include "OptimisticBRB.h"
#include "../handler.h"
#include "../message.h"
#include "../constants.h"
#include <algorithm>

OptimisticBRB::OptimisticBRB(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, ByzantineType byzantine_type, int f) : Handler(id, addr, port, pconf, peers, byzantine_type, f) {
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRB::handle_send, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRB::handle_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRB::handle_q_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRB::handle_ready, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRB::handle_recover, this, _1, _2));

    const int Q = static_cast<int>(std::ceil((n + f + 1) / 2.0));
    for (int i = 0; i < Q + f; ++i) {
        if (i < Q) {
            send_peers_names_optimistic.push_back(this->nodes_names[i]);
        }
        send_peers_names_recovery.push_back(this->nodes_names[i]);
    }

    const int q_echo_quorum = f + 1;
    for (int i = 0; i < q_echo_quorum + f; ++i) {
        if (i < q_echo_quorum) {
            echo_peers_names_optimistic.push_back(this->nodes_names[i]);
        }
        echo_peers_names_recovery.push_back(this->nodes_names[i]);
    }

    const int ready_quorum = 2 * f + 1;
    for (int i = 0; i < ready_quorum + f; ++i) {
        if (i < ready_quorum) {
            q_echo_peers_names_optimistic.push_back(this->nodes_names[i]);
        }
        q_echo_peers_names_recovery.push_back(this->nodes_names[i]);
    }

    this->received_send = false;

    usleep(constants::STARTUP_DELAY_US);

    // TODO: Maybe the broadcast node should be set in the config file.
    if (id.find(constants::BROADCASTER_NODE_ID) != std::string::npos) {
        init_broadcast();
    }

    auto shutdown = [&](int) { pec.stop(); };
    salticidae::SigEvent ev_sigint(pec, shutdown);
    salticidae::SigEvent ev_sigterm(pec, shutdown);
    ev_sigint.add(SIGINT);
    ev_sigterm.add(SIGTERM);

    pec.dispatch();
}

void OptimisticBRB::init_broadcast() {
    const std::string message = constants::DEFAULT_MESSAGE;
    std::string broadcast_id = id + ":" + std::to_string(broadcast_counter++);
    Payload payload(id, message, broadcast_id);

    MsgSendWithTag send_optimistic(id, payload, SendTag::OPTIMISTIC);
    MsgSendWithTag send_recovery(id, payload, SendTag::RECOVERY);
    MsgSendWithTag send_others(id, payload, SendTag::OTHERS);

    for (auto const &peer_name : this->nodes_names) {
        if (std::find(send_peers_names_optimistic.begin(), send_peers_names_optimistic.end(), peer_name) != send_peers_names_optimistic.end()) {
            if (peer_name.compare(this->id) == 0) {
                log_send_self(constants::msg_type::SEND_TYPE, constants::TAG_OPTIMISTIC, payload, peer_name);
                handle_send(std::move(send_optimistic), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(send_optimistic, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        } else if (std::find(send_peers_names_recovery.begin(), send_peers_names_recovery.end(), peer_name) != send_peers_names_recovery.end()) {
            if (peer_name.compare(this->id) == 0) {
                log_send_self(constants::msg_type::SEND_TYPE, constants::TAG_RECOVERY, payload, peer_name);
                handle_send(std::move(send_recovery), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(send_recovery, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        } else {
            if (peer_name.compare(this->id) == 0) {
                log_send_self(constants::msg_type::SEND_TYPE, constants::TAG_OTHERS, payload, peer_name);
                handle_send(std::move(send_others), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(send_others, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }
}

void OptimisticBRB::handle_timeout(MsgKey key) {
    bool delivered = false;
    {
        std::lock_guard<std::mutex> lock(recover_queue_mutex);
        delivered = recovery_mode;
    }

    if (!delivered) {
        printf("Timed out and didn't deliver. Send RECOVER to everybody.\n");
        fflush(stdout);

        {
            std::lock_guard<std::mutex> lock(recover_queue_mutex);
            recovery_mode = true;
        }
        process_recover_queue();

        std::string bid = std::get<0>(key);
        MsgRecover_DEPRECATED recover_send(this->id, bid, RecoverTag_DEPRECATED::SEND_SET);
        MsgRecover_DEPRECATED recover_echo(this->id, bid, RecoverTag_DEPRECATED::ECHO_SET);
        MsgRecover_DEPRECATED recover_others(this->id, bid, RecoverTag_DEPRECATED::OTHERS);
        for (auto const &peer_name : this->nodes_names) {
            bool sent_message = false;
            if (std::find(send_peers_names_recovery.begin(), send_peers_names_recovery.end(), peer_name) != send_peers_names_recovery.end()) {
                sent_message = true;
                if (peer_name.compare(this->id) == 0) {
                    log_send_self_recover(constants::msg_type::SEND_TYPE, bid, peer_name);
                    handle_recover(std::move(recover_send), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(recover_send, (salticidae::PeerId)name_to_peer[peer_name], peer_name, true);
            }
            if (std::find(echo_peers_names_recovery.begin(), echo_peers_names_recovery.end(), peer_name) != echo_peers_names_recovery.end()) {
                sent_message = true;
                if (peer_name.compare(this->id) == 0) {
                    log_send_self_recover(constants::msg_type::ECHO_TYPE, bid, peer_name);
                    handle_recover(std::move(recover_echo), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(recover_echo, (salticidae::PeerId)name_to_peer[peer_name], peer_name, true);
            }
            if (!sent_message) {
                if (peer_name.compare(this->id) == 0) {
                    log_send_self_recover(constants::TAG_OTHERS, bid, peer_name);
                    handle_recover(std::move(recover_others), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(recover_others, (salticidae::PeerId)name_to_peer[peer_name], peer_name, true);
            }
        }
    }
}

void OptimisticBRB::process_recover_message(MsgRecover_DEPRECATED &&msg) {
    log_recv_recover(RecoverTag_DEPRECATEDToString(msg.tag), msg.broadcast_id, msg.sender);

    received_recover[msg.tag].insert(msg.sender);
    bool delivered = false;
    {
        std::lock_guard<std::mutex> lock(this->delivery_mutex);
        if (this->delivered_messages.size() != 0) {
            delivered = true;
        }
    }

    if (msg.tag == RecoverTag_DEPRECATED::SEND_SET && received_recover[RecoverTag_DEPRECATED::SEND_SET].size() == f + 1) {
        printf("%s Received f+1 <RECOVER, SEND>.\n", constants::log::INFO_LOG);
        fflush(stdout);
        if (!sent_echo) {
            if (received_send) {
                MsgEcho echo_message(this->id, received_send_payload);
                for (auto const &peer_name : echo_peers_names_recovery) {
                    if (peer_name.compare(this->id) == 0) {
                        log_send_self(constants::msg_type::ECHO_TYPE, echo_message.payload, peer_name);
                        handle_echo(std::move(echo_message), PeerNet::conn_t{});
                        continue;
                    }
                    this->SendMessage(echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name, true);
                }
            }
        } else {
            MsgEcho echo_message(this->id, echo_payload);
            for (auto const &peer_name : echo_peers_names_recovery) {
                if (std::find(echo_peers_names_optimistic.begin(), echo_peers_names_optimistic.end(), peer_name) != echo_peers_names_optimistic.end()) {
                    continue;
                }
                if (peer_name.compare(this->id) == 0) {
                    log_send_self(constants::msg_type::ECHO_TYPE, echo_message.payload, peer_name);
                    handle_echo(std::move(echo_message), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name, true);
            }
        }
    }

    if (msg.tag == RecoverTag_DEPRECATED::ECHO_SET && received_recover[RecoverTag_DEPRECATED::ECHO_SET].size() == f + 1) {
        printf("%s Received f+1 <RECOVER, ECHO>.\n", constants::log::INFO_LOG);
        fflush(stdout);
        if (sent_q_echo) {
            MsgQEcho q_echo_message(this->id, q_echo_payload);
            for (auto const &peer_name : q_echo_peers_names_recovery) {
                if (std::find(q_echo_peers_names_optimistic.begin(), q_echo_peers_names_optimistic.end(), peer_name) != q_echo_peers_names_optimistic.end()) {
                    continue;
                }
                if (peer_name.compare(this->id) == 0) {
                    log_send_self(constants::msg_type::Q_ECHO_TYPE, q_echo_message.payload, this->id);
                    handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(q_echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name, true);
            }
        }
    }
}

void OptimisticBRB::handle_recover(MsgRecover_DEPRECATED &&msg, const PeerNet::conn_t &conn) {
    const RecoverTag_DEPRECATED msg_rt = msg.tag;
    const std::string msg_sender = msg.sender;
    {
        std::lock_guard<std::mutex> lock(recover_queue_mutex);
        if (!recovery_mode) {
            recover_queue.push(std::move(msg));
            return;
        }
    }

    process_recover_message(std::move(msg));
}

void OptimisticBRB::handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::SEND_TYPE, SendTagToString(msg.tag), msg.payload, msg.sender);

    if (!this->received_send) {
        this->received_send = true;
        this->received_send_payload = msg.payload;
    } else {
        return;
    }

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    std::thread([this, key]() {
        std::this_thread::sleep_for(std::chrono::seconds(constants::RECOVERY_TIMEOUT_S));
        handle_timeout(key);
    }).detach();

    if (msg.tag == SendTag::OPTIMISTIC && !sent_echo) {
        sent_echo = true;
        echo_payload = msg.payload;
        MsgEcho echo_message(id, msg.payload);
        for (auto const &peer_name : echo_peers_names_optimistic) {
            if (peer_name.compare(this->id) == 0) {
                log_send_self(constants::msg_type::ECHO_TYPE, msg.payload, peer_name);
                handle_echo(std::move(echo_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }
}

void OptimisticBRB::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::ECHO_TYPE, msg.payload, msg.sender);

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_echos[key].insert(msg.sender);

    if (received_echos[key].size() >= static_cast<int>(std::ceil((n + f + 1) / 2.0)) && !sent_q_echo) {
        q_echo_payload = msg.payload;
        sent_q_echo = true;
        MsgQEcho q_echo_message(id, msg.payload);
        {
            std::lock_guard<std::mutex> lock(recover_queue_mutex);
            if (recovery_mode) {
                for (auto const &peer_name : q_echo_peers_names_recovery) {
                    if (peer_name == this->id) {
                        log_send_self(constants::msg_type::Q_ECHO_TYPE, q_echo_message.payload, this->id);
                        handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                        continue;
                    }
                    this->SendMessage(q_echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name, true);
                }
            } else {
                for (auto const &peer_name : q_echo_peers_names_optimistic) {
                    if (peer_name == this->id) {
                        log_send_self(constants::msg_type::Q_ECHO_TYPE, q_echo_message.payload, this->id);
                        handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                        continue;
                    }
                    this->SendMessage(q_echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
                }
            }
        }
    }
}

void OptimisticBRB::handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::Q_ECHO_TYPE, msg.payload, msg.sender);

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_q_echos[key].insert(msg.sender);

    if (received_q_echos[key].size() >= f + 1 && !sent_ready) {
        sent_ready = true;
        MsgReady ready_message(id, msg.payload);
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                log_send_self(constants::msg_type::READY_TYPE, ready_message.payload, this->id);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(ready_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }
}

void OptimisticBRB::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    log_recv(constants::msg_type::READY_TYPE, msg.payload, msg.sender);

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_readys[key].insert(msg.sender);

    if (received_readys[key].size() >= f + 1 && !sent_ready) {
        sent_ready = true;
        MsgReady ready_message(id, msg.payload);
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                log_send_self(constants::msg_type::READY_TYPE, ready_message.payload, this->id);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(ready_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }

    if (received_readys[key].size() >= 2 * f + 1 &&
        delivered_messages.find(key) == delivered_messages.end()) {
            {
                std::lock_guard<std::mutex> lock(recover_queue_mutex);
                log_deliver(msg.payload);
            }
        delivered_messages.insert(key);

        {
            std::lock_guard<std::mutex> lock(recover_queue_mutex);
            recovery_mode = true;
        }

        process_recover_queue();
    }
}

void OptimisticBRB::process_recover_queue() {
    std::lock_guard<std::mutex> lock(recover_queue_mutex);
    while (!recover_queue.empty()) {
        MsgRecover_DEPRECATED msg = std::move(recover_queue.front());
        recover_queue.pop();
        process_recover_message(std::move(msg));
    }
}
