#include "OptimisticBRBNaive.h"
#include "../handler.h"
#include "../message.h"
#include "../constants.h"
#include <algorithm>

OptimisticBRBHandlerNaive::OptimisticBRBHandlerNaive(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, bool is_byzantine, int f) : Handler(id, addr, port, pconf, peers, is_byzantine, f) {
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRBHandlerNaive::handle_send, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRBHandlerNaive::handle_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRBHandlerNaive::handle_q_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRBHandlerNaive::handle_ready, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &OptimisticBRBHandlerNaive::handle_delivered, this, _1, _2));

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

void OptimisticBRBHandlerNaive::init_broadcast() {
    const std::string message = constants::DEFAULT_MESSAGE;
    std::string broadcast_id = id + ":" + std::to_string(broadcast_counter++);
    Payload payload(id, message, broadcast_id);

    MsgSendWithTag send_optimistic(id, payload, SendTag::OPTIMISTIC);
    MsgSendWithTag send_recovery(id, payload, SendTag::RECOVERY);

    for (auto const &peer_name : send_peers_names_optimistic) {
        if (peer_name.compare(this->id) == 0) {
            printf("%s <%s, %s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, constants::msg_type::SEND_TYPE, constants::TAG_OPTIMISTIC, message.c_str(), broadcast_id.c_str(), peer_name.c_str());
            fflush(stdout);
            handle_send(std::move(send_optimistic), PeerNet::conn_t{});
            continue;
        }
        this->SendMessage(send_optimistic, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
    }

    for (auto const &peer_name : send_peers_names_recovery) {
        if (std::find(send_peers_names_optimistic.begin(),
                      send_peers_names_optimistic.end(),
                      peer_name) != send_peers_names_optimistic.end()) {
            continue;
        }
        if (peer_name.compare(this->id) == 0) {
            printf("%s <%s, %s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, constants::msg_type::SEND_TYPE, constants::TAG_RECOVERY, message.c_str(), broadcast_id.c_str(), peer_name.c_str());
            fflush(stdout);
            handle_send(std::move(send_recovery), PeerNet::conn_t{});
            continue;
        }
        this->SendMessage(send_recovery, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        fflush(stdout);
    }
}

void OptimisticBRBHandlerNaive::handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn) {
    printf("%s <%s, %s, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, constants::msg_type::SEND_TYPE, SendTagToString(msg.tag).c_str(), msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);

    if (!this->received_send) {
        this->received_send = true;
        this->received_send_payload = msg.payload.message;
    }

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    std::thread([this, key]() {
        std::this_thread::sleep_for(std::chrono::seconds(constants::RECOVERY_TIMEOUT_S));

        this->recovery_mode = true;

        bool delivered = false;
        {
            std::lock_guard<std::mutex> lock(this->delivery_mutex); 
            if (this->delivered_messages.find(key) != this->delivered_messages.end()) {
                delivered = true;
            }
        }

        if (delivered) {
            printf("%s Delivered a message. Informing others about that.\n", constants::log::INFO_LOG);
            fflush(stdout);
            MsgKey delivered_message_key = *delivered_messages.begin();
            Payload payload(std::get<1>(delivered_message_key), std::get<2>(delivered_message_key), std::get<0>(delivered_message_key));
            MsgDelivered delivered_message(id, payload);
            for (auto const &peer_name : nodes_names) {
                if (peer_name == this->id) {
                    continue;
                }
                this->SendMessage(delivered_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
            }
        } else {
            printf("%s Timed out and I didn't deliver. Moving to recovery mode.\n", constants::log::INFO_LOG);
            fflush(stdout);
        }

        // ECHO phase
        Payload payload(std::get<1>(key), std::get<2>(key), std::get<0>(key));
        MsgEcho echo_message(id, payload);
        if (!sent_echo[std::get<0>(key)]) {
            sent_echo[std::get<0>(key)] = true;
            for (auto const &peer_name : echo_peers_names_recovery) {
                if (peer_name.compare(this->id) == 0) {
                    printf("%s <ECHO, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, echo_message.payload.message.c_str(), echo_message.payload.broadcast_id.c_str(), peer_name.c_str());
                    fflush(stdout);
                    handle_echo(std::move(echo_message), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
            }
        } else {
            for (auto const &peer_name : echo_peers_names_recovery) {
                if (find(echo_peers_names_optimistic.begin(), echo_peers_names_optimistic.end(), peer_name) != echo_peers_names_optimistic.end()) {
                    continue;
                }
                if (peer_name.compare(this->id) == 0) {
                    printf("%s <ECHO, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, echo_message.payload.message.c_str(), echo_message.payload.broadcast_id.c_str(), peer_name.c_str());
                    fflush(stdout);
                    handle_echo(std::move(echo_message), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
            }
        }

        // Q-ECHO Phase
        if (sent_q_echo[std::get<0>(key)]) {
            Payload payload(std::get<1>(key), std::get<2>(key), std::get<0>(key));
            MsgQEcho q_echo_message(id, payload);
            for (auto const &peer_name : echo_peers_names_recovery) {
                if (find(echo_peers_names_optimistic.begin(), echo_peers_names_optimistic.end(), peer_name) != echo_peers_names_optimistic.end()) {
                    continue;
                }
                if (peer_name == this->id) {
                    printf("%s <Q-ECHO, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, q_echo_message.payload.message.c_str(), q_echo_message.payload.broadcast_id.c_str(), this->id.c_str());
                    fflush(stdout);
                    handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(q_echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
            }
        }
    }).detach();

    if (msg.tag == SendTag::OPTIMISTIC && !sent_echo[msg.payload.broadcast_id]) {
        sent_echo[msg.payload.broadcast_id] = true;
        MsgEcho echo_message(id, msg.payload);
        for (auto const &peer_name : echo_peers_names_optimistic) {
            if (peer_name.compare(this->id) == 0) {
                printf("%s <ECHO, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, echo_message.payload.message.c_str(), echo_message.payload.broadcast_id.c_str(), peer_name.c_str());
                fflush(stdout);
                handle_echo(std::move(echo_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }
}

void OptimisticBRBHandlerNaive::handle_delivered(MsgDelivered &&msg, const PeerNet::conn_t &conn) {
    printf("%s <DELIVERED, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_delivered[key].insert(msg.sender);

    if (received_delivered[key].size() >= f + 1 &&
        delivered_messages.find(key) == delivered_messages.end()) {
        printf("%sMessage <%s, \"%s\", bid=%s> was delivered.%s\n", constants::K_GREEN, msg.payload.sender.c_str(),
               msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), constants::K_RESET);
        fflush(stdout);
        delivered_messages.insert(key);
    }
}

void OptimisticBRBHandlerNaive::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    printf("%s <ECHO, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_echos[key].insert(msg.sender);

    if (received_echos[key].size() >= ceil((n + f + 1) / 2.0) && !sent_q_echo[msg.payload.broadcast_id]) {
        sent_q_echo[msg.payload.broadcast_id] = true;
        MsgQEcho q_echo_message(id, msg.payload);
        if (recovery_mode) {
            for (auto const &peer_name : q_echo_peers_names_recovery) {
                if (peer_name == this->id) {
                    printf("%s <Q-ECHO, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, q_echo_message.payload.message.c_str(), q_echo_message.payload.broadcast_id.c_str(), this->id.c_str());
                    fflush(stdout);
                    handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(q_echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
            }
        } else {
            for (auto const &peer_name : q_echo_peers_names_optimistic) {
                if (peer_name == this->id) {
                    printf("%s <Q-ECHO, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, q_echo_message.payload.message.c_str(), q_echo_message.payload.broadcast_id.c_str(), this->id.c_str());
                    fflush(stdout);
                    handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                    continue;
                }
                this->SendMessage(q_echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
            }
        }
    }
}

void OptimisticBRBHandlerNaive::handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn) {
    printf("%s <Q-ECHO, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_q_echos[key].insert(msg.sender);

    if (received_q_echos[key].size() >= f + 1 && !sent_ready[msg.payload.broadcast_id]) {
        sent_ready[msg.payload.broadcast_id] = true;
        MsgReady ready_message(id, msg.payload);
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                printf("%s <READY, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, ready_message.payload.message.c_str(), ready_message.payload.broadcast_id.c_str(), this->id.c_str());
                fflush(stdout);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(ready_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }
}

void OptimisticBRBHandlerNaive::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    printf("%s <READY, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_readys[key].insert(msg.sender);

    if (received_readys[key].size() >= f + 1 && !sent_ready[msg.payload.broadcast_id]) {
        sent_ready[msg.payload.broadcast_id] = true;
        MsgReady ready_message(id, msg.payload);
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                printf("%s <READY, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, ready_message.payload.message.c_str(), ready_message.payload.broadcast_id.c_str(), this->id.c_str());
                fflush(stdout);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(ready_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }

    if (received_readys[key].size() >= 2 * f + 1 &&
        delivered_messages.find(key) == delivered_messages.end()) {
        printf("%sMessage <%s, \"%s\", bid=%s> was delivered.%s\n", constants::K_GREEN, msg.payload.sender.c_str(),
               msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), constants::K_RESET);
        fflush(stdout);
        delivered_messages.insert(key);
    }
}