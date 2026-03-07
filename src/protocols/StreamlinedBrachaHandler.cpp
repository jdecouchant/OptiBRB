#include "StreamlinedBrachaHandler.h"
#include "../message.h"
#include "../constants.h"

StreamlinedBrachaHandler::StreamlinedBrachaHandler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, bool is_byzantine, int f) : Handler(id, addr, port, pconf, peers, is_byzantine, f) {
    this->pnet.reg_handler(salticidae::generic_bind(
        &StreamlinedBrachaHandler::handle_send, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &StreamlinedBrachaHandler::handle_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &StreamlinedBrachaHandler::handle_q_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(
        &StreamlinedBrachaHandler::handle_ready, this, _1, _2));

    // Find the subset of nodes that this node should send ECHO and READY
    // messages to. The first approach is to take the first 2f+1 peers, based on
    // their names.
    for (int i = 0; i < 2 * f + 1; ++i) {
        streamlined_echo_peers_names.push_back(this->nodes_names[i]);
    }
    // Find the subset of nodes that this node should send Q-ECHO messages to.
    for (int i = 0; i < 3 * f + 1; ++i) {
        streamlined_q_echo_peers_names.push_back(this->nodes_names[i]);
    }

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

void StreamlinedBrachaHandler::init_broadcast() {
    const std::string message = constants::DEFAULT_MESSAGE;
    std::string broadcast_id = id + ":" + std::to_string(broadcast_counter++);
    Payload payload(id, message, broadcast_id);
    MsgSend msg(id, payload);

    // Find the subset of nodes this node should send SEND message to.
    // The subset must have Q + f nodes, where Q = ceil((n + f + 1) / 2.0).
    int Q = static_cast<int>(std::ceil((n + f + 1) / 2.0));
    int num_targets = Q + f;
    std::vector<std::string> send_peers(this->nodes_names.begin(),
    this->nodes_names.begin() + num_targets);

    // Send SEND message to the subset of nodes.
    for (auto const &peer_name : send_peers) {
        if (peer_name.compare(this->id) == 0) {
            printf("%s <%s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, constants::msg_type::SEND_TYPE, message.c_str(), broadcast_id.c_str(), peer_name.c_str());
            fflush(stdout);
            handle_send(std::move(msg), PeerNet::conn_t{});
            continue;
        }
        this->SendMessage(msg, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
    }
}

void StreamlinedBrachaHandler::handle_send(MsgSend &&msg,
                                           const PeerNet::conn_t &conn) {
    printf("%s <%s, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, constants::msg_type::SEND_TYPE, msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);
    MsgEcho echo_message(id, msg.payload);

    std::string bid = msg.payload.broadcast_id;
    if (!sent_echo[bid]) {
        sent_echo[bid] = true;
        for (auto const &peer_name : streamlined_echo_peers_names) {
            if (peer_name == this->id) {
                printf("%s <%s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, constants::msg_type::ECHO_TYPE, echo_message.payload.message.c_str(), bid.c_str(), this->id.c_str());
                fflush(stdout);
                handle_echo(std::move(echo_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }
}

void StreamlinedBrachaHandler::handle_echo(MsgEcho &&msg,
                                           const PeerNet::conn_t &conn) {
    printf("%s <%s, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, constants::msg_type::ECHO_TYPE, msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);

    std::string bid = msg.payload.broadcast_id;
    MsgKey key = std::make_tuple(bid, msg.payload.sender, msg.payload.message);
    received_echos[key].insert(msg.sender);

    if (received_echos[key].size() >= ceil((n + f + 1) / 2.0) && !sent_q_echo[bid]) {
        sent_q_echo[bid] = true;
        MsgQEcho q_echo_message(id, msg.payload);
        for (auto const &peer_name : streamlined_q_echo_peers_names) {
            if (peer_name == this->id) {
                printf("%s <%s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, constants::msg_type::Q_ECHO_TYPE, q_echo_message.payload.message.c_str(), bid.c_str(), this->id.c_str());
                fflush(stdout);
                handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(q_echo_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }
}

void StreamlinedBrachaHandler::handle_q_echo(MsgQEcho &&msg,
                                             const PeerNet::conn_t &conn) {
    printf("%s <%s, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, constants::msg_type::Q_ECHO_TYPE, msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);

    std::string bid = msg.payload.broadcast_id;
    MsgKey key = std::make_tuple(bid, msg.payload.sender, msg.payload.message);
    received_q_echos[key].insert(msg.sender);

    if (received_q_echos[key].size() >= f + 1 && !sent_ready[bid]) {
        sent_ready[bid] = true;
        MsgReady ready_message(id, msg.payload);
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                printf("%s <%s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, constants::msg_type::READY_TYPE, ready_message.payload.message.c_str(), bid.c_str(), this->id.c_str());
                fflush(stdout);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            this->SendMessage(ready_message, (salticidae::PeerId)name_to_peer[peer_name], peer_name);
        }
    }
}

void StreamlinedBrachaHandler::handle_ready(MsgReady &&msg,
                                            const PeerNet::conn_t &conn) {
    printf("%s <%s, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, constants::msg_type::READY_TYPE, msg.payload.message.c_str(), msg.payload.broadcast_id.c_str(), msg.sender.c_str());
    fflush(stdout);

    std::string bid = msg.payload.broadcast_id;
    MsgKey key = std::make_tuple(bid, msg.payload.sender, msg.payload.message);
    received_readys[key].insert(msg.sender);

    if (received_readys[key].size() >= f + 1 && !sent_ready[bid]) {
        sent_ready[bid] = true;
        MsgReady ready_message(id, msg.payload);
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                printf("%s <%s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, constants::msg_type::READY_TYPE, ready_message.payload.message.c_str(), bid.c_str(), this->id.c_str());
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
               msg.payload.message.c_str(), bid.c_str(), constants::K_RESET);
        fflush(stdout);
        delivered_messages.insert(key);
    }
}