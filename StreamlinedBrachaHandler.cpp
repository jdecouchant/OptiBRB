#include "StreamlinedBrachaHandler.h"
#include "message.h"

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

    usleep(5000000);

    // TODO: Maybe the broadcast node should be set in the config file.
    if (id.find("node-0") != std::string::npos) {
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
    const std::string message = "My message.";
    Payload payload(id, message);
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
            printf("Sent SEND to %s.\n", peer_name.c_str());
            fflush(stdout);
            handle_send(std::move(msg), PeerNet::conn_t{});
            continue;
        }
        bool success =
            this->SendMessage(msg, (salticidae::PeerId)name_to_peer[peer_name]);
        if (success) {
            printf("Sent SEND to %s.\n", peer_name.c_str());
        } else {
            printf("FAILED to send SEND to %s.\n", peer_name.c_str());
        }
        fflush(stdout);
    }
}

void StreamlinedBrachaHandler::handle_send(MsgSend &&msg,
                                           const PeerNet::conn_t &conn) {
    printf("Received <SEND, %s> from %s.\n", msg.payload.message.c_str(), msg.sender.c_str());
    fflush(stdout);
    MsgEcho echo_message(id, msg.payload);

    // TODO: Based on the proof for consistency, I think the key should be based only on the sender. I think in this setup, per protocol instance, we only send one message.
    MsgKey key = {msg.payload.sender, msg.payload.message};

    if (!sent_echo[msg.payload.sender]) {
        sent_echo[msg.payload.sender] = true;
        for (auto const &peer_name : streamlined_echo_peers_names) {
            if (peer_name == this->id) {
                printf("Sent ECHO to %s.\n", this->id.c_str());
                fflush(stdout);
                handle_echo(std::move(echo_message), PeerNet::conn_t{});
                continue;
            }
            bool success = this->SendMessage(echo_message, (salticidae::PeerId)name_to_peer[peer_name]);
            if (success) {
                printf("Sent ECHO to %s.\n", peer_name.c_str());
            } else {
                printf("FAILED to send ECHO to %s.\n", peer_name.c_str());
            }
            fflush(stdout);
        }
    }
}

void StreamlinedBrachaHandler::handle_echo(MsgEcho &&msg,
                                           const PeerNet::conn_t &conn) {
    printf("Received <ECHO, %s> from %s.\n", msg.payload.message.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = {msg.payload.sender, msg.payload.message};
    received_echos[key].insert(msg.sender);

    if (received_echos[key].size() >= ceil((n + f + 1) / 2.0) && !sent_q_echo[msg.payload.sender]) {
        sent_q_echo[msg.payload.sender] = true;
        MsgQEcho q_echo_message(id, msg.payload);
        for (auto const &peer_name : streamlined_q_echo_peers_names) {
            if (peer_name == this->id) {
                printf("Sent Q-ECHO to %s.\n", this->id.c_str());
                fflush(stdout);
                handle_q_echo(std::move(q_echo_message), PeerNet::conn_t{});
                continue;
            }
            bool success = this->SendMessage(q_echo_message, (salticidae::PeerId)name_to_peer[peer_name]);
            if (success) {
                printf("Sent Q-ECHO to %s.\n", peer_name.c_str());
            } else {
                printf("FAILED to send Q-ECHO to %s.\n", peer_name.c_str());
            }
            fflush(stdout);
        }
    }
}

void StreamlinedBrachaHandler::handle_q_echo(MsgQEcho &&msg,
                                             const PeerNet::conn_t &conn) {
    printf("Received <Q-ECHO, %s> from %s.\n", msg.payload.message.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = {msg.payload.sender, msg.payload.message};
    received_q_echos[key].insert(msg.sender);

    if (received_q_echos[key].size() >= f + 1 && !sent_ready[msg.payload.sender]) {
        sent_ready[msg.payload.sender] = true;
        MsgReady ready_message(id, msg.payload);
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                printf("Sent READY to %s.\n", this->id.c_str());
                fflush(stdout);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            bool success = this->SendMessage(ready_message, (salticidae::PeerId)name_to_peer[peer_name]);
            if (success) {
                printf("Sent READY to %s.\n", peer_name.c_str());
            } else {
                printf("FAILED to send READY to %s.\n", peer_name.c_str());
            }
            fflush(stdout);
        }
    }
}

void StreamlinedBrachaHandler::handle_ready(MsgReady &&msg,
                                            const PeerNet::conn_t &conn) {
    printf("Received <READY, %s> from %s.\n", msg.payload.message.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = {msg.payload.sender, msg.payload.message};
    received_readys[key].insert(msg.sender);

    if (received_readys[key].size() >= f + 1 && !sent_ready[msg.payload.sender]) {
        sent_ready[msg.payload.sender] = true;
        MsgReady ready_message(id, msg.payload);
        for (auto const &peer_name : nodes_names) {
            if (peer_name == this->id) {
                printf("Sent READY to %s.\n", this->id.c_str());
                fflush(stdout);
                handle_ready(std::move(ready_message), PeerNet::conn_t{});
                continue;
            }
            bool success = this->SendMessage(ready_message, (salticidae::PeerId)name_to_peer[peer_name]);
            if (success) {
                printf("Sent READY to %s.\n", peer_name.c_str());
            } else {
                printf("FAILED to send READY to %s.\n", peer_name.c_str());
            }
            fflush(stdout);
        }
    }

    if (received_readys[key].size() >= 2 * f + 1 &&
        delivered_messages.find(key) == delivered_messages.end()) {
        printf("Message <%s, %s> was delivered.\n", msg.payload.sender.c_str(),
               msg.payload.message.c_str());
        fflush(stdout);
        delivered_messages.insert(key);
    }
}