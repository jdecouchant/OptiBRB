#include "BrachaHandler.h"
#include "salticidae/include/salticidae/network.h"

#include <cstdio>
#include <cmath>

using std::placeholders::_1;
using std::placeholders::_2;

BrachaHandler::BrachaHandler(std::string &id, salticidae::NetAddr my_addr, PeerNet::Config pconf, std::vector<std::string> peers, std::vector<std::string> peers_names, bool is_byzantine) : Handler(id, my_addr, pconf, peers, peers_names, is_byzantine) {
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_send, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_ready, this, _1, _2));

    n = peers.size() + 1;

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

void BrachaHandler::init_broadcast() {
    const std::string message = "My message.";
    Payload payload(id, message);
    MsgSend msg(id, payload);

    for (auto const& x : name_to_peer) {
        bool success = this->SendMessage(msg, (salticidae::PeerId) x.second);
        if (success) {
            printf("Sent SEND to %s.\n", x.first.c_str());
        } else {
            printf("FAILED to send SEND to %s.\n", x.first.c_str());
        }
        fflush(stdout);
    }
}

void BrachaHandler::handle_send(MsgSend &&msg, const PeerNet::conn_t &conn) {
    printf("Received SEND from %s.\n", msg.sender.c_str());
    fflush(stdout);
    MsgEcho echo_message(id, msg.payload);
    for (auto const& x : name_to_peer) {
        bool success = this->SendMessage(echo_message, x.second);
        if (success) {
            printf("Sent ECHO to %s.\n", x.first.c_str());
        } else {
            printf("FAILED to send ECHO to %s.\n", x.first.c_str());
        }
        fflush(stdout);
    }
    // Workaround for handling the fact that it does not send SEND to itself.
    received_echos[msg.payload].insert(id);
}

void BrachaHandler::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    printf("Received ECHO from %s.\n", msg.sender.c_str());
    fflush(stdout);

    received_echos[msg.payload].insert(msg.sender);

    if (received_echos[msg.payload].size() >= ceil((n + f + 1) / 2.0) && !sent_ready[msg.payload]) {
        MsgReady ready_message(id, msg.payload);
        for (auto const& x : name_to_peer) {
            bool success = this->SendMessage(ready_message, x.second);
            if (success) {
                printf("Sent READY to %s.\n", x.first.c_str());
            } else {
                printf("FAILED to send READY to %s.\n", x.first.c_str());
            }
            fflush(stdout);
        }
        sent_ready[msg.payload] = true;
    }
}

void BrachaHandler::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    printf("Received READY from %s.\n", msg.sender.c_str());
    fflush(stdout);

    received_readys[msg.payload].insert(msg.sender);
    received_readys[msg.payload].insert(id);

    if (received_readys[msg.payload].size() >= f + 1 && !sent_ready[msg.payload]) {
        MsgReady ready_message(id, msg.payload);
        for (auto const& x : name_to_peer) {
            bool success = this->SendMessage(ready_message, x.second);
            if (success) {
                printf("Sent READY to %s.\n", x.first.c_str());
            } else {
                printf("FAILED to send READY to %s.\n", x.first.c_str());
            }
            fflush(stdout);
        }
        sent_ready[msg.payload] = true;
    }

    if (received_readys[msg.payload].size() >= 2 * f + 1 && delivered_messages.find(msg.payload) == delivered_messages.end()) {
        printf("Message <%s, %s> was delivered.\n", msg.payload.sender.c_str(), msg.payload.message.c_str());
        fflush(stdout);
        delivered_messages.insert(msg.payload);
    }
}