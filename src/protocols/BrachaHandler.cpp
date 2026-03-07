#include "BrachaHandler.h"
#include "salticidae/network.h"

#include <cstdio>
#include <cmath>

BrachaHandler::BrachaHandler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, bool is_byzantine, int f) : Handler(id, addr, port, pconf, peers, is_byzantine, f) {
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_send, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_ready, this, _1, _2));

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

    for (auto &x : name_to_peer) {
        this->SendMessage(msg, (salticidae::PeerId) x.second, x.first);
    }

    handle_send(std::move(msg), PeerNet::conn_t{});
}

void BrachaHandler::handle_send(MsgSend &&msg, const PeerNet::conn_t &conn) {
    printf("[RECV] <SEND, \"%s\"> from %s\n", msg.payload.message.c_str(), msg.sender.c_str());
    fflush(stdout);
    MsgEcho echo_message(id, msg.payload);

    MsgKey key = {msg.payload.sender, msg.payload.message};
    {
        std::lock_guard<std::mutex> lock(state_mtx);
        received_echos[key].insert(id);
    }

    for (auto const& x : name_to_peer) {
        this->SendMessage(echo_message, x.second, x.first);
    }
}

void BrachaHandler::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    printf("[RECV] <ECHO, \"%s\"> from %s\n", msg.payload.message.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = {msg.payload.sender, msg.payload.message};
    {
        std::lock_guard<std::mutex> lock(state_mtx);
        received_echos[key].insert(msg.sender);
    }

    if (received_echos[key].size() >= ceil((n + f + 1) / 2.0) && !sent_ready[msg.payload.sender]) {
        sent_ready[msg.payload.sender] = true;
        {
            std::lock_guard<std::mutex> lock(state_mtx);
            received_readys[key].insert(id);
        }
        MsgReady ready_message(id, msg.payload);
        for (auto const& x : name_to_peer) {
            this->SendMessage(ready_message, x.second, x.first);
        }
    }
}

void BrachaHandler::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    printf("[RECV] <READY, \"%s\"> from %s\n", msg.payload.message.c_str(), msg.sender.c_str());
    fflush(stdout);

    MsgKey key = {msg.payload.sender, msg.payload.message};
    {
        std::lock_guard<std::mutex> lock(state_mtx);
        received_readys[key].insert(msg.sender);
    }
    
    if (received_readys[key].size() >= f + 1 && !sent_ready[msg.payload.sender]) {
        sent_ready[msg.payload.sender] = true;
        {
            std::lock_guard<std::mutex> lock(state_mtx);
            received_readys[key].insert(id);
        }
        MsgReady ready_message(id, msg.payload);
        for (auto const& x : name_to_peer) {
            this->SendMessage(ready_message, x.second, x.first);
        }
    }

    if (received_readys[key].size() >= 2 * f + 1 && delivered_messages.find(key) == delivered_messages.end()) {
        printf("%sMessage <%s, \"%s\"> was delivered.%s\n", KGREEN, msg.payload.sender.c_str(), msg.payload.message.c_str(), KRESET);
        fflush(stdout);
        {
            std::lock_guard<std::mutex> lock(state_mtx);
            delivered_messages.insert(key);
        }
    }
}