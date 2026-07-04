#include "BrachaHandler.h"
#include "../constants.h"
#include "salticidae/network.h"
#include "quill/LogMacros.h"

#include <cmath>
#include <utility>

BrachaHandler::BrachaHandler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, ByzantineType byzantine_type, int f, std::vector<optibrb::Peer> clients, int trigger_threshold, int send_delay_ms, int slow_delay_ms) : Handler(id, addr, port, pconf, peers, byzantine_type, f, clients, trigger_threshold, send_delay_ms, slow_delay_ms) {
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_send, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_send_with_tag, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BrachaHandler::handle_ready, this, _1, _2));

    this->Q = ceil((n + f + 1) / 2.0);

    usleep(constants::STARTUP_DELAY_US);

    auto shutdown = [&](int) { pec.stop(); };
    salticidae::SigEvent ev_sigint(pec, shutdown);
    salticidae::SigEvent ev_sigterm(pec, shutdown);
    ev_sigint.add(SIGINT);
    ev_sigterm.add(SIGTERM);

    pec.dispatch();
}

void BrachaHandler::handle_send_with_tag(MsgSendWithTag &&msg, const PeerNet::conn_t &conn) {
    MsgSend plain(msg.sender, msg.payload);
    handle_send(std::move(plain), conn);
}

void BrachaHandler::handle_send(MsgSend &&msg, const PeerNet::conn_t &conn) {
    // handle_send_with_tag forwards its conn here, so a client SEND is
    // counted exactly once.
    count_recv(RECV_SEND, conn);
    log_recv(constants::msg_type::SEND_TYPE, msg.payload, msg.sender);

    const std::string& broadcast_id = msg.payload.broadcast_id;

    // Already-delivered guard: gc_epoch clears first_received_send_per_bid and
    // sent_ready for old bids, so without this an attacker (or a delayed legitimate
    // retransmit) could send a fresh SEND with a different payload for a delivered
    // bid and re-ignite the ECHO/READY cascade. delivered_bids is retained for
    // exactly this purpose.
    if (delivered_bids.count(broadcast_id)) {
        return;
    }

    const BrachaMsgKey key = std::make_tuple(broadcast_id, msg.payload.sender, msg.payload.message);

    // Other SEND messages with an already seen broadcast id should be ignored.
    // They are likely coming from a byzantine process.
    const bool NOT_first_received_SEND_for_bid = this->first_received_send_per_bid.find(broadcast_id) != this->first_received_send_per_bid.end();
    if (NOT_first_received_SEND_for_bid) {
        LOG_DEBUG(this->logger, "Received another SEND message with payload: {} for the same broadcast id: {}.", msg.payload.message, broadcast_id);

        // TODO: should record equivocation if the payload is also different.
        return;
    }
    
    // Store the first SEND message received per broadcast instance.
    this->first_received_send_per_bid[broadcast_id] = key;

    // Record the time when the first SEND for this broadcast_id is received.
    this->send_receive_time[broadcast_id] = std::chrono::steady_clock::now();

    MsgEcho echo_message(id, msg.payload);
    uint64_t all_processes = ((uint64_t{1} << this->n) - 1) << (64 - this->n);
    broadcast_to(all_processes, true, echo_message, [this](MsgEcho m) {
        log_send_self(constants::msg_type::ECHO_TYPE,
            m.payload,
            this->id);
        handle_echo(std::move(m), PeerNet::conn_t{});
    });
}

void BrachaHandler::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    count_recv(RECV_ECHO, conn);
    log_recv(constants::msg_type::ECHO_TYPE, msg.payload, msg.sender);

    // Already-delivered guard: see handle_send. Stops a post-GC ECHO flood
    // from re-triggering READY broadcasts.
    if (delivered_bids.count(msg.payload.broadcast_id)) {
        return;
    }

    BrachaMsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_echos[key].insert(msg.sender);

    const bool echo_quorum_was_met_for_bid = received_echos[key].size() >= this->Q;
    const bool NOT_sent_ready_for_bid = !sent_ready[msg.payload.broadcast_id];
    if (echo_quorum_was_met_for_bid && NOT_sent_ready_for_bid) {
        sent_ready[msg.payload.broadcast_id] = true;
        MsgReady ready_message(id, msg.payload);
        uint64_t all_processes = ((uint64_t{1} << this->n) - 1) << (64 - this->n);
        broadcast_to(all_processes, true, ready_message, [this](MsgReady m) {
            log_send_self(constants::msg_type::READY_TYPE,
                m.payload,
                this->id);
            handle_ready(std::move(m), PeerNet::conn_t{});
        });
    }
}

void BrachaHandler::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    count_recv(RECV_READY, conn);
    log_recv(constants::msg_type::READY_TYPE, msg.payload, msg.sender);

    BrachaMsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_readys[key].insert(msg.sender);

    const bool ready_amplification_quorum_was_met_for_bid = received_readys[key].size() >= f + 1;
    const bool NOT_sent_ready_for_bid = !sent_ready[msg.payload.broadcast_id];
    if (ready_amplification_quorum_was_met_for_bid && NOT_sent_ready_for_bid) {
        sent_ready[msg.payload.broadcast_id] = true;
        MsgReady ready_message(id, msg.payload);
        uint64_t all_processes = ((uint64_t{1} << this->n) - 1) << (64 - this->n);
        broadcast_to(all_processes, true, ready_message, [this](MsgReady m) {
            log_send_self(constants::msg_type::READY_TYPE,
                m.payload,
                this->id);
            handle_ready(std::move(m), PeerNet::conn_t{});
        });
    }

    const bool ready_quorum_was_met_for_bid = received_readys[key].size() >= 2 * f + 1;
    // Per-bid dedup (not per-key): once we've delivered any payload for this bid,
    // do not deliver a different one. delivered_bids is retained across gc_epoch.
    const bool NOT_delivered_bid = delivered_bids.find(msg.payload.broadcast_id) == delivered_bids.end();
    if (ready_quorum_was_met_for_bid && NOT_delivered_bid) {
        log_deliver(msg.payload);
        delivered_messages.insert(key);
        delivered_bids.insert(msg.payload.broadcast_id);

        const int epoch = static_cast<int>(delivered_messages.size() - 1) / this->trigger_threshold;
        const std::string& broadcast_id = msg.payload.broadcast_id;
        epoch_to_bids[epoch].push_back(broadcast_id);

        // Compute and store the latency for this payload.
        this->print_latency_for_bid(broadcast_id, epoch);

        if (delivered_messages.size() % this->trigger_threshold == 0) {
            print_epoch_latency(this->logger, this->id, epoch, epoch_to_bids, bid_to_latency, this->trigger_threshold);
            print_msg_load(epoch);

            // Per-epoch GC: drop per-bid state to keep maps from growing
            // unboundedly under sustained load. Mirrors OptiBRB::gc_epoch.
            // for (const auto& bid : epoch_to_bids[epoch]) {
            //     auto fs_it = first_received_send_per_bid.find(bid);
            //     if (fs_it != first_received_send_per_bid.end()) {
            //         const BrachaMsgKey& k = fs_it->second;
            //         received_echos.erase(k);
            //         received_readys.erase(k);
            //         first_received_send_per_bid.erase(fs_it);
            //     }
            //     sent_ready.erase(bid);
            //     send_receive_time.erase(bid);
            //     bid_to_latency.erase(bid);
            // }
            // epoch_to_bids.erase(epoch);
        }
    }
}

void BrachaHandler::print_latency_for_bid(const std::string& broadcast_id, const int epoch) {
    auto it = send_receive_time.find(broadcast_id);
    if (it != send_receive_time.end()) {
        auto elapsed = std::chrono::steady_clock::now() - it->second;
        const double latency_ms = std::chrono::duration<double, std::milli>(elapsed).count();
        bid_to_latency[broadcast_id] = latency_ms;
        LOG_INFO(this->logger, "[LATENCY] {} epoch {} bid={} latency={:.2f} ms", id, epoch, broadcast_id, latency_ms);
    }
}