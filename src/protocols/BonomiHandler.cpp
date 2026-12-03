#include "BonomiHandler.h"
#include "../constants.h"
#include "salticidae/network.h"
#include "quill/LogMacros.h"

#include <algorithm>
#include <cmath>
#include <utility>

BonomiHandler::BonomiHandler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, ByzantineType byzantine_type, int f, std::vector<optibrb::Peer> clients, int trigger_threshold, int send_delay_ms, int slow_delay_ms) : Handler(id, addr, port, pconf, peers, byzantine_type, f, clients, trigger_threshold, send_delay_ms, slow_delay_ms) {
    this->pnet.reg_handler(salticidae::generic_bind(&BonomiHandler::handle_send, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BonomiHandler::handle_send_with_tag, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BonomiHandler::handle_echo, this, _1, _2));
    this->pnet.reg_handler(salticidae::generic_bind(&BonomiHandler::handle_ready, this, _1, _2));

    this->Q = ceil((n + f + 1) / 2.0);
    const auto it_self = std::find(this->nodes_names.begin(), this->nodes_names.end(), id);
    const long replica_id = std::distance(this->nodes_names.begin(), it_self);
    this->id_int = replica_id;

    // delivered_bids grows by one entry per delivered bid on every replica in
    // lockstep; pre-size it for the run so all replicas don't rehash it at
    // the same instant (16 epochs of headroom, same sizing as OptiBRB).
    delivered_bids.reserve(static_cast<size_t>(16) * trigger_threshold);

    usleep(constants::STARTUP_DELAY_US);

    auto shutdown = [&](int) { pec.stop(); };
    salticidae::SigEvent ev_sigint(pec, shutdown);
    salticidae::SigEvent ev_sigterm(pec, shutdown);
    ev_sigint.add(SIGINT);
    ev_sigterm.add(SIGTERM);

    pec.dispatch();
}

void BonomiHandler::handle_send_with_tag(MsgSendWithTag &&msg, const PeerNet::conn_t &conn) {
    MsgSend plain(msg.sender, msg.payload);
    handle_send(std::move(plain), conn);
}

void BonomiHandler::handle_send(MsgSend &&msg, const PeerNet::conn_t &conn) {
    const std::string& sender_name = msg.payload.sender;
    const int sender_idx = std::stoi(sender_name.substr(sender_name.find_last_of('-') + 1)) % this->n;
    const int ring_offset = ((this->id_int - sender_idx) % this->n + this->n) % this->n;
    const bool in_echo_committee = ring_offset >= 1 && ring_offset <= this->Q + this->f;
    if (!in_echo_committee) {
        return;
    }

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
        return;
    }
    
    // Store the first SEND message received per broadcast instance.
    this->first_received_send_per_bid[broadcast_id] = key;

    // Record the time when the first SEND for this broadcast_id is received.
    this->send_receive_time[broadcast_id] = std::chrono::steady_clock::now();

    uint64_t echo_committee = 0;
    const int num_echo_targets = std::min(3 * this->f + 1, this->n);
    for (int k = 1; k <= num_echo_targets; ++k) {
        echo_committee |= uint64_t{1} << (63 - ((sender_idx + k) % this->n));
    }

    MsgEcho echo_message(id, msg.payload);
    broadcast_to(echo_committee, echo_message, [this](MsgEcho m) {
        log_send_self(constants::msg_type::ECHO_TYPE,
            m.payload,
            this->id);
        handle_echo(std::move(m), PeerNet::conn_t{});
    });
}

void BonomiHandler::handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn) {
    count_recv(RECV_ECHO, conn);
    log_recv(constants::msg_type::ECHO_TYPE, msg.payload, msg.sender);

    if (delivered_bids.count(msg.payload.broadcast_id)) {
        return;
    }

    BrachaMsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_echos[key].insert(msg.sender);

    const bool echo_quorum_was_met_for_bid = received_echos[key].size() >= this->Q;
    const bool sent_ready_for_bid = sent_ready[msg.payload.broadcast_id];
    if (echo_quorum_was_met_for_bid && !sent_ready_for_bid) {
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

void BonomiHandler::handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn) {
    count_recv(RECV_READY, conn);
    log_recv(constants::msg_type::READY_TYPE, msg.payload, msg.sender);

    // Already-delivered guard (mirrors handle_send/handle_echo). Required for
    // the per-bid GC at delivery below: without it, the READYs still in
    // flight after delivery would re-create the just-erased received_readys
    // entry and, with sent_ready erased, could re-trigger the amplification
    // broadcast for a bid that is already done.
    if (delivered_bids.count(msg.payload.broadcast_id)) {
        return;
    }

    BrachaMsgKey key = std::make_tuple(msg.payload.broadcast_id, msg.payload.sender, msg.payload.message);
    received_readys[key].insert(msg.sender);

    const std::string& sender_name = msg.payload.sender;
    const int sender_idx = std::stoi(sender_name.substr(sender_name.find_last_of('-') + 1)) % this->n;
    const int ring_offset = ((this->id_int - sender_idx) % this->n + this->n) % this->n;
    const bool in_ready_committee = ring_offset >= 1 && ring_offset <= 3 * this->f + 1;

    const bool ready_amplification_quorum_was_met_for_bid = received_readys[key].size() >= f + 1;
    const bool sent_ready_for_bid = sent_ready[msg.payload.broadcast_id];
    if (in_ready_committee && ready_amplification_quorum_was_met_for_bid && !sent_ready_for_bid) {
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
    // The early delivered_bids guard above makes re-delivery impossible here;
    // delivered_bids is retained for the process's lifetime for that purpose.
    if (ready_quorum_was_met_for_bid) {
        log_deliver(msg.payload);
        ++delivered_count_;
        delivered_bids.insert(msg.payload.broadcast_id);

        const int epoch = static_cast<int>((delivered_count_ - 1) / this->trigger_threshold);
        const std::string& broadcast_id = msg.payload.broadcast_id;

        // Reads send_receive_time, so it must run before the GC below.
        this->print_latency_for_bid(broadcast_id, epoch);

        // Per-bid GC: this bid is done — drop its protocol state so these
        // maps stay backlog-sized instead of growing for the run's lifetime
        // (tree lookups against millions of tuple-of-strings keys on every
        // received message). Mirrors OptiBRB::release_bid_protocol_state.
        // Under equivocation a different-content key could survive; the
        // delivered_bids guard drops all late traffic for the bid anyway.
        received_echos.erase(key);
        received_readys.erase(key);
        first_received_send_per_bid.erase(broadcast_id);
        send_receive_time.erase(broadcast_id);
        sent_ready.erase(broadcast_id);

        if (delivered_count_ % this->trigger_threshold == 0) {
            LOG_INFO(this->logger, "[LATENCY] {} epoch {}: avg delivery latency = {:.2f} ms ({} messages)",
                     this->id, epoch, epoch_latency_sum_ / this->trigger_threshold, this->trigger_threshold);
            epoch_latency_sum_ = 0.0;
            print_msg_load(epoch);
        }
    }
}

void BonomiHandler::print_latency_for_bid(const std::string& broadcast_id, const int epoch) {
    auto it = send_receive_time.find(broadcast_id);
    if (it != send_receive_time.end()) {
        auto elapsed = std::chrono::steady_clock::now() - it->second;
        const double latency_ms = std::chrono::duration<double, std::milli>(elapsed).count();
        epoch_latency_sum_ += latency_ms;
        if (bid_latency_log_enabled())
            LOG_INFO(this->logger, "[LATENCY] {} epoch {} bid={} latency={:.2f} ms", id, epoch, broadcast_id, latency_ms);
    }
}