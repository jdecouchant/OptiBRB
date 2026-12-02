#include "handler.h"
#include "message.h"
#include "constants.h"
#include "quill/LogMacros.h"
#include "salticidae/netaddr.h"
#include "salticidae/network.h"
#include <string>
#include <unistd.h>
#include <utility>
#include <algorithm>
#include <cstdlib>

#include "quill/Frontend.h"

const uint8_t MsgSend::opcode;
const uint8_t MsgEcho::opcode;
const uint8_t MsgReady::opcode;
const uint8_t MsgQEcho::opcode;
const uint8_t MsgSendWithTag::opcode;
const uint8_t MsgRecover_DEPRECATED::opcode;
const uint8_t MsgRecover::opcode;
const uint8_t MsgReport::opcode;
const uint8_t MsgDeliveredAck::opcode;

Handler::Handler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, ByzantineType byzantine_type, int f, std::vector<optibrb::Peer> clients, int trigger_threshold, int send_delay_ms, int slow_delay_ms) : pnet(pec, pconf) {
    this->id = id;
    this->address = addr;
    this->port = port;
    this->byzantine_type = byzantine_type;
    this->f = f;
    this->n = peers.size() + 1;
    this->trigger_threshold = trigger_threshold;
    this->send_delay_ms = send_delay_ms;
    this->slow_delay_ms = slow_delay_ms;
    this->byz_probability = g_byz_probability;

    this->pnet.start();
    const std::string full_address = this->address + ":" + std::to_string(this->port);
    salticidae::NetAddr net_addr(full_address);
    this->pnet.listen(net_addr);
    logger = quill::Frontend::get_logger("root");
    LOG_DEBUG(logger, "Started listening.");

    usleep(constants::STARTUP_DELAY_US);

    this->name_to_address[this->id] = std::make_pair(this->address, this->port);
    this->address_to_name[this->address] = this->id;
    this->nodes_names.push_back(this->id);
    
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
    std::sort(this->nodes_names.begin(), this->nodes_names.end(), [](const std::string& a, const std::string& b) {
        auto idx = [](const std::string& s) {
            auto pos = s.rfind('-');
            return pos == std::string::npos ? 0 : std::stoi(s.substr(pos + 1));
        };
        return idx(a) < idx(b);
    });

    const auto it_self = std::find(this->nodes_names.begin(), this->nodes_names.end(), id);
    this->id_int = std::distance(this->nodes_names.begin(), it_self);
    for (int i = 0; i < this->nodes_names.size(); ++i) {
        this->nodes_names_to_int[this->nodes_names[i]] = i;
    }

    // Register extra peers (e.g. client nodes) in the salticidae peer table so
    // their inbound connections are accepted, but do NOT add them to nodes_names
    // — they are not protocol participants.
    for (const auto& ep : clients) {
        const std::string ep_addr_str = ep.address + ":" + std::to_string(ep.port);
        salticidae::NetAddr ep_addr(ep_addr_str);
        salticidae::PeerId ep_id{ep_addr};
        this->pnet.add_peer(ep_id);
        this->pnet.set_peer_addr(ep_id, ep_addr);
        this->pnet.conn_peer(ep_id);
        this->client_peers_[ep.id] = ep_id;
    }

    if (const char* a = std::getenv("OPTIBRB_ACK_MS"); a && std::atoi(a) > 0 && !clients.empty()) {
        this->ack_interval_ms_ = std::atoi(a);
        this->ack_timer_ = std::make_unique<salticidae::TimerEvent>(pec, [this](salticidae::TimerEvent&) {
            this->flush_delivery_acks();
            this->ack_timer_->add(this->ack_interval_ms_ / 1000.0);
        });
        this->ack_timer_->add(this->ack_interval_ms_ / 1000.0);
        LOG_INFO(logger, "[FLOW] {} acks deliveries to {} clients every {} ms", this->id, clients.size(), this->ack_interval_ms_);
    }
}

void Handler::flush_delivery_acks() {
    if (this->byzantine_type != ByzantineType::NONE) {
        this->ack_dirty_.clear();
        return;
    }
    for (const auto& client : this->ack_dirty_) {
        auto it = this->client_peers_.find(client);
        if (it == this->client_peers_.end()) continue;
        MsgDeliveredAck ack(this->id, this->delivered_per_client_[client]);
        this->pnet.send_msg(ack, it->second);
    }
    this->ack_dirty_.clear();
}

void Handler::log_recv(const char* type, const Payload& p, const std::string& from) {
    LOG_DEBUG(logger, "{} <{}, \"{}\", bid={}> from {}", constants::log::RECV_LOG, type, p.message, p.broadcast_id, from);
}

void Handler::log_recv(const char* type, const std::string& tag, const Payload& p, const std::string& from) {
    LOG_DEBUG(logger, "{} <{}, {}, \"{}\", bid={}> from {}", constants::log::RECV_LOG, type, tag, p.message, p.broadcast_id, from);
}

void Handler::log_recv_recover(const std::string& tag, const std::string& bid, const std::string& from) {
    LOG_DEBUG(logger, "{} <{}, {}, bid={}> from {}", constants::log::RECV_LOG, constants::msg_type::RECOVER_TYPE, tag, bid, from);
}

void Handler::log_send_self(const char* type, const Payload& p, const std::string& to) {
    LOG_DEBUG(logger, "{} <{}, \"{}\", bid={}> to {}", constants::log::SEND_LOG, type, p.message, p.broadcast_id, to);
}

void Handler::log_send_self(const char* type, const std::string& tag, const Payload& p, const std::string& to) {
    LOG_DEBUG(logger, "{} <{}, {}, \"{}\", bid={}> to {}", constants::log::SEND_LOG, type, tag, p.message, p.broadcast_id, to);
}

// Log sending RECOVER to the process itself.
void Handler::log_send_self_recover(const std::string& tag, const std::string& bid, const std::string& to) {
    LOG_DEBUG(logger, "{} <{}, {}, bid={}> to {}", constants::log::SEND_LOG, constants::msg_type::RECOVER_TYPE, tag, bid, to);
}

void Handler::print_msg_load(int epoch) {
	if (Payload::compact_committees)
		LOG_INFO(logger, "[POOL_MISS] {} epoch {} misses={}", id, epoch, PoolStore::instance().misses());
	LOG_INFO(logger, "[MSG_LOAD] {} epoch {} send={} echo={} q_echo={} ready={} recover={} total={}",
	         id, epoch,
	         recv_msg_counts[RECV_SEND], recv_msg_counts[RECV_ECHO],
	         recv_msg_counts[RECV_Q_ECHO], recv_msg_counts[RECV_READY],
	         recv_msg_counts[RECV_RECOVER],
	         recv_msg_counts[RECV_SEND] + recv_msg_counts[RECV_ECHO] +
	         recv_msg_counts[RECV_Q_ECHO] + recv_msg_counts[RECV_READY] +
	         recv_msg_counts[RECV_RECOVER]);
}

void Handler::log_deliver(const Payload& p) {
    LOG_INFO(logger, "Message <{}, \"{}\", bid={}> was delivered.", p.sender, p.message, p.broadcast_id);
    if (this->ack_interval_ms_ > 0) {
        ++this->delivered_per_client_[p.sender];
        if (std::find(this->ack_dirty_.begin(), this->ack_dirty_.end(), p.sender) == this->ack_dirty_.end()) {
            this->ack_dirty_.push_back(p.sender);
        }
    }
}

std::string Handler::SendTagToString(SendTag st) {
    switch (st) {
        case SendTag::OPTIMISTIC: {
            return constants::TAG_OPTIMISTIC;
        }
        case SendTag::RECOVERY: {
            return constants::TAG_RECOVERY;
        }
        default: {
            return constants::TAG_OTHERS;
        }
    }
}

std::string Handler::RecoverTag_DEPRECATEDToString(RecoverTag_DEPRECATED rt) {
    switch (rt) {
        case RecoverTag_DEPRECATED::SEND_SET: {
            return constants::msg_type::SEND_TYPE;
        }
        case RecoverTag_DEPRECATED::ECHO_SET: {
            return constants::msg_type::ECHO_TYPE;
        }
        default: {
            return constants::TAG_OTHERS;
        }
    }
}

std::string Handler::RecoverTagToString(RecoverTag rt) {
    switch (rt) {
        case RecoverTag::RECOVERY: {
            return constants::TAG_RECOVERY;
        }
        default: {
            return constants::TAG_OTHERS;
        }
    }
}