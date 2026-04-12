#include "handler.h"
#include "message.h"
#include "constants.h"
#include "salticidae/netaddr.h"
#include "salticidae/network.h"
#include <cstdio>
#include <string>
#include <unistd.h>
#include <utility>

const uint8_t MsgSend::opcode;
const uint8_t MsgEcho::opcode;
const uint8_t MsgReady::opcode;
const uint8_t MsgQEcho::opcode;
const uint8_t MsgSendWithTag::opcode;
const uint8_t MsgDelivered::opcode;
const uint8_t MsgRecover_DEPRECATED::opcode;
const uint8_t MsgRecover::opcode;
const uint8_t MsgReport::opcode;

Handler::Handler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, ByzantineType byzantine_type, int f) : pnet(pec, pconf) {
    this->id = id;
    this->address = addr;
    this->port = port;
    this->byzantine_type = byzantine_type;
    this->f = f;
    this->n = peers.size() + 1;

    this->pnet.start();
    const std::string full_address = this->address + ":" + std::to_string(this->port);
    salticidae::NetAddr net_addr(full_address);
    this->pnet.listen(net_addr);
    printf("Started listening.\n");
    fflush(stdout);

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
    std::sort(this->nodes_names.begin(), this->nodes_names.end());
}

void Handler::log_recv(const char* type, const Payload& p, const std::string& from) {
    printf("%s <%s, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, type, p.message.c_str(), p.broadcast_id.c_str(), from.c_str());
    fflush(stdout);
}

void Handler::log_recv(const char* type, const std::string& tag, const Payload& p, const std::string& from) {
    printf("%s <%s, %s, \"%s\", bid=%s> from %s\n", constants::log::RECV_LOG, type, tag.c_str(), p.message.c_str(), p.broadcast_id.c_str(), from.c_str());
    fflush(stdout);
}

void Handler::log_recv_recover(const std::string& tag, const std::string& bid, const std::string& from) {
    printf("%s <%s, %s, bid=%s> from %s\n", constants::log::RECV_LOG, constants::msg_type::RECOVER_TYPE, tag.c_str(), bid.c_str(), from.c_str());
    fflush(stdout);
}

void Handler::log_send_self(const char* type, const Payload& p, const std::string& to) {
    printf("%s <%s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, type, p.message.c_str(), p.broadcast_id.c_str(), to.c_str());
    fflush(stdout);
}

void Handler::log_send_self(const char* type, const std::string& tag, const Payload& p, const std::string& to) {
    printf("%s <%s, %s, \"%s\", bid=%s> to %s\n", constants::log::SEND_LOG, type, tag.c_str(), p.message.c_str(), p.broadcast_id.c_str(), to.c_str());
    fflush(stdout);
}

// Log sending RECOVER to the process itself.
void Handler::log_send_self_recover(const std::string& tag, const std::string& bid, const std::string& to) {
    printf("%s <%s, %s, bid=%s> to %s\n", constants::log::SEND_LOG, constants::msg_type::RECOVER_TYPE, tag.c_str(), bid.c_str(), to.c_str());
    fflush(stdout);
}

void Handler::log_deliver(const Payload& p) {
    printf("%sMessage <%s, \"%s\", bid=%s> was delivered.%s\n", constants::K_GREEN, p.sender.c_str(), p.message.c_str(), p.broadcast_id.c_str(), constants::K_RESET);
    fflush(stdout);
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