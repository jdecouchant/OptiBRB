#include "handler.h"
#include "message.h"
#include "salticidae/include/salticidae/netaddr.h"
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
const uint8_t MsgRecover::opcode;

Handler::Handler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, bool is_byzantine, int f) : pnet(pec, pconf) {
    this->id = id;
    this->address = addr;
    this->port = port;
    this->is_byzantine = is_byzantine;
    this->f = f;
    this->n = peers.size() + 1;

    this->pnet.start();
    const std::string full_address = this->address + ":" + std::to_string(this->port);
    salticidae::NetAddr net_addr(full_address);
    this->pnet.listen(net_addr);
    printf("Started listening.\n");
    fflush(stdout);

    usleep(5000000);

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

std::string Handler::SendTagToString(SendTag st) {
    switch (st) {
        case SendTag::OPTIMISTIC: {
            return "Q";
        }
        case SendTag::RECOVERY: {
            return "Q'";
        }
        default: {
            return "Π";
        }
    }
}

std::string Handler::RecoverTagToString(RecoverTag rt) {
    switch (rt) {
        case RecoverTag::SEND_SET: {
            return "SEND";
        }
        case RecoverTag::ECHO_SET: {
            return "ECHO";
        }
        default: {
            return "Π";
        }
    }
}