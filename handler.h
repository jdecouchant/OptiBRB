#ifndef HANDLER_H
#define HANDLER_H

#include <map>

#include "salticidae/network.h"

using PeerNet = salticidae::PeerNetwork<uint8_t>;

class Handler {
protected:
    std::string id;
    std::vector<std::string> peers;
    salticidae::EventContext pec;
    PeerNet pnet;
    std::map<std::string, salticidae::PeerId> name_to_peer;

public:
    Handler(std::string &id, salticidae::NetAddr my_addr, PeerNet::Config pconf, std::vector<std::string> peers, std::vector<std::string> peers_names);
};

#endif // HANDLER_H