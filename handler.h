#ifndef HANDLER_H
#define HANDLER_H

#include <map>
#include <random>

#include "message.h"
#include "salticidae/network.h"

using PeerNet = salticidae::PeerNetwork<uint8_t>;

class Handler {
private:
    std::mt19937 gen{std::random_device{}()};
    std::bernoulli_distribution dist{0.5};

protected:
    std::string id;
    std::vector<std::string> peers;
    salticidae::EventContext pec;
    PeerNet pnet;
    std::map<std::string, salticidae::PeerId> name_to_peer;
    bool is_byzantine;
    int f, n;

public:
    Handler(std::string &id, salticidae::NetAddr my_addr, PeerNet::Config pconf, std::vector<std::string> peers, std::vector<std::string> peers_names, bool is_byzantine, int f);

    template<typename T>
    bool SendMessage(const T &message, const salticidae::PeerId &pid) {
        if (!is_byzantine) {
            return this->pnet.send_msg(message, pid);
        }
        if (dist(gen)) {
            return this->pnet.send_msg(message, pid);
        }
        return false;
    }
};

#endif // HANDLER_H