#ifndef HANDLER_H
#define HANDLER_H

#include <map>
#include <random>

#include "message.h"
#include "salticidae/network.h"

using PeerNet = salticidae::PeerNetwork<uint8_t>;

using std::placeholders::_1;
using std::placeholders::_2;

struct Peer {
	std::string id;
	std::string address;
	int port;
};

using MsgKey = std::pair<std::string, std::string>;

class Handler {
  protected:
    std::string id;
	std::string address;
	int port;
	
	// This map does not contain this node, contains only its peers.
    std::map<std::string, salticidae::PeerId> name_to_peer;

	// (name, (address, port)) for all nodes.
	std::map<std::string, std::pair<std::string, std::string>> name_to_address;

	std::map<std::string, std::string> address_to_name;

	std::vector<std::string> nodes_names;
    
	bool is_byzantine;
    int f, n;
    
	salticidae::EventContext pec;
    PeerNet pnet;

	std::mt19937 gen{std::random_device{}()};
    std::bernoulli_distribution dist{0.5};
  public:
    Handler(std::string &id, std::string addr, int port, PeerNet::Config pconf,
            std::vector<Peer> peers, bool is_byzantine, int f);

    template <typename T>
    bool SendMessage(const T &message, const salticidae::PeerId &pid) {
        // TODO: Improve byzantine behavior, which should contain the following:
        // 1. Send message only to a subset of nodes (0 to N nodes).
        // 2. Send a different message to a subset of nodes (0 to N nodes).
        // Mostly applicable when the byzantine node is not the sender.
		// Still have to decide when to choose which.
		// TODO - https://github.com/cristianciacu1/optimistic_bracha/issues/1: move the logs for sending the message here.
        if (!is_byzantine) {
            return this->pnet.send_msg(message, pid);
        }
        if (dist(gen)) {
            return this->pnet.send_msg(message, pid);
        } else {
			if constexpr (std::is_same<T, MsgSend>::value) {
				Payload current_payload(message.payload.sender, "ATTACK!");
				MsgSend send_message(this->id, current_payload);
				return this->pnet.send_msg(send_message, pid);
			} else if constexpr (std::is_same<T, MsgEcho>::value) {
				Payload current_payload(message.payload.sender, "ATTACK!");
				MsgEcho echo_message(this->id, current_payload);
				return this->pnet.send_msg(echo_message, pid);
			} else if constexpr (std::is_same<T, MsgQEcho>::value) {
				Payload current_payload(message.payload.sender, "ATTACK!");
				MsgQEcho q_echo_message(this->id, current_payload);
				return this->pnet.send_msg(q_echo_message, pid);
			} else if constexpr (std::is_same<T, MsgReady>::value) {
				Payload current_payload(message.payload.sender, "ATTACK!");
				MsgReady ready_message(this->id, current_payload);
				return this->pnet.send_msg(ready_message, pid);
			}
		}
        return false;
    }
};

#endif // HANDLER_H