#ifndef HANDLER_H
#define HANDLER_H

#include <map>
#include <random>
#include <tuple>
#include <unordered_map>

#include "byzantine_type.h"
#include "constants.h"
#include "message.h"
#include "salticidae/network.h"
#include "utils.h"

#include "quill/Logger.h"
#include "quill/LogMacros.h"

using salticidae::bytearray_t;
using PeerNet = salticidae::PeerNetwork<uint8_t>;

using std::placeholders::_1;
using std::placeholders::_2;

using MsgKey = std::tuple<std::string, std::string, std::string, CommitteeInfo>;
using BrachaMsgKey = std::tuple<std::string, std::string, std::string>;

class Handler {
  private:
	template <typename T>
	static constexpr const char* get_message_type_name() {
		if constexpr (std::is_same_v<T, MsgSend>) {
			return constants::msg_type::SEND_TYPE;
		} else if constexpr (std::is_same_v<T, MsgEcho>) {
			return constants::msg_type::ECHO_TYPE;
		} else if constexpr (std::is_same_v<T, MsgReady>) {
			return constants::msg_type::READY_TYPE;
		} else if constexpr (std::is_same_v<T, MsgQEcho>) {
			return constants::msg_type::Q_ECHO_TYPE;
		} else if constexpr (std::is_same_v<T, MsgSendWithTag>) {
			return constants::msg_type::SEND_TYPE;  // Will be handled specially with tag info (see below)
		} else if constexpr (std::is_same_v<T, MsgDelivered>) {
			return constants::msg_type::DELIVERED_TYPE;
		} else if constexpr (std::is_same_v<T, MsgRecover_DEPRECATED>) {
			return constants::msg_type::RECOVER_TYPE;
		} else if constexpr (std::is_same_v<T, MsgRecover>) {
			return constants::msg_type::RECOVER_TYPE;
		} else {
			return constants::msg_type::UNKNOWN_TYPE;
		}
	}

	template <typename T>
    std::string format_message_tag(const T &message) const {
        if constexpr (std::is_same_v<T, MsgSendWithTag>) {
			std::string tag_str = "";
			switch (message.tag) {
				case SendTag::OPTIMISTIC: {
					tag_str = constants::TAG_OPTIMISTIC;
					break;
				}
				case SendTag::RECOVERY: {
					tag_str = constants::TAG_RECOVERY;
					break;
				}
				default: {
					tag_str = constants::TAG_OTHERS;
				}
			}
            return std::string(get_message_type_name<T>()) + ", " + tag_str;
        } else if constexpr (std::is_same_v<T, MsgRecover_DEPRECATED>) {
			std::string tag_str = "";
			switch (message.tag) {
				case RecoverTag_DEPRECATED::SEND_SET: {
					tag_str = constants::msg_type::SEND_TYPE;
					break;
				}
				case RecoverTag_DEPRECATED::ECHO_SET: {
					tag_str = constants::msg_type::ECHO_TYPE;
					break;
				}
				default: {
					tag_str = constants::TAG_OTHERS;
				}
			}
            return std::string(get_message_type_name<T>()) + ", " + tag_str;
		} else {
			return std::string(get_message_type_name<T>());
		}
    }
  protected:
    std::string id;
	std::string address;
	int port;

	int id_int;
    std::unordered_map<std::string, int> nodes_names_to_int;
	
	// This map does not contain this node, contains only its peers.
    std::unordered_map<std::string, salticidae::PeerId> name_to_peer;

	// (name, (address, port)) for all nodes.
	std::map<std::string, std::pair<std::string, int>> name_to_address;

	std::map<std::string, std::string> address_to_name;

	std::vector<std::string> nodes_names;
    
	ByzantineType byzantine_type;
	int f, n;
	uint64_t broadcast_counter = 0;

	salticidae::EventContext pec;
	PeerNet pnet;

	quill::Logger* logger;

	std::mt19937 gen{std::random_device{}()};
    std::bernoulli_distribution dist{0.5};
	const std::string malicious_message = constants::MALICIOUS_MESSAGE;
  public:
    Handler(std::string &id, std::string addr, int port, PeerNet::Config pconf,
            std::vector<optibrb::Peer> peers, ByzantineType byzantine_type, int f,
            std::vector<optibrb::Peer> clients = {});

	template<typename Msg, typename SelfHandler>
	void broadcast_to(const uint64_t committee, const Msg& msg, SelfHandler on_self) {
		broadcast_to(committee, isProcessInCommittee(committee, this->id_int), msg, on_self);
	}

	// Fast overload: caller passes a precomputed self_in_set flag, avoiding the
	// O(n) is_element_in_vector scan and the O(log n) std::map lookup that the
	// old signature paid on every broadcast.
	template<typename Msg, typename SelfHandler>
	void broadcast_to(const uint64_t committee, bool self_in_set, const Msg& msg, SelfHandler on_self) {
		// We assume that the processes ids have an integrer identifier (e.g., node-0) and nodes_names
		// is sorted numerically (i.e., node-2 < node-10), such that the string to int conversion holds.
		for (int i = 0; i < nodes_names.size(); ++i) {
			const auto& target = nodes_names[i];
			if (target == this->id) {
				continue;
			}

			// Target is not in the committee.
			if (!isProcessInCommittee(committee, i)) {
				continue;
			}
			
			auto it = name_to_peer.find(target);
			if (it == name_to_peer.end()) continue;
			this->SendMessage(msg, it->second, target);
		}
		if (self_in_set) {
			on_self(Msg(msg));
		}
	}

    template <typename T>
    void SendMessage(const T &message, const salticidae::PeerId &pid, const std::string &peer_name, bool is_recovery = false) {
        // TODO: Improve byzantine behavior, which should contain the following:
        // 1. Send message only to a subset of nodes (0 to N nodes).
        // 2. Send a different message to a subset of nodes (0 to N nodes).
        // Mostly applicable when the byzantine node is not the sender.
		// Still have to decide when to choose which.
		std::string msg_type = format_message_tag(message);
		bool success = false;
		if constexpr (std::is_same<T, MsgRecover_DEPRECATED>::value) {
			success = this->pnet.send_msg(message, pid);
			if (success) {
				LOG_DEBUG(this->logger, "{} <{}, bid={}> to {}", constants::log::SEND_LOG, msg_type, message.broadcast_id, peer_name);
			} else {
				LOG_DEBUG(this->logger, "{} <{}, bid={}> to {}", constants::log::FAIL_LOG, msg_type, message.broadcast_id, peer_name);
			}
			return;
		}

		std::string payload_message;
		std::string payload_broadcast_id;
		if constexpr (!std::is_same<T, MsgRecover_DEPRECATED>::value) {
			payload_message = message.payload.message;
			payload_broadcast_id = message.payload.broadcast_id;
		}

        switch (byzantine_type) {
            case ByzantineType::NONE:
                success = this->pnet.send_msg(message, pid);
                break;

            case ByzantineType::SILENT:
                LOG_DEBUG(this->logger, "[SILENT] Dropped <{}, bid={}> to {}", msg_type, payload_broadcast_id, peer_name);
                return;

            case ByzantineType::SLOW:
                success = this->pnet.send_msg(message, pid);
                break;

            case ByzantineType::EQUIVOCATE:
                if (dist(gen)) {
                    success = this->pnet.send_msg(message, pid);
                } else {
                    payload_message = malicious_message;
                    if constexpr (std::is_same<T, MsgSend>::value) {
                        Payload current_payload(message.payload.sender, malicious_message, message.payload.broadcast_id);
                        MsgSend send_message(this->id, current_payload);
                        success = this->pnet.send_msg(send_message, pid);
                    } else if constexpr (std::is_same<T, MsgSendWithTag>::value) {
                        Payload current_payload(message.payload.sender, malicious_message, message.payload.broadcast_id);
                        MsgSendWithTag send_message_with_tag(this->id, current_payload, message.tag);
                        success = this->pnet.send_msg(send_message_with_tag, pid);
                    } else if constexpr (std::is_same<T, MsgEcho>::value) {
                        Payload current_payload(message.payload.sender, malicious_message, message.payload.broadcast_id);
                        MsgEcho echo_message(this->id, current_payload);
                        success = this->pnet.send_msg(echo_message, pid);
                    } else if constexpr (std::is_same<T, MsgQEcho>::value) {
                        Payload current_payload(message.payload.sender, malicious_message, message.payload.broadcast_id);
                        MsgQEcho q_echo_message(this->id, current_payload);
                        success = this->pnet.send_msg(q_echo_message, pid);
                    } else if constexpr (std::is_same<T, MsgReady>::value) {
                        Payload current_payload(message.payload.sender, malicious_message, message.payload.broadcast_id);
                        MsgReady ready_message(this->id, current_payload);
                        success = this->pnet.send_msg(ready_message, pid);
                    } else if constexpr (std::is_same<T, MsgDelivered>::value) {
                        Payload current_payload(message.payload.sender, malicious_message, message.payload.broadcast_id);
                        MsgDelivered delivered_message(this->id, current_payload);
                        success = this->pnet.send_msg(delivered_message, pid);
                    } else if constexpr (std::is_same<T, MsgRecover>::value) {
                        Payload current_payload(message.payload.sender, malicious_message, message.payload.broadcast_id);
                        MsgRecover recover_message(this->id, current_payload, message.tag);
                        success = this->pnet.send_msg(recover_message, pid);
                    }
                }
                break;
        }
		if (success) {
            LOG_DEBUG(this->logger, "{} <{}, \"{}\", bid={}> to {}", constants::log::SEND_LOG, msg_type, payload_message, payload_broadcast_id, peer_name);
        } else {
            LOG_DEBUG(this->logger, "{} <{}, \"{}\", bid={}> to {}", constants::log::FAIL_LOG, msg_type, payload_message, payload_broadcast_id, peer_name);
        }
    }

	void log_recv(const char* type, const Payload& p, const std::string& from);
	void log_recv(const char* type, const std::string& tag, const Payload& p, const std::string& from);
	void log_recv_recover(const std::string& tag, const std::string& bid, const std::string& from);
	void log_send_self(const char* type, const Payload& p, const std::string& to);
	void log_send_self(const char* type, const std::string& tag, const Payload& p, const std::string& to);
	void log_send_self_recover(const std::string& tag, const std::string& bid, const std::string& to);
	void log_deliver(const Payload& p);

	std::string SendTagToString(SendTag st);
	std::string RecoverTag_DEPRECATEDToString(RecoverTag_DEPRECATED st);
	std::string RecoverTagToString(RecoverTag st);
};

#endif // HANDLER_H