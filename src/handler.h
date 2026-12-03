#ifndef HANDLER_H
#define HANDLER_H

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <string>
#include <map>
#include <memory>
#include <random>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "byzantine_type.h"
#include "constants.h"
#include "message.h"
#include "salticidae/event.h"
#include "salticidae/network.h"
#include "utils.h"

#include "quill/Logger.h"
#include "quill/LogMacros.h"

using salticidae::bytearray_t;
using PeerNet = salticidae::PeerNetwork<uint8_t>;

using std::placeholders::_1;
using std::placeholders::_2;

// Diagnostics: OPTIBRB_NO_BID_LATENCY_LOG=1 drops the per-broadcast
// "[LATENCY] ... bid=... latency=..." line in every protocol. The analysis
// measures latency from client timestamps; that line is only its fallback.
inline bool bid_latency_log_enabled() {
    static const bool on = [] {
        const char* v = std::getenv("OPTIBRB_NO_BID_LATENCY_LOG");
        return !(v && std::string(v) == "1");
    }();
    return on;
}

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

	// Send `message` to `pid` after `delay_ms` milliseconds without blocking the
	// event loop. When delay_ms == 0 the send is immediate (fast path).
	// The timer keeps itself alive via pending_send_timers and erases itself after
	// firing, so callers need not manage its lifetime.
	template <typename T>
	void schedule_delayed_send(const T& message, const salticidae::PeerId& pid,
	                           const std::string& msg_type,
	                           const std::string& payload_message,
	                           const std::string& payload_broadcast_id,
	                           const std::string& peer_name,
	                           int delay_ms) {
		if (delay_ms <= 0) {
			bool success = this->pnet.send_msg(message, pid);
			if (success)
				LOG_DEBUG(this->logger, "{} <{}, \"{}\", bid={}> to {}",
				          constants::log::SEND_LOG, msg_type, payload_message, payload_broadcast_id, peer_name);
			else
				LOG_DEBUG(this->logger, "{} <{}, \"{}\", bid={}> to {}",
				          constants::log::FAIL_LOG, msg_type, payload_message, payload_broadcast_id, peer_name);
			return;
		}

		T msg_copy = message;
		auto timer = std::make_unique<salticidae::TimerEvent>(
		    pec, [](salticidae::TimerEvent&) {});
		auto* raw = timer.get();
		pending_send_timers.emplace(raw, std::move(timer));

		raw->set_callback([this, msg_copy, pid, msg_type, payload_message,
		                   payload_broadcast_id, peer_name, raw](salticidae::TimerEvent&) {
			bool success = this->pnet.send_msg(msg_copy, pid);
			if (success)
				LOG_DEBUG(this->logger, "{} <{}, \"{}\", bid={}> to {}",
				          constants::log::SEND_LOG, msg_type, payload_message, payload_broadcast_id, peer_name);
			else
				LOG_DEBUG(this->logger, "{} <{}, \"{}\", bid={}> to {}",
				          constants::log::FAIL_LOG, msg_type, payload_message, payload_broadcast_id, peer_name);
			// O(1) removal: with tens of thousands of in-flight delayed sends
			// (slow/pdelay attackers) the former vector scan was quadratic and
			// made the attacker far slower than its configured delay.
			this->pending_send_timers.erase(raw);
		});
		raw->add(delay_ms / 1000.0);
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
	int trigger_threshold;
	uint64_t broadcast_counter = 0;

	// Outgoing-message delay (milliseconds).
	// send_delay_ms applies to all honest sends; slow_delay_ms overrides it for
	// ByzantineType::SLOW nodes (derived from the "slow:NNN" CLI argument).
	int send_delay_ms = 0;
	int slow_delay_ms = 0;
	std::unordered_map<salticidae::TimerEvent*, std::unique_ptr<salticidae::TimerEvent>> pending_send_timers;

	salticidae::EventContext pec;
	PeerNet pnet;

	quill::Logger* logger;

	std::mt19937 gen{std::random_device{}()};
    std::bernoulli_distribution dist{0.5};
    std::uniform_real_distribution<double> unif{0.0, 1.0};
  public:
    double byz_probability = 0.0;   // P of pdelay/pomit, set from argv[3]
  protected:
	const std::string malicious_message = constants::MALICIOUS_MESSAGE;

	// Per-type counters of protocol messages received over the network.
	// Self-callbacks from broadcast_to pass a null conn and are excluded:
	// the counters measure network load, not processing load.
	enum RecvMsgIdx { RECV_SEND = 0, RECV_ECHO, RECV_Q_ECHO, RECV_READY, RECV_RECOVER, RECV_MSG_TYPES };
	uint64_t recv_msg_counts[RECV_MSG_TYPES] = {0};

	void count_recv(RecvMsgIdx idx, const PeerNet::conn_t& conn) {
		if (conn) recv_msg_counts[idx]++;
	}

	// One INFO line with the cumulative counts, emitted at epoch boundaries.
	// Cumulative (not per-epoch deltas) so a truncated log line costs one
	// data point instead of corrupting the rest of the series.
	void print_msg_load(int epoch);

	// Client flow control (OPTIBRB_ACK_MS > 0): every ack interval, send each
	// client whose count changed the cumulative number of its broadcasts this
	// replica delivered (MsgDeliveredAck). Counted in log_deliver, which all
	// three protocols call, so baselines get identical feedback. Only replicas
	// that are currently honest ack (attackers stay silent on this channel).
	int ack_interval_ms_ = 0;
	std::unordered_map<std::string, salticidae::PeerId> client_peers_;
	std::unordered_map<std::string, uint64_t> delivered_per_client_;
	std::vector<std::string> ack_dirty_;
	std::unique_ptr<salticidae::TimerEvent> ack_timer_;
	void flush_delivery_acks();
  public:
    Handler(std::string &id, std::string addr, int port, PeerNet::Config pconf,
            std::vector<optibrb::Peer> peers, ByzantineType byzantine_type, int f,
            std::vector<optibrb::Peer> clients = {}, int trigger_threshold = constants::TRIGGER_CONSENSUS_THRESHOLD,
            int send_delay_ms = 0, int slow_delay_ms = 0);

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

    // Victims of a SELECTIVE attacker: replica names "node-<i>". Either a fixed
    // set, OPTIBRB_VICTIMS="4,5,6", or rotating sets, OPTIBRB_VICTIM_SETS=
    // "4,5,6;7,8,9;10,11,12" with OPTIBRB_VICTIM_ROTATE_S seconds per set
    // (wall clock, so all attackers rotate together). Parsed once.
    static std::unordered_set<std::string> parse_victim_list(const std::string& s) {
        std::unordered_set<std::string> v;
        size_t pos = 0;
        while (pos < s.size()) {
            size_t c = s.find(',', pos);
            std::string tok = s.substr(pos, c == std::string::npos ? std::string::npos : c - pos);
            if (!tok.empty()) v.insert("node-" + tok);
            if (c == std::string::npos) break;
            pos = c + 1;
        }
        return v;
    }

    static bool is_selective_victim(const std::string& peer_name) {
        static const std::vector<std::unordered_set<std::string>> sets = [] {
            std::vector<std::unordered_set<std::string>> out;
            const char* rs = std::getenv("OPTIBRB_VICTIM_SETS");
            if (rs && *rs) {
                std::string s = rs;
                size_t pos = 0;
                while (pos <= s.size()) {
                    size_t c = s.find(';', pos);
                    out.push_back(parse_victim_list(s.substr(pos, c == std::string::npos ? std::string::npos : c - pos)));
                    if (c == std::string::npos) break;
                    pos = c + 1;
                }
            } else {
                const char* e = std::getenv("OPTIBRB_VICTIMS");
                out.push_back(parse_victim_list(e ? e : ""));
            }
            return out;
        }();
        static const long rotate_s = [] {
            const char* e = std::getenv("OPTIBRB_VICTIM_ROTATE_S");
            return e ? std::atol(e) : 0L;
        }();
        size_t idx = 0;
        if (sets.size() > 1 && rotate_s > 0) {
            const long now = std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();
            idx = static_cast<size_t>((now / rotate_s) % static_cast<long>(sets.size()));
        }
        return sets[idx].count(peer_name) > 0;
    }

    template <typename T>
    void SendMessage(const T &message, const salticidae::PeerId &pid, const std::string &peer_name, bool is_recovery = false) {
		std::string msg_type = format_message_tag(message);

		// Legacy path: no delay, no Byzantine logic.
		if constexpr (std::is_same<T, MsgRecover_DEPRECATED>::value) {
			bool success = this->pnet.send_msg(message, pid);
			if (success)
				LOG_DEBUG(this->logger, "{} <{}, bid={}> to {}", constants::log::SEND_LOG, msg_type, message.broadcast_id, peer_name);
			else
				LOG_DEBUG(this->logger, "{} <{}, bid={}> to {}", constants::log::FAIL_LOG, msg_type, message.broadcast_id, peer_name);
			return;
		}

		const std::string payload_message = message.payload.message;
		const std::string payload_broadcast_id = message.payload.broadcast_id;

        switch (byzantine_type) {
            case ByzantineType::NONE:
                schedule_delayed_send(message, pid, msg_type, payload_message, payload_broadcast_id, peer_name, send_delay_ms);
                break;

            case ByzantineType::SILENT:
                LOG_DEBUG(this->logger, "[SILENT] Dropped <{}, bid={}> to {}", msg_type, payload_broadcast_id, peer_name);
                break;

            case ByzantineType::SLOW:
                schedule_delayed_send(message, pid, msg_type, payload_message, payload_broadcast_id, peer_name, slow_delay_ms);
                break;

            case ByzantineType::PDELAY:
                schedule_delayed_send(message, pid, msg_type, payload_message, payload_broadcast_id, peer_name,
                                      unif(gen) < byz_probability ? slow_delay_ms : send_delay_ms);
                break;

            case ByzantineType::POMIT:
                if (unif(gen) < byz_probability) {
                    LOG_DEBUG(this->logger, "[POMIT] Dropped <{}, bid={}> to {}", msg_type, payload_broadcast_id, peer_name);
                } else {
                    schedule_delayed_send(message, pid, msg_type, payload_message, payload_broadcast_id, peer_name, send_delay_ms);
                }
                break;

            case ByzantineType::SELECTIVE:
                if (is_selective_victim(peer_name) && unif(gen) < byz_probability) {
                    LOG_DEBUG(this->logger, "[SELECTIVE] Dropped <{}, bid={}> to {}", msg_type, payload_broadcast_id, peer_name);
                } else {
                    schedule_delayed_send(message, pid, msg_type, payload_message, payload_broadcast_id, peer_name, send_delay_ms);
                }
                break;

            case ByzantineType::EQUIVOCATE:
                if (dist(gen)) {
                    schedule_delayed_send(message, pid, msg_type, payload_message, payload_broadcast_id, peer_name, send_delay_ms);
                } else {
                    Payload mp(message.payload.sender, malicious_message, payload_broadcast_id);
                    if constexpr (std::is_same<T, MsgSend>::value) {
                        MsgSend m(this->id, mp);
                        schedule_delayed_send(m, pid, msg_type, malicious_message, payload_broadcast_id, peer_name, send_delay_ms);
                    } else if constexpr (std::is_same<T, MsgSendWithTag>::value) {
                        MsgSendWithTag m(this->id, mp, message.tag);
                        schedule_delayed_send(m, pid, msg_type, malicious_message, payload_broadcast_id, peer_name, send_delay_ms);
                    } else if constexpr (std::is_same<T, MsgEcho>::value) {
                        MsgEcho m(this->id, mp);
                        schedule_delayed_send(m, pid, msg_type, malicious_message, payload_broadcast_id, peer_name, send_delay_ms);
                    } else if constexpr (std::is_same<T, MsgQEcho>::value) {
                        MsgQEcho m(this->id, mp);
                        schedule_delayed_send(m, pid, msg_type, malicious_message, payload_broadcast_id, peer_name, send_delay_ms);
                    } else if constexpr (std::is_same<T, MsgReady>::value) {
                        MsgReady m(this->id, mp);
                        schedule_delayed_send(m, pid, msg_type, malicious_message, payload_broadcast_id, peer_name, send_delay_ms);
                    } else if constexpr (std::is_same<T, MsgRecover>::value) {
                        MsgRecover m(this->id, mp, message.tag);
                        schedule_delayed_send(m, pid, msg_type, malicious_message, payload_broadcast_id, peer_name, send_delay_ms);
                    }
                }
                break;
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