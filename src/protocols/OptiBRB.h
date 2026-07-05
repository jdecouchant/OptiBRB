#include <array>
#include <chrono>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <queue>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <thread>

#include "../handler.h"
#include "../message.h"
#include "../consensus.h"
#include "salticidae/event.h"
#include "quill/CsvWriter.h"

enum class ObsPhase { OBS_SEND = 0, OBS_ECHO = 1, OBS_READY = 2, OBS_Q_ECHO = 3 };

struct MsgKeyHash {
    std::size_t operator()(const MsgKey& k) const noexcept {
        std::size_t h = std::hash<std::string>{}(std::get<0>(k));
        const std::size_t h2 = std::hash<std::string>{}(std::get<1>(k));
        const std::size_t h3 = std::hash<std::string>{}(std::get<2>(k));
        const std::size_t h4 = std::hash<CommitteeInfo>{}(std::get<3>(k));
        h ^= h2 + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        h ^= h3 + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        h ^= h4 + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        return h;
    }
};

struct PhaseObs {
    // 64-bit hash of the first content seen from this (node, phase); 0 means
    // no content recorded yet (obs_content_hash never returns 0). Contents are
    // only ever compared for equality, never printed, so a hash suffices and
    // keeps this struct allocation-free (24 B instead of 80 B with the string).
    uint64_t content_hash = 0;
    // Duration from receiving SEND to receiving this phase message, in ms. -1 = not set.
    double duration_since_send = -1.0;
    bool was_expected = false;
    bool was_received = false;
    bool saw_multiple_contents = false;
    bool sent_wrong_content = false;
};

// Indexed as per_node_phase[node_index][ObsPhase cast to int].
// node_index comes from nodes_names_to_int; size = n (number of replicas).
struct BroadcastIdObservation {
    std::vector<std::array<PhaseObs, 4>> per_node_phase;
    CommitteeInfo commitee_info;
    // Time the first SEND for this bid arrived, cached here so the per-message
    // observation updates don't pay a send_receive_time lookup. t_send_valid
    // mirrors the send_receive_time entry's lifetime (cleared at delivery by
    // release_bid_protocol_state) so late post-delivery messages keep
    // duration_since_send unset, exactly like before.
    std::chrono::steady_clock::time_point t_send;
    bool t_send_valid = false;
    // Hash of the payload this process delivered (0 until delivery); set in
    // prepareObservations. Replaces the per-message delivered_payload_by_bid
    // lookup + string compare in the wrong-content checks.
    uint64_t delivered_content_hash = 0;
    bool recovery_triggered = false;
};

struct ObservationCsvSchema
{
  static constexpr char const* header = "id,epoch,target,echo_expected,echo_actual,q_echo_expected,q_echo_actual,ready_expected,ready_actual,equiv,observed,recovery_rate,avg_echo_latency,avg_q_echo_latency,avg_ready_latency,echo_jitter,q_echo_jitter,ready_jitter,wrong_content";
  static constexpr char const* format = "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}";
};

class OptiBRB: public Handler {
private:
    struct EpochObsSnapshot {
        int epoch = 0;
        std::vector<std::string> bids;
        std::unordered_map<std::string, BroadcastIdObservation> observations;
        std::unordered_set<std::string> recovery_triggered;
    };

    std::unordered_map<std::string, Payload> first_received_send_per_bid;
    std::unordered_map<std::string, bool> first_received_message_per_bid;
    std::unordered_map<std::string, Payload> sent_q_echo_per_bid;

    std::unordered_set<MsgKey, MsgKeyHash> delivered_messages;
    std::unordered_map<std::string, Payload> delivered_payload_by_bid;
    // Per-bid signer sets: small (≤ n) — vector + insert_if_absent is faster
    // than std::set's red-black tree (no per-node allocations, cache-friendly).
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_echos;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_q_echos;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_readies;
    // Pointer to an element of one of the three MsgKey maps above. Unlike an
    // iterator, a pointer to an element is NOT invalidated by a rehash of the
    // map (only erasing that element invalidates it) — safe to keep around
    // across insertions triggered by an equivocating sender creating new keys.
    using MsgMapEntry = decltype(received_echos)::value_type;
    // Every distinct MsgKey observed for a bid (normally one; more than one
    // only when an equivocating sender causes a second try_emplace to succeed
    // with different content). All entries must be erased together in
    // release_bid_protocol_state, or the maps above leak the extra key forever.
    std::unordered_map<std::string, std::vector<MsgMapEntry*>> bid_to_ready_keys;
    std::unordered_map<std::string, std::vector<MsgMapEntry*>> bid_to_q_echo_keys;
    std::unordered_map<std::string, std::vector<MsgMapEntry*>> bid_to_echo_keys;

    // Received recoveries is keyed only based on the broadcast_id. The other
    // fields can be manipulated by byzantine processes, making honest processes
    // not being able to make the other processes enter the recovery mode.
    std::unordered_map<std::string, std::vector<std::string>> received_recoveries;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_recoveries_with_recovery_tag;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_deliveries;

    std::unordered_set<std::string> sent_echo;
    std::unordered_set<std::string> sent_echoes_in_recovery;
    std::unordered_set<std::string> sent_q_echo;
    std::unordered_set<std::string> sent_q_echoes_in_recovery;
    std::unordered_set<std::string> sent_ready;
    std::unordered_set<std::string> sent_recover;
    std::unordered_map<std::string, std::unordered_set<std::string>> sent_delivered;

    // Cached integer threshold Q = ceil((n + f + 1) / 2). Set in build_committees.
    int Q_ = 0;

    std::unordered_map<std::string, std::queue<MsgEcho>> messages_received_prior_recovery;

    // Key: Broadcast id.
    std::unordered_set<std::string> recovery_enabled;

    int recovery_timeout_s_;
    double recovery_timeout_sweep_s_;

    std::deque<std::pair<std::chrono::steady_clock::time_point, std::string>> pending_timeouts;
    std::unique_ptr<salticidae::TimerEvent> timeout_sweeper;
    std::vector<std::unique_ptr<salticidae::TimerEvent>> flush_timers;
    std::vector<std::thread> obs_print_threads_;
    std::vector<std::thread> gc_threads_;

    quill::CsvWriter<ObservationCsvSchema, quill::FrontendOptions> csv_writer;

    std::unordered_map<std::string, std::chrono::steady_clock::time_point> send_receive_time;
    std::unordered_map<std::string, double> bid_to_latency;

    // Observation tracking: per broadcast_id -> BroadcastIdObservation.
    // BroadcastIdObservation::per_node_phase is a flat [n][4] array (no heap allocs in hot path).
    std::unordered_map<std::string, BroadcastIdObservation> bid_to_observation;
    std::unordered_set<std::string> bid_to_recovery_triggered;
    std::unordered_map<int, std::vector<std::string>> epoch_to_bids; // store the bids that happened during the epoch.

    void handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void handle_recover(MsgRecover &&msg, const PeerNet::conn_t &conn);
    
    void init_broadcast();
    void handle_timeout(const std::string& broadcast_id);
    // Single entry point into recovery for a bid: performs every recovery
    // duty exactly once regardless of which trigger fired first (local
    // timeout sweep, f+1 RECOVER messages, or a delivery that raced ahead
    // of the sweep).
    void enter_recovery(const std::string& broadcast_id);
    void send_recovery_echoes(const std::string& broadcast_id);
    void send_recovery_q_echoes(const std::string& broadcast_id);
    void process_messages_received_prior_recovery(const std::string& broadcast_id);
    void print_epoch_observations(int epoch,
        const std::vector<std::string>& bids,
        const std::unordered_map<std::string, BroadcastIdObservation>& observations,
        const std::unordered_set<std::string>& recovery_triggered);
    void print_epoch_observations_byzantine_lies(const int epoch);
    void schedule_observation_print(int epoch);
    void gc_epoch(int epoch);
    void print_latency_for_bid(const std::string& broadcast_id, const int epoch, const CommitteeInfo& committees);

    HotStuffApp *consensus = nullptr;
    bool run_consensus = false;
    void handle_report(MsgReport &&msg, const PeerNet::conn_t &conn);
    void try_trigger_consensus();

    void register_handlers();
    void build_phase_observation_for_recovery(const MsgKey& key);

    void try_amplify_ready(const std::string& broadcast_id);

    void prepareObservations(const MsgKey& msg_key);

    // Erases all per-bid protocol state immediately after delivery.
    // Does NOT erase bid_to_latency, bid_to_observation, or bid_to_recovery_triggered
    // (those are read at the epoch boundary by print_epoch_latency /
    // schedule_observation_print and cleaned up in gc_epoch).
    void release_bid_protocol_state(const std::string& bid);

public:
    OptiBRB(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, ByzantineType byzantine_type, int f, bool run_consensus = false, std::vector<optibrb::Peer> clients = {}, int trigger_threshold = constants::TRIGGER_CONSENSUS_THRESHOLD, int send_delay_ms = 0, int slow_delay_ms = 0, int recovery_timeout_s = 5);
    ~OptiBRB();
};