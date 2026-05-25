#include <chrono>
#include <cstddef>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <queue>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <optional>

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
        h ^= h2 + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        h ^= h3 + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        return h;
    }
};

struct PhaseObs {
    bool was_expected = false;
    bool was_received = false;
    std::chrono::steady_clock::time_point t_recv;
    int messages_received = 0;
    std::unordered_set<std::string> msg_contents;

    // Optional. This field stores the duration it took for the observed
    // process to send their Q-ECHO or READY message since the observer received
    // SEND for this broadcast id. Latency is measured in milliseconds.
    std::optional<double> duration_since_send;

    bool sent_wrong_content = false;
};

struct BroadcastIdObservation {
    std::unordered_map<std::string, std::map<ObsPhase, PhaseObs>> target_to_phase_to_observation;
    bool recovery_triggered = false;
};

struct ObservationCsvSchema
{
  static constexpr char const* header = "id,epoch,target,echo_participation_rate,q_echo_participation_rate,ready_participation_rate,equiv,observed,recovery_rate,avg_echo_latency,avg_q_echo_latency,avg_ready_latency,echo_jitter,q_echo_jitter,ready_jitter,wrong_content";
  static constexpr char const* format = "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}";
};

class OptiBRB: public Handler {
private:
    std::unordered_map<std::string, Payload> first_received_send_per_bid;

    std::unordered_set<MsgKey, MsgKeyHash> delivered_messages;
    std::unordered_map<std::string, Payload> delivered_payload_by_bid;
    // Per-bid signer sets: small (≤ n) — vector + insert_if_absent is faster
    // than std::set's red-black tree (no per-node allocations, cache-friendly).
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_echos;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_q_echos;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_readies;
    // Per-bid index of the canonical MsgKey present in received_readies. Used by
    // try_amplify_ready to avoid an O(total broadcasts) scan. Under non-equivocation
    // there is exactly one MsgKey per bid; equivocating keys are not tracked here.
    std::unordered_map<std::string, MsgKey> bid_to_ready_keys;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_recoveries;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_recoveries_with_recovery_tag;
    std::unordered_map<MsgKey, std::vector<std::string>, MsgKeyHash> received_deliveries;

    std::unordered_set<std::string> sent_echo;
    std::unordered_set<std::string> sent_echoes_in_recovery;
    std::unordered_set<std::string> sent_q_echo;
    std::unordered_set<std::string> sent_q_echoes_in_recovery;
    std::unordered_set<std::string> sent_ready;
    std::unordered_map<std::string, std::unordered_set<std::string>> sent_delivered;

    std::vector<std::string> send_peers_names_optimistic;
    std::vector<std::string> send_peers_names_recovery;
    std::vector<std::string> echo_peers_names_optimistic;
    std::vector<std::string> echo_peers_names_recovery;
    std::vector<std::string> q_echo_peers_names_optimistic;
    std::vector<std::string> q_echo_peers_names_recovery;

    // Precomputed set differences over the (immutable) committee vectors.
    std::vector<std::string> pi_minus_send_peers_optimistic;
    std::vector<std::string> pi_minus_send_peers_recovery;
    std::vector<std::string> echo_peers_recovery_minus_optimistic;
    std::vector<std::string> q_echo_peers_recovery_minus_optimistic;

    std::unordered_set<std::string> send_peers_set_optimistic;
    std::unordered_set<std::string> echo_peers_set_optimistic;
    std::unordered_set<std::string> q_echo_peers_set_optimistic;

    // Cached integer threshold Q = ceil((n + f + 1) / 2). Set in build_committees.
    int Q_ = 0;

    // Precomputed self-membership flags for each peer set. Avoids the O(n)
    // is_element_in_vector check in broadcast_to on every send.
    bool self_in_send_opt = false;
    bool self_in_send_rec = false;
    bool self_in_echo_opt = false;
    bool self_in_echo_rec = false;
    bool self_in_q_echo_opt = false;
    bool self_in_q_echo_rec = false;
    bool self_in_pi_minus_send_opt = false;
    bool self_in_pi_minus_send_rec = false;
    bool self_in_echo_recovery_minus_optimistic = false;
    bool self_in_q_echo_recovery_minus_optimistic = false;

    std::unordered_map<std::string, std::queue<MsgEcho>> messages_received_prior_recovery;

    // Key: Broadcast id.
    std::unordered_set<std::string> recovery_enabled;

    std::deque<std::pair<std::chrono::steady_clock::time_point, std::string>> pending_timeouts;
    std::unique_ptr<salticidae::TimerEvent> timeout_sweeper;
    std::vector<std::unique_ptr<salticidae::TimerEvent>> flush_timers;

    std::unique_ptr<salticidae::TimerEvent> broadcast_timer;
    std::unique_ptr<salticidae::TimerEvent> startup_timer;

    quill::CsvWriter<ObservationCsvSchema, quill::FrontendOptions> csv_writer;

    int num_messages;
    int broadcast_interval_ms = 1000;

    std::unordered_map<std::string, std::chrono::steady_clock::time_point> send_receive_time;
    std::unordered_map<std::string, double> bid_to_latency;

    // Observation tracking: per broadcast_id -> per target -> per phase -> PhaseObs.
    // Inner ObsPhase map is kept as std::map (small, fixed enum keyset).
    std::unordered_map<std::string, BroadcastIdObservation> bid_to_observation;
    std::unordered_set<std::string> bid_to_recovery_triggered;
    std::unordered_map<int, std::vector<std::string>> epoch_to_bids; // store the bids that happened during the epoch.

    void handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void handle_recover(MsgRecover &&msg, const PeerNet::conn_t &conn);
    void handle_delivered(MsgDelivered &&msg, const PeerNet::conn_t &conn);
    
    void init_broadcast();
    void handle_timeout(const Payload &payload);
    void process_messages_received_prior_recovery(const std::string& broadcast_id);
    void print_epoch_observations(const int epoch);
    void print_epoch_observations_byzantine_lies(const int epoch);
    void print_latency_for_bid(const std::string& broadcast_id, const int epoch);
    void gc_epoch(int epoch);

    HotStuffApp *consensus = nullptr;
    bool run_consensus = false;
    void handle_report(MsgReport &&msg, const PeerNet::conn_t &conn);
    void try_trigger_consensus();

    void register_handlers();
    void build_committees(const std::vector<int>& committee, std::vector<std::string>& committee_pool, std::vector<std::string>& non_pool);
    void build_phase_observation_for_recovery(const MsgKey& key);

    void try_amplify_ready(const std::string& broadcast_id);

public:
    OptiBRB(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, ByzantineType byzantine_type, int f, int num_messages, const std::vector<int>& committee = {}, bool run_consensus = false, int broadcast_interval_ms = 1000);
    ~OptiBRB();
};