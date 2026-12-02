#include <array>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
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
    // One epoch's retired per-bid state, handed to the epoch worker thread at
    // the boundary via O(1) whole-container swaps. The worker prints the
    // observation report, destroys the containers' contents off the event
    // loop, and recycles the emptied snapshot (clear() keeps bucket arrays /
    // vector capacity, so the next boundary starts with pre-sized containers).
    struct EpochObsSnapshot {
        int epoch = 0;
        // All bids delivered in this epoch, in delivery order. The worker
        // trims it to OBSERVATION_BID_KEEP_FRACTION before reporting.
        std::vector<std::string> bids;
        std::unordered_map<std::string, BroadcastIdObservation> observations;
        std::unordered_set<std::string> recovery_triggered;
        // Retired dedup sets — nothing to report; queued only so their ~K
        // string nodes are freed on the worker instead of the event loop.
        std::unordered_set<std::string> retired_sent_echo;
        std::unordered_set<std::string> retired_sent_q_echo;
        // Retired alongside sent_q_echo (same lifecycle): once the sent_q_echo
        // entry for a bid is retired, send_recovery_q_echoes early-returns for
        // that bid, so keeping its payload past the boundary is dead weight
        // that would otherwise grow (and rehash) for the process's lifetime.
        std::unordered_map<std::string, Payload> retired_sent_q_echo_per_bid;
        // Retired recovery bookkeeping. Nothing erases these at delivery, so
        // in runs where broadcasts routinely recover (e.g. silent-committee
        // bootstrapping) they grew by one entry per recovered bid for the
        // process's lifetime — ~1.5 KB/bid for received_recoveries — and
        // their rehashes progressively stalled the event loop until delivery
        // collapsed (measured jobs 204341/204345, 10k msg/s, f=3 silent).
        // Post-boundary RECOVERs for a retired bid simply re-create entries,
        // which the next boundary retires again (bounded by one epoch).
        std::unordered_map<std::string, std::vector<std::string>> retired_received_recoveries;
        std::unordered_set<std::string> retired_sent_recover;
        std::unordered_map<std::string, std::unordered_set<std::string>> retired_sent_delivered;
        std::unordered_set<std::string> retired_recovery_enabled;
    };

    std::unordered_map<std::string, Payload> first_received_send_per_bid;
    std::unordered_map<std::string, bool> first_received_message_per_bid;
    std::unordered_map<std::string, Payload> sent_q_echo_per_bid;

    // Count of delivered bids. This must NOT be an ever-growing container:
    // every replica delivers the same bids in near-lockstep, so a growing
    // unordered container here crosses its rehash threshold on all replicas
    // at the same instant — a synchronized O(size) event-loop stall that the
    // zero-slack committees turn into a global delivery outage (measured
    // 100-600ms at libstdc++'s 351k/712k/1447k bucket primes, job 203521).
    uint64_t delivered_count_ = 0;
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

    int recovery_timeout_ms_;
    double recovery_timeout_sweep_s_;

    std::deque<std::pair<std::chrono::steady_clock::time_point, std::string>> pending_timeouts;
    std::unique_ptr<salticidae::TimerEvent> timeout_sweeper;

    // build_v5 conflict-triggered recovery (OPTIBRB_CONFLICT_RECOVERY=1): the
    // first content hash seen per undelivered bid (SEND/ECHO/Q-ECHO/READY).
    // A second, different content proves equivocation, so the bid enters
    // recovery at once instead of waiting for the recovery timeout. Entering
    // recovery early is as safe as entering it on timeout (the timeout value
    // is arbitrary under asynchrony). Recovery is started from a 0-delay timer
    // so no handler's iterators are invalidated by enter_recovery's cascade.
    bool conflict_recovery_ = false;
    std::unordered_map<std::string, uint64_t> first_content_hash_;
    std::vector<std::string> conflict_queue_;
    bool conflict_timer_armed_ = false;
    std::unique_ptr<salticidae::TimerEvent> conflict_timer_;
    uint64_t conflict_triggers_ = 0;
    void note_content(const std::string& bid, const std::string& message);
    std::vector<std::unique_ptr<salticidae::TimerEvent>> flush_timers;

    // Single persistent epoch worker: finish_epoch() enqueues a snapshot at
    // each boundary; the worker prints the observation CSV rows and destroys
    // the epoch's per-bid state off the event loop. Emptied snapshots are
    // recycled through spare_snapshots_ (bounded) to reuse their capacity.
    std::thread epoch_worker_;
    std::mutex worker_mtx_;
    std::condition_variable worker_cv_;
    std::deque<std::unique_ptr<EpochObsSnapshot>> worker_queue_;
    std::vector<std::unique_ptr<EpochObsSnapshot>> spare_snapshots_;
    bool worker_stop_ = false;

    quill::CsvWriter<ObservationCsvSchema, quill::FrontendOptions> csv_writer;

    std::unordered_map<std::string, std::chrono::steady_clock::time_point> send_receive_time;

    // Running per-epoch latency accumulator; print_latency_for_bid adds each
    // delivered bid's latency, the boundary logs sum/threshold and resets it.
    // (Per-bid latencies live only in the [LATENCY] log lines.)
    double epoch_latency_sum_ = 0.0;

    // Observation tracking: per broadcast_id -> BroadcastIdObservation.
    // BroadcastIdObservation::per_node_phase is a flat [n][4] array (no heap allocs in hot path).
    std::unordered_map<std::string, BroadcastIdObservation> bid_to_observation;
    std::unordered_set<std::string> bid_to_recovery_triggered;
    // Bids delivered in the current epoch, in delivery order. Swapped into
    // the epoch snapshot at the boundary (exactly one epoch is ever active:
    // the boundary fires when delivered count % trigger_threshold == 0).
    std::vector<std::string> current_epoch_bids_;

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
    // Epoch boundary: swaps the completed epoch's per-bid state (whole
    // containers, O(1)) into a snapshot, restores the ~backlog in-flight
    // bids' entries, and enqueues the snapshot to the epoch worker.
    void finish_epoch(int epoch);
    void epoch_worker_loop();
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
    // Does NOT erase bid_to_observation or bid_to_recovery_triggered (those
    // keep receiving straggler updates until finish_epoch retires them at the
    // epoch boundary), nor sent_echo / sent_q_echo (read by the recovery
    // resend paths post-delivery; also retired in finish_epoch).
    void release_bid_protocol_state(const std::string& bid);

public:
    OptiBRB(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, ByzantineType byzantine_type, int f, bool run_consensus = false, std::vector<optibrb::Peer> clients = {}, int trigger_threshold = constants::TRIGGER_CONSENSUS_THRESHOLD, int send_delay_ms = 0, int slow_delay_ms = 0, int recovery_timeout_ms = 5000);
    ~OptiBRB();
};