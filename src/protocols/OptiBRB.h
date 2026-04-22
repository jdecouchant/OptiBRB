#include <chrono>
#include <map>
#include <memory>
#include <queue>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <optional>

#include "../handler.h"
#include "../message.h"
#include "../consensus.h"
#include "salticidae/event.h"

enum class ObsPhase { OBS_SEND = 0, OBS_ECHO = 1, OBS_READY = 2, OBS_Q_ECHO = 3 };

struct PhaseObs {
    bool was_expected = false;
    bool was_received = false;
    int messages_received = 0;
    std::set<std::string> msg_contents;

    // Optional. This field stores the duration it took for the observed
    // process to send their Q-ECHO or READY message since the observer received
    // SEND for this broadcast id. Latency is measured in milliseconds.
    std::optional<double> duration_since_send;
};

class OptiBRB: public Handler {
private:
    std::map<std::string, MsgKey> first_received_send_per_bid;

    std::set<MsgKey> delivered_messages;
    std::map<std::string, Payload> delivered_payload_by_bid;
    std::map<MsgKey, std::set<std::string>> received_echos;
    std::map<MsgKey, std::set<std::string>> received_q_echos;
    std::map<MsgKey, std::set<std::string>> received_readies;
    std::map<MsgKey, std::set<std::string>> received_recoveries;
    std::map<MsgKey, std::set<std::string>> received_recoveries_with_recovery_tag;
    std::map<MsgKey, std::set<std::string>> received_deliveries;

    std::map<std::string, bool> sent_echo;
    std::map<std::string, bool> sent_echoes_in_recovery;
    std::map<std::string, bool> sent_q_echo;
    std::map<std::string, bool> sent_q_echoes_in_recovery;
    std::map<std::string, bool> sent_ready;
    std::map<std::string, std::map<std::string, bool>> sent_delivered;

    std::vector<std::string> send_peers_names_optimistic;
    std::vector<std::string> send_peers_names_recovery;
    std::vector<std::string> echo_peers_names_optimistic;
    std::vector<std::string> echo_peers_names_recovery;
    std::vector<std::string> q_echo_peers_names_optimistic;
    std::vector<std::string> q_echo_peers_names_recovery;

    std::unordered_set<std::string> send_peers_set_optimistic;
    std::unordered_set<std::string> echo_peers_set_optimistic;
    std::unordered_set<std::string> q_echo_peers_set_optimistic;

    std::map<std::string, std::queue<MsgEcho>> messages_received_prior_recovery;

    // Key: Broadcast id.
    std::map<std::string, bool> recovery_enabled;

    std::unordered_map<std::string, std::unique_ptr<salticidae::TimerEvent>> timeout_timers;
    std::vector<std::unique_ptr<salticidae::TimerEvent>> flush_timers;

    std::unique_ptr<salticidae::TimerEvent> broadcast_timer;
    std::unique_ptr<salticidae::TimerEvent> startup_timer;

    int num_messages;
    int broadcast_interval_ms = 1000;

    std::map<std::string, std::chrono::steady_clock::time_point> send_receive_time;
    std::map<std::string, double> bid_to_latency;

    // Observation tracking: per broadcast_id -> per target -> per phase -> PhaseObs.
    std::map<std::string, std::map<std::string, std::map<ObsPhase, PhaseObs>>> bid_to_observation;
    std::map<std::string, bool> bid_to_recovery_triggered;
    std::map<int, std::vector<std::string>> epoch_to_bids; // store the bids that happened during the epoch.

    void handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void handle_recover(MsgRecover &&msg, const PeerNet::conn_t &conn);
    void handle_delivered(MsgDelivered &&msg, const PeerNet::conn_t &conn);
    
    void init_broadcast();
    void handle_timeout(const MsgKey &key, const Payload &payload);
    void process_messages_received_prior_recovery(const std::string& broadcast_id);
    void print_epoch_observations(const int epoch);
    void print_latency_for_bid(const std::string& broadcast_id, const int epoch);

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
};