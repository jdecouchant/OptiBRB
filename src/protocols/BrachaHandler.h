#include <map>
#include <set>
#include <unordered_set>

#include "../handler.h"
#include "../message.h"

class BrachaHandler: public Handler {
private:
    // Count of delivered bids (epoch arithmetic only). Deliberately a counter,
    // not a container: an ever-growing set here made every replica rehash at
    // the same delivered count — a synchronized event-loop stall (see the
    // matching comment in OptiBRB.h).
    uint64_t delivered_count_ = 0;
    // Per-bid dedup retained for the process's lifetime: cascade-reignition
    // guard at the top of handle_send/handle_echo/handle_ready, and keeps
    // delivery single-shot per bid after the per-bid GC at delivery. Pre-sized
    // in the constructor so it never rehashes mid-run.
    std::unordered_set<std::string> delivered_bids;
    // Erased per-bid at delivery (handle_ready), so these stay backlog-sized.
    std::map<BrachaMsgKey, std::set<std::string>> received_echos; // (payload, [sender_ids])
    std::map<BrachaMsgKey, std::set<std::string>> received_readys;

    std::map<std::string, bool> sent_ready;

    std::mutex state_mtx;

    std::map<std::string, BrachaMsgKey> first_received_send_per_bid;
    std::map<std::string, std::chrono::steady_clock::time_point> send_receive_time;

    // Running per-epoch latency accumulator (per-bid latencies live in the
    // [LATENCY] log lines); replaces the epoch_to_bids/bid_to_latency maps,
    // which grew for the process's lifetime and were walked (one lookup per
    // bid) on the event loop at every epoch boundary.
    double epoch_latency_sum_ = 0.0;

    int Q;

    void handle_send(MsgSend &&msg, const PeerNet::conn_t &conn);
    void handle_send_with_tag(MsgSendWithTag &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void print_latency_for_bid(const std::string& broadcast_id, const int epoch);

public:
    BrachaHandler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, ByzantineType byzantine_type, int f, std::vector<optibrb::Peer> clients = {}, int trigger_threshold = constants::TRIGGER_CONSENSUS_THRESHOLD, int send_delay_ms = 0, int slow_delay_ms = 0);
};