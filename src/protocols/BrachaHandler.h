#include <map>
#include <set>
#include <unordered_set>

#include "../handler.h"
#include "../message.h"

class BrachaHandler: public Handler {
private:
    std::set<MsgKey> delivered_messages;
    // Per-bid dedup retained across gc_epoch. Used both as the cascade-reignition
    // guard at the top of handle_send/handle_echo and (indirectly) to keep delivery
    // single-shot per bid even when first_received_send_per_bid has been GC'd.
    std::unordered_set<std::string> delivered_bids;
    std::map<MsgKey, std::set<std::string>> received_echos; // (payload, [sender_ids])
    std::map<MsgKey, std::set<std::string>> received_readys;

    std::map<std::string, bool> sent_ready;

    std::mutex state_mtx;

    std::unique_ptr<salticidae::TimerEvent> broadcast_timer;
    std::unique_ptr<salticidae::TimerEvent> startup_timer;

    int broadcast_interval_ms = 1000;

    std::map<std::string, MsgKey> first_received_send_per_bid;
    std::map<std::string, std::chrono::steady_clock::time_point> send_receive_time;

    std::map<int, std::vector<std::string>> epoch_to_bids; // store the bids that happened during the epoch.
    std::map<std::string, double> bid_to_latency;

    int Q;

    void handle_send(MsgSend &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void init_broadcast();
    void print_latency_for_bid(const std::string& broadcast_id, const int epoch);

public:
    BrachaHandler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, ByzantineType byzantine_type, int f, int broadcast_interval_ms = 1000);
};