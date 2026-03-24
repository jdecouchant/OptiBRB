#include <chrono>
#include <map>
#include <memory>
#include <queue>
#include <set>
#include <vector>

#include "../handler.h"
#include "../message.h"
#include "../consensus.h"
#include "salticidae/event.h"
#include "salticidae/stream.h"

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

    std::queue<MsgEcho> messages_received_prior_recovery;

    std::map<MsgKey, bool> recovery_enabled;

    std::vector<std::unique_ptr<salticidae::TimerEvent>> timeout_timers;

    int num_messages;

    std::map<std::string, std::chrono::steady_clock::time_point> send_receive_time;
    std::vector<double> current_epoch_latencies;

    void handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void handle_recover(MsgRecover &&msg, const PeerNet::conn_t &conn);
    void handle_delivered(MsgDelivered &&msg, const PeerNet::conn_t &conn);
    
    void init_broadcast();
    void handle_timeout(const MsgKey &key, const Payload &payload);
    void process_messages_received_prior_recovery();

    HotStuffApp *consensus = nullptr;
    void handle_report(MsgReport &&msg, const PeerNet::conn_t &conn);
    void try_trigger_consensus();

public:
    OptiBRB(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, bool is_byzantine, int f, int num_messages, const std::vector<int>& committee = {});
};