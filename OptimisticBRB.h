#include <map>
#include <queue>
#include <set>

#include "handler.h"
#include "message.h"

class OptimisticBRB: public Handler {
private:
    std::set<MsgKey> delivered_messages;
    std::map<MsgKey, std::set<std::string>> received_echos; // (payload, [sender_ids])
    std::map<MsgKey, std::set<std::string>> received_q_echos;
    std::map<MsgKey, std::set<std::string>> received_readys;
    std::map<MsgKey, std::set<std::string>> received_delivered;
    std::map<RecoverTag, std::set<std::string>> received_recover;

    bool received_send = false;
    Payload received_send_payload;
    bool sent_echo = false;
    Payload echo_payload;
    bool sent_q_echo = false;
    Payload q_echo_payload;
    bool sent_ready = false;
    std::set<std::string> sent_delivered;

    std::vector<std::string> send_peers_names_optimistic;
    std::vector<std::string> send_peers_names_recovery;
    std::vector<std::string> echo_peers_names_optimistic;
    std::vector<std::string> echo_peers_names_recovery;
    std::vector<std::string> q_echo_peers_names_optimistic;
    std::vector<std::string> q_echo_peers_names_recovery;

    std::mutex delivery_mutex;

    std::queue<MsgRecover> recover_queue;
    bool recovery_mode = false;
    std::mutex recover_queue_mutex;

    void handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn);
    void handle_delivered(MsgDelivered &&msg, const PeerNet::conn_t &conn);
    void handle_recover(MsgRecover &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void init_broadcast();
    void process_recover_queue();
    void process_recover_message(MsgRecover &&msg);

    void handle_timeout(MsgKey key);

public:
    OptimisticBRB(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, bool is_byzantine, int f);
};