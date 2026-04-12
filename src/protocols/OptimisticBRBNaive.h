#include <map>
#include <set>

#include "../handler.h"
#include "../message.h"

class OptimisticBRBHandlerNaive: public Handler {
private:
    std::set<MsgKey> delivered_messages;
    std::map<MsgKey, std::set<std::string>> received_echos; // (payload, [sender_ids])
    std::map<MsgKey, std::set<std::string>> received_q_echos;
    std::map<MsgKey, std::set<std::string>> received_readys;
    std::map<MsgKey, std::set<std::string>> received_delivered;

    std::map<std::string, bool> sent_echo;
    std::map<std::string, bool> sent_q_echo;
    std::map<std::string, bool> sent_ready;

    std::vector<std::string> send_peers_names_optimistic;
    std::vector<std::string> send_peers_names_recovery;
    std::vector<std::string> echo_peers_names_optimistic;
    std::vector<std::string> echo_peers_names_recovery;
    std::vector<std::string> q_echo_peers_names_optimistic;
    std::vector<std::string> q_echo_peers_names_recovery;

    std::mutex delivery_mutex;

    bool received_send;
    std::string received_send_payload;

    bool recovery_mode = false;

    void handle_send(MsgSendWithTag &&msg, const PeerNet::conn_t &conn);
    void handle_delivered(MsgDelivered &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_q_echo(MsgQEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void init_broadcast();

public:
    OptimisticBRBHandlerNaive(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, ByzantineType byzantine_type, int f);
};