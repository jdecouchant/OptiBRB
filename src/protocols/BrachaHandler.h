#include <map>
#include <set>

#include "../handler.h"
#include "../message.h"

class BrachaHandler: public Handler {
private:
    std::set<MsgKey> delivered_messages;
    std::map<MsgKey, std::set<std::string>> received_echos; // (payload, [sender_ids])
    std::map<MsgKey, std::set<std::string>> received_readys;

    std::map<std::string, bool> sent_ready;

    std::mutex state_mtx;

    void handle_send(MsgSend &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void init_broadcast();

public:
    BrachaHandler(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<Peer> peers, ByzantineType byzantine_type, int f);
};