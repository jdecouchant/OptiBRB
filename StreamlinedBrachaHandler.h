#include <map>
#include <set>

#include "handler.h"
#include "message.h"

class StreamlinedBrachaHandler: public Handler {
private:
    std::set<Payload> delivered_messages;
    std::map<Payload, std::set<std::string>> received_echos; // (payload, [sender_ids])
    std::map<Payload, std::set<std::string>> received_readys;

    std::map<Payload, bool> sent_ready;

    const int f = 1;
    int n;

    void handle_send(MsgSend &&msg, const PeerNet::conn_t &conn);
    void handle_echo(MsgEcho &&msg, const PeerNet::conn_t &conn);
    void handle_ready(MsgReady &&msg, const PeerNet::conn_t &conn);
    void init_broadcast();

public:
    StreamlinedBrachaHandler(std::string &id, salticidae::NetAddr my_addr, PeerNet::Config pconf, std::vector<std::string> peers, std::vector<std::string> peers_names);
};