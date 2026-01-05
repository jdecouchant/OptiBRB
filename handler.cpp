#include "handler.h"
#include "message.h"
#include "salticidae/network.h"
#include <unistd.h>

const uint8_t MsgSend::opcode;
const uint8_t MsgEcho::opcode;
const uint8_t MsgReady::opcode;

Handler::Handler(std::string &id, salticidae::NetAddr my_addr, PeerNet::Config pconf, std::vector<std::string> peers, std::vector<std::string> peers_names, bool is_byzantine, int f) : pnet(pec, pconf) {
    this->id = id;
    this->is_byzantine = is_byzantine;
    this->f = f;
    this->n = peers.size();

    this->pnet.start();
    this->pnet.listen(my_addr);
    printf("Started listening.\n");
    fflush(stdout);

    usleep(5000000);

    for (int i = 0; i < peers.size(); ++i) {
        salticidae::NetAddr peer_addr(peers[i]);
        salticidae::PeerId other{peer_addr};
        this->pnet.add_peer(other);
        this->pnet.set_peer_addr(other, peer_addr);
        this->pnet.conn_peer(other);

        name_to_peer[peers_names[i]] = other;
    }
}