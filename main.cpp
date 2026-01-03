#include "BrachaHandler.h"
#include "salticidae/network.h"

using Net = salticidae::PeerNetwork<uint8_t>;

int main(int argc, char *argv[]) {
    if (argc < 4) {
        printf(
            "Usage: ./main <name> <listen_addr> <peer1_addr> <peer2_addr> ...\n");
        return 1;
    }

    std::string my_name = argv[1];
    salticidae::NetAddr my_addr(argv[2]);
    const int number_of_peers = argc - 3;

    std::vector<std::string> peers;
    std::vector<std::string> peers_names;
    peers.resize(number_of_peers);
    for (int i = 0; i < peers.size(); ++i) {
        peers[i] = argv[3 + i];
        size_t pos = std::string(peers[i]).find(':');
        if (pos != std::string::npos) {
            std::string peer_name = std::string(peers[i]).substr(0, pos);
            peers_names.push_back(peer_name);
        } else {
            // TODO: Error handling if the nodes are not following the structure <node_name>:<port>
            printf("ERROR. input string: %s\n", peers[i].c_str());
            fflush(stdout);
            return 1;
        }
    }

    PeerNet::Config pconfig;
    pconfig.id_mode(PeerNet::IdentityMode::ADDR_BASED); 
    BrachaHandler handler(my_name, my_addr, pconfig, peers, peers_names);
    return 0;
}