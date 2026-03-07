#include <cstdio>
#include <string>

#include "protocols/BrachaHandler.h"
#include "protocols/StreamlinedBrachaHandler.h"
#include "protocols/OptimisticBRBNaive.h"
#include "protocols/OptimisticBRB.h"

#include "salticidae/network.h"

using Net = salticidae::PeerNetwork<uint8_t>;

namespace mode {
enum Mode { Bracha = 1, StreamlinedBracha = 2, OptimisticBRBNaive = 3, OptimisticBRB = 4 };
}

int main(int argc, char *argv[]) {
    const int argument_threshold = 7;
    if (argc < argument_threshold) {
        printf("Usage: ./main <name> <mode> <is_byzantine> <f> <listen_addr> <listen_port> "
               "<peer1_addr> "
               "<peer2_addr> ...\n");
        return 1;
    }

    std::string my_name = argv[1];
    int mode = atoi(argv[2]);
    bool is_byzantine = atoi(argv[3]);
    std::string addr = argv[4];
    int port = atoi(argv[5]);
    int f = atoi(argv[6]);
    const int number_of_peers = argc - argument_threshold;

    std::vector<Peer> peers;
    peers.resize(number_of_peers);
    for (int i = 0; i < peers.size(); ++i) {
        const std::string raw_peer = argv[argument_threshold + i];
        Peer current;
        size_t first_comma = raw_peer.find(',');
        size_t colon = raw_peer.find(':', first_comma + 1);

        if (first_comma == std::string::npos || colon == std::string::npos) {
            printf("ERROR. Peer format incorrect: %s\n", raw_peer.c_str());
            fflush(stdout);
            return 1;
        }

        std::string peer_name = raw_peer.substr(0, first_comma);
        std::string peer_ip = raw_peer.substr(first_comma + 1, colon - first_comma - 1);
        std::string peer_port_str = raw_peer.substr(colon + 1);
        int peer_port = std::stoi(peer_port_str);

        current.id = peer_name;
        current.address = peer_ip;
        current.port = peer_port;
        peers[i] = current;
    }

    PeerNet::Config pconfig;
    // TODO: Investigate if this id_mode is actually needed or not.
    pconfig.id_mode(PeerNet::IdentityMode::ADDR_BASED);

    switch (mode) {
        case mode::Bracha: {
            BrachaHandler bracha(my_name, addr, port, pconfig, peers,
                                is_byzantine, f);
            break;
        }
        case mode::StreamlinedBracha: {
            StreamlinedBrachaHandler streamlined_bracha(
                my_name, addr, port, pconfig, peers, is_byzantine, f);
            break;
        }
        case mode::OptimisticBRBNaive: {
            OptimisticBRBHandlerNaive optimistic_brb_naive(my_name, addr, port, pconfig, peers, is_byzantine, f);
            break;
        }
        case mode::OptimisticBRB: {
            OptimisticBRB optimistic_brb(my_name, addr, port, pconfig, peers, is_byzantine, f);
            break;
        }
        default: {
            printf("ERROR: Unknown mode: %d\n", mode);
            fflush(stdout);
            break;
        }
    }
    return 0;
}