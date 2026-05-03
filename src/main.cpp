#include <sstream>
#include <string>

#include "byzantine_type.h"
#include "constants.h"
#include "protocols/BrachaHandler.h"
#include "protocols/StreamlinedBrachaHandler.h"
#include "protocols/OptiBRB.h"

#include "salticidae/network.h"

#include "quill/Backend.h"
#include "quill/Frontend.h"
#include "quill/LogMacros.h"
#include "quill/Logger.h"
#include "quill/sinks/ConsoleSink.h"

using Net = salticidae::PeerNetwork<uint8_t>;

namespace mode {
enum Mode { Bracha = 1, StreamlinedBracha = 2, OptiBRB = 3 };
}

int main(int argc, char *argv[]) {
    if (argc < constants::ARGUMENT_THRESHOLD) {
        fputs(constants::USAGE_STRING, stderr);
        return 1;
    }

    quill::Backend::start();
    quill::Logger* logger = quill::Frontend::create_or_get_logger(
        "root", quill::Frontend::create_or_get_sink<quill::ConsoleSink>("sink_id_1"));
    logger->set_log_level(quill::LogLevel::Debug);

    std::string my_name = argv[1];
    int mode = atoi(argv[2]);
    ByzantineType byzantine_type = parse_byzantine_type(argv[3]);
    std::string addr = argv[4];
    int port = atoi(argv[5]);
    int f = atoi(argv[6]);
    int num_messages = std::atoi(argv[7]);
    std::string committee_str = argv[8];
    std::vector<int> committee;
    if (committee_str != "none") {
        std::stringstream ss(committee_str);
        std::string token;
        while (std::getline(ss, token, ',')) {
            committee.push_back(std::stoi(token));
        }
    }
    bool run_consensus = atoi(argv[9]) != 0;
    int broadcast_interval_ms = std::atoi(argv[10]);
    if (broadcast_interval_ms <= 0) broadcast_interval_ms = 1000;
    const int number_of_peers = argc - constants::ARGUMENT_THRESHOLD;

    std::vector<Peer> peers;
    peers.resize(number_of_peers);
    for (int i = 0; i < peers.size(); ++i) {
        const std::string raw_peer = argv[constants::ARGUMENT_THRESHOLD + i];
        Peer current;
        size_t first_comma = raw_peer.find(',');
        size_t colon = raw_peer.find(':', first_comma + 1);

        if (first_comma == std::string::npos || colon == std::string::npos) {
            LOG_ERROR(logger, "Peer format incorrect: {}", raw_peer);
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
    pconfig.id_mode(PeerNet::IdentityMode::ADDR_BASED);
    pconfig.nworker(4);                          // I/O on multiple threads (default: 1)
    pconfig.recv_chunk_size(64 * 1024);          // bytes per recv() (default: 4 KB)
    pconfig.max_recv_buff_size(256 * 1024);      // per-conn recv buffer (default: 4 KB)
    pconfig.burst_size(10000);                   // msgs/tick before yielding (default: 1000)

    switch (mode) {
        case mode::Bracha: {
            BrachaHandler bracha(my_name, addr, port, pconfig, peers,
                                byzantine_type, f, broadcast_interval_ms);
            break;
        }
        case mode::StreamlinedBracha: {
            StreamlinedBrachaHandler streamlined_bracha(
                my_name, addr, port, pconfig, peers, byzantine_type, f);
            break;
        }
        case mode::OptiBRB: {
            OptiBRB optiBRB(my_name, addr, port, pconfig, peers, byzantine_type, f, num_messages, committee, run_consensus, broadcast_interval_ms);
            break;
        }
        default: {
            LOG_ERROR(logger, "ERROR: Unknown mode: {}", mode);
            break;
        }
    }
    return 0;
}