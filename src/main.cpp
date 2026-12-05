#ifndef RECV_CHUNK_KB
#define RECV_CHUNK_KB 64
#endif
#include <cstdio>
#include <cstdlib>

// Wire-size limits for every PeerNetwork (replicas and clients).
constexpr size_t MAX_RECV_BUFF_BYTES = 256 * 1024;

static int env_int(const char* name, int fallback) {
    const char* v = std::getenv(name);
    return (v && *v) ? std::atoi(v) : fallback;
}
constexpr size_t MAX_MSG_BYTES = 128 * 1024;
static_assert(MAX_MSG_BYTES < MAX_RECV_BUFF_BYTES,
              "a message must fit in the receive buffer or its connection stalls");
#if defined(PAYLOAD_BYTES)
// Headroom for sender, broadcast id, committees and framing around the payload.
static_assert(PAYLOAD_BYTES + 4096 <= MAX_MSG_BYTES,
              "PAYLOAD_BYTES does not fit in MAX_MSG_BYTES: raise both limits");
#endif
#include <optional>
#include <sstream>
#include <string>

#include "byzantine_type.h"
#include "constants.h"
#include "protocols/BonomiHandler.h"
#include "protocols/BrachaHandler.h"
#include "protocols/OptiBRB.h"
#include "client.h"
#include "entity.h"

#include "salticidae/network.h"

#include "quill/Backend.h"
#include "quill/Frontend.h"
#include "quill/LogMacros.h"
#include "quill/Logger.h"
#include "quill/sinks/ConsoleSink.h"

using Net = salticidae::PeerNetwork<uint8_t>;

namespace mode {
enum Mode { Bracha = 1, StreamlinedBracha = 2, OptiBRB = 3, Client = 4, Bonomi = 5 };
}

int main(int argc, char *argv[]) {
    if (argc < constants::ARGUMENT_THRESHOLD) {
        fputs(constants::USAGE_STRING, stderr);
        return 1;
    }

    quill::Backend::start();
    quill::Logger* logger = quill::Frontend::create_or_get_logger(
        "root", quill::Frontend::create_or_get_sink<quill::ConsoleSink>("sink_id_1"));
    logger->set_log_level(quill::LogLevel::Info);

    std::string my_name = argv[1];
    int mode = atoi(argv[2]);
    ByzantineType byzantine_type = parse_byzantine_type(argv[3]);
    int slow_delay_ms = parse_slow_delay_ms(argv[3]);
    g_byz_probability = parse_byz_probability(argv[3]);
    std::string addr = argv[4];
    int port = atoi(argv[5]);
    int f = atoi(argv[6]);
    int num_messages = std::atoi(argv[7]);
    std::string committee_str = argv[8];
    // A path has no commas; a binary committee always has exactly 5 commas (6 fields).
    // "bonomi" is a sentinel: the client derives the SEND committee itself from
    // its id ring position (see ClientConstructor::bonomi_mode).
    const bool committee_is_bonomi = (committee_str == "bonomi");
    const bool committee_is_path =
        (committee_str != "none" && !committee_is_bonomi && committee_str.find(',') == std::string::npos);
    CommitteeInfo committee_info;
    if (!committee_is_path && !committee_is_bonomi && committee_str != "none") {
        std::vector<uint64_t> sets;
        std::stringstream ss(committee_str);
        std::string token;
        while (std::getline(ss, token, ',')) {
            sets.push_back(std::stoull(token, nullptr, 2));
        }
        if (sets.size() != 6) {
            LOG_ERROR(logger, "Committee must contain exactly 6 uint64_t sets, got {}: {}",
                      sets.size(), committee_str);
            std::exit(1);
        }
        committee_info.s_send_opt   = sets[0];
        committee_info.s_send_rec   = sets[1];
        committee_info.s_echo_opt   = sets[2];
        committee_info.s_echo_rec   = sets[3];
        committee_info.s_q_echo_opt = sets[4];
        committee_info.s_q_echo_rec = sets[5];
    }
    bool run_consensus = atoi(argv[9]) != 0;
    double broadcast_interval_ms = std::atof(argv[10]);
    if (broadcast_interval_ms <= 0) broadcast_interval_ms = 1000;
    int trigger_threshold = std::atoi(argv[11]);
    if (trigger_threshold <= 0) trigger_threshold = constants::TRIGGER_CONSENSUS_THRESHOLD;
    int send_delay_ms = std::atoi(argv[12]);
    if (send_delay_ms < 0) send_delay_ms = 0;
    int recovery_timeout_ms = std::atoi(argv[13]);
    if (recovery_timeout_ms <= 0) recovery_timeout_ms = 5000;
    int num_replica_peers = std::atoi(argv[14]);
    const int total_peer_args = argc - constants::ARGUMENT_THRESHOLD;

    auto parse_peer = [&](int arg_idx) -> optibrb::Peer {
        const std::string raw = argv[arg_idx];
        size_t first_comma = raw.find(',');
        size_t colon = raw.find(':', first_comma + 1);
        if (first_comma == std::string::npos || colon == std::string::npos) {
            LOG_ERROR(logger, "Peer format incorrect: {}", raw);
            std::exit(1);
        }
        optibrb::Peer p;
        p.id      = raw.substr(0, first_comma);
        p.address = raw.substr(first_comma + 1, colon - first_comma - 1);
        p.port    = std::stoi(raw.substr(colon + 1));
        return p;
    };

    std::vector<optibrb::Peer> peers;
    std::vector<optibrb::Peer> clients;
    for (int i = 0; i < total_peer_args; ++i) {
        optibrb::Peer p = parse_peer(constants::ARGUMENT_THRESHOLD + i);
        if (i < num_replica_peers)
            peers.push_back(p);
        else
            clients.push_back(p);
    }

    PeerNet::Config pconfig;
    pconfig.id_mode(PeerNet::IdentityMode::ADDR_BASED);
    // Network tuning, overridable per run (defaults: today's settings).
    //   OPTIBRB_NWORKER        Salticidae I/O worker threads (default 1)
    //   OPTIBRB_RECV_CHUNK_KB  bytes per recv() call, in KB (default RECV_CHUNK_KB).
    //                          Salticidae zero-fills this much per call.
    const int nworker = env_int("OPTIBRB_NWORKER", 1);
    const int recv_chunk_kb = env_int("OPTIBRB_RECV_CHUNK_KB", RECV_CHUNK_KB);
    if (nworker < 1 || recv_chunk_kb < 1 || size_t(recv_chunk_kb) * 1024 > MAX_RECV_BUFF_BYTES) {
        std::fprintf(stderr, "invalid OPTIBRB_NWORKER=%d or OPTIBRB_RECV_CHUNK_KB=%d\n",
                     nworker, recv_chunk_kb);
        return 1;
    }
    std::fprintf(stderr, "[NETCFG] nworker=%d recv_chunk_kb=%d max_msg_bytes=%zu max_recv_buff_bytes=%zu conn_timeout_s=%d\n",
                 nworker, recv_chunk_kb, MAX_MSG_BYTES, MAX_RECV_BUFF_BYTES, env_int("OPTIBRB_CONN_TIMEOUT_S", 1000000));
    pconfig.nworker(nworker);                    // I/O on multiple threads (default: 1)
    pconfig.recv_chunk_size(size_t(recv_chunk_kb) * 1024);  // bytes per recv() (default: 4 KB)
    pconfig.max_recv_buff_size(MAX_RECV_BUFF_BYTES);  // per-conn recv buffer (default: 4 KB)
    // Salticidae drops the connection on any message above max_msg_size
    // (default 1 KB, silently: warnings are compiled out). It also stops
    // reading once the receive buffer reaches max_recv_buff_size, so a
    // message larger than the buffer could never complete: keep it below.
    pconfig.max_msg_size(MAX_MSG_BYTES);
    pconfig.burst_size(10000);                   // msgs/tick before yielding (default: 1000)
    // Salticidae tears a connection down when its ping-pong chain has not
    // been renewed for conn_timeout seconds (default 180). With all
    // connections set up together, that fired at setup + 180 s on every
    // replica at once (n=31, 4k msg/s: 3/3 runs, +179.6..180.3 s), and the
    // reconnections stalled every broadcast whose committee used a dropped
    // link for 1-5 s (P99 0.75-3.8 s). Crashes are not modelled at the TCP
    // level, so keep connections for the whole run. OPTIBRB_CONN_TIMEOUT_S=180
    // restores the library default.
    pconfig.conn_timeout(env_int("OPTIBRB_CONN_TIMEOUT_S", 1000000));

    switch (mode) {
        case mode::Bracha: {
            // Bracha never reads committee bitmaps — keep them off the wire so
            // byte-level comparisons don't charge the baseline for OptiBRB's
            // overhead (see Payload::include_committees).
            Payload::include_committees = false;
            BrachaHandler bracha(my_name, addr, port, pconfig, peers,
                                byzantine_type, f, clients, trigger_threshold,
                                send_delay_ms, slow_delay_ms);
            break;
        }
        case mode::Bonomi: {
            // Bonomi derives its ring committees from process ids, never from
            // the payload — same wire-format rule as Bracha above.
            Payload::include_committees = false;
            BonomiHandler bonomi(my_name, addr, port, pconfig, peers,
                                 byzantine_type, f, clients, trigger_threshold,
                                 send_delay_ms, slow_delay_ms);
            break;
        }
        case mode::OptiBRB: {
            if (const char* cc = std::getenv("OPTIBRB_COMPACT_COMMITTEES"); cc && std::string(cc) == "1") {
                const char* dir = std::getenv("OPTIBRB_COMMITTEE_DIR");
                if (!dir) {
                    LOG_ERROR(logger, "OPTIBRB_COMPACT_COMMITTEES=1 needs OPTIBRB_COMMITTEE_DIR");
                    std::exit(1);
                }
                Payload::compact_committees = true;
                PoolStore::instance().start(dir, (int)clients.size(), constants::NUM_PHASE_COMMITTEES);
                LOG_INFO(logger, "[COMPACT] committee references on the wire, pools from {}", dir);
            }
            OptiBRB optiBRB(my_name, addr, port, pconfig, peers, byzantine_type, f, run_consensus, clients, trigger_threshold, send_delay_ms, slow_delay_ms, recovery_timeout_ms);
            break;
        }
        case mode::Client: {
            // Clients of Bracha (inline committee string) and Bonomi (sentinel)
            // must match their replicas' wire format: no committee bytes in
            // payloads. OptiBRB clients (committee dir path) keep them.
            if (committee_is_bonomi || (!committee_is_path && committee_str != "none")) {
                Payload::include_committees = false;
            } else if (const char* cc = std::getenv("OPTIBRB_COMPACT_COMMITTEES"); cc && std::string(cc) == "1") {
                Payload::compact_committees = true;
            }
            ClientConstructor params;
            // argv[9] is repurposed for clients: 0 = normal test, -1 = continuous
            // throughput test (SLURM wall-clock terminates). Replicas ignore this.
            const int send_duration_s = atoi(argv[9]);
            if (send_duration_s != 0) {
                params.throughput_test = ThroughputTest{broadcast_interval_ms, send_duration_s};
            } else {
                params.normal_test = NormalTest{num_messages};
            }
            params.broadcast_interval_ms = broadcast_interval_ms;
            if (committee_is_bonomi) {
                params.bonomi_mode = true;
            } else if (committee_is_path) {
                params.committee_dir = committee_str;
            } else {
                params.committee_info = committee_info;
            }
            Client client(my_name, addr, port, pconfig, peers, f, params);
            break;
        }
        default: {
            LOG_ERROR(logger, "ERROR: Unknown mode: {}", mode);
            break;
        }
    }
    return 0;
}