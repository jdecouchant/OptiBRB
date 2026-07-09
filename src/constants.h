#ifndef CONSTANTS_H
#define CONSTANTS_H

namespace constants {

    // --- UI and Logging ---
    constexpr const char* K_GREEN = "\e[0;92m";
    constexpr const char* K_RESET = "\e[0m";
    
    namespace log {
        constexpr const char* SEND_LOG = "[SEND]";
        constexpr const char* RECV_LOG = "[RECV]";
        constexpr const char* FAIL_LOG = "[FAIL]";
        constexpr const char* INFO_LOG = "[INFO]";
    }

    // --- Protocol Defaults ---
    constexpr const char* DEFAULT_MESSAGE = "My message.";
    constexpr const char* MALICIOUS_MESSAGE = "ATTACK!";
    constexpr const char* BROADCASTER_NODE_ID = "node-0";

    // --- Timing (in seconds/microseconds) ---
    constexpr int STARTUP_DELAY_US = 2000000;

    // --- Tags and Symbols ---
    constexpr const char* TAG_OPTIMISTIC = "Q";
    constexpr const char* TAG_RECOVERY = "Q'";
    constexpr const char* TAG_OTHERS = "Π";

    // --- Message Type Names ---
    namespace msg_type {
        constexpr const char* SEND_TYPE = "SEND";
        constexpr const char* ECHO_TYPE = "ECHO";
        constexpr const char* READY_TYPE = "READY";
        constexpr const char* Q_ECHO_TYPE = "Q-ECHO";
        constexpr const char* DELIVERED_TYPE = "DELIVERED";
        constexpr const char* RECOVER_TYPE = "RECOVER";
        constexpr const char* UNKNOWN_TYPE = "UNKNOWN";
    }

    // --- CLI and Usage ---
    constexpr int ARGUMENT_THRESHOLD = 15;
    constexpr const char* USAGE_STRING = "Usage: ./main <name> <mode> <byzantine_type> <listen_addr> <listen_port> <f> <num_messages> <committee> <run_consensus> <broadcast_interval_ms> "
                                        "<trigger_threshold> "
                                        "<send_delay_ms> "
                                        "<recovery_timeout_ms> "
                                        "<num_replica_peers> "
                                        "<peer1_addr> "
                                        "<peer2_addr> ...\n";

    constexpr int TRIGGER_CONSENSUS_THRESHOLD = 10; // default; overridden at runtime via argv[11]
    constexpr bool ENABLE_EPOCH_OBSERVATIONS = true;
    // Observation sampling stride: record observations for 1-in-k broadcast
    // ids (1 = record every bid). Bids are selected by hashing the broadcast
    // id, so every replica tracks the same subset. Trust scoring uses
    // actual/expected ratios, which sampling leaves unbiased. A deployment
    // would key the hash with per-epoch shared randomness so an adversary
    // cannot predict which bids are sampled.
    constexpr unsigned long OBS_SAMPLE_STRIDE = 30;
    // Fraction of an epoch's delivered bids (by delivery order) to include in
    // that epoch's observation report. The trailing bids haven't had enough
    // settling time for slower-but-honest committee members' messages to
    // arrive before the report is snapshotted, which would otherwise look
    // like a missed message.
    constexpr double OBSERVATION_BID_KEEP_FRACTION = 0.6;

    constexpr const char* NaN = "nan";

    constexpr const char* PAYLOAD_4BYTES = "AAAA";
    constexpr const char* PAYLOAD_16BYTES = "AAAAAAAAAAAAAAAA";
    // Transaction-sized payload: HoneyBadgerBFT and the Dumbo line evaluate
    // with 250 B Bitcoin-like transactions, Narwhal/Tusk with 512 B. 256 B
    // keeps the 48 B committee bitmap embedded in OptiBRB messages from
    // dominating byte-level comparisons.
    constexpr const char* PAYLOAD_256BYTES =
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    constexpr bool BYZANTINE_OBSERVATION_LIES = false;

    constexpr double COMMITTEE_POLL_INTERVAL_S = 0.5;

    constexpr int NUM_PHASE_COMMITTEES = 1000;
}

#endif // CONSTANTS_H
