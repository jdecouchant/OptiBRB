#pragma once

#include "message.h"
#include <optional>
#include <string>

struct ThroughputTest {
    // Fractional ms so aggregate rates that don't divide N*1000 evenly are
    // representable (integer ms quantized e.g. n=13 --desired-rate 5000 to 2 ms
    // = 6500 msg/s actual).
    double broadcast_interval_ms;
    int duration_s;
};

struct NormalTest {
    int num_messages;
};

struct ClientConstructor {
    std::optional<ThroughputTest> throughput_test;
    std::optional<NormalTest> normal_test;
    CommitteeInfo committee_info;
    std::string committee_dir;  // non-empty => DAS5 epoch-polling mode
    double broadcast_interval_ms = 1000;
    // Replicas run Bonomi: SEND goes only to the first Q + f processes on the
    // id ring after this client's index, with no recovery fallback sends.
    bool bonomi_mode = false;

    ClientConstructor(
        std::optional<ThroughputTest> throughput = std::nullopt,
        std::optional<NormalTest> normal = std::nullopt,
        CommitteeInfo comm = {},
        std::string comm_dir = "",
        double bcast_ms = 1000
    ) : throughput_test(throughput),
        normal_test(normal),
        committee_info(std::move(comm)),
        committee_dir(std::move(comm_dir)),
        broadcast_interval_ms(bcast_ms) {}
};