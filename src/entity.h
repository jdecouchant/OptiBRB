#pragma once

#include "message.h"
#include <optional>
#include <string>

struct ThroughputTest {
    int broadcast_interval_ms;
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
    int broadcast_interval_ms = 1000;

    ClientConstructor(
        std::optional<ThroughputTest> throughput = std::nullopt,
        std::optional<NormalTest> normal = std::nullopt,
        CommitteeInfo comm = {},
        std::string comm_dir = "",
        int bcast_ms = 1000
    ) : throughput_test(throughput),
        normal_test(normal),
        committee_info(std::move(comm)),
        committee_dir(std::move(comm_dir)),
        broadcast_interval_ms(bcast_ms) {}
};