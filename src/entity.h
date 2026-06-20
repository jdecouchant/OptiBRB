#pragma once

#include "message.h"
#include <optional>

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

    ClientConstructor(
        std::optional<ThroughputTest> throughput = std::nullopt,
        std::optional<NormalTest> normal = std::nullopt,
        CommitteeInfo comm = {}
    ) : throughput_test(throughput), 
        normal_test(normal), 
        committee_info(std::move(comm)) {}
};