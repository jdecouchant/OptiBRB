#pragma once

#include <optional>
#include <vector>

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
    std::vector<int> committee;

    ClientConstructor(
        std::optional<ThroughputTest> throughput = std::nullopt,
        std::optional<NormalTest> normal = std::nullopt,
        std::vector<int> comm = {}
    ) : throughput_test(throughput), 
        normal_test(normal), 
        committee(std::move(comm)) {}
};