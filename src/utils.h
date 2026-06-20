#pragma once

#include <vector>
#include <algorithm>
#include "constants.h"
#include "quill/Logger.h"
#include "quill/LogMacros.h"
#include <cstdint>

inline void build_sets(int opt_size, std::vector<std::string>& opt, std::vector<std::string>& rec, std::vector<std::string>& committee_pool, int f, std::vector<std::string>& non_pool) {
    for (int i = 0; i < opt_size && i < (int)committee_pool.size(); ++i)
        opt.push_back(committee_pool[i]);
    rec = opt;
    for (int i = 0; i < f && i < (int)non_pool.size(); ++i)
        rec.push_back(non_pool[i]);
    std::sort(rec.begin(), rec.end());
}

inline bool is_element_in_vector(const std::string& elem, const std::vector<std::string>& v) {
    return std::find(v.begin(), v.end(), elem) != v.end();
}

// Inserts `item` into `v` only if not already present. Linear scan, intended for
// the small (≤ n) per-bid signer sets that used to be std::set<std::string>.
// At n in the 4–30 range, a contiguous vector with linear search is faster than
// a red-black tree (no per-node heap allocation, much better cache behavior).
template <typename T>
inline bool insert_if_absent(std::vector<T>& v, const T& item) {
    if (std::find(v.begin(), v.end(), item) == v.end()) {
        v.push_back(item);
        return true;
    }
    return false;
}

template <typename EpochMap, typename LatencyMap>
inline void print_epoch_latency(quill::Logger* logger, std::string id, int epoch, EpochMap& epoch_to_bids, LatencyMap& bid_to_latency) {
    double sum = 0.0;
    for (const std::string& bid : epoch_to_bids[epoch]) {
        sum += bid_to_latency[bid];
    }
    const double avg = sum / constants::TRIGGER_CONSENSUS_THRESHOLD;
    LOG_INFO(logger, "[LATENCY] {} epoch {}: avg delivery latency = {:.2f} ms ({} messages)",
            id, epoch, avg, constants::TRIGGER_CONSENSUS_THRESHOLD);
}

namespace optibrb {
    struct Peer {
	    std::string id;
	    std::string address;
	    int port;
    };
}

inline bool isProcessInCommittee(uint64_t committee, int p) {
    if (p < 0 || p > 63) {
        return false;
    }
    return (committee & (1ULL << (63 - p))) != 0;
}

inline uint64_t committeeDifference(uint64_t a, uint64_t b) {
    return a - b;
}

inline auto to_bin = [](int n, uint64_t val) {
    std::string s(n, '0');
    for (int i = 0; i < n; ++i) {
        if (val & (1ULL << (63 - i))) {
            s[i] = '1';
        }
    }
    return s;
};
