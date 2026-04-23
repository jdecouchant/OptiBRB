#include <vector>
#include <map>
#include "constants.h"
#include "quill/Logger.h"
#include "quill/LogMacros.h"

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

template <typename LatencyMap>
inline void print_epoch_latency(quill::Logger* logger, std::string id, int epoch, std::map<int, std::vector<std::string>>& epoch_to_bids, LatencyMap& bid_to_latency) {
    double sum = 0.0;
    for (const std::string& bid : epoch_to_bids[epoch]) {
        sum += bid_to_latency[bid];
    }
    const double avg = sum / constants::TRIGGER_CONSENSUS_THRESHOLD;
    LOG_INFO(logger, "[LATENCY] {} epoch {}: avg delivery latency = {:.2f} ms ({} messages)",
            id, epoch, avg, constants::TRIGGER_CONSENSUS_THRESHOLD);
}
