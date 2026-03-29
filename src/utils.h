#include <vector>

inline void build_sets(int opt_size, std::vector<std::string>& opt, std::vector<std::string>& rec, std::vector<std::string>& committee_pool, int f, std::vector<std::string>& non_pool) {
    for (int i = 0; i < opt_size && i < (int)committee_pool.size(); ++i)
        opt.push_back(committee_pool[i]);
    rec = opt;
    for (int i = 0; i < f && i < (int)non_pool.size(); ++i)
        rec.push_back(non_pool[i]);
    std::sort(rec.begin(), rec.end());
}

inline bool is_element_in_vector(const std::string& elem, std::vector<std::string>& v) {
    return std::find(v.begin(), v.end(), elem) != v.end();
}