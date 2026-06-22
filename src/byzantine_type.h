#ifndef BYZANTINE_TYPE_H
#define BYZANTINE_TYPE_H

#include <string>
#include <stdexcept>

enum class ByzantineType { NONE, EQUIVOCATE, SILENT, SLOW };

inline ByzantineType parse_byzantine_type(const std::string& s) {
    if (s == "none") return ByzantineType::NONE;
    if (s == "equivocate") return ByzantineType::EQUIVOCATE;
    if (s == "silent") return ByzantineType::SILENT;
    if (s.rfind("slow:", 0) == 0) return ByzantineType::SLOW;
    throw std::invalid_argument("unknown byzantine type: " + s);
}

inline int parse_slow_delay_ms(const std::string& s) {
    if (s.rfind("slow:", 0) != 0) return 0;
    try { return std::stoi(s.substr(5)); }
    catch (...) { return 0; }
}

inline const char* byzantine_type_to_string(ByzantineType t) {
    switch (t) {
        case ByzantineType::NONE: return "none";
        case ByzantineType::EQUIVOCATE: return "equivocate";
        case ByzantineType::SILENT: return "silent";
        case ByzantineType::SLOW: return "slow";
    }
    return "unknown";
}

#endif // BYZANTINE_TYPE_H
