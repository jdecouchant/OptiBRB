#ifndef BYZANTINE_TYPE_H
#define BYZANTINE_TYPE_H

#include <string>
#include <stdexcept>

// PDELAY ("pdelay:P:MS"): each outgoing message is delayed by MS ms with
// probability P (intermittently slow). POMIT ("pomit:P"): each outgoing
// message is dropped with probability P (intermittent omission).
// SELECTIVE ("selective:P"): each outgoing message to a victim replica
// (OPTIBRB_VICTIMS, comma-separated replica indices) is dropped with
// probability P; messages to everyone else are sent normally.
enum class ByzantineType { NONE, EQUIVOCATE, SILENT, SLOW, PDELAY, POMIT, SELECTIVE };

inline ByzantineType parse_byzantine_type(const std::string& s) {
    if (s == "none") return ByzantineType::NONE;
    if (s == "equivocate") return ByzantineType::EQUIVOCATE;
    if (s == "silent") return ByzantineType::SILENT;
    if (s.rfind("slow:", 0) == 0) return ByzantineType::SLOW;
    if (s.rfind("pdelay:", 0) == 0) return ByzantineType::PDELAY;
    if (s.rfind("pomit:", 0) == 0) return ByzantineType::POMIT;
    if (s.rfind("selective:", 0) == 0) return ByzantineType::SELECTIVE;
    throw std::invalid_argument("unknown byzantine type: " + s);
}

inline int parse_slow_delay_ms(const std::string& s) {
    try {
        if (s.rfind("slow:", 0) == 0) return std::stoi(s.substr(5));
        if (s.rfind("pdelay:", 0) == 0) {          // pdelay:P:MS
            const size_t c = s.find(':', 7);
            return c == std::string::npos ? 0 : std::stoi(s.substr(c + 1));
        }
    } catch (...) {}
    return 0;
}

// Probability P of "pdelay:P:MS" / "pomit:P" (0 for other types).
inline double parse_byz_probability(const std::string& s) {
    try {
        if (s.rfind("pdelay:", 0) == 0) return std::stod(s.substr(7, s.find(':', 7) - 7));
        if (s.rfind("pomit:", 0) == 0) return std::stod(s.substr(6));
        if (s.rfind("selective:", 0) == 0) return std::stod(s.substr(10));
    } catch (...) {}
    return 0.0;
}

// Set in main() from argv[3] before the handler is constructed.
inline double g_byz_probability = 0.0;

inline const char* byzantine_type_to_string(ByzantineType t) {
    switch (t) {
        case ByzantineType::NONE: return "none";
        case ByzantineType::EQUIVOCATE: return "equivocate";
        case ByzantineType::SILENT: return "silent";
        case ByzantineType::SLOW: return "slow";
        case ByzantineType::PDELAY: return "pdelay";
        case ByzantineType::POMIT: return "pomit";
        case ByzantineType::SELECTIVE: return "selective";
    }
    return "unknown";
}

#endif // BYZANTINE_TYPE_H
