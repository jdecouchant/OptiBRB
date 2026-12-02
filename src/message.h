#ifndef MESSAGE_H
#define MESSAGE_H

#include "salticidae/stream.h"
#include "salticidae/type.h"
#include <cstdint>
#include "pool_store.h"
#include <functional>

using salticidae::DataStream;
using salticidae::htole;
using salticidae::letoh;

// Start opcodes for these messages from 4 because the first 4 are reserved for Hotstuff.
static const uint8_t msg_send_opcode = 0x04;
static const uint8_t msg_echo_opcode = 0x05;
static const uint8_t msg_ready_opcode = 0x06;
static const uint8_t msg_qecho_opcode = 0x07;
static const uint8_t msg_send_with_tag_opcode = 0x08;
static const uint8_t msg_recover_opcode_DEPRECATED = 0x0A;
static const uint8_t msg_recover_opcode = 0x0B;
static const uint8_t msg_report_opcode = 0x0C;
// 0x0D was the v4 lag-timer PROBE (branch exp-v4-lag-timer): keep it unused.
static const uint8_t msg_delivered_ack_opcode = 0x0E;

enum class SendTag : uint8_t {
  OPTIMISTIC = 0,
  RECOVERY = 1,
  OTHERS = 2
};

enum class RecoverTag_DEPRECATED : uint8_t {
  SEND_SET = 0,
  ECHO_SET = 1,
  OTHERS = 2
};

enum class RecoverTag : uint8_t {
  RECOVERY = 0,
  OTHERS = 1
};

// Bitmask representation of the 6 per-broadcast committee sets.
// Bit i is set when node i (by index in nodes_names) belongs to that set.
// Supports up to 64 nodes; 48 bytes on the wire per Payload.
struct CommitteeInfo {
  uint64_t s_send_opt   = 0;
  uint64_t s_send_rec   = 0;
  uint64_t s_echo_opt   = 0;
  uint64_t s_echo_rec   = 0;
  uint64_t s_q_echo_opt = 0;
  uint64_t s_q_echo_rec = 0;

  // Compact mode: reference into the sending client's published pool.
  // Not part of equality/ordering/hash: two references that resolve to the
  // same bitmaps name the same committee.
  // pool_epoch == NO_POOL_REF: no committee (e.g. RECOVER payloads, which
  // carry only a broadcast id); receivers then leave the bitmaps at zero,
  // exactly as the bitmap encoding transmitted them.
  static constexpr uint16_t NO_POOL_REF = 0xFFFF;
  uint16_t pool_epoch = NO_POOL_REF;
  uint16_t pool_idx   = 0;

  void serialize(DataStream &s) const {
    s << htole(s_send_opt) << htole(s_send_rec)
      << htole(s_echo_opt) << htole(s_echo_rec)
      << htole(s_q_echo_opt) << htole(s_q_echo_rec);
  }

  void deserialize(DataStream &s) {
    s >> s_send_opt;   s_send_opt   = letoh(s_send_opt);
    s >> s_send_rec;   s_send_rec   = letoh(s_send_rec);
    s >> s_echo_opt;   s_echo_opt   = letoh(s_echo_opt);
    s >> s_echo_rec;   s_echo_rec   = letoh(s_echo_rec);
    s >> s_q_echo_opt; s_q_echo_opt = letoh(s_q_echo_opt);
    s >> s_q_echo_rec; s_q_echo_rec = letoh(s_q_echo_rec);
  }

  bool operator==(const CommitteeInfo& o) const {
    return s_send_opt == o.s_send_opt && s_send_rec == o.s_send_rec &&
           s_echo_opt == o.s_echo_opt && s_echo_rec == o.s_echo_rec &&
           s_q_echo_opt == o.s_q_echo_opt && s_q_echo_rec == o.s_q_echo_rec;
  }

  bool operator<(const CommitteeInfo& o) const {
    if (s_send_opt   != o.s_send_opt)   return s_send_opt   < o.s_send_opt;
    if (s_send_rec   != o.s_send_rec)   return s_send_rec   < o.s_send_rec;
    if (s_echo_opt   != o.s_echo_opt)   return s_echo_opt   < o.s_echo_opt;
    if (s_echo_rec   != o.s_echo_rec)   return s_echo_rec   < o.s_echo_rec;
    if (s_q_echo_opt != o.s_q_echo_opt) return s_q_echo_opt < o.s_q_echo_opt;
    return s_q_echo_rec < o.s_q_echo_rec;
  }
};

template<> struct std::hash<CommitteeInfo> {
    size_t operator()(const CommitteeInfo& ci) const noexcept {
        size_t h = 0;
        for (uint64_t v : {ci.s_send_opt, ci.s_send_rec, ci.s_echo_opt,
                           ci.s_echo_rec, ci.s_q_echo_opt, ci.s_q_echo_rec}) {
            h ^= std::hash<uint64_t>{}(v) + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        }
        return h;
    }
};

struct Payload {
  std::string sender;
  std::string message;
  std::string broadcast_id;
  CommitteeInfo committees;

  // Committee bitmaps ride in every OptiBRB message (48 bytes on the wire).
  // Bracha and Bonomi derive their destinations without them, so those modes
  // clear this flag at startup (see main.cpp) and payloads are serialized
  // without the committee fields — otherwise the baselines would pay
  // OptiBRB's wire overhead in byte-level comparisons. Every process in a
  // run uses the same mode, so the flag stays symmetric across
  // serialize/deserialize.
  inline static bool include_committees = true;

  // Compact committees (OPTIBRB_COMPACT_COMMITTEES=1, see pool_store.h):
  // put the 4-byte (epoch, index) reference on the wire instead of the six
  // bitmaps, and resolve it on receipt. Symmetric across all processes.
  inline static bool compact_committees = false;

  Payload() {};

  Payload(const std::string &sender, const std::string &message)
    : sender(sender), message(message) {}

  Payload(const std::string &sender, const std::string &message, const std::string &broadcast_id)
    : sender(sender), message(message), broadcast_id(broadcast_id) {}

  Payload(const std::string &sender, const std::string &message, const std::string &broadcast_id, const CommitteeInfo &committees)
    : sender(sender), message(message), broadcast_id(broadcast_id), committees(committees) {}

  void serialize(DataStream &s) const {
    s << htole((uint32_t)sender.length());
    s << sender;
    s << htole((uint32_t)message.length());
    s << message;
    s << htole((uint32_t)broadcast_id.length());
    s << broadcast_id;
    if (include_committees) {
      if (compact_committees) {
        s << htole(committees.pool_epoch) << htole(committees.pool_idx);
      } else {
        committees.serialize(s);
      }
    }
  }

  void deserialize(DataStream &s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);

    s >> len;
    len = letoh(len);
    message = std::string((const char *)s.get_data_inplace(len), len);

    s >> len;
    len = letoh(len);
    broadcast_id = std::string((const char *)s.get_data_inplace(len), len);

    if (include_committees) {
      if (compact_committees) {
        uint16_t epoch, idx;
        s >> epoch >> idx;
        epoch = letoh(epoch);
        idx = letoh(idx);
        PoolEntry e{};
        if (epoch != CommitteeInfo::NO_POOL_REF &&
            PoolStore::instance().resolve(PoolStore::client_index(sender), epoch, idx, e)) {
          committees.s_send_opt   = e.send_opt;  committees.s_send_rec   = e.send_rec;
          committees.s_echo_opt   = e.echo_opt;  committees.s_echo_rec   = e.echo_rec;
          committees.s_q_echo_opt = e.qecho_opt; committees.s_q_echo_rec = e.qecho_rec;
        }
        committees.pool_epoch = epoch;
        committees.pool_idx = idx;
      } else {
        committees.deserialize(s);
      }
    }
  }

  bool operator<(const Payload &other) const {
    if (this->broadcast_id != other.broadcast_id) {
      return this->broadcast_id < other.broadcast_id;
    }
    if (this->sender != other.sender) {
      return this->sender < other.sender;
    }
    return this->message < other.message;
  }
};
  
struct MsgSend {
  static const uint8_t opcode = msg_send_opcode;
  DataStream serialized;
  std::string sender;
  Payload payload;

  MsgSend(const std::string &sender, const Payload &payload) : sender(sender), payload(payload) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    payload.serialize(serialized);
  }

  MsgSend(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    payload.deserialize(s);
  }
};
  
struct MsgEcho {
  static const uint8_t opcode = msg_echo_opcode;
  DataStream serialized;
  std::string sender;
  Payload payload;

  MsgEcho(const std::string &sender, const Payload &payload) : sender(sender), payload(payload) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    payload.serialize(serialized);
  }

  MsgEcho(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    payload.deserialize(s);
  }
};

struct MsgReady {
  static const uint8_t opcode = msg_ready_opcode;
  DataStream serialized;
  std::string sender;
  Payload payload;

  MsgReady(const std::string &sender, const Payload &payload) : sender(sender), payload(payload) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    payload.serialize(serialized);
  }

  MsgReady(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    payload.deserialize(s);
  }
};

struct MsgQEcho {
  static const uint8_t opcode = msg_qecho_opcode;
  DataStream serialized;
  std::string sender;
  Payload payload;

  MsgQEcho(const std::string &sender, const Payload &payload) : sender(sender), payload(payload) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    payload.serialize(serialized);
  }

  MsgQEcho(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    payload.deserialize(s);
  }
};

struct MsgSendWithTag {
  static const uint8_t opcode = msg_send_with_tag_opcode;
  DataStream serialized;
  std::string sender;
  Payload payload;
  SendTag tag;

  MsgSendWithTag(const std::string &sender, const Payload &payload, SendTag tag) : sender(sender), payload(payload), tag(tag) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    payload.serialize(serialized);
    serialized << static_cast<uint8_t>(tag);
  }

  MsgSendWithTag(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    payload.deserialize(s);
    uint8_t tag_val;
    s >> tag_val;
    tag = static_cast<SendTag>(tag_val);
  }
};

struct MsgRecover_DEPRECATED {
  static const uint8_t opcode = msg_recover_opcode_DEPRECATED;
  DataStream serialized;
  std::string sender;
  std::string broadcast_id;
  RecoverTag_DEPRECATED tag;

  MsgRecover_DEPRECATED(const std::string &sender, const std::string &broadcast_id, RecoverTag_DEPRECATED tag) : sender(sender), broadcast_id(broadcast_id), tag(tag) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    serialized << htole((uint32_t)broadcast_id.length());
    serialized << broadcast_id;
    serialized << static_cast<uint8_t>(tag);
  }

  MsgRecover_DEPRECATED(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    s >> len;
    len = letoh(len);
    broadcast_id = std::string((const char *)s.get_data_inplace(len), len);
    uint8_t tag_val;
    s >> tag_val;
    tag = static_cast<RecoverTag_DEPRECATED>(tag_val);
  }
};

struct MsgRecover {
  static const uint8_t opcode = msg_recover_opcode;
  DataStream serialized;
  std::string sender;
  Payload payload;
  RecoverTag tag;

  MsgRecover(const std::string &sender, const Payload &payload, RecoverTag tag) : sender(sender), payload(payload), tag(tag) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    payload.serialize(serialized);
    serialized << static_cast<uint8_t>(tag);
  }

  MsgRecover(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    payload.deserialize(s);
    uint8_t tag_val;
    s >> tag_val;
    tag = static_cast<RecoverTag>(tag_val);
  }
};

struct MsgReport {
  static const uint8_t opcode = msg_report_opcode;
  DataStream serialized;
  std::string sender;
  std::string observation;

  MsgReport(const std::string &sender, const std::string &observation) : sender(sender), observation(observation) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    serialized << htole((uint32_t)observation.length());
    serialized << observation;
  }

  MsgReport(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    s >> len;
    len = letoh(len);
    observation = std::string((const char *)s.get_data_inplace(len), len);
  }
};

// Replica -> client flow-control feedback: the cumulative number of this
// client's broadcasts the replica has BRB-delivered. Batched (one message per
// client per ack interval, only when the count changed), so its cost does not
// grow with the delivery rate. Cumulative, so a lost or reordered ack is
// harmless: the client keeps the maximum seen per replica.
struct MsgDeliveredAck {
  static const uint8_t opcode = msg_delivered_ack_opcode;
  DataStream serialized;
  std::string replica;
  uint64_t delivered = 0;

  MsgDeliveredAck(const std::string &replica, uint64_t delivered) : replica(replica), delivered(delivered) {
    serialized << htole((uint32_t)replica.length());
    serialized << replica;
    serialized << htole(delivered);
  }

  MsgDeliveredAck(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    replica = std::string((const char *)s.get_data_inplace(len), len);
    s >> delivered;
    delivered = letoh(delivered);
  }
};

#endif // MESSAGE_H
