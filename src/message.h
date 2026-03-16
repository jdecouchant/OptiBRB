#ifndef MESSAGE_H
#define MESSAGE_H

#include "salticidae/stream.h"
#include "salticidae/type.h"
#include <cstdint>

using salticidae::DataStream;
using salticidae::htole;
using salticidae::letoh;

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

struct Payload {
  std::string sender;
  std::string message;
  std::string broadcast_id;

  Payload() {};

  Payload(const std::string &sender, const std::string &message)
    : sender(sender), message(message) {}

  Payload(const std::string &sender, const std::string &message, const std::string &broadcast_id)
    : sender(sender), message(message), broadcast_id(broadcast_id) {}

  void serialize(DataStream &s) const {
    s << htole((uint32_t)sender.length());
    s << sender;
    s << htole((uint32_t)message.length());
    s << message;
    s << htole((uint32_t)broadcast_id.length());
    s << broadcast_id;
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
  static const uint8_t opcode = 0x0;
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
  static const uint8_t opcode = 0x1;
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
  static const uint8_t opcode = 0x2;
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
  static const uint8_t opcode = 0x3;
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
  static const uint8_t opcode = 0x4;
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

struct MsgDelivered {
  static const uint8_t opcode = 0x5;
  DataStream serialized;
  std::string sender;
  Payload payload;

  MsgDelivered(const std::string &sender, const Payload &payload) : sender(sender), payload(payload) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    payload.serialize(serialized);
  }

  MsgDelivered(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    payload.deserialize(s);
  }
};

struct MsgRecover_DEPRECATED {
  static const uint8_t opcode = 0x6;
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
  static const uint8_t opcode = 0x7;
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
  static const uint8_t opcode = 0x8;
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

#endif // MESSAGE_H
