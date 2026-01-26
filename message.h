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

enum class RecoverTag : uint8_t {
  SEND_SET = 0,
  ECHO_SET = 1,
  OTHERS = 2
};

#define KGREEN "\e[0;92m"
#define KRESET "\e[0m"

struct Payload {
  std::string sender;
  std::string message;

  Payload() {};

  Payload(const std::string &sender, const std::string &message) {
    this->sender = sender;
    this->message = message;
  }

  void serialize(DataStream &s) const {
    s << htole((uint32_t)sender.length());
    s << sender;
    s << htole((uint32_t)message.length());
    s << message;
  }

  void deserialize(DataStream &s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);

    s >> len;
    len = letoh(len);
    message = std::string((const char *)s.get_data_inplace(len), len);
  }

  bool operator<(const Payload &other) const {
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

struct MsgRecover {
  static const uint8_t opcode = 0x6;
  DataStream serialized;
  std::string sender;
  RecoverTag tag;

  MsgRecover(const std::string &sender, RecoverTag tag) : sender(sender), tag(tag) {
    serialized << htole((uint32_t)sender.length());
    serialized << sender;
    serialized << static_cast<uint8_t>(tag);
  }

  MsgRecover(DataStream &&s) {
    uint32_t len;
    s >> len;
    len = letoh(len);
    sender = std::string((const char *)s.get_data_inplace(len), len);
    uint8_t tag_val;
    s >> tag_val;
    tag = static_cast<RecoverTag>(tag_val);
  }
};

#endif // MESSAGE_H