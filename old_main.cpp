#include "salticidae/event.h"
#include "salticidae/msg.h"
#include "salticidae/network.h"
#include "salticidae/stream.h"
#include <cstdio>
#include <string>
#include <unordered_map>
#include <vector>

using salticidae::DataStream;
using salticidae::htole;
using salticidae::letoh;
using salticidae::MsgNetwork;
using salticidae::NetAddr;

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
};

struct MsgSend {
  static const uint8_t opcode = 0x0;
  DataStream serialized;
  std::string sender;
  Payload payload;

  MsgSend(const std::string &sender, const Payload &payload) {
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
  static const uint8_t opcode = 0x0;
  DataStream serialized;
  std::string sender;
  Payload payload;

  MsgEcho(const std::string &sender, const Payload &payload) {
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

const uint8_t MsgSend::opcode;

using MsgNetworkByteOp = MsgNetwork<uint8_t>;

struct MyNet : public MsgNetworkByteOp {
  std::string my_name;
  std::vector<NetAddr> peer_addrs;
  std::vector<std::string> peer_addrs_names;
  std::unordered_map<std::string, conn_t> active_connections;

  MyNet(const salticidae::EventContext &ec, std::string name,
        std::vector<NetAddr> &peer_addrs)
      : MsgNetwork<uint8_t>(ec, MsgNetwork::Config()), my_name(name),
        peer_addrs(peer_addrs) {

    // Register Handlers
    reg_handler(salticidae::generic_bind(&MyNet::on_receive_send, this,
                                         std::placeholders::_1,
                                         std::placeholders::_2));

    reg_conn_handler([this](const ConnPool::conn_t &conn, bool connected) {
      if (connected) {
        // TODO: Broadcast node and message should be read from a config file.
        if (my_name == "node-0") {
          const std::string message = "My message.";
          Payload payload(my_name, message);
          send_msg_deferred(MsgSend(my_name, payload),
                            salticidae::static_pointer_cast<Conn>(conn));
        }
      } else {
        printf("[%s] disconnected, retrying.\n", this->my_name.c_str());
        fflush(stdout);
        /* try to reconnect to the same address */
        connect(conn->get_addr());
      }
      return true;
    });
  }

  void on_receive_send(MsgSend &&msg, const MyNet::conn_t &conn) {
    printf("Received SEND from %s\n", msg.sender.c_str());
    fflush(stdout);
    send_msg_deferred(MsgEcho(my_name, msg.payload), conn);
  }
};

int main(int argc, char *argv[]) {
  if (argc < 4) {
    printf(
        "Usage: ./node <name> <listen_addr> <peer1_addr> <peer2_addr> ...\n");
    return 1;
  }

  std::string my_name = argv[1];
  NetAddr my_addr(argv[2]);
  std::vector<NetAddr> peer_addrs;
  std::vector<std::string> peer_addrs_names;
  for (int i = 3; i < argc; i++) {
    peer_addrs.push_back(NetAddr(argv[i]));
    size_t pos = std::string(argv[i]).find(':');
    if (pos != std::string::npos) {
      std::string result = std::string(argv[i]).substr(0, pos);
      peer_addrs_names.push_back(result);
    }
  }

  salticidae::EventContext ec;
  MyNet node(ec, my_name, peer_addrs);

  std::thread t([&]() { ec.dispatch(); });

  node.start();
  node.listen(my_addr);

  for (int i = 0; i < peer_addrs.size(); ++i) {
    if (my_name < peer_addrs_names[i]) {
      node.connect(peer_addrs[i]);
    }
  }

  /* the main loop can be shutdown by ctrl-c or kill */
  auto shutdown = [&](int) { ec.stop(); };
  salticidae::SigEvent ev_sigint(ec, shutdown);
  salticidae::SigEvent ev_sigterm(ec, shutdown);
  ev_sigint.add(SIGINT);
  ev_sigterm.add(SIGTERM);

  t.join();
  return 0;
}