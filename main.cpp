#include <string>

#include "BrachaHandler.h"
#include "StreamlinedBrachaHandler.h"
#include "salticidae/network.h"

using Net = salticidae::PeerNetwork<uint8_t>;

namespace mode {
enum Mode { Bracha = 1, StreamlinedBracha = 2 };
}

int main(int argc, char *argv[]) {
  const int argument_threshold = 6;
  if (argc < argument_threshold) {
    printf("Usage: ./main <name> <mode> <is_byzantine> <f> <listen_addr> "
           "<peer1_addr> "
           "<peer2_addr> ...\n");
    return 1;
  }

  std::string my_name = argv[1];
  int mode = atoi(argv[2]);
  bool is_byzantine = atoi(argv[3]);
  salticidae::NetAddr my_addr(argv[4]);
  int f = atoi(argv[5]);
  const int number_of_peers = argc - argument_threshold;

  std::vector<std::string> peers;
  std::vector<std::string> peers_names;
  peers.resize(number_of_peers);
  for (int i = 0; i < peers.size(); ++i) {
    peers[i] = argv[argument_threshold + i];
    size_t pos = std::string(peers[i]).find(':');
    if (pos != std::string::npos) {
      std::string peer_name = std::string(peers[i]).substr(0, pos);
      peers_names.push_back(peer_name);
    } else {
      printf("ERROR. input string: %s\n", peers[i].c_str());
      fflush(stdout);
      return 1;
    }
  }

  PeerNet::Config pconfig;
  // TODO: Investigate if this id_mode is actually needed or not.
  pconfig.id_mode(PeerNet::IdentityMode::ADDR_BASED);

  switch (mode) {
    case mode::Bracha: {
        BrachaHandler bracha(my_name, my_addr, pconfig, peers, peers_names,
                            is_byzantine, f);
        break;
    }
    default: {
        printf("ERROR: Unknown mode: %d\n", mode);
        fflush(stdout);
        break;
    }
  }
  return 0;
}