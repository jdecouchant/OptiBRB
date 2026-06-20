#include "entity.h"
#include "message.h"
#include "utils.h"

#include "salticidae/network.h"
#include <map>
#include <unordered_map>
#include <string>

#include "quill/Logger.h"

using salticidae::bytearray_t;
using PeerNet = salticidae::PeerNetwork<uint8_t>;

using std::placeholders::_1;
using std::placeholders::_2;

class Client {
    protected:
        std::string id;
        std::string address;
        int port;

        int f, n;
        uint64_t broadcast_counter = 0;

        salticidae::EventContext pec;
        PeerNet pnet;

        quill::Logger* logger;

        // This map does not contain this node, contains only its peers.
        std::unordered_map<std::string, salticidae::PeerId> name_to_peer;

        // (name, (address, port)) for all nodes.
        std::map<std::string, std::pair<std::string, int>> name_to_address;

        std::map<std::string, std::string> address_to_name;

        std::vector<std::string> nodes_names;

        bool is_throughput_test;

        std::vector<std::string> send_peers_names_optimistic;
        std::vector<std::string> send_peers_names_recovery;
        std::vector<std::string> echo_peers_names_optimistic;
        std::vector<std::string> echo_peers_names_recovery;
        std::vector<std::string> q_echo_peers_names_optimistic;
        std::vector<std::string> q_echo_peers_names_recovery;
        std::vector<std::string> pi_minus_send_peers_optimistic;
        CommitteeInfo committee_info;

        // Broadcast related variables.
        ClientConstructor params;
        std::unique_ptr<salticidae::TimerEvent> broadcast_timer;
        std::unique_ptr<salticidae::TimerEvent> startup_timer;
    
    public:
        Client(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, int f, ClientConstructor params);
        void startBroacast();
        void broadcastMessage();
        void build_committees(const std::vector<int>& committee);
};