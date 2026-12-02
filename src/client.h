#include "entity.h"
#include "message.h"
#include "utils.h"

#include "salticidae/network.h"
#include <atomic>
#include <map>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <string>
#include <vector>
#include <utility>

#include "quill/Logger.h"

struct PhasePool {
    std::vector<std::pair<uint64_t, uint64_t>> send;   // M (opt, rec) pairs
    std::vector<std::pair<uint64_t, uint64_t>> echo;
    std::vector<std::pair<uint64_t, uint64_t>> qecho;
    int epoch = -1;   // pool epoch, from the pool files' own line count
    bool loaded() const { return !send.empty() && !echo.empty() && !qecho.empty(); }
};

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

        // Broadcast related variables.
        ClientConstructor params;
        std::unique_ptr<salticidae::TimerEvent> broadcast_timer;
        std::unique_ptr<salticidae::TimerEvent> startup_timer;

        // DAS5 epoch-polling mode (active when params.committee_dir is non-empty).
        int current_epoch = 0;
        CommitteeInfo current_committee;
        PhasePool committee_pool;
        std::unique_ptr<salticidae::TimerEvent> poll_timer;
        std::unique_ptr<salticidae::TimerEvent> send_timer;

        // Committee files live on the shared FS. Reading them ever runs on a
        // dedicated poller thread, NEVER on the event loop: an NFS hiccup
        // inside the old on-loop poll blocked the send timer for its full
        // duration (measured 300-600ms send gaps landing exactly on the 0.5s
        // poll ticks, job 203526), which the zero-slack committees then turn
        // into a global delivery stall. The thread parses a candidate pool
        // and parks it in pending_pool_; the event-loop timer only swaps it
        // in under the mutex (pointer moves, no I/O).
        std::thread committee_poll_thread_;
        std::mutex pool_mtx_;
        std::unique_ptr<PhasePool> pending_pool_;
        int pending_epoch_ = -1;
        std::atomic<bool> poll_stop_{false};

        std::vector<int> usage_s_send_opt;
        std::vector<int> usage_s_send_rec;
        std::vector<int> usage_s_echo_opt;
        std::vector<int> usage_s_echo_rec;
        std::vector<int> usage_s_q_echo_opt;
        std::vector<int> usage_s_q_echo_rec;

        // Closed-loop flow control (OPTIBRB_CLIENT_WINDOW > 0, needs the
        // replicas' OPTIBRB_ACK_MS > 0). acked_[i] = highest cumulative
        // delivery count replica i reported for this client. A broadcast
        // counts as completed once n-f replicas report it: the (n-f)-th
        // largest count, which f lying or silent replicas cannot move above
        // what some honest replica delivered, nor stall. The send loop keeps
        // sent - completed <= window_; messages the schedule makes due while
        // the window is full wait in the client (counted, logged as [FLOW]).
        long window_ = 0;
        std::vector<uint64_t> acked_;
        std::unordered_map<std::string, int> replica_index_;
        uint64_t completed_ = 0;
        uint64_t window_full_ticks_ = 0;
        std::unique_ptr<salticidae::TimerEvent> flow_log_timer_;
        void handle_delivered_ack(MsgDeliveredAck &&msg, const PeerNet::conn_t &conn);

    public:
        Client(std::string &id, std::string addr, int port, PeerNet::Config pconf, std::vector<optibrb::Peer> peers, int f, ClientConstructor params);
        ~Client();
        void startBroacast(const CommitteeInfo& committee_info);
        void broadcastMessage(const CommitteeInfo& committee_info);
        void startEpochLoop();
        void startContinuousSend();
        bool parseCommitteeLine(const std::string& line, CommitteeInfo& out);
        bool tryLoadNewestCommittee(const std::string& path, int min_epoch, CommitteeInfo& out, int& out_epoch);
        bool parsePhaseFile(const std::string& path, int m, std::vector<std::pair<uint64_t,uint64_t>>& out, int* epoch = nullptr);
        bool tryLoadCommitteePool(const std::string& dir, const std::string& idx, int m, PhasePool& out);
        CommitteeInfo sampleFromPool();
        void recordCommitteeUsage(const CommitteeInfo& c);
        void logAndResetCommitteeUsage(int epoch);
};