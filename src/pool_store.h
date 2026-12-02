#ifndef POOL_STORE_H
#define POOL_STORE_H

// Compact committee references (OPTIBRB_COMPACT_COMMITTEES=1).
//
// Each client publishes, once per epoch, a pool of NUM_PHASE_COMMITTEES
// committee tuples (one (opt, rec) pair per phase). A broadcast then names
// its committee by (epoch, index) instead of carrying the six 64-bit
// bitmaps: 4 bytes on the wire instead of 48. Every process resolves the
// reference against the same published pool, so all correct processes map a
// reference to the same committee.
//
// In the prototype, pools are published through the controller's append-only
// files on the shared file system (send_p_<i>.txt, echo_p_<i>.txt,
// qecho_p_<i>.txt; epoch e occupies lines [e*M, (e+1)*M)).
//
// A background thread tails these files incrementally (it reads only the
// bytes appended since its last pass) and keeps every published epoch in
// memory (48 KB per client and epoch). Clients adopt a new pool only after a
// grace period (OPTIBRB_POOL_GRACE_MS, see client.cpp), so replicas normally
// hold a pool before any message references it. On a miss, resolve() runs
// one incremental catch-up pass for that client, which costs at most the
// bytes appended since the last pass, never a rescan of the whole file.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

struct PoolEntry {
    uint64_t send_opt, send_rec, echo_opt, echo_rec, qecho_opt, qecho_rec;
};

class PoolStore {
  public:
    static PoolStore& instance() {
        static PoolStore s;
        return s;
    }

    // Start tailing the pool files of clients 0..num_clients-1 in `dir`.
    void start(const std::string& dir, int num_clients, int m) {
        if (prefetch_.joinable()) return;
        dir_ = dir; num_clients_ = num_clients; m_ = m;
        clients_.clear();
        for (int c = 0; c < num_clients; ++c) clients_.emplace_back(std::make_unique<ClientState>());
        prefetch_ = std::thread([this] { prefetch_loop(); });
    }

    ~PoolStore() {
        stop_ = true;
        if (prefetch_.joinable()) prefetch_.join();
    }

    // Resolve (client, epoch, idx). Never blocks on a sleep: a miss triggers
    // one incremental read of that client's files, then gives up.
    bool resolve(int client, int epoch, int idx, PoolEntry& out) {
        if (client < 0 || client >= num_clients_ || epoch < 0 || idx < 0 || idx >= m_) return false;
        ClientState& cs = *clients_[client];
        if (lookup(cs, epoch, idx, out)) return true;
        misses_.fetch_add(1, std::memory_order_relaxed);
        // At most one on-demand catch-up per client every 20 ms, and only for
        // the next unpublished epoch: a reference far ahead (or a flood of
        // misses) must not turn into file-system reads on the event loop.
        {
            std::lock_guard<std::mutex> lk(cs.data_mtx);
            if (epoch > (int)cs.epochs.size()) return false;
        }
        const int64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        int64_t last = cs.last_catch_up_ms.load(std::memory_order_relaxed);
        if (now - last < 20 || !cs.last_catch_up_ms.compare_exchange_strong(last, now)) return false;
        catch_up(client);
        return lookup(cs, epoch, idx, out);
    }

    uint64_t misses() const { return misses_.load(std::memory_order_relaxed); }

    static int client_index(const std::string& name) {
        const size_t dash = name.rfind('-');
        return dash == std::string::npos ? -1 : std::atoi(name.c_str() + dash + 1);
    }

  private:
    using Pair = std::pair<uint64_t, uint64_t>;

    struct FileTail {
        std::streamoff offset = 0;     // bytes consumed so far
        std::string partial;           // trailing bytes of an incomplete line
        std::vector<Pair> pending;     // parsed lines not yet grouped into an epoch
    };

    struct ClientState {
        std::mutex io_mtx;                              // serializes catch_up()
        FileTail files[3];                              // send, echo, qecho
        std::mutex data_mtx;                            // guards epochs
        std::vector<std::vector<PoolEntry>> epochs;     // epochs[e][idx]
        std::atomic<int64_t> last_catch_up_ms{0};
    };

    std::string dir_;
    int num_clients_ = 0, m_ = 1000;
    std::vector<std::unique_ptr<ClientState>> clients_;
    std::atomic<bool> stop_{false};
    std::atomic<uint64_t> misses_{0};
    std::thread prefetch_;

    static bool lookup(ClientState& cs, int epoch, int idx, PoolEntry& out) {
        std::lock_guard<std::mutex> lk(cs.data_mtx);
        if (epoch >= (int)cs.epochs.size()) return false;
        const auto& pool = cs.epochs[epoch];
        if (idx >= (int)pool.size()) return false;
        out = pool[idx];
        return true;
    }

    // Read the bytes appended to `path` since the last pass and parse the
    // complete lines into t.pending. Returns false if the file shrank (it was
    // rewritten), in which case the caller resets the client.
    static bool tail_file(const std::string& path, FileTail& t) {
        std::ifstream f(path, std::ios::binary);
        if (!f.is_open()) return true;  // not created yet
        f.seekg(0, std::ios::end);
        const std::streamoff size = f.tellg();
        if (size < t.offset) return false;
        if (size == t.offset) return true;
        f.seekg(t.offset);
        std::string buf((size_t)(size - t.offset), '\0');
        f.read(&buf[0], (std::streamsize)buf.size());
        buf.resize((size_t)f.gcount());
        t.offset += (std::streamoff)buf.size();
        std::string data = std::move(t.partial);
        data += buf;
        t.partial.clear();
        size_t start = 0;
        while (true) {
            const size_t nl = data.find('\n', start);
            if (nl == std::string::npos) { t.partial = data.substr(start); break; }
            if (nl > start) {
                const size_t comma = data.find(',', start);
                if (comma != std::string::npos && comma < nl) {
                    try {
                        t.pending.emplace_back(
                            std::stoull(data.substr(start, comma - start), nullptr, 2),
                            std::stoull(data.substr(comma + 1, nl - comma - 1), nullptr, 2));
                    } catch (...) {}
                }
            }
            start = nl + 1;
        }
        return true;
    }

    void catch_up(int client) {
        ClientState& cs = *clients_[client];
        std::lock_guard<std::mutex> io(cs.io_mtx);
        static const char* names[3] = {"/send_p_", "/echo_p_", "/qecho_p_"};
        const std::string idx = std::to_string(client);
        for (int k = 0; k < 3; ++k) {
            if (!tail_file(dir_ + names[k] + idx + ".txt", cs.files[k])) {
                // A file was rewritten from scratch: drop everything for this client.
                for (auto& t : cs.files) t = FileTail{};
                std::lock_guard<std::mutex> lk(cs.data_mtx);
                cs.epochs.clear();
                return;
            }
        }
        // Group complete epochs (m lines in each of the three files).
        while ((int)cs.files[0].pending.size() >= m_ &&
               (int)cs.files[1].pending.size() >= m_ &&
               (int)cs.files[2].pending.size() >= m_) {
            std::vector<PoolEntry> pool(m_);
            for (int i = 0; i < m_; ++i) {
                pool[i] = {cs.files[0].pending[i].first, cs.files[0].pending[i].second,
                           cs.files[1].pending[i].first, cs.files[1].pending[i].second,
                           cs.files[2].pending[i].first, cs.files[2].pending[i].second};
            }
            for (auto& t : cs.files) t.pending.erase(t.pending.begin(), t.pending.begin() + m_);
            std::lock_guard<std::mutex> lk(cs.data_mtx);
            cs.epochs.push_back(std::move(pool));
        }
    }

    void prefetch_loop() {
        while (!stop_) {
            for (int c = 0; c < num_clients_ && !stop_; ++c) catch_up(c);
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }
};

#endif // POOL_STORE_H
