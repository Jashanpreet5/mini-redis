// kv_store.hpp - Sharded, thread-safe in-memory KV store.
//   * LRU eviction   : unordered_map + std::list (O(1) get/set/del)
//   * TTL            : lazy expiry on access + background sweeper using an ordered expiry index
//   * Persistence    : append-only WAL written by a background thread (group commit),
//                      TTL stored as absolute unix-ms, torn-tail tolerant replay,
//                      log compaction (rewrite from snapshot) on every startup
//   * Concurrency    : N shards, one mutex per shard (no I/O ever happens under a shard lock)
#pragma once
#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <fstream>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace mr {

using Steady = std::chrono::steady_clock;
using System = std::chrono::system_clock;

inline int64_t unixMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(System::now().time_since_epoch()).count();
}

struct Entry {
    std::string key, value;
    bool has_ttl = false;
    Steady::time_point expiry{};
};

struct Stats {
    uint64_t hits = 0, misses = 0, evictions = 0, expired = 0, size = 0, capacity = 0;
};

struct SnapshotEntry {
    std::string key, value;
    int64_t expiry_unix_ms;  // 0 = no TTL
};

// ---------------------------------------------------------------- WAL
// Record format (binary safe, length-prefixed):
//   S <klen> <vlen> <expiry_unix_ms>\n<key><value>\n
//   D <klen>\n<key>\n
class Wal {
public:
    explicit Wal(std::string path) : path_(std::move(path)) {}
    ~Wal() { stop(); }

    static std::string formatSet(const std::string& k, const std::string& v, int64_t exp_ms) {
        std::string r = "S " + std::to_string(k.size()) + " " + std::to_string(v.size()) + " " +
                        std::to_string(exp_ms) + "\n";
        r += k;
        r += v;
        r += "\n";
        return r;
    }
    static std::string formatDel(const std::string& k) {
        return "D " + std::to_string(k.size()) + "\n" + k + "\n";
    }

    // Replays the log. Stops silently at the first malformed/truncated record (crash mid-write).
    template <class OnSet, class OnDel>
    void replay(OnSet on_set, OnDel on_del) {
        std::ifstream in(path_, std::ios::binary);
        if (!in) return;
        constexpr size_t kMaxKey = 1u << 20, kMaxVal = 64u << 20;
        std::string header;
        while (std::getline(in, header)) {
            std::istringstream hs(header);
            char op = 0;
            hs >> op;
            if (op == 'S') {
                size_t klen = 0, vlen = 0;
                int64_t exp = 0;
                if (!(hs >> klen >> vlen >> exp) || klen == 0 || klen > kMaxKey || vlen > kMaxVal) break;
                std::string key(klen, '\0'), val(vlen, '\0');
                if (!in.read(&key[0], static_cast<std::streamsize>(klen))) break;
                if (vlen && !in.read(&val[0], static_cast<std::streamsize>(vlen))) break;
                if (in.get() != '\n') break;
                on_set(std::move(key), std::move(val), exp);
            } else if (op == 'D') {
                size_t klen = 0;
                if (!(hs >> klen) || klen == 0 || klen > kMaxKey) break;
                std::string key(klen, '\0');
                if (!in.read(&key[0], static_cast<std::streamsize>(klen))) break;
                if (in.get() != '\n') break;
                on_del(std::move(key));
            } else {
                break;
            }
        }
    }

    // Compaction: write a fresh log containing only live state, then atomically swap it in.
    void rewrite(const std::vector<SnapshotEntry>& snap) {
        std::string tmp = path_ + ".tmp";
        {
            std::ofstream out(tmp, std::ios::binary | std::ios::trunc);
            for (const auto& e : snap) out << formatSet(e.key, e.value, e.expiry_unix_ms);
        }
        std::filesystem::rename(tmp, path_);
    }

    void start() {
        out_.open(path_, std::ios::app | std::ios::binary);
        running_ = true;
        writer_ = std::thread([this] { run(); });
    }

    void stop() {
        {
            std::lock_guard<std::mutex> l(m_);
            if (!running_) return;
            running_ = false;
        }
        cv_.notify_all();
        if (writer_.joinable()) writer_.join();
    }

    // Called while holding a shard lock: only a cheap queue push, never disk I/O.
    void logSet(const std::string& k, const std::string& v, int64_t exp_ms) { push(formatSet(k, v, exp_ms)); }
    void logDel(const std::string& k) { push(formatDel(k)); }

private:
    void push(std::string rec) {
        std::lock_guard<std::mutex> l(m_);
        q_.push_back(std::move(rec));
    }

    // Group commit: every 20ms swap the queue out and write the whole batch with one flush.
    void run() {
        std::deque<std::string> batch;
        for (;;) {
            bool stopping;
            {
                std::unique_lock<std::mutex> l(m_);
                cv_.wait_for(l, std::chrono::milliseconds(20), [this] { return !running_; });
                stopping = !running_;
                batch.swap(q_);
            }
            for (const auto& r : batch) out_ << r;
            if (!batch.empty()) out_.flush();
            batch.clear();
            if (stopping) break;
        }
        out_.close();
    }

    std::string path_;
    std::ofstream out_;
    std::mutex m_;
    std::condition_variable cv_;
    std::deque<std::string> q_;
    bool running_ = false;
    std::thread writer_;
};

// ---------------------------------------------------------------- Shard
class Shard {
    using List = std::list<Entry>;

public:
    Shard(size_t capacity, Wal* wal) : capacity_(std::max<size_t>(capacity, 1)), wal_(wal) {}

    void set(const std::string& key, const std::string& value, int ttl_sec) {
        bool ttl = ttl_sec > 0;
        auto exp = ttl ? Steady::now() + std::chrono::seconds(ttl_sec) : Steady::time_point{};
        int64_t exp_ms = ttl ? unixMs() + static_cast<int64_t>(ttl_sec) * 1000 : 0;
        std::lock_guard<std::mutex> l(mtx_);
        put(key, value, ttl, exp, exp_ms, true);
    }

    std::optional<std::string> get(const std::string& key) {
        std::lock_guard<std::mutex> l(mtx_);
        auto m = map_.find(key);
        if (m == map_.end()) {
            ++misses_;
            return std::nullopt;
        }
        auto it = m->second;
        if (isExpired(*it)) {  // lazy expiration
            eraseIt(it);
            ++expired_;
            ++misses_;
            return std::nullopt;
        }
        list_.splice(list_.begin(), list_, it);  // O(1) move to MRU position
        ++hits_;
        return it->value;
    }

    bool del(const std::string& key) {
        std::lock_guard<std::mutex> l(mtx_);
        auto m = map_.find(key);
        if (m == map_.end()) return false;
        if (wal_) wal_->logDel(key);
        eraseIt(m->second);
        return true;
    }

    bool exists(const std::string& key) {
        std::lock_guard<std::mutex> l(mtx_);
        auto m = map_.find(key);
        return m != map_.end() && !isExpired(*m->second);
    }

    // -2 = missing, -1 = no TTL, otherwise remaining milliseconds
    int64_t ttlMs(const std::string& key) {
        std::lock_guard<std::mutex> l(mtx_);
        auto m = map_.find(key);
        if (m == map_.end()) return -2;
        const Entry& e = *m->second;
        if (!e.has_ttl) return -1;
        auto rem = std::chrono::duration_cast<std::chrono::milliseconds>(e.expiry - Steady::now()).count();
        return rem > 0 ? rem : -2;
    }

    // Background sweeper: removes expired keys in O(log n) each using the expiry index.
    size_t sweep(size_t max_batch = 1000) {
        auto now = Steady::now();
        std::lock_guard<std::mutex> l(mtx_);
        size_t n = 0;
        while (!idx_.empty() && idx_.begin()->first <= now && n < max_batch) {
            auto m = map_.find(idx_.begin()->second);
            if (m != map_.end()) eraseIt(m->second);
            else idx_.erase(idx_.begin());
            ++expired_;
            ++n;
        }
        return n;
    }

    // ---- recovery helpers (called single-threaded before serving) ----
    void restore(const std::string& key, const std::string& value, int64_t exp_unix_ms) {
        int64_t now_ms = unixMs();
        bool ttl = exp_unix_ms != 0;
        std::lock_guard<std::mutex> l(mtx_);
        if (ttl && exp_unix_ms <= now_ms) {  // already expired: newest state of this key is "gone"
            auto m = map_.find(key);
            if (m != map_.end()) eraseIt(m->second);
            return;
        }
        auto exp = ttl ? Steady::now() + std::chrono::milliseconds(exp_unix_ms - now_ms) : Steady::time_point{};
        put(key, value, ttl, exp, exp_unix_ms, false);
    }
    void restoreDel(const std::string& key) {
        std::lock_guard<std::mutex> l(mtx_);
        auto m = map_.find(key);
        if (m != map_.end()) eraseIt(m->second);
    }
    void resetCounters() {
        std::lock_guard<std::mutex> l(mtx_);
        hits_ = misses_ = evictions_ = expired_ = 0;
    }

    void snapshot(std::vector<SnapshotEntry>& out) {
        auto now = Steady::now();
        int64_t now_ms = unixMs();
        std::lock_guard<std::mutex> l(mtx_);
        for (auto it = list_.rbegin(); it != list_.rend(); ++it) {  // LRU -> MRU so replay keeps recency order
            if (isExpired(*it, now)) continue;
            int64_t exp_ms = 0;
            if (it->has_ttl)
                exp_ms = now_ms + std::chrono::duration_cast<std::chrono::milliseconds>(it->expiry - now).count();
            out.push_back({it->key, it->value, exp_ms});
        }
    }

    void collectKeys(std::vector<std::string>& out) {
        auto now = Steady::now();
        std::lock_guard<std::mutex> l(mtx_);
        for (const auto& e : list_)
            if (!isExpired(e, now)) out.push_back(e.key);
    }

    void addStats(Stats& s) {
        std::lock_guard<std::mutex> l(mtx_);
        s.hits += hits_;
        s.misses += misses_;
        s.evictions += evictions_;
        s.expired += expired_;
        s.size += list_.size();
        s.capacity += capacity_;
    }

private:
    static bool isExpired(const Entry& e, Steady::time_point now = Steady::now()) {
        return e.has_ttl && now >= e.expiry;
    }

    void eraseIt(List::iterator it) {
        if (it->has_ttl) idx_.erase({it->expiry, it->key});
        map_.erase(it->key);
        list_.erase(it);
    }

    void put(const std::string& key, const std::string& value, bool ttl, Steady::time_point exp,
             int64_t exp_ms, bool log) {
        if (log && wal_) wal_->logSet(key, value, exp_ms);
        auto m = map_.find(key);
        if (m != map_.end()) {
            auto it = m->second;
            if (it->has_ttl) idx_.erase({it->expiry, key});
            it->value = value;
            it->has_ttl = ttl;
            it->expiry = exp;
            list_.splice(list_.begin(), list_, it);
            if (ttl) idx_.insert({exp, key});
            return;
        }
        if (list_.size() >= capacity_) {  // evict LRU (back of the list)
            eraseIt(std::prev(list_.end()));
            ++evictions_;
        }
        list_.push_front(Entry{key, value, ttl, exp});
        map_[key] = list_.begin();
        if (ttl) idx_.insert({exp, key});
    }

    size_t capacity_;
    Wal* wal_;
    std::mutex mtx_;
    List list_;  // front = MRU, back = LRU
    std::unordered_map<std::string, List::iterator> map_;
    std::set<std::pair<Steady::time_point, std::string>> idx_;  // expiry index
    uint64_t hits_ = 0, misses_ = 0, evictions_ = 0, expired_ = 0;
};

// ---------------------------------------------------------------- Store
class Store {
public:
    Store(size_t capacity, size_t num_shards = 16, const std::string& wal_path = "") {
        num_shards = std::max<size_t>(num_shards, 1);
        if (!wal_path.empty()) wal_ = std::make_unique<Wal>(wal_path);
        size_t per = (capacity + num_shards - 1) / num_shards;
        for (size_t i = 0; i < num_shards; ++i) shards_.push_back(std::make_unique<Shard>(per, wal_.get()));

        if (wal_) {
            wal_->replay([this](std::string k, std::string v, int64_t e) { shardFor(k).restore(k, v, e); },
                         [this](std::string k) { shardFor(k).restoreDel(k); });
            std::vector<SnapshotEntry> snap;
            for (auto& s : shards_) s->snapshot(snap);
            wal_->rewrite(snap);  // compaction + heals a torn tail
            for (auto& s : shards_) s->resetCounters();
            wal_->start();
        }
        sweeper_ = std::thread([this] {
            std::unique_lock<std::mutex> l(sm_);
            while (!stop_) {
                l.unlock();
                for (auto& s : shards_) s->sweep();
                l.lock();
                cv_.wait_for(l, std::chrono::milliseconds(100), [this] { return stop_; });
            }
        });
    }

    ~Store() {
        {
            std::lock_guard<std::mutex> l(sm_);
            stop_ = true;
        }
        cv_.notify_all();
        if (sweeper_.joinable()) sweeper_.join();
        if (wal_) wal_->stop();
    }
    Store(const Store&) = delete;
    Store& operator=(const Store&) = delete;

    void set(const std::string& k, const std::string& v, int ttl_sec = -1) { shardFor(k).set(k, v, ttl_sec); }
    std::optional<std::string> get(const std::string& k) { return shardFor(k).get(k); }
    bool del(const std::string& k) { return shardFor(k).del(k); }
    bool exists(const std::string& k) { return shardFor(k).exists(k); }
    int64_t ttlMs(const std::string& k) { return shardFor(k).ttlMs(k); }

    std::vector<std::string> keys() {
        std::vector<std::string> out;
        for (auto& s : shards_) s->collectKeys(out);
        return out;
    }
    Stats stats() {
        Stats st;
        for (auto& s : shards_) s->addStats(st);
        return st;
    }
    size_t shardCount() const { return shards_.size(); }

private:
    Shard& shardFor(const std::string& k) { return *shards_[std::hash<std::string>{}(k) % shards_.size()]; }

    std::unique_ptr<Wal> wal_;
    std::vector<std::unique_ptr<Shard>> shards_;
    std::thread sweeper_;
    std::mutex sm_;
    std::condition_variable cv_;
    bool stop_ = false;
};

}  // namespace mr
