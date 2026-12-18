#include <atomic>
#include <cstdio>
#include <iostream>
#include <random>
#include <thread>

#include "kv_store.hpp"

using namespace mr;

static int g_failed = 0;
#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::cerr << "  FAIL " << __FILE__ << ":" << __LINE__ << "  " #cond "\n"; \
            ++g_failed;                                                          \
        }                                                                        \
    } while (0)

static const char* WAL = "test_tmp.wal";

static void testLru() {
    std::cout << "[test] LRU eviction order\n";
    Store s(3, 1);
    s.set("a", "10");
    s.set("b", "20");
    s.set("c", "30");
    CHECK(s.get("a").has_value());  // a becomes MRU
    s.set("d", "40");               // evicts b
    CHECK(!s.get("b").has_value());
    CHECK(s.get("a").value() == "10");
    CHECK(s.get("c").value() == "30");
    CHECK(s.get("d").value() == "40");
    CHECK(s.stats().evictions == 1);
    auto k = s.keys();
    CHECK(k.size() == 3);
}

static void testTtl() {
    std::cout << "[test] TTL: lazy + background sweeper\n";
    Store s(100, 4);
    s.set("temp", "x", 1);
    s.set("keep", "y");
    CHECK(s.get("temp").has_value());
    CHECK(s.ttlMs("temp") > 0 && s.ttlMs("temp") <= 1000);
    CHECK(s.ttlMs("keep") == -1);
    CHECK(s.ttlMs("nope") == -2);
    std::this_thread::sleep_for(std::chrono::milliseconds(1400));
    // nobody touched "temp": the sweeper thread must have removed it
    auto st = s.stats();
    CHECK(st.size == 1);
    CHECK(st.expired == 1);
    CHECK(!s.exists("temp"));
    CHECK(s.exists("keep"));
}

static void testWalRecovery() {
    std::cout << "[test] WAL recovery (values, deletes, TTL persisted, torn tail)\n";
    std::remove(WAL);
    {
        Store s(100, 4, WAL);
        s.set("a", "1");
        s.set("b", "2", 100);
        s.set("c", "3");
        s.del("c");
        s.set("a", "10");
        s.set("bin", "has spaces\nand newline");
    }  // destructor flushes the WAL
    {
        Store s(100, 4, WAL);
        CHECK(s.get("a").value() == "10");
        CHECK(s.get("b").value() == "2");
        CHECK(!s.get("c").has_value());
        CHECK(s.get("bin").value() == "has spaces\nand newline");
        auto ttl = s.ttlMs("b");
        CHECK(ttl > 90000 && ttl <= 100000);  // TTL survived the restart
        CHECK(s.ttlMs("a") == -1);
    }
    {  // simulate crash mid-write: half a record at the end of the file
        std::ofstream f(WAL, std::ios::app | std::ios::binary);
        f << "S 5 100 0\nabc";
    }
    {
        Store s(100, 4, WAL);
        CHECK(s.get("a").value() == "10");  // everything before the torn record is intact
        s.set("after", "crash");
    }
    {
        Store s(100, 4, WAL);
        CHECK(s.get("after").value() == "crash");  // compaction healed the log
    }
    std::remove(WAL);
}

static void testStress() {
    std::cout << "[test] multi-threaded stress (8 threads x 100k ops, WAL on)\n";
    std::remove(WAL);
    constexpr int kThreads = 8, kOps = 100000, kKeys = 5000;
    std::atomic<uint64_t> gets{0};
    std::atomic<bool> corrupted{false};
    {
        Store s(1000, 8, WAL);
        std::vector<std::thread> th;
        for (int t = 0; t < kThreads; ++t) {
            th.emplace_back([&, t] {
                std::mt19937 rng(t + 1);
                uint64_t my_gets = 0;
                for (int i = 0; i < kOps; ++i) {
                    std::string key = "k" + std::to_string(rng() % kKeys);
                    int op = rng() % 10;
                    if (op < 6) {
                        ++my_gets;
                        auto v = s.get(key);
                        if (v && *v != "val-" + key) corrupted = true;  // torn / mixed-up data
                    } else if (op < 9) {
                        s.set(key, "val-" + key, (rng() % 20 == 0) ? 1 : -1);
                    } else {
                        s.del(key);
                    }
                }
                gets += my_gets;
            });
        }
        for (auto& x : th) x.join();
        auto st = s.stats();
        CHECK(!corrupted);
        CHECK(st.hits + st.misses == gets.load());  // every GET counted exactly once => no lost updates
        CHECK(st.size <= st.capacity);
        std::cout << "  hits=" << st.hits << " misses=" << st.misses << " evictions=" << st.evictions
                  << " expired=" << st.expired << " size=" << st.size << "/" << st.capacity << "\n";
    }
    {  // reopen: whatever was persisted must still be self-consistent
        Store s(1000, 8, WAL);
        for (int k = 0; k < kKeys; ++k) {
            std::string key = "k" + std::to_string(k);
            auto v = s.get(key);
            if (v) CHECK(*v == "val-" + key);
        }
    }
    std::remove(WAL);
}

int main() {
    testLru();
    testTtl();
    testWalRecovery();
    testStress();
    if (g_failed == 0) {
        std::cout << "\nALL TESTS PASSED\n";
        return 0;
    }
    std::cout << "\n" << g_failed << " CHECK(S) FAILED\n";
    return 1;
}
