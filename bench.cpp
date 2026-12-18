// bench.cpp
//   ./bench inproc <threads> <shards> <seconds>
//   ./bench net    <port> <threads> <seconds> <pipeline>      (server must be running)
// Workload: 80% GET / 20% SET over 100k keys, prints ops/sec and p50/p99 latency.
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "kv_store.hpp"

using Clock = std::chrono::steady_clock;
constexpr int kKeys = 100000;

static void report(const char* what, uint64_t ops, double secs, std::vector<uint32_t>& lat_ns, const char* unit) {
    std::sort(lat_ns.begin(), lat_ns.end());
    auto pct = [&](double p) { return lat_ns.empty() ? 0.0 : lat_ns[static_cast<size_t>(p * (lat_ns.size() - 1))] / 1000.0; };
    std::printf("%-28s %10.0f ops/sec   p50=%.1fus  p99=%.1fus  (%s)\n", what, ops / secs, pct(0.50), pct(0.99), unit);
}

static void benchInproc(int threads, size_t shards, int secs) {
    mr::Store s(kKeys, shards);
    for (int i = 0; i < kKeys / 2; ++i) s.set("key" + std::to_string(i), "value" + std::to_string(i));

    std::atomic<bool> go{false}, stop{false};
    std::atomic<uint64_t> total{0};
    std::vector<std::vector<uint32_t>> lats(threads);
    std::vector<std::thread> th;
    for (int t = 0; t < threads; ++t) {
        th.emplace_back([&, t] {
            std::mt19937 rng(t + 1);
            uint64_t ops = 0;
            while (!go) {}
            while (!stop) {
                std::string key = "key" + std::to_string(rng() % kKeys);
                bool sample = (ops & 15) == 0;
                auto t0 = sample ? Clock::now() : Clock::time_point{};
                if (rng() % 10 < 8) (void)s.get(key);
                else s.set(key, "value");
                if (sample)
                    lats[t].push_back(static_cast<uint32_t>(
                        std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0).count()));
                ++ops;
            }
            total += ops;
        });
    }
    auto t0 = Clock::now();
    go = true;
    std::this_thread::sleep_for(std::chrono::seconds(secs));
    stop = true;
    for (auto& x : th) x.join();
    double el = std::chrono::duration<double>(Clock::now() - t0).count();
    std::vector<uint32_t> all;
    for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
    char name[64];
    std::snprintf(name, sizeof name, "inproc %dT / %zu shard(s)", threads, shards);
    report(name, total, el, all, "per-op");
}

static void benchNet(int port, int threads, int secs, int pipeline) {
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> total{0};
    std::vector<std::vector<uint32_t>> lats(threads);
    std::vector<std::thread> th;
    for (int t = 0; t < threads; ++t) {
        th.emplace_back([&, t] {
            int fd = socket(AF_INET, SOCK_STREAM, 0);
            sockaddr_in a{};
            a.sin_family = AF_INET;
            a.sin_port = htons(static_cast<uint16_t>(port));
            inet_pton(AF_INET, "127.0.0.1", &a.sin_addr);
            if (connect(fd, reinterpret_cast<sockaddr*>(&a), sizeof a) < 0) {
                perror("connect");
                return;
            }
            int yes = 1;
            setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);
            std::mt19937 rng(t + 1);
            uint64_t ops = 0;
            char buf[65536];
            while (!stop) {
                std::string req;
                for (int i = 0; i < pipeline; ++i) {
                    std::string key = "key" + std::to_string(rng() % kKeys);
                    req += (rng() % 10 < 8) ? "GET " + key + "\n" : "SET " + key + " value\n";
                }
                auto t0 = Clock::now();
                if (send(fd, req.data(), req.size(), 0) < 0) break;
                int lines = 0;
                while (lines < pipeline) {
                    ssize_t n = recv(fd, buf, sizeof buf, 0);
                    if (n <= 0) { lines = -1; break; }
                    lines += static_cast<int>(std::count(buf, buf + n, '\n'));
                }
                if (lines < 0) break;
                lats[t].push_back(static_cast<uint32_t>(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - t0).count()));
                ops += pipeline;
            }
            total += ops;
            close(fd);
        });
    }
    auto t0 = Clock::now();
    std::this_thread::sleep_for(std::chrono::seconds(secs));
    stop = true;
    for (auto& x : th) x.join();
    double el = std::chrono::duration<double>(Clock::now() - t0).count();
    std::vector<uint32_t> all;
    for (auto& v : lats) all.insert(all.end(), v.begin(), v.end());
    char name[64];
    std::snprintf(name, sizeof name, "tcp %d clients, pipeline %d", threads, pipeline);
    report(name, total, el, all, "per round-trip");
}

int main(int argc, char** argv) {
    std::string mode = argc > 1 ? argv[1] : "";
    if (mode == "inproc" && argc >= 5) benchInproc(std::atoi(argv[2]), std::strtoull(argv[3], nullptr, 10), std::atoi(argv[4]));
    else if (mode == "net" && argc >= 6) benchNet(std::atoi(argv[2]), std::atoi(argv[3]), std::atoi(argv[4]), std::atoi(argv[5]));
    else std::cerr << "usage:\n  bench inproc <threads> <shards> <seconds>\n  bench net <port> <threads> <seconds> <pipeline>\n";
    return 0;
}
