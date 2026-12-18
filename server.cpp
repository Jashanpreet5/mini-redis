// server.cpp - TCP front-end for the store (Linux / macOS / WSL).
// Protocol: one text command per line, replies are newline terminated. Pipelining works
// (many commands in one packet -> many replies in one send).
//   SET key value [EX seconds] | GET key | DEL key | EXISTS key | TTL key | KEYS | STATS | PING | QUIT
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <sstream>
#include <thread>

#include "kv_store.hpp"

static std::atomic<bool> g_running{true};
static std::atomic<int> g_active{0};

static std::string upper(std::string s) {
    for (auto& c : s) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    return s;
}

static std::string execute(mr::Store& st, const std::string& line, bool& quit) {
    std::istringstream is(line);
    std::vector<std::string> t;
    for (std::string w; is >> w;) t.push_back(w);
    if (t.empty()) return "";
    std::string c = upper(t[0]);

    if (c == "PING") return "PONG\n";
    if (c == "QUIT") {
        quit = true;
        return "BYE\n";
    }
    if (c == "SET") {
        if (t.size() == 3) {
            st.set(t[1], t[2], -1);
            return "OK\n";
        }
        if (t.size() == 5 && upper(t[3]) == "EX") {
            int ttl = std::atoi(t[4].c_str());
            if (ttl <= 0) return "(error) invalid TTL\n";
            st.set(t[1], t[2], ttl);
            return "OK\n";
        }
        return "(error) usage: SET key value [EX seconds]\n";
    }
    if (c == "GET" && t.size() == 2) {
        auto v = st.get(t[1]);
        return v ? "\"" + *v + "\"\n" : "(nil)\n";
    }
    if (c == "DEL" && t.size() == 2) return st.del(t[1]) ? "(integer) 1\n" : "(integer) 0\n";
    if (c == "EXISTS" && t.size() == 2) return st.exists(t[1]) ? "(integer) 1\n" : "(integer) 0\n";
    if (c == "TTL" && t.size() == 2) {
        int64_t ms = st.ttlMs(t[1]);
        return "(integer) " + std::to_string(ms < 0 ? ms : (ms + 999) / 1000) + "\n";
    }
    if (c == "KEYS") {
        auto k = st.keys();
        if (k.empty()) return "(empty)\n";
        std::string r;
        int i = 1;
        for (auto& key : k) r += std::to_string(i++) + ") " + key + "\n";
        return r;
    }
    if (c == "STATS") {
        auto s = st.stats();
        uint64_t total = s.hits + s.misses;
        std::ostringstream o;
        o << "size=" << s.size << "/" << s.capacity << " shards=" << st.shardCount() << " hits=" << s.hits
          << " misses=" << s.misses << " hit_rate=" << (total ? 100.0 * s.hits / total : 0.0) << "%"
          << " evictions=" << s.evictions << " expired=" << s.expired << "\n";
        return o.str();
    }
    return "(error) unknown command or wrong arguments\n";
}

static bool sendAll(int fd, const std::string& data) {
    size_t off = 0;
    while (off < data.size()) {
        ssize_t n = send(fd, data.data() + off, data.size() - off, 0);
        if (n <= 0) return false;
        off += static_cast<size_t>(n);
    }
    return true;
}

static void handleClient(int fd, mr::Store* store) {
    std::string buf;
    char tmp[16384];
    pollfd p{fd, POLLIN, 0};
    bool quit = false;
    while (g_running && !quit) {
        int r = poll(&p, 1, 200);  // wake up regularly so shutdown is prompt
        if (r < 0) {
            if (errno == EINTR) continue;
            break;
        }
        if (r == 0) continue;
        ssize_t n = recv(fd, tmp, sizeof tmp, 0);
        if (n <= 0) break;
        buf.append(tmp, static_cast<size_t>(n));

        std::string reply;
        size_t start = 0, pos;
        while ((pos = buf.find('\n', start)) != std::string::npos) {
            std::string line = buf.substr(start, pos - start);
            if (!line.empty() && line.back() == '\r') line.pop_back();
            start = pos + 1;
            reply += execute(*store, line, quit);
            if (quit) break;
        }
        buf.erase(0, start);
        if (buf.size() > (1u << 20)) break;  // protect against a client that never sends '\n'
        if (!reply.empty() && !sendAll(fd, reply)) break;
    }
    close(fd);
    --g_active;
}

int main(int argc, char** argv) {
    int port = argc > 1 ? std::atoi(argv[1]) : 6380;
    size_t capacity = argc > 2 ? std::strtoull(argv[2], nullptr, 10) : 100000;
    size_t shards = argc > 3 ? std::strtoull(argv[3], nullptr, 10) : 16;
    std::string wal = argc > 4 ? argv[4] : "mini_redis.wal";

    std::signal(SIGINT, [](int) { g_running = false; });
    std::signal(SIGTERM, [](int) { g_running = false; });
    std::signal(SIGPIPE, SIG_IGN);

    mr::Store store(capacity, shards, wal);

    int lfd = socket(AF_INET, SOCK_STREAM, 0);
    int yes = 1;
    setsockopt(lfd, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof yes);
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(static_cast<uint16_t>(port));
    if (bind(lfd, reinterpret_cast<sockaddr*>(&addr), sizeof addr) < 0 || listen(lfd, 128) < 0) {
        perror("bind/listen");
        return 1;
    }
    std::cout << "mini-redis listening on :" << port << " (capacity=" << capacity << ", shards=" << shards
              << ", wal=" << wal << ")\n" << std::flush;

    pollfd lp{lfd, POLLIN, 0};
    while (g_running) {
        int r = poll(&lp, 1, 200);
        if (r <= 0) continue;
        int cfd = accept(lfd, nullptr, nullptr);
        if (cfd < 0) continue;
        setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof yes);
        ++g_active;
        std::thread(handleClient, cfd, &store).detach();
    }
    close(lfd);
    while (g_active > 0) std::this_thread::sleep_for(std::chrono::milliseconds(10));
    std::cout << "shutdown clean\n";
    return 0;  // ~Store flushes the WAL
}
