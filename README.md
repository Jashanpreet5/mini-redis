# mini-redis-cpp

A thread-safe, persistent, in-memory key-value store in C++17 (no external libraries) with a TCP server.

## Features
- **LRU eviction**: `unordered_map` + `std::list`, O(1) get/set/del (`list::splice` moves a node to MRU without copying or invalidating iterators)
- **TTL**: lazy expiry on access + background sweeper thread driven by an ordered expiry index (O(log n) per expired key)
- **Sharding**: keys hash to N shards, one mutex per shard, so threads touching different shards never contend
- **Write-ahead log**: append-only, binary-safe, TTL stored as absolute unix-ms, written by a background thread (group commit every 20ms) so **no disk I/O happens while a lock is held**
- **Recovery**: replay tolerates a torn final record (crash mid-write); log is compacted on every startup
- **TCP server**: thread per connection, line protocol, supports pipelining

## Build & run (Linux / macOS / WSL)
    ./build.sh
    ./tests                       # unit + recovery + 8-thread stress test
    ./server 6380 100000 16       # port, capacity, shards   (add a 4th arg to change WAL path)
    nc 127.0.0.1 6380             # then: SET a 1 EX 30 / GET a / TTL a / STATS / KEYS
    ./bench inproc 8 16 5         # threads, shards, seconds
    ./bench net 6380 8 5 32       # port, clients, seconds, pipeline depth

## Commands
`SET key value [EX seconds]`, `GET`, `DEL`, `EXISTS`, `TTL`, `KEYS`, `STATS`, `PING`, `QUIT`

## Design decisions / trade-offs (know these for interviews)
| Decision | Why | Trade-off |
|---|---|---|
| Sharded locks instead of one global mutex | Less contention under many threads | LRU is per-shard, so eviction is approximate globally |
| WAL written by a background thread | Keeps disk I/O out of the critical section | Up to ~20ms of writes can be lost on a hard crash (like Redis `appendfsync everysec`); flush goes to the OS, not `fsync` |
| TTL as absolute unix-ms in the WAL | TTLs stay correct across restarts | Depends on wall-clock; in memory I use `steady_clock` to be immune to clock jumps |
| Ordered expiry index (`std::set`) | Sweeper only touches expired keys | Extra memory + O(log n) on TTL writes |
| Compaction on startup only | Simple and safe (write temp file, atomic rename) | Log can grow during a long run |
| Thread per client | Simple to reason about | Does not scale to 10k+ connections (epoll would) |
| One mutex per shard, never nested | Deadlock is impossible by construction | n/a |

## Correctness testing
- LRU order, TTL (lazy and background), WAL recovery incl. TTL persistence, binary values, torn-tail
- Stress: 8 threads x 100k random ops; checks no corrupted values, `hits + misses == total GETs`, `size <= capacity`
- Clean under **ThreadSanitizer, AddressSanitizer and UBSan**

## Known limitations / future work
epoll-based event loop, RESP protocol compatibility, `fsync` policy option, global (not per-shard) LRU, values with spaces over the wire.
