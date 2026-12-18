#!/bin/bash
# Linux / macOS / WSL (server + bench use POSIX sockets; kv_store.hpp + tests are portable)
set -e
F="-std=c++17 -O2 -Wall -Wextra -pthread"
g++ $F server.cpp -o server
g++ $F bench.cpp  -o bench
g++ $F tests.cpp  -o tests
echo "built: ./server ./bench ./tests"
echo "sanitizers:  g++ -std=c++17 -O1 -g -fsanitize=thread  -pthread tests.cpp -o tests_tsan && ./tests_tsan"
echo "             g++ -std=c++17 -O1 -g -fsanitize=address,undefined -pthread tests.cpp -o tests_asan && ./tests_asan"
