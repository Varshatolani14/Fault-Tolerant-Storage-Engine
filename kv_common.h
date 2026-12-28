// Shared code for the primary and backup nodes: sockets, the
// storage engine and the write-ahead log. This used to be
// copied in both .cpp files, so a fix in one copy could be
// forgotten in the other. Now there is one copy.
#pragma once

#include <iostream>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>
#include <thread>
#include <mutex>
#include <chrono>
#include <list>
#include <deque>
#include <unordered_map>
#include <algorithm>
#include <cstring>
#include <atomic>
#include <csignal>
#include <cstdio>
#include <filesystem>

#ifdef _WIN32
    #include <winsock2.h>
    #include <ws2tcpip.h>
    #pragma comment(lib, "Ws2_32.lib")
    using socket_t = SOCKET;
    #define CLOSE_SOCKET(s) closesocket(s)
    #define SOCK_INVALID    INVALID_SOCKET
    #define SOCK_ERR        SOCKET_ERROR
#else
    #include <sys/socket.h>
    #include <netinet/in.h>
    #include <arpa/inet.h>
    #include <unistd.h>
    using socket_t = int;
    #define CLOSE_SOCKET(s) close(s)
    #define SOCK_INVALID    (-1)
    #define SOCK_ERR        (-1)
#endif

using namespace std;

// A single command line may be at most this long. Without a limit,
// a client that never sends a newline makes the server buffer
// input in memory forever.
static const size_t MAX_LINE = 8192;

// Parse a port / small number without stoi() throwing at us.
static bool parseNumber(const string& text, long long& out) {
    try {
        size_t used = 0;
        out = stoll(text, &used);
        return used == text.size();
    } catch (...) {
        return false;
    }
}

static bool parsePort(const string& text, int& out, bool allowZero) {
    long long value = 0;
    if (!parseNumber(text, value)) return false;
    if (value < (allowZero ? 0 : 1) || value > 65535) return false;
    out = (int)value;
    return true;
}

// Send every byte, not just whatever one send() accepts. A client
// that has already left makes send() fail with EPIPE; on Linux it
// also raises SIGPIPE, which kills the whole process by default.
// MSG_NOSIGNAL (and ignoring SIGPIPE in main) turns that back into
// a normal error we can check.
static bool sendAll(socket_t sock, const string& data) {
    size_t sent = 0;
    while (sent < data.size()) {
#ifdef MSG_NOSIGNAL
        int n = send(sock, data.c_str() + sent,
                     (int)(data.size() - sent), MSG_NOSIGNAL);
#else
        int n = send(sock, data.c_str() + sent,
                     (int)(data.size() - sent), 0);
#endif
        if (n <= 0) return false;
        sent += (size_t)n;
    }
    return true;
}

// ============================================================
//  StorageEngine
//  A plain key-value store. It used to be an LRU cache of 50
//  keys, which silently dropped data: key 51 removed an old
//  key, and because GET changed the order only on the server
//  that was read, the three servers dropped different keys.
//  A database must not drop data, so there is no eviction
//  and no capacity. The list only remembers insertion order
//  for the KEYS command; GET does not change it.
// ============================================================
class StorageEngine {
private:
    list<string> keyOrder;
    unordered_map<string, pair<string, list<string>::iterator>> cacheMap;
    mutex mtx;

public:
    void put(const string& key, const string& value) {
        lock_guard<mutex> lock(mtx);
        auto it = cacheMap.find(key);
        if (it != cacheMap.end()) {
            it->second.first = value;
            return;
        }
        keyOrder.push_back(key);
        auto orderIt = keyOrder.end();
        --orderIt;
        cacheMap[key] = {value, orderIt};
    }

    string get(const string& key) {
        lock_guard<mutex> lock(mtx);
        auto it = cacheMap.find(key);
        if (it == cacheMap.end()) return "NOT_FOUND";
        return it->second.first;
    }

    string del(const string& key) {
        lock_guard<mutex> lock(mtx);
        auto it = cacheMap.find(key);
        if (it == cacheMap.end()) return "NOT_FOUND";
        keyOrder.erase(it->second.second);
        cacheMap.erase(it);
        return "OK";
    }

    vector<string> keys() {
        lock_guard<mutex> lock(mtx);
        return vector<string>(keyOrder.begin(), keyOrder.end());
    }

    int size() {
        lock_guard<mutex> lock(mtx);
        return (int)cacheMap.size();
    }

    void clear() {
        lock_guard<mutex> lock(mtx);
        keyOrder.clear();
        cacheMap.clear();
    }
};

// ============================================================
//  PersistenceManager
//  The write-ahead log. One line per write:
//      "<seq> SET <key> <value> *<crc32>"
//      "<seq> DEL <key> *<crc32>"
//  The CRC is over everything before " *". It lets startup
//  tell a complete line from one that was cut in half by a
//  crash. Old logs without a CRC are still accepted, but a
//  last line with no newline is always half-written.
// ============================================================

// Small CRC32 (IEEE) implementation, no outside library.
static unsigned int crc32Of(const string& data) {
    static unsigned int table[256];
    static bool ready = false;
    if (!ready) {
        for (unsigned int i = 0; i < 256; ++i) {
            unsigned int c = i;
            for (int k = 0; k < 8; ++k)
                c = (c & 1) ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
            table[i] = c;
        }
        ready = true;
    }
    unsigned int crc = 0xFFFFFFFFu;
    for (unsigned char ch : data)
        crc = table[(crc ^ ch) & 0xFF] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFu;
}

static string crcHex(const string& data) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%08x", crc32Of(data));
    return buf;
}

// Running hash of the whole log, FNV-1a 64-bit. Each entry is
// mixed into the hash of all entries before it, so two servers
// with the same sequence number but different data have
// different hashes. That is what STATUS compares in step 9:
// sequence numbers alone cannot see changed data.
static const unsigned long long HASH_START = 14695981039346656037ull;
static unsigned long long hashEntry(unsigned long long hash,
                                    const string& entry) {
    for (unsigned char ch : entry) {
        hash ^= ch;
        hash *= 1099511628211ull;
    }
    hash ^= (unsigned char)'\n';
    hash *= 1099511628211ull;
    return hash;
}

class PersistenceManager {
private:
    string logPath;
    bool   fsyncAlways;
    mutable mutex fileMtx;
    unsigned long long logHash = HASH_START;

    // Split "entry *crc" and check the CRC. Lines from old logs
    // have no CRC; those are accepted as they are.
    bool stripCrc(const string& line, string& entry) {
        size_t pos = line.rfind(" *");
        if (pos == string::npos) {
            entry = line;
            return true;
        }
        string given = line.substr(pos + 2);
        if (given.size() != 8 ||
            given.find_first_not_of("0123456789abcdef") != string::npos) {
            entry = line;
            return true;  // not a CRC suffix, treat as old format
        }
        entry = line.substr(0, pos);
        return crcHex(entry) == given;
    }

    // Parse one log entry. Returns false if the line is broken.
    bool parseEntry(const string& entry, long long& seq,
                    string& cmd, string& key, string& value) {
        istringstream iss(entry);
        string first;
        if (!(iss >> first)) return false;
        seq = 0;
        bool hasSeq = !first.empty() &&
                      first.find_first_not_of("0123456789") == string::npos;
        if (hasSeq) {
            if (!parseNumber(first, seq)) return false;
            if (!(iss >> cmd)) return false;
        } else {
            cmd = first;
        }
        if (!(iss >> key)) return false;
        if (cmd != "SET" && cmd != "DEL") return false;
        value.clear();
        if (cmd == "SET") {
            getline(iss, value);
            if (!value.empty() && value[0] == ' ') value.erase(0, 1);
            if (value.empty()) return false;
        }
        return true;
    }

public:
    explicit PersistenceManager(const string& p, bool fsync = true)
        : logPath(p), fsyncAlways(fsync) {}

    // Replay the log into the engine on startup.
    // Returns the highest sequence number in the log, or -1 if a
    // line in the middle is broken. A broken last line is cut
    // off the file: that write was never answered OK, so losing
    // it is correct, and keeping half of it would join it to
    // the next write and corrupt both.
    long long replay(StorageEngine& engine) {
        ifstream in(logPath, ios::binary);
        if (!in.is_open()) {
            cout << "[WAL] No log found — starting fresh.\n";
            return 0;
        }
        string content((istreambuf_iterator<char>(in)),
                       istreambuf_iterator<char>());
        in.close();

        long long maxSeq = 0;
        int count = 0;
        logHash = HASH_START;
        size_t start = 0;
        while (start < content.size()) {
            size_t newline = content.find('\n', start);
            if (newline == string::npos) {
                cerr << "[WAL] Removing half-written last line in "
                     << logPath << "\n";
                std::error_code ec;
                std::filesystem::resize_file(logPath, start, ec);
                break;
            }
            string line = content.substr(start, newline - start);
            bool isLast = (newline + 1 == content.size());
            if (!line.empty() && line.back() == '\r') line.pop_back();

            string entry;
            long long seq = 0;
            string cmd, key, value;
            bool ok = !line.empty() && stripCrc(line, entry) &&
                      parseEntry(entry, seq, cmd, key, value);
            if (!ok) {
                if (isLast) {
                    cerr << "[WAL] Removing broken last line in "
                         << logPath << ": " << line << "\n";
                    std::error_code ec;
                    std::filesystem::resize_file(logPath, start, ec);
                    break;
                }
                cerr << "[WAL] Broken line in the middle of "
                     << logPath << ": " << line << "\n"
                     << "[WAL] Refusing to start. Fix or remove "
                     << "that line by hand.\n";
                return -1;
            }

            if (cmd == "SET") engine.put(key, value);
            else engine.del(key);
            logHash = hashEntry(logHash, entry);
            if (seq > maxSeq) maxSeq = seq;
            ++count;
            start = newline + 1;
        }
        cout << "[WAL] Replayed " << count
             << " entries. Last sequence: " << maxSeq << "\n";
        return maxSeq;
    }

    // Entries after afterSeq, for catch-up replication.
    // Returns pairs of (seq, "SET key value" / "DEL key").
    vector<pair<long long, string>> readFrom(long long afterSeq) {
        vector<pair<long long, string>> entries;
        ifstream in(logPath);
        if (!in.is_open()) return entries;
        string line;
        while (getline(in, line)) {
            if (line.empty()) continue;
            string entry;
            if (!stripCrc(line, entry)) continue;
            long long seq = 0;
            string cmd, key, value;
            if (!parseEntry(entry, seq, cmd, key, value)) continue;
            if (seq > afterSeq) {
                string rest = cmd + " " + key;
                if (cmd == "SET") rest += " " + value;
                entries.push_back({seq, rest});
            }
        }
        return entries;
    }

    // Append one write, with its CRC.
    // fsync always: ask the disk to really store the line before
    // we answer OK. That survives losing power, but is slower.
    // fsync never: the line sits in the OS cache. Killing the
    // process still keeps it (the OS writes it out), but losing
    // power can lose the last writes.
    void append(long long seq, const string& cmd,
                const string& key, const string& value = "") {
        lock_guard<mutex> lock(fileMtx);
        string entry = to_string(seq) + " " + cmd + " " + key;
        if (!value.empty()) entry += " " + value;
        string line = entry + " *" + crcHex(entry) + "\n";

        FILE* out = fopen(logPath.c_str(), "a");
        if (!out) {
            cerr << "[WAL] Cannot open " << logPath << " for append\n";
            return;
        }
        fwrite(line.c_str(), 1, line.size(), out);
        fflush(out);
        logHash = hashEntry(logHash, entry);
        if (fsyncAlways) {
#ifdef _WIN32
            _commit(_fileno(out));
#else
            fsync(fileno(out));
#endif
        }
        fclose(out);
    }

    unsigned long long hash() const {
        lock_guard<mutex> lock(fileMtx);
        return logHash;
    }

    // Hash of only the first uptoSeq entries. This lets the
    // primary check a backup that is behind: its hash must
    // match the hash of the same prefix of the primary's log.
    unsigned long long hashUpTo(long long uptoSeq) {
        unsigned long long hash = HASH_START;
        if (uptoSeq <= 0) return hash;
        ifstream in(logPath);
        string line;
        while (getline(in, line)) {
            string entry;
            if (!stripCrc(line, entry)) continue;
            long long seq = 0;
            string cmd, key, value;
            if (!parseEntry(entry, seq, cmd, key, value)) continue;
            if (seq > uptoSeq) break;
            hash = hashEntry(hash, entry);
        }
        return hash;
    }

    // Forget the whole log. Used when a backup has diverged and
    // the primary copies all the data to it again from scratch.
    void clear() {
        lock_guard<mutex> lock(fileMtx);
        FILE* out = fopen(logPath.c_str(), "w");
        if (out) fclose(out);
        logHash = HASH_START;
    }
};


// Clean stop on SIGTERM (and Ctrl-C). The handler only sets a
// flag and shuts down the listening socket, which wakes up
// accept() so the main loop can finish and join its threads.
// Log lines are written and closed one at a time, so there is
// no buffered data to lose on the way out.
inline atomic<bool> stopRequested{false};
inline socket_t listeningSocket = SOCK_INVALID;

inline void handleStopSignal(int) {
    stopRequested.store(true);
    if (listeningSocket != SOCK_INVALID) {
#ifdef _WIN32
        shutdown(listeningSocket, SD_BOTH);
#else
        shutdown(listeningSocket, SHUT_RDWR);
#endif
    }
}

inline void installStopHandler() {
    signal(SIGTERM, handleStopSignal);
    signal(SIGINT, handleStopSignal);
}
