/*
 * ============================================================
 *  Distributed KV Store — Primary Node (Final Version)
 * ============================================================
 *
 *  NEW IN FINAL VERSION
 *  --------------------
 *  1. Sequence-numbered WAL
 *     Every write gets a monotonically increasing sequence
 *     number. WAL entries: "1 SET city Chennai"
 *     Primary tracks its own seq; backups report theirs.
 *
 *  2. STATUS command
 *     Returns primary seq, each backup's last-known seq,
 *     and how many writes each backup is behind.
 *     Usage: STATUS
 *
 *  3. KEYS command
 *     Returns all keys currently stored.
 *     Usage: KEYS
 *
 *  4. Backup catch-up on reconnect
 *     When a backup responds to PING with its sequence
 *     number, the primary replays missing WAL entries.
 *
 *  COMPILE (Windows):
 *     g++ -std=c++17 -o primary_node.exe primary_node.cpp -lws2_32
 *
 *  COMPILE (Linux/WSL):
 *     g++ -std=c++17 -pthread -o primary_node primary_node.cpp
 *
 *  USAGE:
 *     primary_node.exe <primaryPort> <backup1Port> <backup2Port>
 *     WAL file is auto-named "kv_primary_<primaryPort>.log", so
 *     multiple independent shard primaries can share one directory.
 *
 *  RUN ORDER (per shard):
 *     1. backup_node.exe <backup1Port>
 *     2. backup_node.exe <backup2Port>
 *     3. primary_node.exe <primaryPort> <backup1Port> <backup2Port>
 *
 *  EXAMPLE (two shards):
 *     backup_node.exe 9002   backup_node.exe 9003
 *     primary_node.exe 9001 9002 9003
 *
 *     backup_node.exe 9012   backup_node.exe 9013
 *     primary_node.exe 9011 9012 9013
 *
 *  COMMANDS:
 *     SET <key> <value>   GET <key>   DEL <key>
 *     PING                STATUS      KEYS
 *
 * ============================================================
 */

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

// ============================================================
//  ReplicaState
//  Tracks the lifecycle state of a single backup replica.
// ============================================================
enum class ReplicaState {
    INITIALIZING,
    HEALTHY,
    NEEDS_SYNC,
    RECOVERING,
    UNREACHABLE,
    DIVERGED
};

static string replicaStateToString(ReplicaState s) {
    switch (s) {
        case ReplicaState::INITIALIZING: return "INITIALIZING";
        case ReplicaState::HEALTHY:      return "HEALTHY";
        case ReplicaState::NEEDS_SYNC:   return "NEEDS_SYNC";
        case ReplicaState::RECOVERING:   return "RECOVERING";
        case ReplicaState::UNREACHABLE:  return "UNREACHABLE";
        case ReplicaState::DIVERGED:     return "DIVERGED";
    }
    return "UNKNOWN";
}

// ============================================================
//  ReplicationResult
//  Structured outcome of a single backup round-trip.
// ============================================================
enum class ReplicationResult {
    SUCCESS,
    GAP,
    UNREACHABLE,
    FAILED
};

// ============================================================
//  ReplicationManager
//  NEW: tracks each backup's last-known sequence number
//       and supports catch-up replication
// ============================================================
class ReplicationManager {
private:
    struct BackupInfo {
        string       host;
        int          port;
        long long    lastSeq = 0;   // last sequence this backup confirmed
        unsigned long long hash = HASH_START;
        ReplicaState state   = ReplicaState::INITIALIZING;
        // One open connection to this backup, reused for every
        // write. Opening a fresh connection per write was simple,
        // but the connect/close cost dominated each write.
        // connMtx makes sure only one thread uses the connection
        // at a time, so replies cannot get mixed up.
        socket_t     conn = SOCK_INVALID;
        string       leftover;
        mutex        connMtx;

        BackupInfo(const string& h, int p) : host(h), port(p) {}
    };

    // deque, not vector: BackupInfo contains a mutex, and its
    // address must stay stable while other threads use it.
    deque<BackupInfo> backups;
    mutex backupMtx;

    BackupInfo* backupAt(size_t index) {
        lock_guard<mutex> lock(backupMtx);
        if (index >= backups.size()) return nullptr;
        return &backups[index];
    }

    bool connectBackup(BackupInfo& b) {
        socket_t s = socket(AF_INET, SOCK_STREAM, 0);
        if (s == SOCK_INVALID) return false;
#ifdef _WIN32
        DWORD tv = 2000;
        setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, (char*)&tv, sizeof(tv));
        setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, (char*)&tv, sizeof(tv));
#else
        struct timeval tv = {2, 0};
        setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
        setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
#endif
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port   = htons(b.port);
        if (inet_pton(AF_INET, b.host.c_str(), &addr.sin_addr) != 1 ||
            connect(s, (sockaddr*)&addr, sizeof(addr)) != 0) {
            CLOSE_SOCKET(s);
            return false;
        }
        b.conn = s;
        b.leftover.clear();
        return true;
    }

    // Send one command on the backup's open connection and read
    // its one-line reply. If the connection has broken (backup
    // restarted, network hiccup), reconnect and try once more.
    // Retrying is safe here: SEQWRITE with an old sequence is a
    // no-op on the backup, and GETSEQ/RESYNC can be repeated.
    // Returns the response, or "" on failure.
    string sendToBackup(BackupInfo& b, const string& cmd) {
        lock_guard<mutex> lock(b.connMtx);
        for (int attempt = 0; attempt < 2; ++attempt) {
            if (b.conn == SOCK_INVALID && !connectBackup(b))
                return "";
            if (!sendAll(b.conn, cmd + "\n")) {
                CLOSE_SOCKET(b.conn);
                b.conn = SOCK_INVALID;
                continue;
            }
            // Read until the newline. One recv() is not a whole
            // reply: TCP can split a reply across packets.
            string resp;
            bool ok = true;
            while (true) {
                size_t pos = b.leftover.find('\n');
                if (pos != string::npos) {
                    resp = b.leftover.substr(0, pos);
                    b.leftover.erase(0, pos + 1);
                    break;
                }
                char buf[256];
                int n = recv(b.conn, buf, sizeof(buf), 0);
                if (n <= 0) { ok = false; break; }
                b.leftover.append(buf, n);
            }
            if (ok) {
                while (!resp.empty() && resp.back() == '\r')
                    resp.pop_back();
                return resp;
            }
            CLOSE_SOCKET(b.conn);
            b.conn = SOCK_INVALID;
            b.leftover.clear();
        }
        return "";
    }

    // Classify a backup response into a structured result.
    // "" (socket failure / timeout) -> UNREACHABLE
    // "OK..."  -> SUCCESS
    // "GAP..." -> GAP
    // anything else -> FAILED
    static ReplicationResult classifyResponse(const string& resp) {
        if (resp.empty())                return ReplicationResult::UNREACHABLE;
        if (resp.substr(0,2) == "OK")    return ReplicationResult::SUCCESS;
        if (resp.substr(0,3) == "GAP")   return ReplicationResult::GAP;
        return ReplicationResult::FAILED;
    }

    // ── Health Monitor ──────────────────────────────────────
    // Background thread: probes UNREACHABLE backups and drives
    // recovery for NEEDS_SYNC backups via catchUpBackup(). All
    // blocking network I/O below runs WITHOUT backupMtx held — the
    // mutex is only ever taken to copy fields out or commit results
    // back, so live writes in replicateWrite() never wait on
    // recovery I/O against another backup.
    static constexpr int HEALTH_CHECK_INTERVAL_SECONDS = 2;

    PersistenceManager* monitorPersistence = nullptr;
    atomic<long long>*  monitorPrimarySeq  = nullptr;
    mutex*              monitorWriteMtx    = nullptr;
    atomic<bool>        monitorRunning{false};
    thread              monitorThread;

    // GETSEQ round-trip, no BackupInfo/lock involved.
    // Reply is "SEQ <number> <log hash>".
    bool queryBackup(BackupInfo& b, long long& outSeq,
                     unsigned long long& outHash) {
        string resp = sendToBackup(b, "GETSEQ");
        if (resp.empty() || resp.substr(0, 3) != "SEQ") return false;
        istringstream iss(resp.substr(4));
        long long seq = 0;
        unsigned long long hash = HASH_START;
        if (!(iss >> seq)) return false;
        iss >> hash;
        outSeq = seq;
        outHash = hash;
        return true;
    }

    // A backup has diverged when it is ahead of the primary, or
    // when its log hash does not match the hash of the same
    // prefix of the primary's log. Same number, different data.
    bool isDiverged(PersistenceManager& persistence,
                    atomic<long long>& currentSeq,
                    long long backupSeq, unsigned long long backupHash) {
        if (backupSeq > currentSeq.load()) return true;
        return backupHash != persistence.hashUpTo(backupSeq);
    }

    // Single SEQWRITE round-trip, no BackupInfo/lock involved.
    ReplicationResult sendSeqWrite(BackupInfo& b,
                                    long long seq, const string& cmd) {
        string resp = sendToBackup(b, "SEQWRITE " + to_string(seq) +
                                      " " + cmd);
        return classifyResponse(resp);
    }

    // The single recovery routine, used by both checkAndCatchUp()
    // (startup, one call per backup) and the Health Monitor's
    // NEEDS_SYNC branch (runtime, one call per tick). Queries the
    // backup's real sequence, replays whatever it's missing from
    // the WAL, and resolves the final state — all unlocked during
    // I/O; backupMtx is only taken to read host/port and to commit
    // the outcome.
    //
    // Transitions: (INITIALIZING|NEEDS_SYNC) -> RECOVERING, then
    // RECOVERING -> HEALTHY on success or RECOVERING -> NEEDS_SYNC
    // if still behind. Unreachable backups go straight to UNREACHABLE.
    void catchUpBackup(size_t index, PersistenceManager& persistence,
                        atomic<long long>& currentSeq) {
        BackupInfo* info = backupAt(index);
        if (!info) return;
        string host = info->host;
        int port = info->port;

        long long backupSeq = 0;
        unsigned long long backupHash = HASH_START;
        if (!queryBackup(*info, backupSeq, backupHash)) {
            cerr << "[Replication] Backup " << host << ":" << port
                 << " unreachable.\n";
            lock_guard<mutex> lock(backupMtx);
            if (index < backups.size())
                backups[index].state = ReplicaState::UNREACHABLE;
            return;
        }

        bool diverged = isDiverged(persistence, currentSeq,
                                   backupSeq, backupHash);
        {
            lock_guard<mutex> lock(backupMtx);
            if (index >= backups.size()) return;
            backups[index].state = diverged ? ReplicaState::DIVERGED
                                            : ReplicaState::RECOVERING;
            backups[index].lastSeq = backupSeq;
            backups[index].hash = backupHash;
        }

        cout << "[Replication] Backup :" << port
             << " is at seq " << backupSeq
             << " (primary at " << currentSeq.load() << ")\n";

        if (diverged) {
            // Same numbers, different data (or backup ahead).
            // There is no safe way to patch that with catch-up
            // entries, so the backup forgets everything and we
            // copy the whole log to it again below.
            cout << "[Replication] Backup :" << port
                 << " has DIVERGED — resyncing all data\n";
            string resp = sendToBackup(*info, "RESYNC");
            if (classifyResponse(resp) != ReplicationResult::SUCCESS) {
                lock_guard<mutex> lock(backupMtx);
                if (index < backups.size())
                    backups[index].state = ReplicaState::NEEDS_SYNC;
                return;
            }
            backupSeq = 0;
            backupHash = HASH_START;
        }

        if (backupSeq < currentSeq.load()) {
            auto missing = persistence.readFrom(backupSeq);
            cout << "[Replication] Sending " << missing.size()
                 << " catch-up entries to backup :" << port << "\n";
            for (auto& [seq, cmd] : missing) {
                if (sendSeqWrite(*info, seq, cmd) !=
                        ReplicationResult::SUCCESS)
                    break;
                backupSeq = seq;
            }
        }

        // Finish under the write lock (see step 3): no new write
        // can start, so we can check the hash one last time and
        // send whatever is still missing until it really matches.
        unique_lock<mutex> writeLock;
        if (monitorWriteMtx) writeLock = unique_lock<mutex>(*monitorWriteMtx);

        if (queryBackup(*info, backupSeq, backupHash)) {
            if (isDiverged(persistence, currentSeq,
                           backupSeq, backupHash)) {
                {
                    lock_guard<mutex> lock(backupMtx);
                    if (index < backups.size())
                        backups[index].state = ReplicaState::DIVERGED;
                }
                if (classifyResponse(sendToBackup(*info, "RESYNC")) ==
                        ReplicationResult::SUCCESS) {
                    backupSeq = 0;
                    backupHash = HASH_START;
                }
            }
            if (backupSeq < currentSeq.load()) {
                for (auto& [seq, cmd] : persistence.readFrom(backupSeq)) {
                    if (sendSeqWrite(*info, seq, cmd) !=
                            ReplicationResult::SUCCESS)
                        break;
                    backupSeq = seq;
                }
            }
            queryBackup(*info, backupSeq, backupHash);
        }

        long long primarySeq = currentSeq.load();
        unsigned long long primaryHash = persistence.hash();

        lock_guard<mutex> lock(backupMtx);
        if (index >= backups.size()) return;
        BackupInfo& b = backups[index];
        b.lastSeq = backupSeq;
        b.hash = backupHash;

        if (b.lastSeq == primarySeq && b.hash == primaryHash) {
            b.state = ReplicaState::HEALTHY;
            cout << "[Replication] Backup :" << b.port
                 << " caught up to seq=" << primarySeq << " — HEALTHY\n";
        } else if (isDiverged(persistence, currentSeq,
                              b.lastSeq, b.hash)) {
            b.state = ReplicaState::DIVERGED;
            cout << "[Replication] Backup :" << b.port
                 << " still DIVERGED (seq=" << b.lastSeq
                 << ", primary=" << primarySeq << ")\n";
        } else {
            b.state = ReplicaState::NEEDS_SYNC;
            cout << "[Replication] Backup :" << b.port
                 << " still behind (seq=" << b.lastSeq
                 << ", primary=" << primarySeq << ") — NEEDS_SYNC\n";
        }
    }

    void healthMonitorLoop() {
        while (monitorRunning.load()) {
            size_t count;
            {
                lock_guard<mutex> lock(backupMtx);
                count = backups.size();
            }

            for (size_t i = 0; i < count && monitorRunning.load(); ++i) {
                ReplicaState state = ReplicaState::INITIALIZING;
                string host; int port = 0;
                {
                    lock_guard<mutex> lock(backupMtx);
                    if (i >= backups.size()) break;
                    state = backups[i].state;
                    host  = backups[i].host;
                    port  = backups[i].port;
                }

                BackupInfo* info = backupAt(i);
                if (!info) break;

                // RECOVERING only exists transiently inside a
                // catchUpBackup() call made by this same thread, so
                // it is never observed here — treated as a no-op
                // alongside HEALTHY/INITIALIZING for safety.
                if (state == ReplicaState::INITIALIZING ||
                    state == ReplicaState::RECOVERING) {
                    continue;
                }

                if (state == ReplicaState::HEALTHY) {
                    // Probe healthy backups too. Otherwise a backup
                    // that dies stays "HEALTHY" in our table forever
                    // and the minimum-healthy check is a lie. The
                    // probe also compares the log hash, so changed
                    // data is caught even when numbers match.
                    long long backupSeq = 0;
                    unsigned long long backupHash = HASH_START;
                    bool reachable = queryBackup(*info, backupSeq,
                                                 backupHash);
                    if (!reachable) {
                        lock_guard<mutex> lock(backupMtx);
                        if (i < backups.size() &&
                            backups[i].state == ReplicaState::HEALTHY) {
                            backups[i].state = ReplicaState::UNREACHABLE;
                            cout << "[HealthMonitor] Backup :" << port
                                 << " stopped answering"
                                 << " — UNREACHABLE\n";
                        }
                        continue;
                    }
                    // Only judge seq/hash when no write is in
                    // flight; mid-write, being one behind is normal.
                    unique_lock<mutex> writeLock;
                    if (monitorWriteMtx) {
                        writeLock = unique_lock<mutex>(*monitorWriteMtx,
                                                       try_to_lock);
                        if (!writeLock.owns_lock()) continue;
                    }
                    lock_guard<mutex> lock(backupMtx);
                    if (i < backups.size() &&
                        backups[i].state == ReplicaState::HEALTHY) {
                        backups[i].lastSeq = backupSeq;
                        backups[i].hash = backupHash;
                        if (monitorPersistence && monitorPrimarySeq &&
                            isDiverged(*monitorPersistence,
                                       *monitorPrimarySeq,
                                       backupSeq, backupHash)) {
                            backups[i].state = ReplicaState::DIVERGED;
                            cout << "[HealthMonitor] Backup :" << port
                                 << " has DIVERGED\n";
                        } else if (monitorPrimarySeq &&
                                   backupSeq < monitorPrimarySeq->load()) {
                            backups[i].state = ReplicaState::NEEDS_SYNC;
                        }
                    }
                    continue;
                }

                if (state == ReplicaState::UNREACHABLE) {
                    long long backupSeq = 0;
                    unsigned long long backupHash = HASH_START;
                    if (queryBackup(*info, backupSeq, backupHash)) {
                        lock_guard<mutex> lock(backupMtx);
                        if (i < backups.size() &&
                            backups[i].state == ReplicaState::UNREACHABLE) {
                            backups[i].state   = ReplicaState::NEEDS_SYNC;
                            backups[i].lastSeq = backupSeq;
                            backups[i].hash    = backupHash;
                            cout << "[HealthMonitor] Backup :" << port
                                 << " reachable again (seq=" << backupSeq
                                 << ") — NEEDS_SYNC\n";
                        }
                    }
                    continue;
                }

                if (state == ReplicaState::NEEDS_SYNC ||
                    state == ReplicaState::DIVERGED) {
                    if (monitorPersistence && monitorPrimarySeq) {
                        catchUpBackup(i, *monitorPersistence, *monitorPrimarySeq);
                    }
                    continue;
                }
            }

            this_thread::sleep_for(chrono::seconds(HEALTH_CHECK_INTERVAL_SECONDS));
        }
    }

public:
    void addBackup(const string& host, int port) {
        lock_guard<mutex> lock(backupMtx);
        backups.emplace_back(host, port);
        cout << "[Replication] Registered backup "
             << host << ":" << port << "\n";
    }

    //
    // On startup: for each registered backup, run the same
    // catchUpBackup() routine the Health Monitor uses at runtime.
    //
    void checkAndCatchUp(PersistenceManager& persistence,
                         atomic<long long>& currentSeq,
                         mutex* writeMtx = nullptr) {
        monitorPersistence = &persistence;
        monitorPrimarySeq  = &currentSeq;
        monitorWriteMtx    = writeMtx;
        size_t count;
        {
            lock_guard<mutex> lock(backupMtx);
            count = backups.size();
        }
        for (size_t i = 0; i < count; ++i) {
            catchUpBackup(i, persistence, currentSeq);
        }
    }

    // Forward a write to all healthy backups at the same time,
    // one thread per backup, then record who answered. The state
    // mutex is not held during network I/O.
    vector<ReplicationResult> replicateWrite(long long seq, const string& cmd,
                                             unsigned long long hashAfter = 0) {
        vector<BackupInfo*> targets;
        {
            lock_guard<mutex> lock(backupMtx);
            for (auto& b : backups) {
                // Only HEALTHY replicas receive live writes; the
                // health monitor recovers the others by catch-up.
                if (b.state == ReplicaState::HEALTHY)
                    targets.push_back(&b);
            }
        }

        string fullCmd = "SEQWRITE " + to_string(seq) + " " + cmd;
        vector<ReplicationResult> results(targets.size());
        vector<thread> threads;
        for (size_t i = 0; i < targets.size(); ++i) {
            threads.emplace_back([this, &targets, &results, i, &fullCmd] {
                string resp = sendToBackup(*targets[i], fullCmd);
                results[i] = classifyResponse(resp);
            });
        }
        for (auto& t : threads) t.join();

        lock_guard<mutex> lock(backupMtx);
        for (size_t i = 0; i < targets.size(); ++i) {
            BackupInfo& b = *targets[i];
            if (results[i] == ReplicationResult::SUCCESS) {
                b.state   = ReplicaState::HEALTHY;
                b.lastSeq = seq;
                if (hashAfter != 0) b.hash = hashAfter;
                cout << "[Replication] Backup :" << b.port
                     << " ACK seq=" << seq << "\n";
            } else if (results[i] == ReplicationResult::GAP) {
                cerr << "[Replication] Backup :" << b.port
                     << " did not ACK seq=" << seq << "\n";
                b.state = ReplicaState::NEEDS_SYNC;
            } else {
                cerr << "[Replication] Backup :" << b.port
                     << " did not ACK seq=" << seq << "\n";
                b.state = ReplicaState::UNREACHABLE;
            }
        }
        return results;
    }

    // Build STATUS string
    string statusString(long long primarySeq,
                        unsigned long long primaryHash) {
        lock_guard<mutex> lock(backupMtx);
        string s = "PRIMARY seq=" + to_string(primarySeq) +
                   " hash=" + to_string(primaryHash) + "\n";
        for (auto& b : backups) {
            long long behind = primarySeq - b.lastSeq;
            s += "BACKUP :" + to_string(b.port) +
                 " seq=" + to_string(b.lastSeq) +
                 " hash=" + to_string(b.hash) +
                 " state=" + replicaStateToString(b.state) +
                 " behind=" + to_string(behind) + "\n";
        }
        return s;
    }

    int count() const { return (int)backups.size(); }

    int healthyCount() {
        lock_guard<mutex> lock(backupMtx);
        int n = 0;
        for (auto& b : backups)
            if (b.state == ReplicaState::HEALTHY) ++n;
        return n;
    }

    // Starts the background Health Monitor. Must be called once,
    // after the primary's sequence counter and WAL are available.
    void startHealthMonitor(PersistenceManager& persistence,
                             atomic<long long>& primarySeq,
                             mutex* writeMtx = nullptr) {
        monitorPersistence = &persistence;
        monitorPrimarySeq  = &primarySeq;
        monitorWriteMtx    = writeMtx;
        monitorRunning.store(true);
        monitorThread = thread([this] { healthMonitorLoop(); });
    }

    ~ReplicationManager() {
        monitorRunning.store(false);
        if (monitorThread.joinable()) monitorThread.join();
        for (auto& b : backups) {
            if (b.conn != SOCK_INVALID) CLOSE_SOCKET(b.conn);
        }
    }
};

// ============================================================
//  PrimaryServer
// ============================================================
class PrimaryServer {
private:
    int                    port;
    socket_t               serverSocket;
    StorageEngine&      engine;
    PersistenceManager&    persistence;
    ReplicationManager&    replication;
    atomic<long long>      seq;   // monotonically increasing write counter
    mutex                  writeMtx;
    int                    minHealthyBackups;
    string                 bindAddress;

    string handleCommand(const string& raw) {
        istringstream iss(raw);
        vector<string> tokens;
        string word;
        while (tokens.size() < 2 && (iss >> word)) tokens.push_back(word);
        string rest;
        getline(iss, rest);
        if (!rest.empty() && rest[0]==' ') rest.erase(0,1);
        if (!rest.empty()) tokens.push_back(rest);

        if (tokens.empty()) return "ERROR: empty command\n";

        string cmd = tokens[0];
        transform(cmd.begin(), cmd.end(), cmd.begin(), ::toupper);

        // ── Read-only commands ────────────────────────────
        if (cmd == "PING") return "PONG\n";

        if (cmd == "GET") {
            if (tokens.size() < 2) return "ERROR: GET needs key\n";
            return engine.get(tokens[1]) + "\n";
        }

        // NEW: STATUS — show replication health
        if (cmd == "STATUS") {
            return replication.statusString(seq.load(),
                                            persistence.hash()) + "END\n";
        }

        // NEW: KEYS — list all keys
        if (cmd == "KEYS") {
            auto ks = engine.keys();
            if (ks.empty()) return "EMPTY\n";
            string out;
            for (auto& k : ks) out += k + "\n";
            out += "END\n";
            return out;
        }

        // ── Write commands (replicated + persisted) ───────
        if (cmd == "SET") {
            if (tokens.size() < 3) return "ERROR: SET needs key and value\n";
            // One write at a time: taking the number, replicating,
            // memory and the log must not interleave with another
            // write, or backups see writes out of order and the
            // log itself is written out of order.
            lock_guard<mutex> writeLock(writeMtx);
            if (replication.healthyCount() < minHealthyBackups)
                return "ERROR: not enough healthy backups\n";
            long long s = ++seq;
            string writeCmd = "SET " + tokens[1] + " " + tokens[2];

            // Order: log, backups, memory, then OK. The log is
            // first so a crash after this point can replay the
            // write; OK is last so we never promise a write that
            // is not stored anywhere.
            persistence.append(s, "SET", tokens[1], tokens[2]);
            replication.replicateWrite(s, writeCmd, persistence.hash());
            engine.put(tokens[1], tokens[2]);

            return "OK\n";
        }

        if (cmd == "DEL") {
            if (tokens.size() < 2) return "ERROR: DEL needs key\n";
            lock_guard<mutex> writeLock(writeMtx);
            if (replication.healthyCount() < minHealthyBackups)
                return "ERROR: not enough healthy backups\n";
            long long s = ++seq;
            string writeCmd = "DEL " + tokens[1];

            // Log every sequence number we use, even when there was
            // nothing to delete. Otherwise the primary restarts from
            // a lower number than the backups and reuses a number
            // for a different write, which the backups then ignore.
            // Same order as SET: log, backups, memory, reply.
            persistence.append(s, "DEL", tokens[1]);
            replication.replicateWrite(s, writeCmd, persistence.hash());
            string result = engine.del(tokens[1]);
            return result + "\n";
        }

        return "ERROR: unknown command '" + cmd + "'\n";
    }

    void handleClient(socket_t clientSock, int id) {
        cout << "[Thread-" << id << "] Client connected.\n";
        char buffer[4096];
        string leftover;

        while (true) {
            memset(buffer, 0, sizeof(buffer));
            int n = recv(clientSock, buffer, sizeof(buffer)-1, 0);
            if (n <= 0) {
                cout << "[Thread-" << id << "] Client disconnected.\n";
                break;
            }
            leftover += string(buffer, n);

            size_t pos;
            if ((pos = leftover.find('\n')) == string::npos &&
                leftover.size() > MAX_LINE) {
                cerr << "[Thread-" << id << "] Line too long, closing.\n";
                CLOSE_SOCKET(clientSock);
                return;
            }
            while ((pos = leftover.find('\n')) != string::npos) {
                if (pos > MAX_LINE) {
                    cerr << "[Thread-" << id << "] Line too long, closing.\n";
                    CLOSE_SOCKET(clientSock);
                    return;
                }
                string line = leftover.substr(0, pos);
                leftover.erase(0, pos+1);
                if (!line.empty() && line.back()=='\r') line.pop_back();
                if (line.empty()) continue;

                cout << "[Thread-" << id << "] CMD: " << line << "\n";
                string resp = handleCommand(line);
                if (!sendAll(clientSock, resp)) {
                    CLOSE_SOCKET(clientSock);
                    return;
                }
            }
        }
        CLOSE_SOCKET(clientSock);
    }

public:
    PrimaryServer(int p, StorageEngine& eng,
                  PersistenceManager& pers, ReplicationManager& repl,
                  long long startSeq, int minHealthy = 1,
                  const string& bindAddr = "127.0.0.1")
        : port(p), engine(eng), persistence(pers),
          replication(repl), serverSocket(SOCK_INVALID),
          seq(startSeq), minHealthyBackups(minHealthy),
          bindAddress(bindAddr) {}

    // Exposes the live write counter so ReplicationManager's Health
    // Monitor can compare a recovering backup's lastSeq against it.
    atomic<long long>& sequenceRef() { return seq; }
    mutex& writeMutexRef() { return writeMtx; }

    bool start() {
#ifdef _WIN32
        WSADATA w; WSAStartup(MAKEWORD(2,2), &w);
#endif
        serverSocket = socket(AF_INET, SOCK_STREAM, 0);
        if (serverSocket == SOCK_INVALID) {
            cerr << "[PrimaryServer] socket() failed\n";
            return false;
        }
        int opt = 1;
        setsockopt(serverSocket, SOL_SOCKET, SO_REUSEADDR,
                   (char*)&opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port   = htons(port);
        // Loopback by default: anyone on the network being able to
        // write is not a feature. --bind changes it on purpose.
        if (inet_pton(AF_INET, bindAddress.c_str(), &addr.sin_addr) != 1) {
            cerr << "[PrimaryServer] Bad bind address: "
                 << bindAddress << "\n";
            CLOSE_SOCKET(serverSocket);
            return false;
        }

        if (bind(serverSocket, (sockaddr*)&addr, sizeof(addr)) == SOCK_ERR) {
            cerr << "[PrimaryServer] bind() failed on "
                 << bindAddress << ":" << port
                 << " — is another process already using it?\n";
            CLOSE_SOCKET(serverSocket);
#ifdef _WIN32
            WSACleanup();
#endif
            return false;
        }

        if (listen(serverSocket, 10) == SOCK_ERR) {
            cerr << "[PrimaryServer] listen() failed on port " << port << "\n";
            CLOSE_SOCKET(serverSocket);
#ifdef _WIN32
            WSACleanup();
#endif
            return false;
        }

        cout << "\n";
        cout << "╔══════════════════════════════════════════╗\n";
        cout << "║   PRIMARY NODE  listening on port " << port << "  ║\n";
        cout << "║   Starting at sequence: " << seq.load()
             << "               ║\n";
        cout << "╚══════════════════════════════════════════╝\n\n";
        cout << "Commands: SET GET DEL PING STATUS KEYS\n\n";

        int id = 0;
        while (true) {
            sockaddr_in ca{}; socklen_t cl = sizeof(ca);
            socket_t cs = accept(serverSocket, (sockaddr*)&ca, &cl);
            if (cs == SOCK_INVALID) break;
            ++id;
            cout << "[Main] Accepted client #" << id << "\n";
            thread([this, cs, id]{ handleClient(cs, id); }).detach();
        }
        CLOSE_SOCKET(serverSocket);
#ifdef _WIN32
        WSACleanup();
#endif
        return true;
    }
};

// ============================================================
//  main
// ============================================================
int main(int argc, char* argv[]) {
#ifndef _WIN32
    signal(SIGPIPE, SIG_IGN);
#endif
    if (argc < 4) {
        cerr << "Usage: " << argv[0]
             << " <primaryPort> <backup1Port> <backup2Port>"
             << " [--min-healthy-backups <n>] [--bind <addr>] [--fsync always|never]\n";
        return 1;
    }

    int primaryPort = 0, backupPort1 = 0, backupPort2 = 0;
    if (!parsePort(argv[1], primaryPort, false) ||
        !parsePort(argv[2], backupPort1, true) ||
        !parsePort(argv[3], backupPort2, true)) {
        cerr << "Bad port number.\n";
        return 1;
    }
    int minHealthyBackups = 1;
    string bindAddress = "127.0.0.1";
    bool fsyncAlways = true;
    for (int i = 4; i < argc; ++i) {
        string arg = argv[i];
        long long value = 0;
        if (arg == "--min-healthy-backups" && i + 1 < argc &&
            parseNumber(argv[i + 1], value) && value >= 0) {
            minHealthyBackups = (int)value;
            ++i;
        } else if (arg == "--bind" && i + 1 < argc) {
            bindAddress = argv[++i];
        } else if (arg == "--fsync" && i + 1 < argc &&
                   (string(argv[i + 1]) == "always" ||
                    string(argv[i + 1]) == "never")) {
            fsyncAlways = (string(argv[++i]) == "always");
        } else {
            cerr << "Unknown or bad option: " << arg << "\n";
            return 1;
        }
    }
    string logFile  = "kv_primary_" + to_string(primaryPort) + ".log";

    StorageEngine      engine;
    PersistenceManager persistence(logFile, fsyncAlways);
    ReplicationManager replication;

    // Port 0 means "no backup in this slot" (used by benchmarks).
    if (backupPort1 != 0) replication.addBackup("127.0.0.1", backupPort1);
    if (backupPort2 != 0) replication.addBackup("127.0.0.1", backupPort2);

    // Replay WAL and get last sequence number
    long long startSeq = persistence.replay(engine);
    if (startSeq < 0) return 1;

    // Constructed early (before any I/O) so checkAndCatchUp() and the
    // Health Monitor can both share the one live sequence counter.
    PrimaryServer server(primaryPort, engine, persistence,
                         replication, startSeq, minHealthyBackups, bindAddress);

    // Check backups and send any missing entries (catch-up)
    cout << "\n[Startup] Checking backups and catching up...\n";
    replication.checkAndCatchUp(persistence, server.sequenceRef(),
                                &server.writeMutexRef());
    cout << "\n";

    // Start the background Health Monitor now that both the WAL
    // and the live sequence counter exist.
    replication.startHealthMonitor(persistence, server.sequenceRef(),
                                   &server.writeMutexRef());

    return server.start() ? 0 : 1;
}
