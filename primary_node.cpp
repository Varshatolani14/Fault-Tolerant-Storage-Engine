/*
 * Primary node of the fault-tolerant key-value store.
 *
 * Every write gets the next sequence number, is written to
 * the primary log (kv_primary_<port>.log), sent to both
 * backups, applied in memory, and only then answered OK.
 * STATUS shows each backup's sequence, log hash and state.
 * A health monitor probes the backups, catches up ones that
 * fell behind, and resyncs ones whose data has diverged.
 *
 * Build:  g++ -std=c++17 -pthread -o primary_node primary_node.cpp
 *         (or use CMake, see CMakeLists.txt)
 * Run:    ./backup_node 9002
 *         ./backup_node 9003
 *         ./primary_node 9001 9002 9003
 * Options after the ports:
 *   --min-healthy-backups <n>   default 1
 *   --bind <addr>               default 127.0.0.1
 *   --fsync always|never        default always
 *   --data-dir <dir>            default current directory
 * A backup port of 0 means no backup in that slot.
 *
 * Commands: SET <key> <value>, GET <key>, DEL <key>,
 *           PING, STATUS, KEYS
 */

#include "kv_common.h"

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

            for (int i = 0; i < HEALTH_CHECK_INTERVAL_SECONDS * 10 &&
                            monitorRunning.load(); ++i)
                this_thread::sleep_for(chrono::milliseconds(100));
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

    void stopHealthMonitor() {
        monitorRunning.store(false);
        if (monitorThread.joinable()) monitorThread.join();
    }

    ~ReplicationManager() {
        stopHealthMonitor();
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
        : port(p), serverSocket(SOCK_INVALID), engine(eng),
          persistence(pers), replication(repl),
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

        listeningSocket = serverSocket;
        int id = 0;
        while (!stopRequested.load()) {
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
    installStopHandler();
    if (argc < 4) {
        cerr << "Usage: " << argv[0]
             << " <primaryPort> <backup1Port> <backup2Port>"
             << " [--min-healthy-backups <n>] [--bind <addr>] [--fsync always|never] [--data-dir <dir>]\n";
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
    string dataDir = ".";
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
        } else if (arg == "--data-dir" && i + 1 < argc) {
            dataDir = argv[++i];
        } else {
            cerr << "Unknown or bad option: " << arg << "\n";
            return 1;
        }
    }
    std::error_code dirError;
    std::filesystem::create_directories(dataDir, dirError);
    if (dirError) {
        cerr << "Cannot create data dir " << dataDir << "\n";
        return 1;
    }
    string logFile = (std::filesystem::path(dataDir) /
                      ("kv_primary_" + to_string(primaryPort) + ".log"))
                         .string();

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

    bool ok = server.start();
    replication.stopHealthMonitor();
    return ok ? 0 : 1;
}
