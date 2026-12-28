/*
 * Backup node of the fault-tolerant key-value store.
 *
 * The primary sends writes as "SEQWRITE <seq> SET key value".
 * A backup only applies the next sequence number in order;
 * anything older is a duplicate, anything newer is a GAP.
 * GETSEQ answers "SEQ <number> <log hash>" so the primary can
 * tell a backup that is behind from one whose data diverged.
 * RESYNC forgets everything before a full copy from primary.
 *
 * Build:  g++ -std=c++17 -pthread -o backup_node backup_node.cpp
 * Run:    ./backup_node 9002
 * Options after the port:
 *   --bind <addr>               default 127.0.0.1
 *   --fsync always|never        default always
 *   --data-dir <dir>            default current directory
 *
 * Commands: GET <key>, PING, STATUS, KEYS
 *           GETSEQ, SEQWRITE, RESYNC (from the primary)
 */

#include "kv_common.h"

// ============================================================
//  BackupServer
// ============================================================
class BackupServer {
private:
    int                 port;
    socket_t            serverSocket;
    StorageEngine&   engine;
    PersistenceManager& persistence;
    atomic<long long>   lastSeq;
    mutex               applyMtx;
    string              bindAddress;

    string applyCommand(const string& raw) {
        istringstream iss(raw);
        vector<string> tokens;
        string word;
        while (tokens.size() < 2 && (iss >> word)) tokens.push_back(word);
        string rest;
        getline(iss, rest);
        if (!rest.empty() && rest[0]==' ') rest.erase(0,1);
        if (!rest.empty()) tokens.push_back(rest);

        if (tokens.empty()) return "ERROR\n";

        string cmd = tokens[0];
        transform(cmd.begin(), cmd.end(), cmd.begin(), ::toupper);

        // ── Internal protocol commands (from primary) ─────

        // GETSEQ — primary asking for our current sequence
        if (cmd == "GETSEQ") {
            return "SEQ " + to_string(lastSeq.load()) + " " +
                   to_string(persistence.hash()) + "\n";
        }

        // RESYNC: the primary found our data does not match its
        // log (diverged), so forget everything. It then replays
        // its whole log to us with normal SEQWRITEs.
        if (cmd == "RESYNC") {
            lock_guard<mutex> applyLock(applyMtx);
            engine.clear();
            persistence.clear();
            lastSeq.store(0);
            return "OK\n";
        }

        // SEQWRITE <seq> <cmd> <key> [value]
        // Primary forwards writes with sequence number
        if (cmd == "SEQWRITE") {
            // Checking lastSeq and applying the write must be one
            // step. Two SEQWRITEs at once could both pass the
            // check and then apply out of order.
            lock_guard<mutex> applyLock(applyMtx);
            // tokens[1] = seq number, rest = actual command.
            // Check it exists first: a bare "SEQWRITE" used to
            // read past the end of tokens and crash the backup.
            if (tokens.size() < 3) return "ERROR: bad SEQWRITE\n";
            long long seq = 0;
            if (!parseNumber(tokens[1], seq) || seq < 1)
                return "ERROR: bad seq\n";

            // Re-parse the actual command from rest
            istringstream iss2(rest);
            string innerCmd, key, value;
            iss2 >> innerCmd >> key;
            getline(iss2, value);
            if (!value.empty() && value[0]==' ') value.erase(0,1);

            transform(innerCmd.begin(), innerCmd.end(),
                      innerCmd.begin(), ::toupper);
            if ((innerCmd != "SET" && innerCmd != "DEL") || key.empty())
                return "ERROR: bad SEQWRITE\n";

            long long current = lastSeq.load();

            // Out of order: primary is ahead of what we can apply next.
            if (seq > current + 1) {
                return "GAP " + to_string(current) + "\n";
            }

            // Duplicate/stale: already applied, idempotent no-op.
            if (seq <= current) {
                return "OK\n";
            }

            // seq == current + 1: apply in order.
            if (innerCmd == "SET") {
                engine.put(key, value);
                persistence.append(seq, "SET", key, value);
            } else if (innerCmd == "DEL") {
                engine.del(key);
                persistence.append(seq, "DEL", key);
            }

            lastSeq.store(seq);
            return "OK\n";
        }

        // ── Direct client commands (for testing) ──────────

        if (cmd == "PING") return "PONG\n";

        if (cmd == "GET") {
            if (tokens.size() < 2) return "ERROR: GET needs key\n";
            return engine.get(tokens[1]) + "\n";
        }

        if (cmd == "KEYS") {
            auto ks = engine.keys();
            if (ks.empty()) return "EMPTY\n";
            string out;
            for (auto& k : ks) out += k + "\n";
            out += "END\n";
            return out;
        }

        if (cmd == "STATUS") {
            return "BACKUP port=" + to_string(port) +
                   " seq=" + to_string(lastSeq.load()) +
                   " hash=" + to_string(persistence.hash()) +
                   "\nEND\n";
        }

        return "ERROR: unrecognised command '" + cmd + "'\n";
    }

    void handleConnection(socket_t sock, int id) {
        cout << "[Backup:" << port << ":Thread-" << id << "] Connected.\n";
        char buffer[4096];
        string leftover;

        while (true) {
            memset(buffer, 0, sizeof(buffer));
            int n = recv(sock, buffer, sizeof(buffer)-1, 0);
            if (n <= 0) {
                cout << "[Backup:" << port << ":Thread-" << id
                     << "] Disconnected.\n";
                break;
            }
            leftover += string(buffer, n);

            size_t pos;
            if ((pos = leftover.find('\n')) == string::npos &&
                leftover.size() > MAX_LINE) {
                cerr << "[Backup:" << port << "] Line too long, closing.\n";
                CLOSE_SOCKET(sock);
                return;
            }
            while ((pos = leftover.find('\n')) != string::npos) {
                if (pos > MAX_LINE) {
                    cerr << "[Backup:" << port << "] Line too long, closing.\n";
                    CLOSE_SOCKET(sock);
                    return;
                }
                string line = leftover.substr(0, pos);
                leftover.erase(0, pos+1);
                if (!line.empty() && line.back()=='\r') line.pop_back();
                if (line.empty()) continue;

                cout << "[Backup:" << port << "] CMD: " << line << "\n";
                string resp = applyCommand(line);
                if (!sendAll(sock, resp)) {
                    CLOSE_SOCKET(sock);
                    return;
                }
            }
        }
        CLOSE_SOCKET(sock);
    }

public:
    BackupServer(int p, StorageEngine& eng,
                 PersistenceManager& pers, long long startSeq,
                 const string& bindAddr = "127.0.0.1")
        : port(p), serverSocket(SOCK_INVALID), engine(eng),
          persistence(pers), lastSeq(startSeq),
          bindAddress(bindAddr) {}

    bool start() {
#ifdef _WIN32
        WSADATA w; WSAStartup(MAKEWORD(2,2), &w);
#endif
        serverSocket = socket(AF_INET, SOCK_STREAM, 0);
        if (serverSocket == SOCK_INVALID) {
            cerr << "[BackupServer] socket() failed\n";
            return false;
        }
        int opt = 1;
        setsockopt(serverSocket, SOL_SOCKET, SO_REUSEADDR,
                   (char*)&opt, sizeof(opt));

        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port   = htons(port);
        // Loopback by default, same as the primary. --bind changes it.
        if (inet_pton(AF_INET, bindAddress.c_str(), &addr.sin_addr) != 1) {
            cerr << "[BackupServer] Bad bind address: "
                 << bindAddress << "\n";
            CLOSE_SOCKET(serverSocket);
            return false;
        }
        // Check bind and listen. Ignoring a failed bind used to
        // leave a process that printed "listening" on a port it
        // did not own, while the real backup answered instead.
        if (bind(serverSocket, (sockaddr*)&addr, sizeof(addr)) == SOCK_ERR) {
            cerr << "[BackupServer] bind() failed on "
                 << bindAddress << ":" << port
                 << " — is another process already using it?\n";
            CLOSE_SOCKET(serverSocket);
            return false;
        }
        if (listen(serverSocket, 5) == SOCK_ERR) {
            cerr << "[BackupServer] listen() failed on port " << port << "\n";
            CLOSE_SOCKET(serverSocket);
            return false;
        }

        cout << "\n";
        cout << "╔══════════════════════════════════════════╗\n";
        cout << "║   BACKUP NODE  listening on port " << port << "   ║\n";
        cout << "║   Starting at sequence: " << lastSeq.load()
             << "               ║\n";
        cout << "╚══════════════════════════════════════════╝\n\n";
        cout << "Commands: GET PING KEYS STATUS\n\n";

        listeningSocket = serverSocket;
        int id = 0;
        while (!stopRequested.load()) {
            sockaddr_in ca{}; socklen_t cl = sizeof(ca);
            socket_t cs = accept(serverSocket, (sockaddr*)&ca, &cl);
            if (cs == SOCK_INVALID) break;
            ++id;
            thread([this, cs, id]{ handleConnection(cs, id); }).detach();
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
    int port = 9002;
    string bindAddress = "127.0.0.1";
    bool fsyncAlways = true;
    string dataDir = ".";
    bool portGiven = false;
    for (int i = 1; i < argc; ++i) {
        string arg = argv[i];
        if (arg == "--bind" && i + 1 < argc) {
            bindAddress = argv[++i];
        } else if (arg == "--fsync" && i + 1 < argc &&
                   (string(argv[i + 1]) == "always" ||
                    string(argv[i + 1]) == "never")) {
            fsyncAlways = (string(argv[++i]) == "always");
        } else if (arg == "--data-dir" && i + 1 < argc) {
            dataDir = argv[++i];
        } else if (!portGiven && parsePort(arg, port, false)) {
            portGiven = true;
        } else {
            cerr << "Usage: " << argv[0]
                 << " [port] [--bind <addr>] [--fsync always|never] [--data-dir <dir>]\n";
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
                      ("kv_backup_" + to_string(port) + ".log"))
                         .string();

    StorageEngine      engine;
    PersistenceManager persistence(logFile, fsyncAlways);

    long long startSeq = persistence.replay(engine);
    if (startSeq < 0) return 1;

    BackupServer server(port, engine, persistence, startSeq, bindAddress);
    return server.start() ? 0 : 1;
}
