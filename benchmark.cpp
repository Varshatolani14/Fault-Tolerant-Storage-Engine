// Small benchmark client for the primary node.
//
//   ./benchmark <host> <port> <clients> <writes-per-client>
//
// Each client keeps one connection and does SET writes one at a
// time, waiting for OK each time, like a real client would.

#include <arpa/inet.h>
#include <csignal>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <sys/socket.h>
#include <sys/utsname.h>
#include <thread>
#include <unistd.h>
#include <vector>
#include <chrono>
#include <atomic>

using namespace std;

static bool sendAll(int sock, const string& data) {
    size_t sent = 0;
    while (sent < data.size()) {
        int n = send(sock, data.c_str() + sent,
                     (int)(data.size() - sent), MSG_NOSIGNAL);
        if (n <= 0) return false;
        sent += (size_t)n;
    }
    return true;
}

static bool readLine(int sock, string& leftover, string& line) {
    size_t pos;
    while ((pos = leftover.find('\n')) == string::npos) {
        char buf[4096];
        int n = recv(sock, buf, sizeof(buf), 0);
        if (n <= 0) return false;
        leftover.append(buf, n);
    }
    line = leftover.substr(0, pos);
    leftover.erase(0, pos + 1);
    return true;
}

static string ubuntuVersion() {
    ifstream in("/etc/os-release");
    string line;
    while (getline(in, line)) {
        if (line.rfind("PRETTY_NAME=", 0) == 0) {
            string value = line.substr(12);
            if (!value.empty() && value.front() == '"')
                value = value.substr(1, value.size() - 2);
            return value;
        }
    }
    return "unknown";
}

int main(int argc, char* argv[]) {
    signal(SIGPIPE, SIG_IGN);
    if (argc != 5) {
        cerr << "Usage: " << argv[0]
             << " <host> <port> <clients> <writes-per-client>\n";
        return 1;
    }
    string host = argv[1];
    int port = stoi(argv[2]);
    int clients = stoi(argv[3]);
    int writesEach = stoi(argv[4]);

    struct utsname uts;
    uname(&uts);
    cout << "machine: " << uts.sysname << " " << uts.machine
         << " (" << uts.release << ")\n";
    cout << "os: " << ubuntuVersion() << "\n";
    cout << "compiler: " << __VERSION__ << "\n";
    cout << "clients: " << clients << "\n";
    cout << "writes per client: " << writesEach << "\n";

    atomic<int> errors{0};
    auto worker = [&](int id) {
        int sock = socket(AF_INET, SOCK_STREAM, 0);
        sockaddr_in addr{};
        addr.sin_family = AF_INET;
        addr.sin_port = htons(port);
        inet_pton(AF_INET, host.c_str(), &addr.sin_addr);
        if (connect(sock, (sockaddr*)&addr, sizeof(addr)) != 0) {
            errors++;
            close(sock);
            return;
        }
        string leftover, reply;
        for (int i = 0; i < writesEach; ++i) {
            string line = "SET bench" + to_string(id) +
                          " value-" + to_string(i) + "\n";
            if (!sendAll(sock, line) ||
                !readLine(sock, leftover, reply) || reply != "OK") {
                errors++;
                break;
            }
        }
        close(sock);
    };

    auto start = chrono::steady_clock::now();
    vector<thread> threads;
    for (int i = 0; i < clients; ++i) threads.emplace_back(worker, i);
    for (auto& t : threads) t.join();
    auto end = chrono::steady_clock::now();

    double seconds = chrono::duration<double>(end - start).count();
    long long total = (long long)clients * writesEach;
    cout << "total writes: " << total << "\n";
    cout << "errors: " << errors.load() << "\n";
    cout << "seconds: " << seconds << "\n";
    cout << "writes/sec: " << (total / seconds) << "\n";
    // Each client waits for OK before its next write, so the
    // average time for one write is about elapsed / writes each.
    cout << "avg latency ms: " << (seconds * 1000.0 / writesEach) << "\n";
    return errors.load() == 0 ? 0 : 1;
}
