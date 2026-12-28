#!/usr/bin/env python3
"""Run the benchmark in the configs from step 10 and print a table.

    python3 scripts/run_benchmarks.py before
    python3 scripts/run_benchmarks.py after

Configs: 1 and 8 clients, 0 and 2 backups, fsync always and never.
Servers run in temp folders; nothing here touches real data.
"""

import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
WRITES_EACH = 1000


def free_ports(count):
    socks = []
    try:
        for _ in range(count):
            sock = socket.socket()
            sock.bind(("127.0.0.1", 0))
            socks.append(sock)
        return [sock.getsockname()[1] for sock in socks]
    finally:
        for sock in socks:
            sock.close()


def wait_ping(port):
    for _ in range(100):
        try:
            with socket.create_connection(("127.0.0.1", port),
                                          timeout=2) as sock:
                sock.sendall(b"PING\n")
                if sock.recv(100).strip() == b"PONG":
                    return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"port {port} never answered PING")


def run_one(build, clients, backups, fsync):
    with tempfile.TemporaryDirectory() as tmp:
        procs = []
        try:
            primary_port, b1, b2 = free_ports(3)
            if backups == 2:
                for port in (b1, b2):
                    procs.append(subprocess.Popen(
                        [str(build / "backup_node"), str(port),
                         "--fsync", fsync],
                        cwd=tmp, stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL))
                    wait_ping(port)
                primary_args = [str(build / "primary_node"),
                                str(primary_port), str(b1), str(b2),
                                "--fsync", fsync]
            else:
                primary_args = [str(build / "primary_node"),
                                str(primary_port), "0", "0",
                                "--min-healthy-backups", "0",
                                "--fsync", fsync]
            procs.append(subprocess.Popen(
                primary_args, cwd=tmp, stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL))
            wait_ping(primary_port)

            out = subprocess.run(
                [str(build / "benchmark"), "127.0.0.1",
                 str(primary_port), str(clients), str(WRITES_EACH)],
                capture_output=True, text=True, timeout=600)
            values = {}
            for line in out.stdout.splitlines():
                if ": " in line:
                    key, value = line.split(": ", 1)
                    values[key] = value
            if out.returncode != 0 or values.get("errors") != "0":
                raise RuntimeError(
                    f"benchmark failed: {out.stdout} {out.stderr}")
            return values
        finally:
            for proc in procs:
                proc.kill()
            for proc in procs:
                proc.wait()


def main():
    phase = sys.argv[1] if len(sys.argv) > 1 else "run"
    with tempfile.TemporaryDirectory() as build_tmp:
        build = Path(build_tmp)
        for name in ("primary_node", "backup_node", "benchmark"):
            subprocess.run(
                ["g++", "-std=c++17", "-pthread", "-O2",
                 "-o", str(build / name), str(REPO / f"{name}.cpp")],
                check=True)

        print(f"### {phase}")
        print()
        print("| clients | backups | fsync | writes | seconds | "
              "writes/sec | avg latency ms |")
        print("|---|---|---|---|---|---|---|")
        header_printed = False
        for clients in (1, 8):
            for backups in (0, 2):
                for fsync in ("always", "never"):
                    values = run_one(build, clients, backups, fsync)
                    if not header_printed:
                        print(f"machine: {values['machine']}, "
                              f"{values['os']}, compiler "
                              f"{values['compiler']}, built -O2, "
                              f"localhost", file=sys.stderr)
                        header_printed = True
                    print(f"| {clients} | {backups} | {fsync} | "
                          f"{values['total writes']} | "
                          f"{float(values['seconds']):.3f} | "
                          f"{float(values['writes/sec']):.1f} | "
                          f"{float(values['avg latency ms']):.3f} |",
                          flush=True)


if __name__ == "__main__":
    main()
