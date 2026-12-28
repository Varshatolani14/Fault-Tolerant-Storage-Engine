import os
import shlex
import signal
import socket
import subprocess
import time
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
SERVERS = ("primary", "backup1", "backup2")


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


@pytest.fixture(scope="session")
def binaries(tmp_path_factory):
    build_dir = tmp_path_factory.mktemp("build")
    compiler = os.environ.get("CXX", "g++")
    extra_flags = shlex.split(os.environ.get("CXXFLAGS", ""))
    paths = {}
    for name in ("primary_node", "backup_node"):
        out = build_dir / name
        subprocess.run(
            [compiler, "-std=c++17", "-pthread", *extra_flags,
             "-o", str(out), str(REPO / f"{name}.cpp")],
            check=True,
        )
        paths[name] = out
    return paths


class Cluster:
    """One primary and two backups, all running in a temp folder."""

    def __init__(self, binaries, work_dir):
        self.binaries = binaries
        self.work_dir = Path(work_dir)
        ports = free_ports(3)
        self.ports = dict(zip(SERVERS, ports))
        self.procs = {}
        self.extra_procs = []

    def start(self, name, wait=True):
        if name == "primary":
            args = [str(self.binaries["primary_node"]),
                    str(self.ports["primary"]),
                    str(self.ports["backup1"]),
                    str(self.ports["backup2"])]
        else:
            args = [str(self.binaries["backup_node"]), str(self.ports[name])]
        out = open(self.work_dir / f"{name}.out", "ab")
        proc = subprocess.Popen(args, cwd=self.work_dir,
                                stdout=out, stderr=subprocess.STDOUT)
        self.procs[name] = proc
        if wait:
            self.wait_ping(name)
        return proc

    def start_all(self):
        self.start("backup1")
        self.start("backup2")
        self.start("primary")

    def start_extra_backup(self, port):
        # A second backup on a port that is already in use (step 6e).
        extra_dir = self.work_dir / "extra"
        extra_dir.mkdir(exist_ok=True)
        out = open(extra_dir / "extra.out", "wb")
        proc = subprocess.Popen(
            [str(self.binaries["backup_node"]), str(port)],
            cwd=extra_dir, stdout=out, stderr=subprocess.STDOUT)
        self.extra_procs.append(proc)
        return proc

    def kill(self, name):
        proc = self.procs[name]
        if proc.poll() is None:
            proc.send_signal(signal.SIGKILL)
        proc.wait(timeout=5)

    def restart(self, name):
        self.kill(name)
        return self.start(name)

    def alive(self, name):
        return self.procs[name].poll() is None

    def stop_all(self):
        for proc in list(self.procs.values()) + self.extra_procs:
            if proc.poll() is None:
                proc.kill()
        for proc in list(self.procs.values()) + self.extra_procs:
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                pass

    def wait_ping(self, name, timeout=5):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.procs[name].poll() is not None:
                raise RuntimeError(
                    f"{name} exited early with "
                    f"{self.procs[name].returncode}:\n{self.output(name)}")
            try:
                if self.command(name, "PING") == "PONG":
                    return
            except OSError:
                pass
            time.sleep(0.05)
        raise RuntimeError(f"{name} did not answer PING:\n{self.output(name)}")

    def command(self, name, line, timeout=5):
        port = self.ports[name] if isinstance(name, str) else name
        with socket.create_connection(("127.0.0.1", port),
                                      timeout=timeout) as sock:
            sock.sendall((line + "\n").encode())
            data = b""
            multiline = line.split()[0] in ("STATUS", "KEYS")
            while True:
                chunk = sock.recv(65536)
                if not chunk:
                    break
                data += chunk
                if multiline:
                    if data.endswith(b"END\n") or data == b"EMPTY\n":
                        break
                elif data.endswith(b"\n"):
                    break
        return data.decode(errors="replace").strip()

    def get_all(self, key):
        values = {}
        for name in SERVERS:
            try:
                values[name] = self.command(name, f"GET {key}")
            except OSError as exc:
                values[name] = f"<unreachable: {exc}>"
        return values

    def assert_all(self, key, expected):
        values = self.get_all(key)
        assert values == {name: expected for name in SERVERS}, (
            f"GET {key} should be {expected!r} on all three servers, "
            f"got {values}")

    def wait_all(self, key, expected, timeout=10):
        deadline = time.time() + timeout
        values = {}
        while time.time() < deadline:
            values = self.get_all(key)
            if all(value == expected for value in values.values()):
                return values
            time.sleep(0.2)
        return values

    def log_path(self, name):
        if name == "primary":
            return self.work_dir / f"kv_primary_{self.ports[name]}.log"
        return self.work_dir / f"kv_backup_{self.ports[name]}.log"

    def output(self, name):
        path = self.work_dir / f"{name}.out"
        if not path.exists():
            return ""
        return path.read_text(errors="replace")


@pytest.fixture
def cluster(binaries, tmp_path):
    c = Cluster(binaries, tmp_path)
    c.start_all()
    yield c
    c.stop_all()
