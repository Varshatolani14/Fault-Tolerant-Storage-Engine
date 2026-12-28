import socket
import time
from pathlib import Path


def test_step5_client_that_leaves_early(cluster):
    value = "x" * 1000
    assert cluster.command("primary", f"SET a {value}") == "OK"
    cluster.assert_all("a", value)

    for name in ("primary", "backup1"):
        sock = socket.create_connection(
            ("127.0.0.1", cluster.ports[name]), timeout=5)
        sock.sendall(b"GET a\n" * 3000)
        sock.close()  # leave without reading any reply
        time.sleep(1)
        assert cluster.alive(name), \
            f"{name} died after a client left early"
        cluster.assert_all("a", value)


def test_step6a_seqwrite_without_a_number(cluster):
    assert cluster.command("primary", "SET city Jaipur") == "OK"
    cluster.assert_all("city", "Jaipur")

    reply = cluster.command("backup1", "SEQWRITE")
    time.sleep(0.5)
    assert cluster.alive("backup1"), \
        f"backup1 crashed on a bare SEQWRITE (reply was {reply!r})"
    cluster.assert_all("city", "Jaipur")


def test_step6b_huge_number_in_the_log(cluster):
    assert cluster.command("primary", "SET city Jaipur") == "OK"
    cluster.assert_all("city", "Jaipur")

    cluster.kill("backup1")
    with open(cluster.log_path("backup1"), "a") as log:
        log.write("999999999999999999999999 SET x y\n")

    proc = cluster.start("backup1", wait=False)
    time.sleep(1)
    if cluster.alive("backup1"):
        cluster.wait_ping("backup1")
        cluster.assert_all("city", "Jaipur")
    else:
        # Refusing to start with a clear message is also acceptable.
        # Crashing with a signal (negative return code) is not.
        assert proc.returncode > 0, \
            f"backup1 crashed at startup, return code {proc.returncode}"
        assert cluster.command("primary", "GET city") == "Jaipur"
        assert cluster.command("backup2", "GET city") == "Jaipur"


def test_step6c_line_without_newline_has_a_limit(cluster):
    assert cluster.command("primary", "SET city Jaipur") == "OK"
    cluster.assert_all("city", "Jaipur")

    sock = socket.create_connection(
        ("127.0.0.1", cluster.ports["primary"]), timeout=5)
    try:
        sock.sendall(b"A" * (256 * 1024))  # no newline at all
    except OSError:
        pass  # server closing the connection early is the point
    sock.settimeout(3)
    closed = False
    try:
        while True:
            if sock.recv(65536) == b"":
                closed = True
                break
    except socket.timeout:
        closed = False
    except OSError:
        closed = True  # reset by the server also means it hung up
    sock.close()

    assert closed, "server kept a connection with no newline open forever"
    assert cluster.alive("primary")
    cluster.assert_all("city", "Jaipur")


def listening_addresses(port):
    # Read the kernel's TCP table. Connecting through this machine's
    # outside address is not reliable in every test environment, but
    # the bind address in /proc/net/tcp is the real thing.
    addresses = set()
    for table in ("/proc/net/tcp", "/proc/net/tcp6"):
        if not Path(table).exists():
            continue
        for line in Path(table).read_text().splitlines()[1:]:
            fields = line.split()
            local, state = fields[1], fields[3]
            ip_hex, port_hex = local.rsplit(":", 1)
            if int(port_hex, 16) == port and state == "0A":  # LISTEN
                if ip_hex == "00000000":
                    addresses.add("0.0.0.0")
                elif ip_hex == "0100007F":
                    addresses.add("127.0.0.1")
                elif set(ip_hex) == {"0"}:
                    addresses.add("::")
                else:
                    addresses.add(ip_hex)
    return addresses


def test_step6d_listens_on_loopback_only_by_default(cluster):
    assert cluster.command("primary", "SET city Jaipur") == "OK"
    cluster.assert_all("city", "Jaipur")

    if not Path("/proc/net/tcp").exists():
        raise AssertionError("/proc/net/tcp missing, cannot check bind")

    for name, port in cluster.ports.items():
        addresses = listening_addresses(port)
        assert addresses == {"127.0.0.1"}, \
            f"{name} listens on {addresses}, expected only 127.0.0.1"


def test_step6e_backup_checks_bind_and_listen(cluster):
    assert cluster.command("primary", "SET city Jaipur") == "OK"
    cluster.assert_all("city", "Jaipur")

    # backup1's port is already taken. A second backup on the same
    # port must fail clearly instead of pretending to listen.
    proc = cluster.start_extra_backup(cluster.ports["backup1"])
    try:
        returncode = proc.wait(timeout=3)
    except Exception:
        returncode = None
    assert returncode not in (None, 0), \
        "second backup on a taken port did not fail"
    cluster.assert_all("city", "Jaipur")
