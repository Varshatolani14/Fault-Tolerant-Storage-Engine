import threading
import socket
import time


def test_step2_del_missing_key_does_not_lose_later_write(cluster):
    for i in range(1, 6):
        assert cluster.command("primary", f"SET k{i} v{i}") == "OK"
    cluster.assert_all("k5", "v5")

    # Deleting a key that does not exist still uses sequence number 6.
    assert cluster.command("primary", "DEL nothere") == "NOT_FOUND"

    cluster.restart("primary")
    assert cluster.command("primary", "SET river Kaveri") == "OK"

    # Give the health monitor (2 second interval) time to mark the
    # backups HEALTHY again, then compare the real values everywhere.
    cluster.wait_all("river", "Kaveri", timeout=5)
    cluster.assert_all("river", "Kaveri")
    cluster.assert_all("k1", "v1")


def test_step3_many_clients_at_once(cluster):
    clients = 8
    writes_each = 150
    errors = []

    def writer(client_id):
        try:
            with socket.create_connection(
                    ("127.0.0.1", cluster.ports["primary"]),
                    timeout=10) as sock:
                replies = sock.makefile("rb")
                for i in range(writes_each):
                    line = f"SET client{client_id} value-{client_id}-{i}\n"
                    sock.sendall(line.encode())
                    reply = replies.readline().decode().strip()
                    if reply != "OK":
                        errors.append(f"client{client_id} write {i}: {reply}")
                        return
        except OSError as exc:
            errors.append(f"client{client_id}: {exc}")

    threads = [threading.Thread(target=writer, args=(i,))
               for i in range(clients)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=60)

    assert not any(thread.is_alive() for thread in threads), \
        "a client thread never finished"
    assert errors == []

    # Each client wrote only its own key, so the final value of every
    # key is known. All three servers must hold all of them.
    for i in range(clients):
        expected = f"value-{i}-{writes_each - 1}"
        cluster.wait_all(f"client{i}", expected, timeout=10)
        cluster.assert_all(f"client{i}", expected)


def test_step4_write_refused_when_no_backup_is_healthy(cluster):
    assert cluster.command("primary", "SET before Jaipur") == "OK"
    cluster.assert_all("before", "Jaipur")

    cluster.kill("backup1")
    cluster.kill("backup2")
    time.sleep(3)  # let the primary notice both backups are gone

    # The default minimum is 1 healthy backup, so this write must be
    # refused with a clear error, not answered OK.
    reply = cluster.command("primary", "SET after Pune")
    assert reply.startswith("ERROR"), \
        f"write with no healthy backup should be refused, got {reply!r}"
    assert cluster.command("primary", "GET after") == "NOT_FOUND"

    # Once the backups are back and caught up, writes work again and
    # the refused write has not quietly appeared anywhere.
    cluster.start("backup1")
    cluster.start("backup2")
    deadline = time.time() + 15
    while True:
        reply = cluster.command("primary", "SET after Pune")
        if reply == "OK" or time.time() > deadline:
            break
        time.sleep(0.5)
    assert reply == "OK"
    cluster.wait_all("after", "Pune", timeout=10)
    cluster.assert_all("after", "Pune")
    cluster.assert_all("before", "Jaipur")


def test_step7_more_than_50_keys_are_not_dropped(cluster):
    for i in range(1, 51):
        assert cluster.command("primary", f"SET k{i} v{i}") == "OK"

    # Reading k1 on the primary must not change which key another
    # server later throws away.
    assert cluster.command("primary", "GET k1") == "v1"
    assert cluster.command("primary", "SET k51 v51") == "OK"

    cluster.assert_all("k1", "v1")
    cluster.assert_all("k2", "v2")
    cluster.assert_all("k51", "v51")


def test_step8_half_written_last_log_line(cluster):
    assert cluster.command("primary", "SET a 1") == "OK"
    assert cluster.command("primary", "SET phone 9812345678") == "OK"
    cluster.assert_all("phone", "9812345678")

    # Simulate a crash in the middle of writing the next log line:
    # no newline, value cut short. This write was never answered OK.
    cluster.kill("primary")
    with open(cluster.log_path("primary"), "a") as log:
        log.write("3 SET city Jai")

    cluster.start("primary")
    cluster.assert_all("city", "NOT_FOUND")
    cluster.assert_all("phone", "9812345678")

    assert cluster.command("primary", "SET river Kaveri") == "OK"
    cluster.assert_all("river", "Kaveri")

    # The next restart must still see river, and still not see city.
    cluster.restart("primary")
    cluster.assert_all("river", "Kaveri")
    cluster.assert_all("city", "NOT_FOUND")
    cluster.assert_all("a", "1")
