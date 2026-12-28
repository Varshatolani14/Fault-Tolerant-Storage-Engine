import binascii
import time


def status_hashes(cluster):
    hashes = {}
    for line in cluster.command("primary", "STATUS").splitlines():
        parts = line.split()
        for part in parts:
            if part.startswith("hash="):
                hashes[parts[0] if parts[0] == "PRIMARY" else parts[1]] = \
                    part.split("=", 1)[1]
    return hashes


def test_step9_changed_backup_log_is_detected_and_resynced(cluster):
    assert cluster.command("primary", "SET city Jaipur") == "OK"
    assert cluster.command("primary", "SET river Kaveri") == "OK"
    cluster.assert_all("city", "Jaipur")

    # Change one value in backup1's log by hand and fix the CRC, so
    # the line looks valid but says something different. Sequence
    # numbers still match everywhere; only the data is wrong.
    cluster.kill("backup1")
    log = cluster.log_path("backup1")
    lines = log.read_text().splitlines()
    entry = lines[0].rsplit(" *", 1)[0].replace("Jaipur", "Mumbai")
    crc = binascii.crc32(entry.encode()) & 0xFFFFFFFF
    lines[0] = f"{entry} *{crc:08x}"
    log.write_text("\n".join(lines) + "\n")
    cluster.start("backup1")

    # The primary should notice (STATUS shows DIVERGED at some
    # point) and copy the real data to backup1 again. The real
    # check is the values and the hashes, not STATUS alone.
    saw_diverged = False
    deadline = time.time() + 20
    while time.time() < deadline:
        if "DIVERGED" in cluster.command("primary", "STATUS"):
            saw_diverged = True
        if cluster.get_all("city") == {
                "primary": "Jaipur", "backup1": "Jaipur",
                "backup2": "Jaipur"}:
            hashes = status_hashes(cluster)
            if len(set(hashes.values())) == 1 and len(hashes) == 3:
                break
        time.sleep(0.2)

    print(f"saw DIVERGED in STATUS: {saw_diverged}")
    cluster.assert_all("city", "Jaipur")
    cluster.assert_all("river", "Kaveri")
    hashes = status_hashes(cluster)
    assert len(hashes) == 3, f"STATUS should show 3 hashes, got {hashes}"
    assert len(set(hashes.values())) == 1, \
        f"all three log hashes should match, got {hashes}"
