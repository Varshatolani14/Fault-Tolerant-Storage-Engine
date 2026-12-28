#!/bin/bash
# Install the snap on this (real Ubuntu) machine and test it:
# services, write/read, kill each kind of service, refresh to a
# second version, revert, and check the keys at every step.
# Usage: test-snap.sh <version-1.snap> <version-2.snap>
set -euo pipefail

snap_v1="$1"
snap_v2="$2"

wait_for_get() {
    # wait_for_get <key> <expected>
    for _ in $(seq 1 30); do
        if [ "$(fault-tolerant-kv GET "$1" 2>/dev/null || true)" = "$2" ]; then
            echo "GET $1 -> $2"
            return 0
        fi
        sleep 1
    done
    echo "GET $1 never became $2" >&2
    sudo snap services fault-tolerant-kv || true
    sudo snap logs fault-tolerant-kv.primary -n 50 || true
    exit 1
}

echo "== machine =="
cat /etc/os-release | head -2
snap --version

echo "== install version 1 =="
sudo snap install --dangerous "$snap_v1"
sudo snap services fault-tolerant-kv
# Services must be enabled at boot (Startup column says enabled).
sudo snap services fault-tolerant-kv | grep -c enabled

echo "== write and read =="
fault-tolerant-kv SET city Jaipur
wait_for_get city Jaipur
fault-tolerant-kv STATUS

echo "== kill the primary, it must come back =="
sudo kill -9 "$(pidof primary_node)"
sleep 2
sudo snap services fault-tolerant-kv
wait_for_get city Jaipur

echo "== kill both backups, they must come back =="
sudo kill -9 $(pidof backup_node)
sleep 2
sudo snap services fault-tolerant-kv
wait_for_get city Jaipur
fault-tolerant-kv STATUS

echo "== stop and start all services (boot behaviour) =="
sudo snap stop fault-tolerant-kv
sudo snap start fault-tolerant-kv
wait_for_get city Jaipur

echo "== refresh to version 2 =="
fault-tolerant-kv SET before-refresh yes
wait_for_get before-refresh yes
sudo snap install --dangerous "$snap_v2"
sudo snap services fault-tolerant-kv
wait_for_get before-refresh yes
fault-tolerant-kv SET after-refresh yes
wait_for_get after-refresh yes

echo "== revert to version 1 =="
sudo snap revert fault-tolerant-kv
sudo snap services fault-tolerant-kv
# Logs live in $SNAP_COMMON, so both keys must still be there.
wait_for_get before-refresh yes
wait_for_get after-refresh yes
wait_for_get city Jaipur
fault-tolerant-kv STATUS

echo "SNAP TEST OK"
