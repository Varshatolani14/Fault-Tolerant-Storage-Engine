#!/bin/sh
# Ports come from `snap set fault-tolerant-kv primary-port=...`
# and friends. Defaults match the README: 9001, 9002, 9003.
set -eu
primary_port="$(snapctl get primary-port)"
backup1_port="$(snapctl get backup1-port)"
backup2_port="$(snapctl get backup2-port)"
[ -n "$primary_port" ] || primary_port=9001
[ -n "$backup1_port" ] || backup1_port=9002
[ -n "$backup2_port" ] || backup2_port=9003

# Logs live in $SNAP_COMMON so they survive refresh and revert.
# See docs/snap.md for why.
mkdir -p "$SNAP_COMMON/data"
exec "$SNAP/usr/local/bin/primary_node" "$primary_port" "$backup1_port" \
    "$backup2_port" --bind 127.0.0.1 --data-dir "$SNAP_COMMON/data"
