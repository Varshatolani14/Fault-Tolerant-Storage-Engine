#!/bin/sh
set -eu
port="$(snapctl get backup1-port)"
[ -n "$port" ] || port=9002
mkdir -p "$SNAP_COMMON/data"
exec "$SNAP/usr/local/bin/backup_node" "$port" --bind 127.0.0.1 \
    --data-dir "$SNAP_COMMON/data"
