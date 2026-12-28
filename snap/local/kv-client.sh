#!/bin/bash
# Send one line to the primary and print the reply.
#   fault-tolerant-kv SET city Jaipur
#   fault-tolerant-kv GET city
#   fault-tolerant-kv STATUS
# Uses bash's /dev/tcp so the snap needs no extra packages
# like netcat.
set -eu
if [ "$#" -eq 0 ]; then
    echo "Usage: fault-tolerant-kv <command>, e.g. GET city" >&2
    exit 1
fi
port="$(snapctl get primary-port)"
[ -n "$port" ] || port=9001

exec 3<>"/dev/tcp/127.0.0.1/$port"
printf '%s\n' "$*" >&3

# STATUS and KEYS answer with several lines ending in END.
# Everything else is a single line.
while IFS= read -r -t 5 line <&3; do
    printf '%s\n' "$line"
    case "$1" in
        STATUS|KEYS|status|keys)
            [ "$line" = "END" ] || [ "$line" = "EMPTY" ] && break
            ;;
        *)
            break
            ;;
    esac
done
exec 3<&-
exec 3>&-
