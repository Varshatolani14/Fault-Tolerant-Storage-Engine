# Fault-Tolerant Storage Engine

This is a small key value store I wrote in C++17. It uses plain
TCP sockets and no outside libraries. One primary node takes
all the writes. Two backup nodes keep a copy of the same data.
Every write gets a sequence number and goes into a log file
before the client gets an OK. That way a crash does not lose
writes that were already accepted.

You talk to it with simple text commands, one per line.

```
SET <key> <value>
GET <key>
DEL <key>
PING
STATUS
KEYS
```

## Running it

Build the two programs and start all three nodes.

```
g++ -std=c++17 -pthread -o backup_node backup_node.cpp
g++ -std=c++17 -pthread -o primary_node primary_node.cpp
./backup_node 9002
./backup_node 9003
./primary_node 9001 9002 9003
```

CMake also works if you prefer it.

```
cmake -S . -B build
cmake --build build
```

Then send commands with netcat.

```
printf 'SET city Jaipur\nGET city\nSTATUS\n' | nc -q 1 127.0.0.1 9001
```

## Options

You can pass these after the ports.

| Option | Default | What it does |
|---|---|---|
| `--bind <addr>` | `127.0.0.1` | Which address to listen on |
| `--fsync always\|never` | `always` | Fsync the log on every write or not |
| `--data-dir <dir>` | current folder | Where the log files are kept |
| `--min-healthy-backups <n>` | `1` | Primary refuses writes if fewer backups are healthy |

If you pass `0` as a backup port on the primary, that backup
slot stays empty. This is only used for benchmarking. Log files
are named `kv_primary_<port>.log` and `kv_backup_<port>.log`.

## How a write works

Writes go through one lock on the primary. This keeps them in
order and makes sure two writes never get the same sequence
number.

First the primary checks that enough backups are healthy. If
not, it refuses the write with an error. No sequence number is
used for a refused write.

Then the write gets the next sequence number. The primary adds
it to its own log file with a CRC32 at the end of the line. If
fsync is on, the line is forced to disk before anything else
happens.

After that the write is sent to both backups at the same time.
The connections to the backups stay open, so there is no new
connection for every write. A backup only applies a write if it
is the next number it expects. Old or repeated numbers are
ignored.

In the end the primary applies the write in memory and replies
OK to the client.

## When a backup falls behind

A health monitor on the primary checks the backups every two
seconds. If a backup was down for some time, the primary sends
it the missing lines from its log until it catches up.

Sequence numbers alone are not enough to trust a backup. Two
servers can be at the same number and still hold different
data. So every server also keeps a running hash of its log.
Each new line changes the hash. STATUS shows the hash of every
node. If a backup has the same number but a different hash, or
if it is ahead of the primary, STATUS marks it DIVERGED. Then
the primary copies the full log to it again and the backup
starts fresh from that copy.

## Restarting

When a server starts, it reads its log file and replays every
line to rebuild the data in memory.

The last line needs care. If the machine died in the middle of
writing a line, that line is half written. It has no newline
or its CRC does not match. Such a line is removed on startup.
That write was never answered OK, so removing it is correct.

A broken line in the middle of the log is different. That
should never happen on its own. The server stops with a clear
message instead of guessing what the data was.

Old log lines without a CRC are still accepted. This keeps old
logs readable after an upgrade or a revert.

## Tests

```
python3 -m pytest tests -q
```

There are 12 tests. Each test builds both programs and starts
all three servers in a temp folder. Tests kill servers with
SIGKILL and restart them. They compare the real GET value on
all three servers. They never trust STATUS alone, because
STATUS only shows numbers and the data can still differ.

The tests cover the problems this project had earlier. A DEL of
a missing key used to break later writes. Many clients writing
at the same time used to push backups behind forever. A client
that disconnected early could kill the primary with SIGPIPE.
Bad input could crash a backup. After 50 keys the old storage
silently dropped old keys, and different servers dropped
different keys. A half written log line was accepted as real
data. Each of these now has a test that fails without the fix.

GitHub Actions runs the tests on every push with g++ and
clang++. It also runs them with AddressSanitizer and
ThreadSanitizer.

## Speed

These numbers are from one virtual machine. It ran Ubuntu
24.04.5 with g++ 13.3.0, everything on localhost, built with
-O2. Each client waited for OK before sending the next write.
The full before and after table is in
[docs/benchmarks.md](docs/benchmarks.md).

| clients | backups | fsync | writes/sec |
|---|---|---|---|
| 1 | 2 | always | 7013.5 |
| 8 | 2 | always | 6534.4 |
| 8 | 0 | always | 47432.3 |

More clients do not help much when backups are on. Writes are
done one at a time under the primary lock. I kept it that way
because correctness came first here. Fsync made little
difference on this machine because its disk is fast at it. On
a normal disk fsync usually costs much more.

## Snap

On Ubuntu you can install it from the Snap Store.

```
sudo snap install fault-tolerant-kv --edge
fault-tolerant-kv SET city Jaipur
fault-tolerant-kv GET city
fault-tolerant-kv STATUS
```

Store page: [snapcraft.io/fault-tolerant-kv](https://snapcraft.io/fault-tolerant-kv)

The snap runs the primary and both backups as services. They
start at boot and restart on their own after a crash. It uses
strict confinement on the core26 base. Ports are 9001, 9002
and 9003 by default. You can change them with `snap set`.
Logs are kept in `$SNAP_COMMON/data`. Because of that, a
refresh to a new version does not lose data, and reverting to
an old version does not roll the data back. The snap only asks
for the network and network-bind plugs. The backups never
connect out, so they only get network-bind.

It is published on the edge channel, revision 1, version 1.0,
for amd64. Before publishing, the snap was built and tested
on a real Ubuntu 26.04 machine in GitHub Actions. The test
installed it, wrote and read keys, killed the primary and
both backups and checked they came back with data intact. It
also stopped and started all services, refreshed to a newer
build, and reverted. Keys survived all of it. That test also
caught a real bug before publishing. The wrapper scripts were
looking for the binaries in the wrong folder inside the snap,
so every service crashed on install. It is fixed now.

One thing is still not tested. Nobody has rebooted a real
machine with this snap installed. The CI machine cannot
reboot in the middle of a job. The services are enabled at
boot and stop and start was tested, so it should come back on
its own. But I have not seen it happen yet.

More detail is in [docs/snap.md](docs/snap.md). It covers the
packaging, where the logs live and why, the full test record,
and how to publish a new revision.

## What can still go wrong

The primary is a single point of failure. If it dies, writes
stop until somebody restarts it. There is no automatic
failover.

A write that got an OK is in the primary log and was sent to
the healthy backups. If a backup died at that exact moment, it
only catches up when it comes back.

With `--fsync never`, the last writes can be lost if the
machine loses power. Killing the process is fine because the
OS still writes its cache to disk.

Even with `--fsync always`, one small hole is left. When a log
file is created for the first time, its folder entry is not
fsynced. A power loss right after the first startup could
lose the file itself.

There is no authentication. By default the servers only listen
on 127.0.0.1, so only programs on the same machine can
connect. If you use `--bind 0.0.0.0`, anyone on the network
can write to it. Only do that on a network you trust.

Values cannot contain a newline. One command line can be at
most 8192 bytes. A connection that sends more than that
without a newline is closed.

All data is also kept in memory, not only in the log. So the
full dataset has to fit in RAM.

## What is not done

There is no Raft or any other consensus protocol here.

There is also no automatic choice of a new primary. That part
is hard to do safely. If the network splits, two nodes can
both think they are the primary. Both would accept writes and
later those writes cannot be merged. Doing it safely needs
agreement on one leader and on which writes count as
committed. That is what consensus protocols are for. I would
rather say it is not done than do it in a way that loses data.

There is no web page and no HTTP API. It is only the TCP
commands above.

## About this code

I wrote the original primary and backup store myself. Later I
did a hardening pass with AI help from Muse, under my
direction. That pass added the pytest suite and fixed the DEL
sequence hole, write ordering, concurrent clients, SIGPIPE,
bad input handling, the silent dropping of keys after 50, log
CRC and fsync, divergence detection, connection reuse, the
shared header, CMake and CI, and the snap packaging. The work
was done one step at a time, with one commit per step, and I
reviewed each step.

The test counts, benchmark numbers and limitations in this
README come from real runs. Nothing here is estimated.

Licence is MIT. See the `LICENSE` file.
