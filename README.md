# Fault-Tolerant Storage Engine

A small key-value store in C++17, using plain TCP sockets and
no outside libraries. One primary node takes writes and
replicates them to two backup nodes. Every write is numbered,
written to a log file with a CRC, and only answered `OK` after
it is stored.

Commands are one per line: `SET <key> <value>`, `GET <key>`,
`DEL <key>`, `PING`, `STATUS`, `KEYS`.

## Build and start

```
g++ -std=c++17 -pthread -o backup_node backup_node.cpp
g++ -std=c++17 -pthread -o primary_node primary_node.cpp
./backup_node 9002
./backup_node 9003
./primary_node 9001 9002 9003
```

Or with CMake: `cmake -S . -B build && cmake --build build`.

Talk to it with netcat:

```
printf 'SET city Jaipur\nGET city\nSTATUS\n' | nc -q 1 127.0.0.1 9001
```

Useful options (after the ports):

| Option | Default | Meaning |
|---|---|---|
| `--bind <addr>` | `127.0.0.1` | Address to listen on |
| `--fsync always\|never` | `always` | fsync the log on every write, or not |
| `--data-dir <dir>` | current directory | Where the log files go |
| `--min-healthy-backups <n>` | `1` (primary only) | Refuse writes when fewer backups are healthy |

A backup port of `0` on the primary means no backup in that
slot. Log files are named `kv_primary_<port>.log` and
`kv_backup_<port>.log`.

## How one write travels

1. The primary takes its write lock, so writes happen one at a
   time and sequence numbers are never reused or reordered.
2. If fewer than `--min-healthy-backups` backups are healthy,
   the write is refused with an error before any number is used.
3. The write gets the next sequence number and is appended to
   the primary log, with a CRC32 of the line. With
   `--fsync always` the line is fsynced before going further.
4. The write is sent to both healthy backups at the same time
   (`SEQWRITE <seq> SET ...`) over connections that stay open.
   A backup only applies the next sequence number in order.
5. The primary applies the write in memory and answers `OK`.

A health monitor probes the backups every two seconds. A
backup that fell behind is caught up from the primary log. A
backup whose log hash does not match the primary's — same
sequence number, different data — is marked `DIVERGED` in
`STATUS` and resynced by copying the whole log again.

On startup each server replays its log. A half-written last
line (bad CRC or no newline) is cut off, because that write
was never answered `OK`. A broken line in the middle stops
startup with a clear message instead of guessing.

## Tests

```
python3 -m pytest tests -q
```

12 tests. They build both programs, start all three servers in
a temp folder, kill and restart them, and compare the real
`GET` values on all three servers — never `STATUS` alone.
GitHub Actions runs them with g++ and clang++, plus
AddressSanitizer and ThreadSanitizer builds.

## Speed

Measured on one virtual machine (Ubuntu 24.04.5, g++ 13.3.0,
localhost, `-O2`), each client waiting for `OK` before its
next write. Full before/after table in
[docs/benchmarks.md](docs/benchmarks.md).

| clients | backups | fsync | writes/sec |
|---|---|---|---|
| 1 | 2 | always | 7013.5 |
| 8 | 2 | always | 6534.4 |
| 8 | 0 | always | 47432.3 |

Writes are serialized by the primary write lock, so more
clients do not help much once backups are involved. fsync
made little difference on this machine's disk; on a real disk
it usually costs much more.

## What can still go wrong

- The primary is a single point of failure. If it dies, writes
  stop until it is restarted; there is no automatic failover.
- A write answered `OK` is in the primary log and was sent to
  the healthy backups, but if a backup died at exactly that
  moment it only catches up when it comes back.
- `--fsync never` can lose the last writes if the machine
  loses power. Killing the process does not lose them, because
  the OS still writes its cache out.
- Even with `--fsync always`, a brand-new log file's directory
  entry is not fsynced, so a power loss right after first
  startup could lose the file itself.
- There is no authentication. The servers listen on
  `127.0.0.1` by default; `--bind 0.0.0.0` lets anyone on the
  network write, so only use it on a trusted network.
- Values cannot contain a newline, and one command line is
  limited to 8192 bytes.
- Everything is kept in memory as well as in the log, so the
  dataset must fit in RAM.

## Not done yet

- Raft or any consensus protocol.
- Choosing a new primary automatically. Doing this safely is
  hard because two nodes can both believe they are primary
  during a network split, and then both accept writes that
  cannot be merged. A safe election needs agreement on one
  leader and on which writes were committed, which is what
  consensus protocols are for.
- A web page or HTTP API.

## Snap

On Ubuntu, install it from the Snap Store:

```
sudo snap install fault-tolerant-kv --edge
fault-tolerant-kv SET city Jaipur
fault-tolerant-kv GET city
fault-tolerant-kv STATUS
```

The snap runs the primary and both backups as services that
start at boot and restart after a crash, under strict
confinement on the `core26` base. Ports default to
9001/9002/9003 and can be changed with `snap set`; logs live
in `$SNAP_COMMON/data`, so a refresh or revert does not roll
the data back. Only the `network` and `network-bind` plugs
are used.

It is published on the edge channel (revision 1, version
1.0, amd64):
[snapcraft.io/fault-tolerant-kv](https://snapcraft.io/fault-tolerant-kv).
The snap was built and tested on a real Ubuntu 26.04 machine
in GitHub Actions: install, `SET`/`GET`/`STATUS`, killing the
primary and both backups and watching them restart with data
intact, stop/start, refresh to a newer build, and revert —
keys survived all of it. An actual reboot was not tested,
because the CI machine cannot reboot mid-job; the services
being enabled at boot is what covers that path.

Packaging details, the full test record, and how to publish
a new revision are in [docs/snap.md](docs/snap.md).

## About this code

The original primary/backup store was written by Varsha
Tolani. A later hardening pass — the pytest suite, and fixes
for a sequence-number hole on `DEL`, write ordering and
concurrency, SIGPIPE, bad input, silent LRU eviction, log
CRCs and fsync, divergence detection, connection reuse, the
shared header, CMake/CI and the snap packaging — was done
with AI assistance (Muse) under her direction, one reviewed
step and one commit at a time. The tests, benchmark numbers
and known limitations above are from real runs, not estimates.

Licence: MIT — see the `LICENSE` file.
