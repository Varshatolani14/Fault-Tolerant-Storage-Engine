# Benchmarks

Measured with `scripts/run_benchmarks.py`, which builds with
`g++ -std=c++17 -pthread -O2` and runs `benchmark.cpp` against
servers in temp folders on localhost. Each client waits for OK
before its next write. Machine: Linux x86_64 (kernel
7.0.0-58-generic), Ubuntu 24.04.5 LTS, g++ 13.3.0.

These are localhost numbers on one virtual machine, so treat
them as a before/after comparison, not as a promise for other
hardware. fsync makes little difference here, which suggests
this disk answers fsync cheaply; on a real disk with a write
cache, fsync always is usually much slower than never.

### before

| clients | backups | fsync | writes | seconds | writes/sec | avg latency ms |
|---|---|---|---|---|---|---|
| 1 | 0 | always | 1000 | 0.028 | 35965.4 | 0.028 |
| 1 | 0 | never | 1000 | 0.030 | 33575.7 | 0.030 |
| 1 | 2 | always | 1000 | 0.236 | 4245.0 | 0.236 |
| 1 | 2 | never | 1000 | 0.230 | 4342.6 | 0.230 |
| 8 | 0 | always | 8000 | 0.163 | 49069.9 | 0.163 |
| 8 | 0 | never | 8000 | 0.181 | 44305.4 | 0.181 |
| 8 | 2 | always | 8000 | 1.947 | 4108.9 | 1.947 |
| 8 | 2 | never | 8000 | 1.908 | 4192.6 | 1.908 |

### after

| clients | backups | fsync | writes | seconds | writes/sec | avg latency ms |
|---|---|---|---|---|---|---|
| 1 | 0 | always | 1000 | 0.033 | 30224.0 | 0.033 |
| 1 | 0 | never | 1000 | 0.028 | 36344.5 | 0.028 |
| 1 | 2 | always | 1000 | 0.143 | 7013.5 | 0.143 |
| 1 | 2 | never | 1000 | 0.138 | 7244.0 | 0.138 |
| 8 | 0 | always | 8000 | 0.169 | 47432.3 | 0.169 |
| 8 | 0 | never | 8000 | 0.169 | 47440.0 | 0.169 |
| 8 | 2 | always | 8000 | 1.224 | 6534.4 | 1.224 |
| 8 | 2 | never | 8000 | 1.185 | 6748.2 | 1.185 |

With 2 backups, keeping one connection per backup and sending
to both at the same time took 1-client fsync-always writes
from 4245.0 to 7013.5 writes/sec, and 8-client fsync-always
writes from 4108.9 to 6534.4 writes/sec, in these runs.
With 0 backups the numbers barely moved, as expected: that
path did not change. Writes are still serialized by the
primary write lock, which is why 8 clients do not go much
faster than 1 client when backups are involved.
