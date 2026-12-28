# Snap packaging

`snap/snapcraft.yaml` packages the store as a strict-confinement
snap on the `core26` base, with three daemon services (two
backups and the primary, which starts after them) and one user
command:

```
fault-tolerant-kv SET city Jaipur
fault-tolerant-kv GET city
fault-tolerant-kv STATUS
```

The services start at boot and are restarted after a crash
(`daemon: simple` with `restart-condition: always`). Ports
default to 9001/9002/9003 and can be changed with:

```
sudo snap set fault-tolerant-kv primary-port=9001
sudo snap set fault-tolerant-kv backup1-port=9002
sudo snap set fault-tolerant-kv backup2-port=9003
```

The configure hook checks the ports are numbers in range and
restarts the services. One warning: log files are named after
the port (`kv_primary_9001.log`), so changing a port after
data has been written starts a new, empty log file. Set the
ports before first use, or rename the log files by hand.

Only two plugs are used:

- `network-bind` — the daemons listen on their ports.
- `network` — the primary connects out to the backups, and the
  user command connects to the primary. The backups never
  connect out, so they do not get this plug.

## Where the logs live: SNAP_DATA, SNAP_COMMON, epochs

Snapd gives a snap a few writable folders:

- `$SNAP_DATA` (`/var/snap/fault-tolerant-kv/<revision>`) is
  per-revision. On refresh the new revision gets its own, and
  on revert snapd goes back to the old revision's data. That
  is good for config that belongs to one version, but bad for
  a database log: reverting the snap would also roll the data
  back and silently lose writes made since.
- `$SNAP_COMMON` (`/var/snap/fault-tolerant-kv/common`) is
  shared by every revision and is not rolled back on revert.
  Refresh, revert and reboot all keep the same files.
- Epochs are about compatibility between versions. The epoch
  (unset here, so 0) marks when a new version's data format is
  no longer compatible with the old one; snapd does not treat
  a change of epoch as a normal automatic refresh path. If the
  log format ever breaks compatibility, the epoch should be
  bumped and a migration planned, instead of letting an old
  binary replay a log it does not understand.

The logs therefore live in `$SNAP_COMMON/data`, passed with
`--data-dir`. A refresh to a new version keeps the same logs,
and a revert keeps them too — which is what we want for data,
even though it means a reverted old binary must still be able
to read the current log format. Old log lines without a CRC
are accepted for exactly this reason.

## What was tested, and what was not

Tested on a real Ubuntu machine on 2026-12-28: the Snap
workflow in `.github/workflows/snap.yml` builds the snap with
Snapcraft and runs `scripts/test-snap.sh` on a GitHub-hosted
Ubuntu 26.04.1 LTS runner (snapd 2.78, amd64). Run
52317809038 passed end to end (`SNAP TEST OK`):

- Install version 1.0: all three services `enabled` (start at
  boot) and `active`.
- `SET city Jaipur` -> OK, `GET city` -> Jaipur, STATUS showed
  primary and both backups at seq=1 with the same hash,
  HEALTHY.
- `kill -9` the primary: it restarted by itself, data intact.
- `kill -9` both backups: they restarted by themselves, data
  intact, STATUS back to HEALTHY with matching hashes.
- `snap stop` + `snap start` all services: data intact.
- Refresh to a version 1.1 build: keys written before and
  after the refresh both readable.
- `snap revert` to 1.0: both refresh keys and `city` still
  readable, seq=3, all three hashes equal — the logs in
  `$SNAP_COMMON` survived refresh and revert as designed.

The first test run found a real bug before any upload: the
wrapper scripts looked for the binaries in `$SNAP/bin/`, but
CMake installs them to `usr/local/bin/` inside the snap, so
every service crash-looped on install. The wrappers now use
`$SNAP/usr/local/bin/`.

Not tested: an actual reboot. A GitHub runner cannot reboot
mid-job, so boot behaviour is covered only by the services
being `enabled` plus the stop/start check above. A real
reboot test still needs a machine of our own.

### Checklist for a real Ubuntu machine

```
snapcraft pack
sudo snap install --dangerous ./fault-tolerant-kv_1.0_amd64.snap
snap services fault-tolerant-kv
fault-tolerant-kv SET city Jaipur
fault-tolerant-kv GET city
fault-tolerant-kv STATUS

# Kill each service and check it comes back and data survives.
sudo kill -9 "$(pidof primary_node)"
snap services fault-tolerant-kv
fault-tolerant-kv GET city
# repeat for backup_node (both backups)

# Reboot, then check the services started on their own.
sudo reboot
snap services fault-tolerant-kv
fault-tolerant-kv GET city
```

## Register and upload

Done on 2026-12-28: the name `fault-tolerant-kv` is
registered to Varsha's Snap Store account, revision 1
(version 1.0, amd64) is uploaded and released to the
`latest/edge` channel, and visibility is public:
https://snapcraft.io/fault-tolerant-kv

Install it with:

```
sudo snap install fault-tolerant-kv --edge
```

Notes from doing it: the Snapcraft website has no web
upload for a first revision and the old automated builds
service no longer exists, so the upload went through the
Snapcraft CLI (`snapcraft upload --release=edge ...`) with
credentials restricted to this snap and the edge channel.
For future publishes, either run that command with a normal
`snapcraft login`, or export restricted credentials, save
them as the `STORE_LOGIN` repository secret, and run the
manual "Publish snap" workflow
(`.github/workflows/publish-snap.yml`). Exported
credentials are a secret: never commit them.
