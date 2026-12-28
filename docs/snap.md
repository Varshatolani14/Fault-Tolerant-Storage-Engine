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

Honest status: this machine has no `snapcraft` and no `snapd`
(`which snapcraft snap` finds neither), so the snap has **not**
been built, installed, or run here. What was checked here:

- `snap/snapcraft.yaml` parses as YAML and uses `base: core26`,
  `grade: stable`, `confinement: strict`.
- The wrapper scripts pass `sh -n` / `bash -n`.
- The client wrapper was run against a real primary (with a
  fake `snapctl` for the port) and SET/GET/STATUS/KEYS worked.
- CMake install puts the three binaries in `bin/`, which is
  where the wrappers look for them.

The checklist below still needs a real Ubuntu machine with
snapd. Record the real output here after running it; do not
fill it in from memory.

### Checklist for a real Ubuntu machine

```
snapcraft pack
sudo snap install --dangerous ./fault-tolerant-kv_1.0_amd64.snap
snap services fault-tolerant-kv
fault-tolerant-kv SET city Jaipur
fault-tolerant-kv GET city
fault-tolerant-kv STATUS

# Kill each service and check it comes back and data survives.
sudo snap restart fault-tolerant-kv.primary
sudo kill -9 "$(pidof primary_node)"
snap services fault-tolerant-kv
fault-tolerant-kv GET city
# repeat for backup_node (both backups)

# Reboot, then check the services started on their own.
sudo reboot
snap services fault-tolerant-kv
fault-tolerant-kv GET city

# Write keys, refresh to a second version, check the keys.
fault-tolerant-kv SET before-refresh yes
# bump version in snap/snapcraft.yaml, pack again, then:
sudo snap install --dangerous ./fault-tolerant-kv_<new>_amd64.snap
fault-tolerant-kv GET before-refresh
fault-tolerant-kv SET after-refresh yes

# Revert and check which keys are still there. Because the
# logs are in $SNAP_COMMON, both keys should still exist.
sudo snap revert fault-tolerant-kv
fault-tolerant-kv GET before-refresh
fault-tolerant-kv GET after-refresh
fault-tolerant-kv STATUS
```

## Register and upload (Varsha runs these herself)

The snap name must be registered to her account, and uploading
needs her login, so these are hers to run:

```
snapcraft login
snapcraft register fault-tolerant-kv
snapcraft pack
snapcraft upload --release=edge fault-tolerant-kv_1.0_amd64.snap
```

If the name is taken, pick another, change `name:` in
`snap/snapcraft.yaml`, and register that instead.
