# systemd units

Two units, and one of them is load-bearing rather than hygiene.

`fabricd` **exits non-zero when it loses the coordinator lease** — deliberately,
because a coordinator that keeps running with a dead lease is the split brain
the epoch fence exists to prevent, and the op lane closes only when the deposed
leader's process is gone. That exit is the safe half. The other half is coming
back: a deposed leader that stays dead is a cell with one fewer standby, and a
crashed leader on a single-coordinator cell is a cell with none. `Restart=on-failure`
is the missing half of a mechanism fabric already ships.

`fabric-worker` takes `Restart=always` instead — a worker has no exit code that
means "stay down", and a restart mints a fresh boot ULID, so the coordinator
sees a new worker and reaps the old one's leases rather than two claimants.

Not here, and known absent:

- **No `WatchdogSec`/`sd_notify`.** Neither binary calls `sd_notify`, so a
  watchdog would only ever fire on a process that had already stopped
  scheduling — which `Restart=` catches anyway. The case a watchdog would
  actually add is a live process that has stopped making progress, and fabric
  answers that at the attempt level instead: `fabric-worker -stall-timeout`
  gives up a lease whose handler has reported no progress. That is narrower on
  purpose — it drops one wedged attempt instead of killing a worker running
  three healthy ones.
- **No `User=`.** Both run as whatever the operator installs them as. Adding one
  would mean this file also owns creating it.
