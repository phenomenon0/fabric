# Operational journal and SQLite projection

The protected mode records concrete, typed row transitions in one ordered
JetStream journal before making a SQLite transaction visible. Existing SQL
fences still decide whether a transition is valid. Replay applies the resulting
row images rather than rerunning clocks, random jitter, or placement decisions.
SQLite remains the indexed query engine. The metadata-only tape remains an
asynchronous archive; it is not the recovery journal.

## Starting a protected cell

Provision three persistent NATS servers on independent hosts/disks, each with
`sync_interval: always`. This server setting and physical independence require
deployment inspection: the stream API cannot prove them. Stream replica count,
storage type, retention behavior and a current majority are checked at runtime.

For the first, quiesced import, start fabricd with the existing cell/database
configuration and:

```
-nats <cluster-urls> -journal -journal-provision -journal-import \
  -journal-sync-always-attested
```

Subsequent starts omit provisioning/import flags. Coordinator credentials need
authority for the protected buckets and cell journal. Worker credentials must
not gain journal publication authority. Existing one-replica buckets are
refused; startup does not silently reconfigure deployed storage.

`-journal` cannot be combined with asynchronous `-replicate`. Local mode remains
available for development and existing deployments, without a host-loss
guarantee. Opening a protected projection with a local-mode writer is refused.

## Ordering and failure behavior

1. Acquire the coordinator lease and start renewing it immediately, including during recovery. Establish a new term barrier in the authoritative stream.
2. Replay through the committed position and verify journal identity and schema.
3. Evaluate a write in the private SQLite transaction and capture its row images.
4. Verify referenced task/workspace artifacts in replicated remote storage.
5. Conditionally append the transition under the current term and sequence.
6. Commit the row changes and applied receipt together in SQLite, then acknowledge.

A missing append acknowledgment is resolved against the exact command digest.
An unresolved append or local commit failure stops further writes until reopen
and replay. A stale writer cannot rebase across a new term. Queue, event,
approval, lease and opaque secret changes use the same transaction boundary.

Recovery onto an existing **protected projection of this same journal** is
supported. An untracked existing database is not overwritten with journal
state—even if it contains no tasks. A different journal identity is refused.
Use a new database path for replacement-host recovery; importing an existing
local ledger is a separate, explicit genesis operation on an empty journal.

Leadership loss cancels recovery. Startup failures cancel the scheduler and
other dependent components before closing them, stop renewal, and release the
lease. A new coordinator does not need to wait a full lease TTL after a clean
startup failure.

Status exposes journal identity, applied position, attached writer and stopped
write state. An offline status read does not claim current quorum health.

When tape export is enabled, its cursor and retention guard are operational
state and replay with the journal. Event pruning cannot pass the export cursor;
the boundary timestamp is retained conservatively. Disabling the exporter does
not silently remove that guard, so retained events may grow until export resumes
or an explicit retention-policy migration is made.

## Current implementation boundaries

- This first implementation retains the complete operational journal. Verified
  checkpoint compaction and chunked genesis import are subsequent release work.
- One atomic row batch must fit the configured NATS maximum payload. An oversized
  import is refused; it is never split into partially acknowledged transactions.
- Protected schema changes require an explicit migration. The schema fingerprint
  includes DDL, and persistent SQL triggers require explicit replay support.
  Genesis import rejects noncanonical schema/ALTER history before modification:
  the accepted schema must be reproducible by a fresh replacement projection.
- Physical effect receipts, generic dependency suspension, and scoped authority
  are separate integration work. Journal durability alone does not provide
  exactly-once external effects.
- Isolated tests exercise a real three-server cluster, takeover, quorum loss,
  missing acknowledgments and reconstruction on a fresh coordinator database.
  The independent-host/device validation remains separately scheduled.
