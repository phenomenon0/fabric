# Transition journal

This package supplies the authoritative ordered transition log. A coordinator
records complete, deterministic transitions; SQLite applies them as a projection.
The package does not interpret transition batches or acknowledge application work.

## Protocol

1. Elect a candidate through the existing Cell lease.
2. Read `Head`, then append a `KindTerm` record with a greater term and the exact
   expected sequence. This committed barrier establishes the new writer term.
3. Replay through the barrier before accepting mutations.
4. Append `KindTransition` records with that term and exact expected sequence.
5. Atomically apply each batch and its receipt position to the SQLite projection,
   then reply to the application. Commit referenced artifacts before this append.

An old term cannot append after a takeover, even if its caller refreshes the
expected sequence. The package never rebases an append. A new term barrier still
requires the caller to have won the external election: term numbers alone are
not authentication. Only trusted coordinator credentials may publish to the
journal subjects. Workers must use coordinator RPCs rather than publish records.

Command IDs identify immutable records. The digest covers version, command ID,
term, expected sequence, kind and normalized JSON batch. Object ordering and
whitespace normalize; JSON numeric spellings remain distinct. On a lost publish
acknowledgment, `ErrAmbiguous` means resolve or retry the *identical* command.
Reusing its ID with changed contents returns `ErrCommandConflict`. A committed
duplicate returns its original receipt, including after a takeover.

The NATS backend publishes each command to a SHA-256-derived subject, with both
the expected stream sequence and expected subject sequence zero. The server
therefore orders transitions and rejects duplicate IDs atomically. This does
not depend on the server's finite message deduplication window.

## Deployment requirements

`OpenNATS` binds a dedicated three-replica file stream. `Provision` creates it if
absent; it never updates a preexisting stream. Binding checks storage, replicas,
retention, subject mapping, absence of expiry, and a live majority. Normal stream
reads go through the stream leader; direct follower reads are disabled.

Deploy three NATS servers on separate hosts and persistent disks. Configure
`jetstream { sync_interval: always }` on **every** server hosting the stream and
protected artifacts/authority KV. Pass `SyncAlwaysAttested: true` only after
deployment has established that setting. The stream API cannot expose or verify
server fsync configuration or independent physical failure domains. The
attestation is explicitly reported separately from observed quorum readiness.

NATS account/server payload limits must accommodate the largest atomic record,
including a genesis import. This package does not split records into multiple
publications. Storage limits use `DiscardNew`, so capacity exhaustion refuses
new appends instead of evicting acknowledged history.

All history and command IDs are retained. Checkpoint compaction and journal
deletion are intentionally not provided; deletion/purge and message expiry are
disabled. Plan disk capacity accordingly. A future compaction protocol must
preserve verified checkpoint state, command deduplication, and projection/log
identity before allowing a truncated prefix.

`Memory` implements the same conditional append protocol for isolated tests;
it has no persistence and is not a production durability mode.

## Verification and limits

The tests run three isolated loopback NATS servers with separate temporary file
stores and `SyncAlways`. They cover replay, takeover fencing, conditional
insertion, permanent command uniqueness, a deliberately lost reply after real
quorum commit, replacement coordinator handles, unsafe configuration, one stream
leader's loss, and refusal after majority loss.

These tests establish protocol behavior. They are not the separately scheduled
live host-and-disk-loss proof. The log does not provide exactly-once external
effects: a gateway still needs send-once enforcement and an explicit unknown
outcome when a crash loses the result of a physical send.
