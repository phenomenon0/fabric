# Fabric

**Distributed task coordination substrate in Go: coordinator, workers, embedded NATS JetStream bus, epoch leases, content-addressed object store, and SQLite ledger.**

`fabric` handles placement, epoch-fenced leasing, streaming queues, crash-safe transitions, and worker coordination across nodes, pairing cleanly with [`agentd`](https://github.com/phenomenon0/agentd) for durable single-agent execution.

## Architecture Highlights
- **Single-binary coordinator & workers (`cmd/fabricd`, `worker/`):** Embedded `nats-server/v2` JetStream bus (`bus/nats/`) with optional external dial, plus local in-process fast paths.
- **Durable SQLite ledger & transition log (`store/`, `transitionlog/`):** Epoch-fenced leases, dependency parking, cancellation cascades, effect grants, and WAL-backed durability.
- **Content-addressed objects & observability (`object/`, `proto/`):** BLAKE3 content addressing, OpenTelemetry tracing, and Protobuf wire definitions.
- **Design docs:** See [`NORTHSTAR.md`](NORTHSTAR.md) and [`BLUEPRINT.md`](BLUEPRINT.md).

## License
Apache-2.0 — see [`LICENSE`](LICENSE).
