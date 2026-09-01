# Research 01 — Bus: Zenoh 1.9/1.10 Go binding vs NATS (2026-09-01)

## Verdict

Ship **NATS (nats.go + embedded nats-server) as v0**. It's pure Go (no cgo), embeds in-process, gives request/reply, KV (leases), object store (artifacts), leaf nodes that dial out through home NAT to the Hetzner hub, and a `micro` package for capability discovery. The design doc's Zenoh claims are all true as of 1.9/1.10, but zenoh-go is a 4-month-old cgo wrapper over zenoh-c (built with an *unstable* API flag), CI only on ubuntu, no shared memory. Zenoh's real edge — best-effort datagrams and per-priority QUIC streams over one connection — is something NATS cannot do; that matters only if video/telemetry firehose is the *first* workload. Keep the `Bus` interface narrow so Zenoh can be a second backend later. Neither backend runs on the armv7s iPads (Go itself has no `ios/arm` target).

## Fact-check table

| Claim | Status | Evidence |
|---|---|---|
| Zenoh 1.9 exists | TRUE — 1.9.0 "Longwang" tagged 2026-04-10; **1.10.0 is current (2026-08-14)** | https://github.com/eclipse-zenoh/zenoh/releases |
| QUIC stream multiplexing | TRUE — one QUIC stream per Zenoh priority; endpoint param `multistream=[auto|0|1]`, default `auto`. 1.10.0 fixed "missing zenoh priority mapping to QUIC streams" (#2658) — use 1.10, not 1.9 | https://zenoh.io/docs/manual/quic/ |
| Reliable + best-effort over one connection | TRUE but **off by default** — `mixed_rel=[0|auto|1]`, default 0; Reliable→streams, BestEffort→QUIC datagrams. `udp/...?rel=1` = unsecure QUIC ("never expose to internet") | https://zenoh.io/docs/manual/quic/ |
| QUIC on by default | TRUE — `transport_quic` + `transport_quic_datagram` in default features of zenoh and zenoh-c | Cargo.toml |
| Flexible topology "regions" | TRUE — `region_name`, `gateway.south[]` filters; default `"auto"`. Irrelevant for 5 nodes | https://zenoh.io/blog/2026-04-16-zenoh-longwang/ |
| Official Go binding | TRUE — `github.com/eclipse-zenoh/zenoh-go` v1.9.0 (2026-04-13), v1.10.0 (2026-08-17) | https://github.com/eclipse-zenoh/zenoh-go |
| …and it's practical | PARTIAL — cgo; zenoh-c must be built with `-DZENOHC_BUILD_WITH_UNSTABLE_API=ON`; CI matrix `ubuntu-latest` only; **no shm**; branch `master` is dead 0.4.2 code, use `main` | README, ci.yml |

API coverage in zenoh-go: Put/Get/Delete, Publisher/Subscriber, Queryable/Querier, Liveliness (token/get/subscriber), MatchingListener, Scout, Session info/links, advanced pub/sub (history, miss detection), Config from file/JSON5/env. Missing: shared memory.

Platforms: zenoh-c 1.10.0 prebuilts for linux gnu {x86_64, aarch64, arm, armv7}, linux musl {x86_64, aarch64}, macOS aarch64. Nothing for iOS.

## Deployment shape (Zenoh)

- Modes: `peer` (mesh, default), `client`, `router` (zenohd).
- LAN: multicast scouting on `224.0.0.224:7446`, autoconnect on by default.
- Internet/NAT: **no hole punching**. Practical minimum: `zenohd` on Hetzner listening `quic/0.0.0.0:7447`; every home machine runs peer mode with `connect.endpoints=["quic/46.62.210.42:7447?multistream=1;mixed_rel=1"]` plus multicast for the LAN.

## Zenoh-go API snapshot (real signatures)

```go
s, _ := zenoh.Open(zenoh.NewConfigDefault(), nil)
ke, _ := zenoh.NewKeyExpr("fabric/task/**")
s.Put(ke, zenoh.NewZBytesFromString("hi"), &zenoh.PutOptions{Priority: zenoh.PriorityDataHigh, CongestionControl: zenoh.Drop})
sub, _ := s.DeclareSubscriber(ke, zenoh.Closure[zenoh.Sample]{Call: func(sm zenoh.Sample) { /* ... */ }}, nil)
q, _ := s.DeclareQueryable(ke, zenoh.Closure[zenoh.Query]{Call: func(qr zenoh.Query) { qr.Reply(qr.KeyExpr(), payload, nil) }}, nil)
replies, _ := s.Get(ke, "arg=1", nil, nil)         // nil handler → <-chan Reply
tok, _ := s.Liveliness().DeclareToken(capKe, nil)   // "cap/gpu-render/<zid>"
live, _ := s.Liveliness().Get(capKe, nil, nil)      // who provides X right now
_, _ = s.Liveliness().DeclareSubscriber(capKe, h, nil) // Put=appeared, Delete=gone
ml, _ := pub.DeclareMatchingListener(h)             // MatchingStatus{Matching bool}
```
RPC idiom = Queryable + Get (or long-lived `DeclareQuerier`). Discovery idiom = liveliness token per capability key + `Liveliness().Get`/subscriber with history.

## NATS comparison

| | NATS (nats.go + nats-server 2.14.5) | Zenoh 1.10 + zenoh-go |
|---|---|---|
| Pure Go | Yes; `server.NewServer(&server.Options{JetStream:true,...})` embeds in-process | No — cgo + zenoh-c |
| Request/reply | `nc.Request` / `m.Respond`; `micro` package w/ `$SRV.PING/INFO/STATS` discovery | Queryable/Get/Querier |
| KV | JetStream KV: watch, history, per-key TTL, CAS by revision | None built in |
| Object store | JetStream Object Store (chunked) | None |
| Across NAT | Leaf node dials **outbound** to hub :7422; JetStream needs a distinct `domain` per leaf | Needs reachable router; no hole punching |
| LAN discovery | None — configure URLs | Multicast scouting |
| Priority | None per message; "priority groups" are consumer routing | 8 priority levels → separate QUIC streams |
| Best-effort/datagram | No | Yes (`mixed_rel=1`) |
| QUIC | No (issues #457, #3140 open) — TCP/TLS/WS only | Yes, default |
| Shared memory | No | Rust/C yes; Go no |

## Other Go options

- **quic-go** (v0.60+, pure Go) + **webtransport-go**: streams + datagrams natively, but re-implement discovery/routing.
- **go-libp2p**: pure Go, QUIC + WebTransport, relay + hole punching built in; heavy, not a task bus.
- **iroh 1.0** (June 2026): Rust-only; Go only via community transport.

## Traps

- **iPads are out of scope for any Go fabric.** `go1.25.5 tool dist list`: only `ios/amd64`, `ios/arm64`. Rust `armv7s-apple-ios` is Tier 3; zenoh-c has no iOS prebuilt. Treat iPads as dumb leaves over HTTP/WS to a Go node, or cross-build zenoh-pico (C99).
- **cgo cross-compiling**: zenoh-go needs a per-target zenoh-c build; build on each host.
- **Unstable API**: zenoh-go compiles only against zenoh-c built with `ZENOHC_BUILD_WITH_UNSTABLE_API=ON`; pin versions.
- **zenoh-go `master` branch** is 2020-era code; use `main`/tags.
- **mixed_rel default 0** and the 1.9 priority-mapping bug — run 1.10.0.
- **Router requirement**: both need the Hetzner hub; NATS leaf nodes bridge JetStream only with explicit domains.
- **NATS has no multicast discovery**: LAN peers route via nearest leaf/hub.
