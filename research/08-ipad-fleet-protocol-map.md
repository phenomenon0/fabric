# Research 08 — ipad-lab fleet as a work fabric: protocol map (2026-09-01)

**Headline: do not design this from scratch.** `docs/vizos-abstractions.md:1-30` already declares a five-plane "capability fabric" (OBJECTS / REGISTRY / CONTROL / AGENCY / KNOWLEDGE), and `host/halgw/halgw.py:1-35` already implements the fabric adapter — addressed endpoints, self-description, at-most-once delivery, explicit lease non-ownership.

## 1. Transport & ports

| Port | Owner | Transport | Format |
|---|---|---|---|
| `7473` | nodehald (device) | TCP + `/var/run/nodehald.sock` | `[4B BE len][UTF-8 JSON]`, token-gated |
| `7474` | noderender (device) | TCP | same framing; `0x01` first byte = binary ATP frame |
| `7475` | vizmesh HELLO (UDP, device) **and** vizapphost (TCP, device) **and** fleethub (HTTP, host) | mixed | collision hazard |
| `7476` | vizspring stream (device) | TCP | binary, role byte then framed AUs |
| `8079` | OTA server (host) | HTTP | checksummed bundles |

`device/protocol.md:1-18`: length-prefixed JSON `{id, method, args}` → `{id, ok, result}` / `{id, ok:false, error:{code,message}}`. Server-pushed events carry **no `id`**: `touch`, `sensor`, `heartbeat`. **The fabric must not treat port as identity.**

## 2. Identity & discovery
Three competing systems: **ECID** hardware table (`vizmesh.m:124-129`, address derived `ecid → index → 169.254.7.<index>`, no discovery); **mDNS** `_viznode._tcp` on 7473 (`nodehald/main.m:1915`); **Registry** (`host/registry/registry.py:1-12`: *"registry (fast) > live probe > capture > journal > prose. fleet.json is a SEED HINT"*), SQLite `objects` with JSON `caps`. **Renumbering is a flag day** (`vizmesh.m:117-123`). Use the registry.

## 3. Liveness & leader election
- vizmesh hello: 2s tick, JSON over UDP broadcast **and** unicast (`vizmesh.m:883-921`); `{schema, node, ecid, index, ip, sent_ms, capabilities}`; `PEER_TTL_MS 10000`.
- Broadcast unreliable by design (IBSS DTIM); unicast is the real lane.
- Anchor election = lowest ECID as u64 (`vizmesh.m:995-1003`), no term number.
- `write_state()` tmp+rename every 2s; nodehald only parses the file, never touches the radio (`main.m:1645-1652`). `stale` (>15s) distinct from `down`.
- fleethub tick: 3s keep-alive, offset resample every 10 ticks, ≥5 failures → `wake` macro with 120s cooldown.

## 4. Leases — two independent systems
**(a) Controller lease (renderer :7474)** — `SceneServer.m:48-52` `_leaseController`, `_leaseExpiresAtUs`; verbs `lease.acquire{ttl_s}/renew/release/steal`. Gates mutations only; **no lease = open** (back-compat). fleethub holds 60s TTL renewed ~30s (`host/director/ensemble.py:158-163`), auto-escalating acquire→steal.
**The fencing token exists but is not the lease:** `boot_id` UUID per renderer process (`SceneServer.m:66-72`); *"a changed boot_id invalidates every host assumption"*. Host `host/director/lease.py:14-19` has a `lease_epoch` counter — **the device does not carry an epoch on the wire.** That is the gap the Go fabric fills.

**(b) Dead-man lease (radio, physical)** — `device/mesh/layout/usr/local/bin/mesh-session.sh:1-27`: joining IBSS destroys the channel a "come back" order would travel on, so **the return is armed before the departure**. Fine net (watcher unloads vizmesh) and coarse net (`vizmesh-deadman.sh`, `WINDOW=3600`, launchd KeepAlive, reboots). Renewal = `touch /var/root/vizmesh/keep`; **stopping the touches re-arms it with no command.** No `--extend`, no `--end`.

## 5. Clock domains — three
| Domain | Source | Used by |
|---|---|---|
| Unix ms | `time.now.wall_ms` (`main.m:1344`) | `schedule`, media sync |
| CFAbsoluteTime | from 2001-01-01 | noderender `wallTime` |
| device monotonic µs | `ping.mono_us` | `scene.present`, leases |

`CF_EPOCH_MS = 978307200000.0` (`nodectl.py:2714`). Offset via SNTP-style min-RTT (`nodectl.py:1419`). `schedule` fires at `at_wall_ms`; **scheduled callbacks swallow errors.** Measured: pad spread ~450ms; ipad-e AVPlayer needs −430ms warm / −533ms cold; ipad-e clock +1362ms drifting +2130→+2175ms over 40 min.

## 6. Media & cast streams
- Staged sync: `media.stage` base64 → `/var/tmp/vizmedia_<name>`, barrier, `schedule{media.play}`. Playback = `AVPlayerLayer` in UIWindow at **level 10000**.
- **ATP** (`protocol.md:294-482`): content-addressed transfer + swarm: `asset.begin/commit/abort`, chunk frame `[0x01][id[16]][offset:u64][crc32][data]`, cumulative acks, `asset.piece`/`asset.pull` for pad-to-pad replication, `asset.playable` watermark.
- **Live cast :7476** (`vizspring.m:1027-1037`): role byte `'V'`; `[4B len][1B type][1B flags][8B capture_pad_ms][payload]`; type 0 = SPS/PPS, type 1 = AVCC access unit; flags bit0 = IDR. Timestamps already in pad clock (host pre-adds offset). Fan-out free. p50 22.9ms glass. Upstream lanes: `'K'` keyframe demand, `'T'` touch, `'C'` camera `[4B len=3][1B verb][2B arg]`.

## 7. Host reach (2026-09-01)
Fleet is on a **Pi island AP** (`viznode`, 10.0.40.0/24, `host/pi/ap-island.sh`), reachable **only via the Pi's USB gadget**: `ssh -J jethrovic@10.55.0.1`. `host/leader/leader.py`: home default leader, Pi emergency coordinator, mutual watchdogs. One radio, one association — a LAN node has no route to the mesh.

## 8. Verb → fabric concept
| Existing lane | Fabric concept | Notes |
|---|---|---|
| `hal.describe` (halgw) | Worker advertisement | Already correct; cached on `(boot_id, build)` |
| vizmesh hello `capabilities[]` | Worker advertisement | 5 strings, too coarse |
| `power.status`, `network.status`, `sensors.*` | **Query** | never lease-gated |
| `display.setBrightness`, `apps.launch`, `system.reboot` | **Command** | **at-most-once, never retried** (`halgw.py:22-27`) |
| `scene.prepare` + `scene.present{at_mono_us}` | **Task** (two-phase) | reuse verbatim |
| `schedule{at_wall_ms,...}` | Task with deadline | wrong clock domain vs present; errors swallowed |
| `lease.acquire/renew/release/steal` | **Lease** | TTL yes, epoch **no** on wire; `boot_id` de-facto fence |
| `boot_id` change | Epoch bump | promote to first-class |
| mesh-session + deadman `keep` | Lease (self-expiring, partition-tolerant) | renewal = file touch, revocation = silence |
| `touch`/`sensor`/`heartbeat` | **Event** | push-only |
| `input.subscribe` | **Stream** device→host | |
| :7476 `'V'` cast | **Stream**, backpressure = drop | last connection wins |
| `'C'` verbs 0–7 | Command fire-and-forget | no ack, no readback |
| ATP `asset.*` | **ObjectRef** (`sha256:`) | already content-addressed |
| `asset.pull{id, from}` | ObjectRef peer replication | |
| Pi island + leader/emergency | **Cell** | two-cell failover built |
| anchor = lowest ECID | Cell leader election | no epoch/term |

## 9. Capabilities to advertise
- **ipad-b/c/d/e** (iOS 8.4.1 armv7s): `screen.render.gl` (2048×1536), `screen.web`, `media.play.h264` (≤11MB, baseline L3.1), `cast.sink.h264` (High 100, 8-bit 4:2:0), `capture.gl` (~535ms), `asset.store`+`asset.seed`, `input.touch`, `input.synth`, `sensors.motion`, `power.keepawake`, `camera.rgb`, `mesh.ibss`. ipad-b `role.reference`; ipad-e `bias.media.-430ms`, `clock.drift.high`; ipad-d `orientation.portrait_upside_down`.
- **Pi (vizpi)**: `net.ap`, `role.coordinator`, `role.emergency-leader`, `bridge.usb0` (10.55.0.1).
- **devbox**: `encode.h264`, `capture.screen`, `role.leader`, `gpu.cuda`.
- **depths-mac**: `voice.stt`, `voice.grammar`, `voice.llm`, `mlx.infer`.
- **cam0 (CC3000e)**: `camera.ptz.relative` (no position, no readback, no home), `camera.zoom.absolute` (100..1000, readable), `camera.fx`.

## 10. Traps
1. One radio, one association — cell membership is exclusive and destructive; leases must be armable-before-departure.
2. Dead-man re-arm — `launchctl load -w` persists across the reboot it causes.
3. Clock bias per worker, drifting — resample.
4. Black screenshots — counters read green through a black wall; verify at the encoder (`codec_data[1]`: 100 good, 244 black).
5. Respring wipes statics; dylib re-injects lazily.
6. Level-10000 window single-owner — `media.play` and cast evict each other.
7. At-most-once is load-bearing — a blind retry runs `system.reboot` twice.
8. `/var/tmp` purged (~5h).
9. Ad-hoc probes lie — prove a port with a banner read.
10. Jetsam kills noderender hours into looping video.

## 11. Verdict
**REUSE behind adapter:** `host/halgw/halgw.py` (is the adapter), `host/registry/registry.py`, ATP + swarm, :7476 cast wire, `scene.prepare/present` + `boot_id`, `mesh-session.sh`/`vizmesh-deadman.sh`, `fleet-ssh.sh`, OTA, rawbuf.
**REWRITE as fabric worker:** `host/hub/fleethub.py` (871 lines of Go-shaped Python: lease holding, tick patrol, ownership arbitration, cast handoff = the Cell controller), `host/director/ensemble.py` + `lease.py` (merge into one fenced lease), `host/leader/leader.py` (real Cell with terms), vizmesh peer table (registry-driven), `nodectl.py` useful half (`HalClient`/`SceneConn`/`time_offset`).
**IGNORE:** QUASAR_DC, pipewire, meshtastic, soundlab (future Stream consumer), phone-pbx, fuji-controller, KOII, meshprobe.

**One-line verdict:** the fleet is a fabric that already works, missing exactly one thing: a wire-level epoch fence. Ship that, keep everything else behind `halgw`.
