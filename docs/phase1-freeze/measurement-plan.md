# Measurement plan — D10/D11 gates (awaiting operator go-ahead)

Operator offered to allow measurements that are not heavy. This plan classifies
every measurement by risk and effort. **Nothing runs until the operator picks
classes below.** Outputs are recorded under
`docs/evidence/phase1-measurements/` with commands, timestamps and exit codes.

## Class L — local-only, non-disruptive (runnable now on omen/Fedora)

| # | Measurement | What it answers | Effort |
|---|---|---|---|
| L1 | Local AV/capture stack inventory: compositor/Wayland, xdg-desktop-portal + capture-consent APIs, pipewire/wireplumber audio nodes (mic A/B/C presence), /dev/video* cameras, display outputs, installed protocol tooling (ffmpeg incl. encoders, gstreamer, gnome-network-displays, gnome-remote-desktop/VNC, pipewire modules) | F02 inventory (what this host can actually offer: wayland-capture export, vnc, cast/airplay senders), CT17/CT18 inputs, OS-consent API surface | ≤15 min, read-only commands |
| L2 | Passive LAN browse: avahi/dns-sd browse `_airplay._tcp`, `_raop._tcp`, `_googlecast._tcp`, `_rfb._tcp`, plus `arp` inventory + reachability ping of present hosts (Macs/iPads/TVs) | Which real endpoints exist to test against (F02/F03 scope); no connections to any device | ≤10 min, passive |
| L3 | Monotonic clock resolution/stability quick check | Validates `clock_uncertainty_max ±250 ms` starting bound (F08) | ≤5 min |
| L4 | Legacy quiescence, simulated (D11): inspect legacy renderer expiry and ensemble `lease.steal` paths; run isolated sandboxed tests with fake endpoints measuring stop/reclaim/quarantine behavior | Quiescence evidence needed before any ownership transition (CT27) — purely local, no live devices | ~1–2 agent-hours, no hardware |
| L5 | (Optional) local encode/latency probe on a synthetic test pattern at a few settings | Rough QoS/latency starting numbers for F02/F07 discussion | ~10 min CPU/GPU |

## Class N — needs other devices present; passive only (no connections to them)

| # | Measurement | What it answers | Effort |
|---|---|---|---|
| N1 | iPad Lab fleet reachability + advertised roles via mdns only (fleethub/halgw status NOT queried) | Confirms fleet devices present for a future window | ≤10 min |
| N2 | Mac/TV presence and advertised AirPlay/Cast/display services | Scopes F02/F03 real-endpoint test matrix | ≤10 min |

## Class D — disruptive/live; NOT runnable now (scheduled window only)

Real beams (Fedora→TV, Mac→iPad), real camera/view/record, protocol pairing/
handshakes (AirPlay pairing, Miracast P2P, Cast), approval/denial UI flows,
bridge conversions. Requires the Phase 10-style pre-approved window naming
hosts, devices, effects, camera material, abort and recovery steps.

## Recommended go-ahead

Run Class L (all of L1–L4; L5 optional) now → produces the local F02/F03
inventory, clock bound validation, and the simulated quiescence evidence.
Class N if the operator confirms passive browsing is fine and which devices
may be seen. Class D stays scheduled.
