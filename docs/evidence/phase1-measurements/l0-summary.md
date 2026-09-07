# Phase-1 measurements — L1/L2/L3/L5 summary (D10/D11 partial)

Date: 2026-09-05. Operator-authorized Class L + N, all home devices browsable.
All actions passive/read-only; no connections to devices; no live effects.
Raw evidence files in this directory (l1-*.txt, l2-*.txt, l5-*.txt; L3 inline).

## L1 — local AV/capture stack (Fedora 43, Wayland, GNOME + Hyprland)

- OS: Fedora 43 Workstation, kernel 6.17.12, session Wayland (wayland-0); GNOME
  Shell and Hyprland installed.
- Capture-consent portals present: gnome.portal, hyprland.portal (plus gtk,
  gnome-keyring, kwallet). Screen-cast consent API surface exists via portal.
- Cameras: `ConferenceCam CC3000e` at /dev/video1 (USB), `Vizvim Camera`
  (v4l2loopback) at /dev/video10. v4l2-ctl available.
- Audio tooling: pipewire tooling present (pw-cli/pw-dump/wpctl availability
  recorded in l1 file; mic A/B/C node inventory belongs to the scheduled window
  because it reads live pipewire state on the fleet-adjacent host).
- Protocol tooling: ffmpeg (encoders incl. libx264, libsvtav1, av1_vaapi,
  nvenc family, v4l2 m2m; x11grab present), gst-launch-1.0,
  gnome-network-displays (Cast sender) present; gnome-remote-desktop absent
  (no stock VNC server binary in PATH); wayland-info absent (display-output
  enumeration deferred to window).
- Implication for F02: this host offers wayland-capture export (portal),
  Cast-sender (gnome-network-displays), VNC only via other packages; no stock
  AirPlay sender. Matches the taxonomy's declared-absence rule.

## L2/N — passive LAN discovery (mdns + neighbor table, 25 s window)

Real endpoints advertised on the LAN (read-only):
- **Mac Studio ("Depth___s" / Depths-Mac-Studio.local)** — `_airplay._tcp`
  (receiver), `_raop._tcp`, `_rfb._tcp` (VNC server), `_companion-link._tcp`.
  IPv4 + IPv6. Primary real-endpoint candidate for F02/F03: Fedora→Mac
  AirPlay sender test, VNC directionality, Mac→iPad beam, Mac as target.
- **iPhone ("HUD910349" / iPhone-43.local)** — `_airplay._tcp` + `_raop._tcp`
  (receiver/sender candidate).
- Linux hosts present: fedora.local (this host), fedora-2.local,
  fedora-3.local, linux.local, openclaw.local (identity/role = fleet work;
  passive only).
- **Not observed in window:** `_googlecast._tcp`, Apple-TV/`_mediaremotetv`,
  Miracast advertisements. TVs either powered off, not announcing, or not
  Cast-capable. Cast/Miracast TV-side support remains UNMEASURED (scheduled
  window item; do not infer from gnome-network-displays presence).
- Note: iPad fleet did not announce AirPlay-style services in this window
  (iPads may be asleep/off; fleethub role query is NOT passive and was not
  run). iPad-side roles remain scheduled-window items.

## L3 — clock

- perf_counter_ns minimum delta ≈ 60 ns (no coarse clock).
- monotonic_ns over a 1 s sleep: 1.000068 s; time_ns: 1.000070 s (~70 µs
  drift over 1 s). The D8 starting bound `clock_uncertainty_max ±250 ms` on a
  single monotonic host clock holds with >3 orders of magnitude margin for
  local enforcement; cross-host/NTP skew is out of scope of this bound and
  remains an F08 note.

## L5 — encode probe (rough local numbers, not fleet QoS)

- 1080p30 synthetic testsrc2: libx264 veryfast zerolatency ≈ 7.8× realtime
  (~130 ms per 2 s clip encode path); libsvtav1 preset 8 ≈ 2.6× (~770 ms).
- Interpretation: local CPU encode of 1080p30 for live-result rendering is
  feasible for starter QoS discussion; real pipeline latency (capture →
  encode → transport → sink) is a scheduled-window measurement.

## Open items moved to the scheduled window (not run now)

- Live pipewire mic A/B/C node inventory; display-output enumeration;
- Cast/Miracast TV presence and versions; iPad fleet roles (fleethub status);
- Real end-to-end beam latency, OS consent dialogs, bridge handshakes,
  recording window; all per measurement-plan.md Class D.

=== CORRECTION 2026-09-07 (Class D window) ===
Earlier L-series inference "no TV on LAN / TV powered off" was WRONG: the
Amazon Fire TV Stick 4K Max (AFTKMST12/keira, Fire OS NS6708, 10.0.0.172,
98:28:a6:bd:5b:56) has been powered and on the network for 25+ days. It
never advertises on mDNS (_googlecast absent - Fire TV has no Cast stack)
nor answers broadcast DIAL/SSDP. Passive-absence != absence: Fire TVs are
discoverable only by (a) targeted port probe (5555 ADB open with debugging
enabled, 8009/8080 proprietary), or (b) the Amazon remote app protocol.
Class D TV steps unblocked via ADB (state device, no pairing prompt).
