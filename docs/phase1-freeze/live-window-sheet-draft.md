# Live validation window — draft sheet for operator approval (Class D)

Draft: 2026-09-05. Status: **NOT authorized** — no item below runs until the
operator approves this sheet (or an amended version). Purpose: close D10/D11
measurement residuals (F02/F03 endpoint support, real quiescence) and prove
journey 7B/beam semantics on real endpoints. Guided by grand-plan §5 Phase 10
"staged" rules: named hosts, canary device, permitted effects, camera
material, expected interruptions, success checks, abort conditions, recovery.

## Participants (discovered in L2, passive only — no contact made)

| Host/device | Role this window | Notes |
|---|---|---|
| omen (this Fedora 43 box, `fedora.local`) | Control host, capture source | Wayland, portal consent present |
| fedora-2.local / fedora-3.local / linux.local / openclaw.local | Optional additional capture/sink candidates | Identity verified before use; no assumptions |
| Mac Studio (`Depths-Mac-Studio.local`) | AirPlay receiver + VNC server + RAOP source candidate | Advertises airplay/rfb/raop/companion |
| iPhone (`HUD910349` / iPhone-43.local) | AirPlay receiver/RAOP; consent UI tester | Physical consent step required |
| TV(s) | Cast/Miracast sink — **unadvertised in L2 window** | Power state unknown; window step 0 = confirm presence, else mark pending |
| iPad Lab fleet (iPads) | Journey 7A/B sink/source candidates; fleethub status | **Separate explicit approval needed** (fleet devices, halgw code is user-modified — read-only inventory only) |

## Proposed steps (in order; each step has its own success/abort)

1. **Inventory confirmations (no effects):** TV powered on + `_googlecast._tcp`
   browse; live pipewire mic A/B/C node list; display-output enumeration;
   iPad reachability via mdns only (no fleethub query without approval).
2. **OS-consent flow (single, bounded):** one Fedora→Mac Studio AirPlay/portal
   screen-cast request; operator completes the consent dialog; measure dialog
   presence/absence and refusal path (consent denied → clean refusal, no
   fallback). Non-sensitive test content only (synthetic pattern).
3. **Canary beam A (Mac sink):** Fedora region capture → Mac Studio display
   (or VNC directionality test if AirPlay pairing blocks). Expected
   interruption: brief. Success = sink shows synthetic pattern; observation
   recorded per F07 catalog (operator visual confirm = highest claim).
4. **Canary beam B (iPhone sink):** same source → iPhone; consent on device;
   revoke mid-session → source stops (CT20-style local check, no recording).
5. **Quiescence real check (D11):** on the canary surface only, run the legacy
   renderer path against the current renderer with the G1–G5 guardrails
   instrumented; measure stop/reclaim timing vs the 5000 ms bound.
6. **Bounded recording test (separate explicit camera step):** CC3000e or
   Vizvim loopback, ≤10 s, ≤50 MB, non-sensitive material, finalize artifact
   + deletion, per CT25. Requires separate approval at the step.
7. **Bridge absence check:** request an unsupported conversion (e.g.,
   Fedora→VNC-only sink without VNC server installed) → clean refusal, no
   fallback (F03 negative evidence).

## Success criteria

- Per-step recorded evidence (commands, timestamps, exit codes, observation
  claims with strength labels) under `docs/evidence/phase1-measurements/window/`.
- No unauthorized effect: every physical effect maps to an approved step.
- Unsupported paths refuse cleanly; nothing is inferred as supported.

## Abort criteria (any → stop effects, preserve evidence, runbook)

Unauthorized effect · duplicate uncertain dispatch · identity confusion ·
unbounded recording · unexpected device behavior · operator says stop ·
quorum/enforcement anomaly. Recovery = the per-step runbook in the window
README; no live re-run of an aborted step without fresh approval.

## Approvals requested

1. Window participants (incl. whether iPad fleet may be contacted and how far:
   mdns only vs fleethub status query vs one beam).
2. Steps 1–5 and 7 as listed.
3. Step 6 (recording) — separate nod, or strike it from this window.
4. Named operator availability (you run consent dialogs and visual-confirm
   observations) — or reschedule.

Amendments welcome; nothing runs on "approved" alone without this sheet's
per-step scoping being confirmed.
