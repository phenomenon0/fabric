# D11 legacy-quiescence measurement (Class L4, simulated/local)

Date: 2026-09-05. Operator-authorized Class L measurement gate D11
(`docs/phase1-freeze/measurement-plan.md` L4, row for D11/CT27). Status:
measurement complete — legacy renderer/ensemble quiescence gaps reproduced in
an isolated sandbox; no ownership transition is authorized by this evidence.

## Scope, constraints, method

- Pure simulation: a stdlib-only Python harness at
  `/home/omen/finalwave-measurements/l4/` re-implements the observed legacy
  decision rules (each cited to source) and runs them against scripted fake
  endpoints on a deterministic simulated clock (seed `20260905`). It imports
  nothing from either repo, opens no sockets, spawns no processes, touches no
  device, and performs no network action.
- Repos were read-only except this evidence file. No git operations, no repo
  test suites run.
- Bound under test: `max_stop_ms <= 5000 ms` measured from the
  revocation/stop **receipt** timestamp (`phase1-freeze/deployment-limits.md`
  :18, errata E4).
- All four scenarios completed with exit code 0; a second identical run was
  byte-for-byte identical (deterministic). Commands, hashes and exit codes:
  `finalwave-measurements/l4/evidence-commands.txt`.

## Source classification (files/line + quoted deciding logic)

Legacy renderer (lease/expiry, no epochs on the wire):
`ipad-lab/device/noderender/SceneServer.m` — gate `leaseBlocks:245-264`;
`leaseAcquire:280-294`; `leaseRenew:296-304`; `leaseRelease:306-314`;
`leaseSteal:316-326`; dispatch gate `handleMessage:410-434`. The device
carries no epoch on the wire (`fabric/adapters/halgw/halgw.go:50-51`).

```objc
// SceneServer.m:256-264 -- the whole lease gate
    @synchronized (_leaseLock) {
        if (!_leaseController) return NO;                 /* no lease: open */
        if (_leaseExpiresAtUs && _leaseExpiresAtUs <= server_mono_us()) {
            _leaseController = nil;                        /* expired */
            return NO;
        }
        return ![_leaseController isEqualToString:controllerID];
    }
// SceneServer.m:316-322 -- lease.steal is unconditional (no staleness check)
- (NSDictionary *)leaseSteal:(NSDictionary *)msg controllerID:(NSString *)controllerID {
    /* explicit takeover — the maintenance path */
    unsigned long long ttlUs = [msg[@"ttl_s"] unsignedLongLongValue] * 1000000ULL;
    if (ttlUs == 0) ttlUs = 60ULL * 1000000ULL;
    @synchronized (_leaseLock) {
        _leaseController = [controllerID copy];
```

Renderer reply fields are `lease_holder`/`lease_expires_at_mono_us` only —
no epoch is ever compared (`SceneServer.m:291-292,323-324,449-450`).

Legacy ensemble (automatic lease.steal): `ipad-lab/host/director/ensemble.py`
— `bind:151-170`, `renew_leases:172-184`, `reclaim_leases:186-207`,
`release_leases:209-216`; caller cadence `async_director.py:153-160` (lost
roles → reclaim → steal); used by fleethub (`host/hub/fleethub.py:321-348`
bind on connect, `:375` renew ~every 30 s, ttl 60 s).

```python
# ensemble.py:151-161 -- the bind steal decision (comment is the belief)
        # Controller lease: the ensemble claims presentation ownership where
        # the renderer supports it (pre-lease builds answer "unknown cmd").
        # A refused acquire triggers ONE steal: the workstation director is
        # the senior authority — when it comes back it must always outrank a
        # promoted standby (the Pi), never queue behind it. The Pi yields by
        # design when it sees fresh replicas.
        try:
            r = conn.request({"cmd": "lease.acquire", "ttl_s": 60})
            st.lease_held = bool(r.get("ok"))
            if not st.lease_held:
                r = conn.request({"cmd": "lease.steal", "ttl_s": 60})
# ensemble.py:186-189 and :197-201 -- reclaim_leases (…191-196 bookkeeping)
    def reclaim_leases(self, rids=None):
        """Senior-authority move: take BACK any lease we lost (acquire, then
        steal). Used by the workstation director, which must always win;
        the standby coordinator never calls this — it yields instead."""
        …
            try:
                r = st.conn.request({"cmd": "lease.acquire", "ttl_s": 60})
                if not r.get("ok"):
                    r = st.conn.request({"cmd": "lease.steal", "ttl_s": 60})
```

No staleness observation, authority grant, or epoch/generation compare exists
between acquire-refusal and steal (verified in `ensemble.py:151-207`). Gate
context: `halgw.py` classifies every `lease.*` including `lease.steal` as
ADMIN (`ipad-lab/host/halgw/halgw.py:616-620`) and the Fabric gateway "never
steals a lease" (`fabric/adapters/halgw/halgw.go:580-589`) — so mediation is
present only where the gateway fronts a path; the ensemble/leader paths are
not mediated. fleethub stops only clear *cast* ownership via a watcher on
process exit (`fleethub.py:598-628`); stopping the hub itself leaves leases
to expire in 60 s (`fleethub.py:16-19`), and `release_leases` clears the host
belief unconditionally even when the release reply is lost
(`ensemble.py:209-216`).

## Scenario results

| # | Scenario (legacy rule under test) | Measured outcome | Timing (10 runs) | Invariant verdict |
|---|---|---|---|---|
| a | Renderer expiry opens access **without epochs** | At t=+29999 ms (holder `hub-old` live) a stranger's `scene` push is refused; at t=+30001 ms the holder is lazily cleared and the push is accepted **while the new fenced epoch-7 authority lease is still current** — renderer state carries no epoch | n/a (event check) | **FAIL** (gap reproduced) — reuse requires an epoch/generation fence, `ownership-nf-002.md:104` |
| b | Ensemble auto `lease.steal` | `bind`: acquire refused (holder `vizpi-standby` alive, 55 s left, stats reachable) → ONE steal attempted and granted; **0 staleness probes** before the steal; belief = seniority on acquire-refusal (`ensemble.py:153-156`). Reclaim cycle (`async_director.py:153-160`): renew refused → `lost` → acquire→steal while the other live holder still owns the renderer | n/a (event check) | **FAIL** (gap reproduced) — steal requires verified staleness, `ownership-nf-002.md:103` |
| c | Stop/reclaim vs `max_stop_ms=5000` from receipt | **C1** cooperative release: renderer clears the holder in ~RTT but **never stops output itself** — old content stayed live across the whole [0,5000] window, overwritten only at ~5002–5005 ms (reclaim at the bound races old output). **C2** unresponsive holder: no renderer-native revocation exists; release only at passive expiry → bound met in **1/10** runs, refused in **9/10** (bound unmet at the renderer). **C3** legacy reclaim-by-steal: takeover in ~2–5 ms with **no release request and no stop observation** — reclaim races the 5000 ms stop window | C1 release min/median/max 0.536 / 2.291 / 2.994 ms; content live until 5002.4 / 5004.4 / 5004.9 ms. C2 passive expiry 1721.6 / 22607.1 / 53361.0 ms. C3 takeover 1.957 / 4.106 / 4.926 ms | **FAIL** — cannot guarantee ≤5000 ms from receipt (`deployment-limits.md:18`) nor observe stopped/released state before reuse (`ownership-nf-002.md` transition step 3) |
| d | Quarantine on uncertain stop | Release reply lost: ensemble clears its host belief unconditionally while the renderer **never released**; restart re-grants the surface (same controller ID) and a different controller auto-steals — **blind reuse, no quarantine state in `ensemble.py`**. Contrast: only the fleethub *cast* watcher holds reuse until process-exit is observed (`fleethub.py:604-608`) | n/a (event check) | **FAIL** (gap reproduced) — uncertain cleanup must quarantine, `ownership-nf-002.md:50,66` |

A/B/D reproduce exactly the documented inherited gaps
(`phase01-execution-report.md:173-176`); C shows the legacy renderer cannot
satisfy the starting stop bound when the holder is unresponsive, and legacy
steal reclaims far inside the bound with no stop evidence.

## Recommended transition guardrails

1. **Epoch check before renderer-expiry reuse.** Admission to any surface
   must validate the authority grant (resource + generation/epoch + holder)
   against the renderer's reported `lease_holder`/expiry; a renderer whose
   lease merely elapsed must never be treated as released. Enforce at the
   mediating gateway (`fabric/adapters/halgw`), which already refuses to
   hold/steal leases.
2. **Ensemble steal requires verified staleness observation.** Replace the
   `bind`/`reclaim_leases` acquire→steal fallback (`ensemble.py:151-170,
   186-207`) with steal only after observed staleness (holder unreachable AND
   renderer lease expired AND no current authority grant); disable automatic
   steal entirely for the quiescence-before-transfer window (CT27,
   `ownership-nf-002.md` step 3). Unverifiable ⇒ quarantine, never steal.
3. **Quarantine window ≥ measured stop time.** Hold a quarantined surface for
   at least `max(measured worst-case stop/release, 5000 ms)` from the receipt
   timestamp and admit a replacement only on observed stopped/released state;
   do not admit on renderer expiry alone (scenario a/c).
4. **Add a real stop/blank/revocation + observation path (F05).** Release,
   expiry and steal never stop output in the legacy renderer; quiescence must
   push an explicit stop/blank and observe it (frame cleared/overwritten)
   before reuse, and the 60 s TTL must never be mapped to a revocation-stop
   profile (`ownership-nf-002.md:134`).
5. **Mediate every legacy actuation path during the transition.** Route all
   legacy control through the gateway (admin-classified `lease.steal`,
   `halgw.py:616-620`) with no autonomous ensemble/leader steal running;
   record per-surface observation evidence before and after each step.

## Harness and logs (kept outside the repos; not committed)

`/home/omen/finalwave-measurements/l4/` — `l4_model.py` (cited rule model),
`l4_run.py` (scenarios a-d), `results.json` (metrics incl. all timings),
`run.log` + `results-table.txt` (transcripts), `evidence-commands.txt`
(commands/exit codes/hashes), `README.md`.

Reproduce: `cd /home/omen/finalwave-measurements/l4 && python3 l4_run.py
results.json results-table.txt > run.log 2>&1` → exit code 0; re-run is
byte-identical.
