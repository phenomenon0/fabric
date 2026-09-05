# Legacy transition tracker — quiescence guardrails (D11/CT27/F10)

Source: L4 simulated measurement
[docs/evidence/phase1-measurements/l4-legacy-quiescence.md](../evidence/phase1-measurements/l4-legacy-quiescence.md)
(2026-09-05; harness outside repos at `/home/omen/finalwave-measurements/l4/`,
byte-identical reruns, exit 0). Status: **tracked open items** — none of these
guardrails is implemented; they bind the Phase 5 gateway/authority wave and
the scheduled live window. Operator freeze decision D9 deferred enforcement
mechanics to Phase 5 with these items named.

| # | Guardrail (from L4) | Gap it closes | Phase/wave | Verification |
|---|---|---|---|---|
| G1 | Epoch/generation check before any renderer-expiry reuse, enforced at the mediating gateway (not inside the renderer) | Scenario (a): renderer opens surface at +30 001 ms while fenced epoch-7 lease is current; stranger push accepted | Phase 5 gateway/identity | Fixture: stale-generation reuse negative (fixture pack CT02/CT12 codes) + gateway unit test |
| G2 | Ensemble `lease.steal` only after verified staleness (holder unreachable AND lease expired AND no current grant); auto-steal disabled during CT27 quiescence windows | Scenario (b): steal granted on acquire-refusal with 0 staleness probes (holder alive, 55 s left) | Phase 5 authority wave | ensemble.py scoped tests; steal requires observation receipt |
| G3 | Quarantine window ≥ max(measured stop time, 5 000 ms) from receipt; admission only on observed stopped/released state | Scenario (d): lost release reply → blind reuse on restart/re-grant | Phase 5 + F05 enforcement | Quarantine fixture/state-machine tests |
| G4 | Real stop/blank/revocation + observation path (F05): release/expiry/steal never stop output today; never map the 60 s TTL to a revocation-stop profile | Scenario (c): output live across [0, 5 000] ms; reclaim at bound races old output; bound met 1/10 runs with unresponsive holder | F05 + Phase 6 stop/observation | Bounded-stop tests with ObservationReceipt sink-stopped claim |
| G5 | Mediate every legacy actuation path during transition; per-surface observation evidence before/after each transition step | Cross-cutting: fleethub cast path already quarantines until exit observed — extend pattern | NF-002 transition execution (scheduled window) | Transition runbook + evidence records |

Constraints reminder: no implementation occurred; no live device was touched;
these guardrails do not authorize hardware action. Real (non-simulated)
legacy quiescence measurement remains a scheduled-window item (D11 residual).
