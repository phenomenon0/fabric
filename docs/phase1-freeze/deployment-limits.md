# Deployment limits — conservative starting values (approved D8)

Approved 2026-09-05 (operator decision D8): conservative starting values to
unblock acceptance design, pending the intended workload envelope and the D10
measurement window. **Starting values, not measured optima.** Every value is
replaced when a measured or workload-derived value exists; replacements are
recorded with evidence next to the row.

| Limit | Starting value | Rationale / label | Revisit trigger |
|---|---|---|---|
| `recovery_time_max` | ≤ 15 min from coordinator host+disk loss to reconstituted service (replicated journal replay on a different host) | Conservative single-operator bound; measured at Phase 10 window | Phase 10 independent-host proof |
| `queue_wait_max` (interactive) | 60 s (existing interactive expiry, unchanged) | Already DECIDED | — |
| `queue_wait_max` (scheduled/durable) | ≤ 15 min | Pending queue-policy review | Workload envelope |
| `stream_lifetime_max` | ≤ 2 h per session (renewable within grant validity) | Display/stream sessions | Workload envelope |
| `recording_duration_max` | ≤ 10 min per recording; ≤ 2 GB per finalized artifact | Bounded stop/watchdog target; finalized-artifact evidence required | Camera measurement window |
| `media_retention` | Raw media: delete-after-finalize default; override only with explicit grant. Metadata tape: 30 days | Retention policy owner = operator | Policy review |
| `drain_time_max` | ≤ 10 min per node | Maintenance journey | Measured drain runs |
| `max_stop_ms` | ≤ 5 000 ms initial stop/revocation bound | Enforced from revocation/stop receipt timestamp (errata E4) | Endpoint measurement (F05) |
| `clock_uncertainty_max` | ±250 ms on a single monotonic host clock | Starting bound | Clock measurement |
| Acknowledged-state loss budget | Zero for one coordinator host/disk failure (DECIDED, unchanged) | — | — |

Rules: no value above authorizes a hardware or live action; limits become
enforcement values only in the phase that implements them (Phase 5+ gateway/
lease enforcement and Phase 10 staging). Any test or acceptance run that needs
a limit not listed here is blocked until a value is recorded.
