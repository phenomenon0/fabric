# Phase-1 freeze — operator decisions 2026-09-05

Operator approval (verbatim intent: "approved"; measurement gates D10/D11
deferred pending the operator's go-ahead on a bounded measurement plan —
see `measurement-plan.md` in this directory).

Date: 2026-09-05. Effect: the rows and gates listed below are operator-frozen
semantics/schema decisions as of this record. **Encoding, implementation,
numeric values pending measurement, F02/F03 installed-support claims, F07
mechanism whitelist, F10 enforcement mechanics and all CT execution evidence
remain OPEN** — see the residuals per decision and the freeze-gate status at
the end.

| Item | Decision (recommended option approved) | Frozen scope | Residuals (still OPEN) |
|---|---|---|---|
| D1 (F01) | Freeze the v1 envelope + capability-type→payload mapping (one payload shape per type); `display-lease` is a capability descriptor carrying allocation/session-binding/sharing/fencing content — the lease *record* stays in the lease layer | Schema versioning semantics, envelope, top-level-document rule, six-type taxonomy mapping, refusal of unknown major/required fields | Machine-readable wire encoding (JSON Schema/protobuf) adoption; per-field nullability enumeration (errata E4 readings binding meanwhile) |
| D2 (F09) | Adopt `fabric-json-v1` canonical profile for all new digests | Digest profile for new actions/artifacts; CT09 vectors binding | Rollout/migration sequence per `digest-rollout-plan.md` (this dir); mixed-ledger cross-version rejection fixtures (Phase 5 wave) |
| D3 | Approve errata E1–E5 readings (contracts-v0.1.md §11) as binding interpretations | Renewal = validity/term-only (E2); §9 over-claim reworded (E1); definitional readings (E4); envelope+digest self-exclusion+Receipt lease correlation (E5) | — |
| D4 (FND-02) | Amend NF-001: capability set = 6, adding `display-output` (operator display-beam addition, grand-plan v1.2) | NF-001 set now matches the frozen taxonomy | — |
| D5 (F04) | Whole-surface-exclusive default for this release: second owner refused until release; no layout authority in scope | CT19 conflict semantics under the default | Region/layer compositor arbitration (occlusion, input routing, layout-vs-contribution) if a compositor role is ever activated — revisit with operator |
| D6 (F06) | Membership defaults: live-result session classes default `all_required` (failed required sink stops the session, never counted observed); best-effort classes default `continue_authorized` (failed sinks quarantined and reported). Per-session overrides stay explicit | Default policy per session class; failure semantics | Slow-consumer numeric limits (with F08 values) |
| D7 (F07) | Starter observation catalog: only independent output evidence may certify `observed` — renderer/sink-state reports with labeled claim strength, or operator-confirmed visual check; transport ACK never certifies observation; everything else stays `unknown` | Claim vocabulary, provenance requirement, ACK≠observation | Mechanism whitelist + correlation/freshness bounds — selected from D10 measurement evidence by the observation owner |
| D8 (F08) | Approve conservative starting deployment limits (`deployment-limits.md`, this dir) until the workload envelope is named and measured | Limit fields and their starting values | Replace starting values with workload-derived/measured values at the D10 window; revisit rule in `deployment-limits.md` |
| D9 (F10) | Freeze semantics + invariants now; defer issuer selection, revocation-distribution protocol, runtime I/O sandbox mechanism, registry-route binding schema, durable fence storage design and legacy quiescence proof to the Phase 5 wave with explicit open items | Authority invariants (workers cannot mint grants; fail-closed checks; lease/grant separation) | F10 mechanics above; CT27/CT30 execution evidence |
| D10 (F02/F03) | NOT DECIDED — measurement gates | — | Endpoint protocol/version/OS-consent/QoS + bridge availability; see `measurement-plan.md`, awaiting operator go-ahead |
| D11 | NOT DECIDED — legacy quiescence measurement | — | Measured renderer/ensemble quiescence evidence before any ownership transition; bundled with D10 plan (local/simulated portion runnable now) |
| D12 | Freeze review input pinned: tree at HEAD `96836e0` (commits ae256b9, 9fce6e5, 96836e0) plus the gitignored `tasks/` scratchpad. Later changes reopen review of affected rows | Review-input baseline | — |

## Freeze-gate status after this record

- **Frozen as of 2026-09-05:** the decided schema/semantics rows above; the
  six-type taxonomy; envelope and versioning rules; lease acquisition/
  revocation/unwind semantics as drafted; grant/authority invariants; receipt
  separation (ACK ≠ observation); digest profile adoption; NF-001 amended set;
  starting deployment limits.
- **Still OPEN (block final freeze closure):** F02/F03 measured support and
  bridge availability (D10); numeric values validation (F05/F08) against
  measurement; F07 mechanism whitelist; F10 enforcement mechanics; all CT
  acceptance obligations remain PENDING until executed with evidence (fixture
  pack 85/85 is expressibility + mechanical semantics, not CT execution);
  FND-03 appendix reason codes awaiting the scenario wave; later phases and
  live proof.
- Definition of done for the gate: grand-plan §5 Phase 1 exit criteria plus
  the decision residuals above, confirmed at Phase 9 acceptance.
