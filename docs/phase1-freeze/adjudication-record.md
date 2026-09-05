# Adjudication record — adversarial findings FND-01…FND-13

Date: 2026-09-05. Integrator (Astra-role) adjudication of the independent
review [findings-2026-09-05.md](../evidence/phase1-review/findings-2026-09-05.md)
against the freeze packet [docs/phase1-freeze/](../phase1-freeze/README.md),
before any operator freeze decision. Legend: **RESOLVED-BY-PACKET** =
the freeze packet supplies the missing content (draft-level, not frozen);
**FIXED-IN-DRAFT** = an edit to contracts-v0.1.md or a report was applied by
the integrator (listed below); **OPEN-NEEDS-OPERATOR** = operator decision
sheet item; **OPEN-NEEDS-MEASUREMENT** = measurement window required;
**OPEN-FIXTURE-WAVE** = the acceptance fixture pack (in progress) supplies it.

| Finding | Severity | Adjudication | Where satisfied / decision |
|---|---|---|---|
| FND-01 | BLOCKER | RESOLVED-BY-PACKET (schema) + OPEN-FIXTURE-WAVE (fixture) | capability-taxonomy-v1.md §5 gives `display-lease` descriptor content (session binding, sharing/exclusivity, fencing) and §13/§14 map type→payload incl. the six-type mapping; fixture wave adds `display-lease` entity fixtures. Operator still decides lease-descriptor-vs-lease-record naming (D1/D5 note in packet §5). |
| FND-02 | MAJOR | OPEN-NEEDS-OPERATOR | Decision sheet D4: one-line NF-001 amendment adding `display-output` (grand-plan v1.2 taxonomy set = 6). |
| FND-03 | BLOCKER | RESOLVED-BY-PACKET (CT↔F matrix) + OPEN-FIXTURE-WAVE (scenarios) | freeze-compliance-matrix.md §I maps all 30 CTs (each with section/artifact/note and F-gate linkage in the F01–F10 briefs); the fixture wave adds the unencodable scenarios (partition-expiry, conflicting sink, vendor-tagged profiles, locality-vs-remote-capacity) as new cases where C's audit items are not already covered by the packet fixtures. |
| FND-04 | MAJOR | FIXED-IN-DRAFT | contracts-v0.1.md §11 errata E1 rewrites the §9 present-tense claim as an obligation. |
| FND-05 | MAJOR | RESOLVED-BY-PACKET + FIXED-IN-DRAFT (Receipt) | capability-taxonomy-v1.md §3 envelope conventions + node-job-manifest-v1.md §2 digest binding (fabric-json-v1, digest excludes itself); Receipt `lease_id`/`compound_lease_id` correlation added in the packet's scoped-grants receipts contract (SG §6) and flagged for v0.1 §7 alignment before freeze. |
| FND-06 | MAJOR | FIXED-IN-DRAFT | contracts-v0.1.md §11 errata E2 bounds renewal to validity/term-only extension; scope widening requires issuer grant. |
| FND-07 | MAJOR | RESOLVED-BY-PACKET (lease states/claims) + OPEN-NEEDS-OPERATOR (transition scope) | compound-lease-v1.md §9 state machines add transfer/quarantine states; scoped-grants receipts add observation→cleanup provenance; ObservationReceipt sink-stopped claims in SG §6. Real legacy quiescence evidence stays gated (D11). |
| FND-08 | MAJOR | OPEN-FIXTURE-WAVE | Fixture wave targets the concrete audit: `protocol_versions`, relationship `generation`/`evidence_ref`, declared coordinate spaces, QoS/capacity/conflict-group objects, per-consumer grants, vendor metadata, `all_required` case, output_capability_refs, `QoSProfile` object vs string. The legacy phase1-fleet.json is preserved unedited; errata E3 labels its unrepresentable §9 row claims accordingly. |
| FND-09 | MINOR | FIXED-IN-DRAFT (postscript) | phase01-execution-report.md postscript records supersession by HEAD 37e95f3 + ae256b9 (Phase 0 exit verified; evidence/phase01-final). Freeze input-set pin is decision D12; the pin names the integration commit after this wave. |
| FND-10 | MAJOR | FIXED-IN-DRAFT + RESOLVED-BY-PACKET | Draft edits: `CanonicalValue`/`CanonicalObject` bound to §8 value grammar; `renew_before_ms` retyped `DurationMS`; `data_class` typed against §4 enum; `?`-nullability statement; window-ID minting authority named (registry identity authority) with generation evidence; `max_stop_ms` reference point defined (revocation receipt time); membership hierarchy single-source rule (packet F06 brief). Numeric bounds and defaults remain OPEN-NEEDS-OPERATOR (D5–D8). |
| FND-11 | NOTE | RESOLVED-BY-PACKET | Grand-plan §1/§2 unqualified phrases: the packet taxonomy/manifest restate the Q4-qualified model; operator skim guidance recorded in freeze-packet README. Grand-plan text itself untouched (operator-owned doc; not re-edited without approval). |
| FND-12 | NOTE | ACCEPTED | Report row read at checker-vocabulary granularity until a machine-readable schema (F01) exists; noted in matrix §G/§I. |
| FND-13 | NOTE | ACCEPTED + hardening queue | CT09 evidence verified (Go+Python). Shared-vector hardening (BOM, \u2028/29, uppercase escapes, depth-64/65 objects, 1 MiB boundary, surrogate-edge keys) queued as contractdraft follow-up before freeze. |

## Draft edits applied by the integrator (D3, documentation-only)

Applied as supersession-by-reference, not as mid-body rewrites:

1. contracts-v0.1.md — new **§11 Review errata (2026-09-05)** with items
   E1–E5: E1 rewords the §9 present-tense claim into an obligation (FND-04);
   E2 bounds renewal to validity/term extension, scope widening requires an
   issuer grant (FND-06); E3 labels unverifiable EX row claims as
   not-statically-representable and names the new fixture pack as successor
   (FND-08); E4 fixes the §1/§4/§5/§6 definitional readings — CanonicalValue/
   CanonicalObject bound to §8 grammar, `data_class` enum-typed, `renew_before_ms`
   as DurationMS, per-field "?" nullability, window-ID minting authority, stop
   deadline reference point, membership-policy single source (FND-10); E5
   states envelope coverage of receipts, digest self-exclusion, Receipt
   lease correlation and packet-defined transfer states (FND-05/FND-07).
2. phase01-execution-report.md — postscript added under the header recording
   Phase 0 supersession by HEAD `37e95f3`/commit `ae256b9` with evidence
   pointer (FND-09).

## Still open (must not be presented as closed)

- Fixture-wave completion and its checker run (FND-01/03/08 fixture side).
- Operator decisions D4–D9, D12 (decision sheet) and measurement windows
  D10/D11. Nothing in this record freezes anything.
