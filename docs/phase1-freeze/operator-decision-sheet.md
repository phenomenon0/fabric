# Phase-1 freeze gate — operator decision sheet

Date: 2026-09-05. Prepared by the integrator from:
[docs/phase1-freeze/](../phase1-freeze/README.md) packet (taxonomy, manifest,
compound lease, scoped grants, F01–F10 decision briefs, compliance matrix),
the [adversarial review](../evidence/phase1-review/findings-2026-09-05.md)
(FND-01…FND-13), and the Phase-0 exit verification
[evidence/phase01-final/phase0-exit-verification.md](../evidence/phase01-final/phase0-exit-verification.md).

Status: Phase 0 exit gate **verified and closed** (commit `ae256b9`). Phase 1
freeze gate **OPEN**. Everything below is draft-for-review; nothing is frozen,
implemented, measured or operator-approved. No live probing, deployment or
hardware action is requested by this sheet. Each item records: the question,
the recommendation, and what deferral means.

## A. Schema decisions that can close NOW (no measurement)

**D1 — Freeze the wire-schema envelope + type→payload mapping (F01, FND-01/05).**
Recommendation: adopt the v1 envelope conventions and the explicit
capability-type→payload mapping table in the freeze packet (one payload shape
per type; `display-lease` gets its own descriptor content — session binding,
sharing/exclusivity, fencing — distinct from a lease *record*), and declare
which structures are top-level documents. Deferral: admission tests (CT01) and
the whole §10 gate stay unwritable.

**D2 — Adopt `fabric-json-v1` for new digests (F09 subset).**
Recommendation: new digests use the canonical profile validated by the
cross-language fixtures (CT09 evidence passes). Write the dual-read/rollout
plan (no reinterpretation of old digests) as a separate tracked artifact.
Deferral: digest migration stays an open gate but does not block other schema
freeze rows.

**D3 — Definitional cleanup of the v0.1 draft (FND-06/FND-10).**
Recommendation: approve integrator edits that (a) state renewal may extend
validity and term/epoch only — any scope/quota widening requires a new or
amended issuer grant; (b) define `CanonicalValue`/`CanonicalObject` as the §8
value grammar; (c) retype `renew_before_ms` as `DurationMS`; (d) type
`data_class` against the §4 enum; (e) state the `?`/explicit-null convention
per field; (f) assign window-ID minting to the identity authority with
generation evidence; (g) define the stop-deadline reference point; (h) resolve
the required-sink-fails-under-continue_authorized case. All are wording/type
fixes inside the draft; deferral leaves ambiguity that would freeze into the
wire.

## B. Operator decisions (no measurement needed, but they are YOUR call)

**D4 — Amend the NF-001 capability set to 6 (FND-02).** NF-001's enumerated set
(5) predates the display-output row; the taxonomy to freeze has 6. One-line
amendment: `display-output` added by the operator's display-beam addition and
grand-plan v1.2 table. Recommendation: approve the amendment. Deferral: the
"accepted decision" and the "schema to freeze" name different sets.

**D5 — Compositor arbitration default (F04).** Options: (a) conservative
whole-surface-exclusive default — second owner refused until the first
releases (recommended for this release; no layout authority in scope); (b)
region/layer compositor with layout grants (new work; needs F-scope). Deferral:
CT19 stays spec-only.

**D6 — Broadcast membership defaults per session class (F06).** The draft rule
"explicit per session" is ready; the release defaults are not. Recommendation:
live-result classes default to `all_required` (a failed required sink stops the
session and must not be counted as observed); best-effort classes default to
`continue_authorized` with failed sinks quarantined and reported. Deferral:
fixture negatives cannot pick a default.

**D7 — Sink-observation mechanism catalog (F07).** Which mechanisms may certify
an `observed` claim, with what claim strength, correlation and freshness
bounds? Recommendation: start with a short catalog — transport-level
acknowledgment never certifies observation; only independent output evidence
(renderer/sink-state reports or operator-confirmed visual check) may, each with
labeled strength and uncertainty preserved as `unknown` otherwise. Real
mechanism selection needs a measurement window later. Deferral: "observed
output" remains untestable (CT26).

**D8 — Workload-derived numeric limits (F08).** Recovery time, queue wait,
stream lifetime, recording duration/storage/retention and drain time must be
recorded before acceptance (grand-plan §5 Exit). These derive from intended
workloads. Recommendation: operator names the intended workload envelope
(what runs, how long, how much media) so the integrator derives and records the
numbers; alternatively approve conservative starting values the integrator
proposes. Deferral: acceptance limits cannot be measured against anything.

**D9 — Enforcement/ownership-transition scope of this freeze (F10).**
Options: (a) freeze semantics + invariants now; defer issuer selection,
revocation-distribution protocol, runtime sandbox mechanism, registry-route
binding schema and legacy quiescence proof to Phase 5 with explicit open gates
(recommended); (b) block the freeze until those mechanisms are specified.
Deferral of (a) is required only if you want enforcement in the v0.1 wire.

## C. Measurement gates (cannot close by decision alone)

**D10 — Endpoint protocol/version/OS-consent support and QoS (F02) and real
bridge availability (F03).** No fixture may claim installed support; the packet
labels every transport mock. Closing these needs a measurement window against
real endpoints (Fedora/Wayland, Mac, TV, iPad, USB mics) plus OS capture-consent
APIs. Recommendation: schedule a bounded measurement window as a later phase;
freeze now with explicit "measured support pending" labels. Deferral: none —
these stay open until measured.

**D11 — Legacy quiescence evidence (F10/CT27).** Source classification exists
(NF-002); measured quiescence of the legacy renderer/ensemble before any
ownership transition does not. Recommendation: keep CT27 open and gated;
schedule the quiescence measurement with the same live window above.

## D. Review-input pin (process)

**D12 — Freeze-review input set (FND-09).** Recommendation: the operator freeze
review consumes the committed tree at the integration commit plus the freeze
packet and fixture directories recorded as untracked additions, with the exact
tree hash named in the adjudication record. Any later change re-opens review.

---

Verdict summary from the packet: only F01-class schema rows can close on this
sheet alone; D4–D9 are your decisions; D10/D11 stay open until measurement;
D12 pins the review. The 17-item gap list in the freeze-compliance matrix §J
is the checklist the freeze gate will be measured against after these
decisions.
