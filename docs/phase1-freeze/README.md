# Phase-1 freeze review packet — index

Draft for Phase-1 freeze review — 2026-09-05 wave; not frozen, not implemented,
not operator-approved.

## Purpose of this packet

This directory consolidates the Phase 1 freeze-gate deliverables required by
[grand-plan.md](../grand-plan.md) §5 Phase 1 before further cross-component API
change: a versioned typed capability taxonomy, a node-job/session manifest, the
compound-lease lifecycle, scoped grants with receipts, per-gate decision briefs
for the OPEN gates F01–F10, and a compliance matrix that maps every freeze-gate
requirement to an artifact and status.

The packet is written for the operator freeze review that opens on 2026-09-05.
Its audience is the integrator who will reconcile these drafts with
[contracts-v0.1.md](../contracts-v0.1.md), and the operator who decides whether
the freeze gate closes. Nothing here is frozen, implemented, installed,
measured against hardware, or operator-approved. Mock fixtures and mock
profiles throughout prove expressibility of the schema, never installed
protocol support or measured QoS.

## Files in this packet

| File | Content |
|---|---|
| [README.md](README.md) | This index: purpose, relationship to contracts-v0.1.md, how to use the matrix. |
| [capability-taxonomy-v1.md](capability-taxonomy-v1.md) | Versioned, typed capability taxonomy: versioning scheme, per-type contract content for `display-lease`, `display-output` (roles and protocol transport entries), `mic-stream`, `cam-stream`, `edge-compute-on-node`, `broadcast-output`; sharing-mode/conflict-group and QoS conventions; fixture mapping and gaps. |
| [node-job-manifest-v1.md](node-job-manifest-v1.md) | Versioned node-job/session manifest: IDs, locality, artifact/runtime, compute reservation, I/O binding graph, per-resource lease tokens/epochs, grants, validity/renewal, start/stop/cancel/release; refusal rules for undeclared I/O and wrong-node execution; partial binding never activates. |
| [compound-lease-v1.md](compound-lease-v1.md) | Acquisition-before-activation lifecycle, partial-acquisition unwind, fenced generations, expiry/renewal enforcement, revocation semantics, broadcast as one session with multiple destination bindings and required/optional policy. |
| [scoped-grants-v1.md](scoped-grants-v1.md) | Principals and scoped grants (audience, operation, object, expiry, revocation, lease generation; worker credentials cannot mint grants), plus the receipts contract distinguishing delivery, execution, observation and cleanup. |
| [decision-brief-F01-F10.md](decision-brief-F01-F10.md) | For each OPEN gate F01–F10: definition, pre-freeze truth conditions, options, recommendation, verdict (CAN-FREEZE-NOW / NEEDS-OPERATOR-DECISION / NEEDS-MEASUREMENT). |
| [freeze-compliance-matrix.md](freeze-compliance-matrix.md) | Status table mapping every Phase 1 freeze-gate requirement to a document + section; ends with the explicit "not covered anywhere" gap list. |

## Relationship to contracts-v0.1.md

`docs/contracts-v0.1.md` is the canonical field/state draft and the source of
truth for structure names, field names and evidence labels (DECIDED / DRAFT /
SOURCE / OPEN). The five schema documents in this packet are **consolidation
drafts for review**: they reorganize and explain that material against the
grand-plan §5 taxonomy rows and freeze gate, and they stay byte-consistent with
existing v0.1 field names wherever they use one.

- **Supersedes nothing.** This packet does not amend, replace, retract or
  finalize contracts-v0.1.md, grand-plan.md, NF-001, NF-002 or the fixture
  files. The freeze decision belongs to the operator; until then
  contracts-v0.1.md remains the draft of record and all structures here remain
  reviewable drafts.
- **Change discipline.** Where a document proposes a new field, name, rule or
  a reading that conflicts with contracts-v0.1.md, the change is flagged inline
  with an explicit `CONFLICT/NEW vs contracts-v0.1.md §N` note for the
  integrator. Unflagged content either quotes or restates v0.1 field drafts.
- **Gates stay OPEN.** F01–F10 and the CT01–CT30 freeze obligations are listed
  in contracts-v0.1.md §10 and remain OPEN/PENDING. This packet does not close
  any of them; decision-brief-F01-F10.md and the matrix only classify what kind
  of decision or measurement each gate needs.
- **No claims added.** Mock profiles are mock support only; "COVERED" in the
  matrix means covered by a draft artifact (spec coverage), never implemented,
  passing or measured.

## How to use the matrix

1. Read [freeze-compliance-matrix.md](freeze-compliance-matrix.md) first to see
   the whole gate surface and the "not covered anywhere" list.
2. Read the five schema documents for the content the matrix references.
3. Read [decision-brief-F01-F10.md](decision-brief-F01-F10.md) for each OPEN
   gate's verdict and what must be true before freeze.
4. Compare against contracts-v0.1.md §10 (freeze tests CT01–CT30 and gates
   F01–F10) and the 12 mock cases in
   [fixtures/phase1-fleet.json](../fixtures/phase1-fleet.json) (read-only
   reference; never edited by this packet).
5. Operator decision closes or re-opens the freeze gate; nothing in this
   directory can close it by itself.

Status vocabulary used by the matrix: **COVERED** = the requirement is spelled
out in a draft document with a section reference; **GAP** = not specified
anywhere in the reviewed drafts, or specified inconsistently; **NEEDS-OPERATOR**
= a policy value, default or scope choice only the operator can make, or a
measurement this wave is not authorized to perform. COVERED never means
implemented or passing.

## Source-of-truth map

| Topic | Canonical draft | This packet |
|---|---|---|
| Field/state structures, evidence labels, CT/F tables | contracts-v0.1.md | consolidation + flags |
| Fleet semantics, Phase 1 freeze gate, journeys | grand-plan.md §1–§5 | framing only |
| Accepted scope NF-001 | node-fleet-decision.md | framing only |
| Ownership/compatibility transition NF-002 | ownership-nf-002.md | framing only |
| Fixture semantics EX01–EX12 | fixtures/phase1-fleet.json | referenced, never edited |
| Canonical digest profile | contractdraft/README.md | referenced |
| Execution evidence | phase01-execution-report.md | referenced |
