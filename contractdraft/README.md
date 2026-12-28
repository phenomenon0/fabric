# Executable draft: fabric-json-v1

This is a Phase 1 reference profile, not a frozen wire protocol, authorization
implementation, or change to halgw's existing Python digest encoding.

- Valid UTF-8 JSON only, at most 1 MiB and 64 levels below the root.
- Strings contain Unicode scalar values; reject unpaired surrogates. Do not
  normalize Unicode. Sort object keys in Unicode scalar order.
- Reject duplicate decoded keys. Preserve array order and distinguish absent,
  null, false, zero and empty values.
- JSON numbers are integers in [-9007199254740991, 9007199254740991]. Reject
  fractional/exponent forms, negative zero, non-finite values and larger ints.
  Schema-defined unit integers or canonical decimal strings must represent
  fractional measurements; never silently round a model parameter.
- Emit compact JSON, UTF-8 without BOM, no HTML/ASCII escaping; escape quotes,
  backslashes and controls (short JSON escapes where available, otherwise
  lowercase `\u00xx`). No whitespace outside strings.
- Digest: `sha256:` plus lowercase SHA-256 hex over UTF-8 bytes of
  `fabric-json-v1\n` followed by canonical JSON. The newline is one LF byte.

Both implementations consume testdata/digest-v1.json, which contains explicit
canonical-byte expectations and rejection cases. The schema selects which
fields are hashed; this codec cannot decide whether a grant is genuine.
Envelope fields, version negotiation, decimal field rules, and migration from
the existing gateway encoding remain freeze gates.

Run `go test ./contractdraft` and `python3 contractdraft/check_digest.py` from
Fabric. Neither check contacts devices or external services.
