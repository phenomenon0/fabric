# Contract-digest bounded review

Read-only review of `Project/fabric/contractdraft/{digest.go,check_digest.py,
README.md,testdata/digest-v1.json}` on 2026-09-04. No source files were edited.

## Results

The Go and Python implementations agree on the exercised accepted values and
their SHA-256 digests: duplicate decoded keys (including `x`/`\\u0078`),
unpaired surrogates, paired surrogate emoji, fractional/exponent numbers,
negative zero, unsafe integers, omitted/null/false/zero values, and depth 64
versus depth 65. The profile prefix and LF domain separator also produced the
same digest (`{}` and emoji probes). Full probe output is in
`crosslang-go.stdout`, `crosslang-python.stdout`, and the extended Go output.

One robustness edge is concrete: Python parses the entire JSON before calling
`validate`, so a valid-but-too-deep payload (for example 1,000 nested arrays)
raises `RecursionError` from `json.loads`, whereas Go deterministically returns
`JSON too deep` at profile depth 65. This remains rejection rather than digest
equivalence, but callers that only catch `ValueError`/`UnicodeError` can leak an
unexpected exception; parsing depth is not bounded before the Python decoder.
The 65-level case is covered by the existing limit test and returns the normal
`ValueError`.

The Python unpaired-surrogate probe raises `UnicodeEncodeError` during strict
UTF-8 validation; Go returns a regular error. Both reject and the existing
Python fixture accepts `UnicodeError`, so this is an error-type difference,
not a digest mismatch.

No duplicate-key, Unicode scalar, numeric lexical, size-limit, ordering,
omitted-vs-explicit, or profile-prefix digest mismatch was found in the bounded
probes. The codec remains a draft canonicalizer; schema selection,
authorization, envelope/version negotiation, and decimal-field policy are
explicitly outside its authority per README.

Integrator resolution: converted decoder RecursionError to the declared
ValueError rejection and added a 1,000-level regression to test_limits.
The subsequent digest-python evidence records all 27 tests passing.
