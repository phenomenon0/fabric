#!/usr/bin/env python3
"""Independent Python reference for the proposed fabric-json-v1 profile."""
import hashlib
import json
import pathlib
import unittest

PROFILE = "fabric-json-v1"
MAX_BYTES = 1 << 20
MAX_DEPTH = 64


def integer(value):
    n = int(value)
    if value == "-0" or abs(n) > 9007199254740991:
        raise ValueError("integer outside profile")
    return n


def reject_number(value):
    raise ValueError("non-integer number")


def pairs(items):
    result = {}
    for key, value in items:
        if key in result:
            raise ValueError("duplicate object key")
        result[key] = value
    return result


def validate(value, depth=0):
    if depth > MAX_DEPTH:
        raise ValueError("JSON too deep")
    if isinstance(value, str):
        value.encode("utf-8", errors="strict")
    elif isinstance(value, dict):
        for key, item in value.items():
            key.encode("utf-8", errors="strict")
            validate(item, depth + 1)
    elif isinstance(value, list):
        for item in value:
            validate(item, depth + 1)


def canonical(raw):
    if len(raw) > MAX_BYTES:
        raise ValueError("oversized JSON")
    try:
        value = json.loads(raw.decode("utf-8", errors="strict"), parse_int=integer,
                           parse_float=reject_number, parse_constant=reject_number,
                           object_pairs_hook=pairs)
    except RecursionError as error:
        raise ValueError("JSON too deep") from error
    validate(value)
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def digest(raw):
    return "sha256:" + hashlib.sha256((PROFILE + "\n").encode() + canonical(raw)).hexdigest()


class ProfileTests(unittest.TestCase):
    def test_limits(self):
        for raw in (b"\xff", b'"' + b'x' * MAX_BYTES + b'"',
                    b'[' * 65 + b'0' + b']' * 65,
                    b'[' * 1000 + b'0' + b']' * 1000):
            with self.assertRaises((ValueError, UnicodeError)):
                canonical(raw)


def fixture_test(fixture):
    def test(self):
        raw = fixture["input"].encode("utf-8")
        if fixture.get("reject"):
            with self.assertRaises((ValueError, UnicodeError)):
                canonical(raw)
        else:
            expected = fixture["canonical"].encode("utf-8")
            self.assertEqual(canonical(raw), expected)
            self.assertEqual(digest(raw), "sha256:" + hashlib.sha256(
                (PROFILE + "\n").encode() + expected).hexdigest())
    return test


for case in json.loads((pathlib.Path(__file__).parent / "testdata/digest-v1.json").read_text()):
    setattr(ProfileTests, "test_" + case["id"].replace("-", "_"), fixture_test(case))

if __name__ == "__main__":
    unittest.main(verbosity=2)
