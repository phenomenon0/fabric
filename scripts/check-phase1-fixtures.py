#!/usr/bin/env python3
"""Static integrity/coverage checks only: NOT admission or hardware proof."""
import copy
import json
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
FIXTURE = ROOT / "docs/fixtures/phase1-fleet.json"
TYPES = {"display-output", "display-lease", "mic-stream", "cam-stream",
         "edge-compute-on-node", "broadcast-output"}


def unique(items, key):
    result = {item[key]: item for item in items}
    if len(result) != len(items):
        raise ValueError("duplicate " + key)
    return result


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate(data):
    require(data["evidence"] == "draft-mock-only", "must remain mock-only")
    entities = unique(data["entities"], "entity_id")
    caps = unique(data["capability_projections"], "capability_id")
    bridges = unique(data["bridge_projections"], "profile_id")
    cases = unique(data["cases"], "id")
    require(set(cases) == {f"EX{i:02}" for i in range(1, 13)}, "missing operator example")
    for entity in entities.values():
        require(not ({"device_class", "node_class", "class"} & entity.keys()), "class discriminator forbidden")
        for rel in entity.get("relationships", []):
            require(rel["relation"] in {"hosted_by", "attached_to", "served_via"}, "unknown relationship")
            require(rel["object_entity_id"] in entities, "dangling relationship")
    for cap in caps.values():
        require(cap["entity_id"] in entities and cap["type"] in TYPES, "invalid capability")
        for transport in cap.get("transports", []):
            require(transport["protocol"] in {"airplay", "cast", "miracast", "vnc", "wayland_capture_export"}, "unknown protocol")
            require(transport["direction"] in {"send", "receive"}, "missing protocol direction")
            require(transport["profile"].startswith("mock"), "fixture is not measured support")
    for bridge in bridges.values():
        require(bridge["enforcer_entity_id"] in entities, "unknown bridge enforcer")
        require(bridge["evidence"] == "mock-only", "unproven bridge claim")
    for case in cases.values():
        require(all(c in caps for c in case["capability_ids"]), "dangling capability")
        require(all(b in bridges for b in case.get("bridge_profile_ids", [])), "dangling bridge")
        require(case["expect"]["negatives"], "missing negative acceptance cases")
        require(all(t in {f"CT{i:02}" for i in range(1, 31)} for t in case["expect"]["freeze_tests"]), "unknown freeze test")
        for grant in case["required_rights"]:
            require(grant["entity_id"] in entities and grant["operations"], "invalid required right")
        bindings = unique(case.get("bindings", []), "binding_id")
        for binding in bindings.values():
            require(binding["entity_id"] in entities, "dangling binding entity")
            require(all(b in bindings for b in binding.get("upstream_binding_ids", [])), "dangling graph edge")
        locality = case.get("locality", {})
        if locality.get("kind") == "source_host":
            require(locality["source_binding_id"] in bindings, "missing locality source")
    return entities, caps, cases


class StaticFixtures(unittest.TestCase):
    def setUp(self):
        self.data = json.loads(FIXTURE.read_text())

    def test_references_and_examples(self):
        validate(self.data)

    def test_optional_capabilities(self):
        _, caps, _ = validate(self.data)
        self.assertEqual([c["type"] for c in caps.values() if c["entity_id"] == "headless-host"], ["edge-compute-on-node"])
        self.assertFalse(any(c["type"] == "edge-compute-on-node" for c in caps.values() if c["entity_id"] == "usb-mic"))

    def test_display_directions(self):
        _, caps, _ = validate(self.data)
        entries = {(t["protocol"], t["direction"]) for c in caps.values() for t in c.get("transports", [])}
        for protocol in ("airplay", "cast", "miracast", "vnc"):
            self.assertTrue({(protocol, "send"), (protocol, "receive")} <= entries)

    def test_independent_mics(self):
        _, caps, cases = validate(self.data)
        self.assertEqual({caps[f"mic-{x}.stream"]["entity_id"] for x in "ABC"}, {"mic-A", "mic-B", "mic-C"})
        self.assertEqual(cases["EX07"]["selected_source_entity_id"], "mic-B")
        self.assertIn("persist", cases["EX07"]["forbidden_implicit_rights"])

    def test_distinct_locality_and_gateway(self):
        _, _, cases = validate(self.data)
        self.assertEqual(cases["EX08"]["execution_host_id"], "node-x")
        self.assertNotEqual(cases["EX10"]["attached_host_id"], cases["EX10"]["gateway_execution_host_id"])

    def test_revocation_expectations(self):
        _, _, cases = validate(self.data)
        self.assertEqual(cases["EX06"]["expect"]["source_revocation"], "stop-all-branches")
        self.assertEqual(cases["EX06"]["expect"]["ipad_revocation"], "stop-ipad-continue-tv")

    def test_duplicate_rejected(self):
        self.data["entities"].append(copy.deepcopy(self.data["entities"][0]))
        with self.assertRaises(ValueError): validate(self.data)

    def test_dangling_reference_rejected(self):
        self.data["cases"][0]["capability_ids"].append("missing")
        with self.assertRaises(ValueError): validate(self.data)

    def test_device_class_rejected(self):
        self.data["entities"][0]["device_class"] = "desktop-display"
        with self.assertRaises(ValueError): validate(self.data)

    def test_hardware_claim_rejected(self):
        self.data["evidence"] = "hardware-verified"
        with self.assertRaises(ValueError): validate(self.data)


if __name__ == "__main__":
    unittest.main(verbosity=2)
