"""Event contract: committed JSON Schemas, stored v1 examples, forward compatibility, malformed input."""

from __future__ import annotations

import copy
import importlib.util
import json
from pathlib import Path

import jsonschema
import pytest

from roc.events.envelope import REGISTRY, SchemaError, parse_event

ROOT = Path(__file__).resolve().parents[2]
SCHEMAS = ROOT / "schemas/events"

spec = importlib.util.spec_from_file_location("event_schemas", ROOT / "scripts/events/schemas.py")
event_schemas = importlib.util.module_from_spec(spec)
spec.loader.exec_module(event_schemas)

EXAMPLES = {(e["type"], e["schema_version"]): e for e in json.loads((SCHEMAS / "examples.v1.json").read_text())}


def test_every_event_has_a_committed_schema_and_example():
    names = {f"{t}.v{v}.json" for t, v in REGISTRY}
    assert {p.name for p in SCHEMAS.glob("*.json")} - {"examples.v1.json"} == names
    assert set(EXAMPLES) == set(REGISTRY)


@pytest.mark.parametrize("key", sorted(REGISTRY), ids=lambda k: f"{k[0]}.v{k[1]}")
def test_models_match_the_committed_schema(key):
    on_disk = json.loads((SCHEMAS / f"{key[0]}.v{key[1]}.json").read_text())
    assert event_schemas.schema_for(*key) == on_disk, "run scripts/events/schemas.py write"


@pytest.mark.parametrize("key", sorted(REGISTRY), ids=lambda k: f"{k[0]}.v{k[1]}")
def test_stored_example_satisfies_schema_and_parser_and_round_trips(key):
    ex = EXAMPLES[key]
    jsonschema.validate(ex, event_schemas.schema_for(*key), cls=jsonschema.Draft202012Validator)
    ev = parse_event(json.dumps(ex))
    out = json.loads(ev.encode())
    assert out == ex
    jsonschema.validate(out, event_schemas.schema_for(*key), cls=jsonschema.Draft202012Validator)


@pytest.mark.parametrize("key", sorted(REGISTRY), ids=lambda k: f"{k[0]}.v{k[1]}")
def test_parser_and_schema_agree_that_each_required_field_is_required(key):
    schema = event_schemas.schema_for(*key)
    for field in schema["properties"]["data"]["required"]:
        ex = copy.deepcopy(EXAMPLES[key])
        del ex["data"][field]
        with pytest.raises(SchemaError):
            parse_event(json.dumps(ex))
        with pytest.raises(jsonschema.ValidationError):
            jsonschema.validate(ex, schema)


def test_unknown_optional_field_from_a_newer_producer_is_tolerated():
    ex = copy.deepcopy(EXAMPLES[("mission.changed", 1)])
    ex["data"]["added_later"] = {"x": 1}
    ex["also_new"] = True
    assert parse_event(json.dumps(ex)).data.mission_id == ex["data"]["mission_id"]


@pytest.mark.parametrize(
    "change",
    [
        {"type": "no.such.event"},
        {"schema_version": 2},
        {"schema_version": 0},
        {"id": "short"},
        {"id": "has space in it"},
        {"source": "a.b"},
        {"data": []},
        {"time": -1},
    ],
    ids=str,
)
def test_bad_envelopes_are_refused(change):
    with pytest.raises(SchemaError):
        parse_event(json.dumps({**EXAMPLES[("telemetry.reported", 1)], **change}))


@pytest.mark.parametrize(
    "field,value",
    [
        ("robot_id", "a.b"),
        ("robot_id", "a>"),
        ("robot_id", "*"),
        ("robot_id", ""),
        ("robot_id", "x" * 65),
        ("robot_id", "r1\n"),
        ("seq", 0),
        ("battery_pct", 101),
        ("lat", 91),
        ("status", "fine"),
    ],
)
def test_bad_payload_fields_are_refused(field, value):
    ex = copy.deepcopy(EXAMPLES[("telemetry.reported", 1)])
    ex["data"][field] = value
    with pytest.raises(SchemaError):
        parse_event(json.dumps(ex))


@pytest.mark.parametrize("raw", [b"", b"{", b"null", b"[]", b"\xff\xfe", b'{"data": NaN}'])
def test_garbage_is_a_schema_error_not_a_crash(raw):
    with pytest.raises(SchemaError):
        parse_event(raw)


def test_error_text_does_not_echo_the_input():
    ex = copy.deepcopy(EXAMPLES[("telemetry.reported", 1)])
    ex["data"]["status"] = "SECRET-VALUE"
    with pytest.raises(SchemaError) as e:
        parse_event(json.dumps(ex))
    assert "SECRET-VALUE" not in str(e.value) and "status" in str(e.value)


class TestCompatibilityCheck:
    """The check that decides whether a schema edit may keep its version number."""

    base = event_schemas.schema_for("telemetry.reported", 1)

    def edited(self, fn):
        new = copy.deepcopy(self.base)
        fn(new["properties"]["data"])
        return event_schemas.breaking_changes(self.base, new)

    def test_new_optional_field_is_compatible(self):
        assert self.edited(lambda d: d["properties"].update(speed={"type": "number"})) == []

    def test_breaking_edits_are_reported(self):
        assert self.edited(lambda d: d["required"].remove("lat"))
        assert self.edited(lambda d: d["properties"].pop("lat"))
        assert self.edited(lambda d: d["required"].append("mission_id"))
        assert self.edited(lambda d: d["properties"]["seq"].update(type="string"))
        assert self.edited(lambda d: d["properties"]["status"]["enum"].remove("FAULT"))
        assert self.edited(lambda d: d["properties"]["status"]["enum"].append("NEW"))
