"""Versioned event envelope and payload models.

An event is a JSON object: identity and routing fields in the envelope, domain fields in `data`. The pair
(`type`, `schema_version`) selects the payload model. Unknown types and versions are permanent errors, so a
consumer dead-letters them instead of guessing. Unknown extra fields are ignored, which lets a producer add
an optional field before every consumer knows about it. The JSON Schemas in schemas/events/ are generated
from these models and the contract tests compare the two.
"""

from __future__ import annotations

import time
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, ValidationError

# Identifiers end up in broker subjects, so '.', '*', '>' and whitespace must never get through.
ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"
Ident = Annotated[str, StringConstraints(pattern=ID_PATTERN)]
EventId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_.:-]{8,160}$")]
Stamp = Annotated[float, Field(ge=0, le=1e11, allow_inf_nan=False)]

MissionState = Literal["CREATED", "ASSIGNED", "EN_ROUTE", "LOADED", "COMPLETED", "CANCELLED", "FAILED"]
Phase = Literal["EN_ROUTE", "LOADED", "COMPLETED"]
PHASE_STEP: dict[str, int] = {"EN_ROUTE": 1, "LOADED": 2, "COMPLETED": 3}
TERMINAL = frozenset({"COMPLETED", "CANCELLED", "FAILED"})


class PermanentError(Exception):
    """The event can never be processed as it is; retrying does not help."""


class SchemaError(PermanentError):
    pass


class _Payload(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)


class TelemetryReported(_Payload):
    robot_id: Ident
    seq: int = Field(ge=1, le=2**63 - 1, description="Strictly increasing per robot, assigned by the robot")
    stamp: Stamp = Field(description="Unix seconds at the robot")
    lat: float = Field(ge=-90, le=90, allow_inf_nan=False)
    lon: float = Field(ge=-180, le=180, allow_inf_nan=False)
    battery_pct: float = Field(ge=0, le=100, allow_inf_nan=False)
    status: Literal["OK", "DEGRADED", "FAULT"]
    mission_id: Ident | None = None


class MissionProgressReported(_Payload):
    robot_id: Ident
    mission_id: Ident
    phase: Phase
    stamp: Stamp


class MissionChanged(_Payload):
    """Full mission snapshot after a state change."""

    mission_id: Ident
    state: MissionState
    version: int = Field(ge=1)
    robot_id: Ident | None = None
    robot_seq: int | None = Field(default=None, ge=1, description="Position in this robot's mission history")
    pickup: str
    dropoff: str
    priority: int = Field(ge=0, le=9)
    reason: str | None = None
    actor: str


class AlertChanged(_Payload):
    alert_id: Ident
    robot_id: Ident
    rule: Literal["ROBOT_FAULT", "LOW_BATTERY"]
    severity: Literal["warning", "critical"]
    state: Literal["OPEN", "CLEARED"]
    value: float | None = None
    mission_id: Ident | None = None
    reading_seq: int = Field(ge=1)


REGISTRY: dict[tuple[str, int], type[_Payload]] = {
    ("telemetry.reported", 1): TelemetryReported,
    ("mission.progress_reported", 1): MissionProgressReported,
    ("mission.changed", 1): MissionChanged,
    ("alert.changed", 1): AlertChanged,
}


class Envelope(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: EventId
    type: str = Field(max_length=64)
    schema_version: int = Field(ge=1)
    source: Ident
    time: Stamp = Field(default_factory=time.time)
    data: dict


class Event:
    """A parsed event: the envelope fields plus the validated payload."""

    __slots__ = ("id", "type", "schema_version", "source", "time", "data")

    def __init__(self, id: str, type: str, source: str, data: _Payload, schema_version: int = 1, time_: float = 0.0):
        self.id, self.type, self.source, self.data = id, type, source, data
        self.schema_version = schema_version
        self.time = time_ or time.time()

    def encode(self) -> bytes:
        env = Envelope(
            id=self.id,
            type=self.type,
            schema_version=self.schema_version,
            source=self.source,
            time=self.time,
            data=self.data.model_dump(),
        )
        return env.model_dump_json().encode()


def parse_event(raw: bytes | str) -> Event:
    try:
        env = Envelope.model_validate_json(raw)
    except ValidationError as e:
        raise SchemaError(f"invalid envelope: {_brief(e)}") from None
    model = REGISTRY.get((env.type, env.schema_version))
    if model is None:
        raise SchemaError(f"unknown event {env.type} v{env.schema_version}")
    try:
        data = model.model_validate(env.data)
    except ValidationError as e:
        raise SchemaError(f"invalid {env.type} v{env.schema_version}: {_brief(e)}") from None
    return Event(env.id, env.type, env.source, data, env.schema_version, env.time)


def _brief(e: ValidationError) -> str:
    """Field names and reasons without echoing the input back into logs or headers."""
    return "; ".join(f"{'.'.join(map(str, x['loc'])) or 'body'}: {x['type']}" for x in e.errors()[:5])
