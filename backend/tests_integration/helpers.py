from __future__ import annotations

import time
import uuid

from conftest import auth
from roc.events import topology
from roc.events.envelope import Event, MissionChanged, TelemetryReported

OP = auth()
GW = auth("gw", "gateway")


def reading(robot: str, seq: int, **kw) -> dict:
    d = {
        "event_id": uuid.uuid4().hex,
        "robot_id": robot,
        "seq": seq,
        "stamp": time.time(),
        "lat": 42.0,
        "lon": -71.0,
        "battery_pct": 80.0,
        "status": "OK",
    }
    return {**d, **kw}


def progress(robot: str, mission: str, phase: str, **kw) -> dict:
    d = {"event_id": uuid.uuid4().hex, "robot_id": robot, "mission_id": mission, "phase": phase, "stamp": time.time()}
    return {**d, **kw}


def telemetry_event(robot: str, seq: int, **kw) -> Event:
    r = reading(robot, seq, **kw)
    eid = r.pop("event_id")
    return Event(f"{robot}.{eid}", "telemetry.reported", "ingest", TelemetryReported(**r))


def mission_event(robot: str, robot_seq: int, state: str = "ASSIGNED", mission: str = "m-1", version: int = 1) -> Event:
    data = MissionChanged(
        mission_id=mission,
        state=state,
        version=version,
        robot_id=robot,
        robot_seq=robot_seq,
        pickup="a",
        dropoff="b",
        priority=5,
        actor="t",
    )
    return Event(f"mission.{robot}.{robot_seq}", "mission.changed", "dispatch", data)


async def send(broker, subject: str, ev: Event, msg_id: str | None = None) -> None:
    await broker.publish(subject, ev.encode(), msg_id=msg_id or uuid.uuid4().hex)


async def send_mission(broker, ev: Event, msg_id: str | None = None) -> None:
    await send(broker, topology.mission_subject(ev.data.robot_id), ev, msg_id)


async def new_mission(d, robot: str | None = None) -> dict:
    r = await d.http.post(
        "/v1/missions",
        json={"pickup": "pit", "dropoff": "crusher"},
        headers={**OP, "Idempotency-Key": uuid.uuid4().hex},
    )
    assert r.status_code == 201, r.text
    m = r.json()
    if robot:
        r = await d.http.post(
            f"/v1/missions/{m['mission_id']}/assign", json={"robot_id": robot}, headers={**OP, "If-Match": '"1"'}
        )
        assert r.status_code == 200, r.text
        m = r.json()
    return m


async def get_mission(d, mid: str) -> dict:
    r = await d.http.get(f"/v1/missions/{mid}", headers=OP)
    assert r.status_code == 200, r.text
    return r.json()


async def robot_state(a, robot: str) -> dict:
    r = await a.http.get("/v1/robots", headers=OP)
    return next((x for x in r.json() if x["robot_id"] == robot), {})


async def timeline(a, robot: str) -> list[int]:
    r = await a.http.get(f"/v1/robots/{robot}/timeline", headers=OP)
    return [x["robot_seq"] for x in r.json()]
