"""Event services without a broker: configuration, auth, limits, topology rules, console view, logs."""

from __future__ import annotations

import json
import logging
import time
import uuid
from dataclasses import replace

import jwt
import pytest
from fastapi.testclient import TestClient

from conftest import login
from roc.auth import TokenService, User, UserStore
from roc.events import ingest, telemetry, topology
from roc.events.broker import Broker, BrokerUnavailableError
from roc.events.config import MAX_CLOCK_SKEW_S, MAX_READING_AGE_S, ConfigError, EventSettings
from roc.events.console_feed import ConsoleFeed
from roc.events.envelope import AlertChanged, Event, MissionChanged

SECRET = "unit-test-secret-" + "x" * 32


@pytest.fixture()
def ev_settings(monkeypatch):
    monkeypatch.setenv("ROC_JWT_SECRET", SECRET)
    return EventSettings()


@pytest.fixture()
def ing(ev_settings, monkeypatch):
    """Ingest with the broker replaced by a list."""
    sent = []

    async def connect(self, attempts=0):
        pass

    async def publish(self, subject, payload, msg_id, trace=None, extra=None):
        if getattr(self, "down", False):
            raise BrokerUnavailableError("down")
        sent.append((subject, json.loads(payload), msg_id))
        return False

    monkeypatch.setattr(Broker, "connect", connect)
    monkeypatch.setattr(Broker, "publish", publish)
    app = ingest.create_app(ev_settings)
    with TestClient(app) as c:
        c.sent = sent
        yield c


def token(settings, user="gw", role="gateway") -> dict:
    return {"authorization": f"Bearer {TokenService(settings).issue(User(user, role))}"}


def reading(**kw) -> dict:
    base = {"event_id": uuid.uuid4().hex, "robot_id": "r1", "seq": 1, "stamp": time.time(), "lat": 1, "lon": 2}
    return {**base, "battery_pct": 50, "status": "OK", **kw}


@pytest.mark.parametrize("secret", ["", "change-me", "dev-only-change-me", "short"])
def test_services_refuse_to_start_with_a_weak_secret(monkeypatch, secret):
    monkeypatch.setenv("ROC_JWT_SECRET", secret)
    with pytest.raises(ConfigError):
        ingest.create_app()


def test_event_id_comes_from_the_client_and_is_scoped_by_robot(ing, ev_settings):
    r = reading()
    for _ in range(2):
        assert ing.post("/v1/telemetry", json={"readings": [r]}, headers=token(ev_settings)).status_code == 202
    ids = {(e["id"], msg_id) for _, e, msg_id in ing.sent}
    assert ids == {(f"r1.{r['event_id']}",) * 2}
    assert "event_id" not in ing.sent[0][1]["data"]


def test_missing_event_id_is_refused(ing, ev_settings):
    r = reading()
    del r["event_id"]
    assert ing.post("/v1/telemetry", json={"readings": [r]}, headers=token(ev_settings)).status_code == 422


@pytest.mark.parametrize("age,code", [(0, 202), (23 * 3600, 202), (25 * 3600, 422), (-200, 202), (-400, 422)])
def test_stamp_window(ing, ev_settings, age, code):
    body = {"readings": [reading(stamp=time.time() - age)]}
    assert ing.post("/v1/telemetry", json=body, headers=token(ev_settings)).status_code == code


def test_broker_down_is_503_and_asks_for_the_same_request_again(ing, ev_settings):
    ing.app.state.brokers.telemetry.down = True
    r = ing.post("/v1/telemetry", json={"readings": [reading()]}, headers=token(ev_settings))
    assert r.status_code == 503 and "resend" in r.json()["detail"] and ing.app.state.inflight == 0


def test_validation_errors_do_not_echo_input(ing, ev_settings):
    r = ing.post("/v1/telemetry", json={"readings": [reading(status="<script>")]}, headers=token(ev_settings))
    assert r.status_code == 422 and "<script>" not in r.text


def test_body_limit_holds_for_declared_and_chunked_bodies(ing, ev_settings):
    h = {**token(ev_settings), "content-type": "application/json"}
    assert ing.post("/v1/telemetry", content=b"x" * 1_100_000, headers=h).status_code == 413

    def chunks():
        for _ in range(12):
            yield b"x" * 100_000

    assert ing.post("/v1/telemetry", content=chunks(), headers=h).status_code == 413


def test_trace_id_is_returned_and_continues_the_callers_trace(ing, ev_settings):
    h = {**token(ev_settings), "traceparent": f"00-{'ab' * 16}-{'cd' * 8}-01"}
    r = ing.post("/v1/telemetry", json={"readings": [reading()]}, headers=h)
    assert r.headers["x-trace-id"] == "ab" * 16


def test_tokens_expired_forged_or_of_another_kind(ing, ev_settings):
    body = {"readings": [reading()]}
    other = EventSettings()
    other.jwt_secret = "another-secret-" + "y" * 32
    assert ing.post("/v1/telemetry", json=body, headers=token(other)).status_code == 401
    ev_settings.jwt_ttl_s = -10
    assert ing.post("/v1/telemetry", json=body, headers=token(ev_settings)).status_code == 401
    confirm, _ = TokenService(ev_settings).issue_confirm("gw", {}, 60)
    assert ing.post("/v1/telemetry", json=body, headers={"authorization": f"Bearer {confirm}"}).status_code == 401
    assert ing.post("/v1/telemetry", json=body).status_code == 401


def test_metrics_and_health_need_no_token(ing):
    assert ing.get("/healthz").json()["ok"] is True
    assert ing.get("/readyz").status_code == 503  # the fake broker never connects
    assert "roc_events_inflight" in ing.get("/metrics").text


@pytest.mark.parametrize("stream", [s.name for s in topology.STREAMS.values() if s.dlq])
@pytest.mark.parametrize("window", ["inbox_s", "age_s"])
def test_start_up_refuses_a_dedupe_window_that_is_too_short(monkeypatch, stream, window):
    """The longest way back is computed here from the raw settings: sent again until the stamp is too old, then the
    full stay in the stream, in the dead-letter stream, and in the stream again."""
    topology.check_dedupe_windows()
    s = topology.STREAMS[stream]
    resend = MAX_READING_AGE_S + MAX_CLOCK_SKEW_S if stream in ("TELEMETRY", "PROGRESS") else 0
    way_back = resend + s.max_age_s + topology.STREAMS[s.dlq].max_age_s + s.max_age_s
    assert s.inbox_s > way_back and s.inbox_s >= resend + s.age_s + 3600
    short = {"inbox_s": resend + s.age_s, "age_s": way_back - resend - 1}[window]
    monkeypatch.setitem(topology.STREAMS, stream, replace(s, **{window: short}))
    with pytest.raises(ValueError, match=stream):
        topology.check_dedupe_windows()


@pytest.mark.parametrize(
    "change", [{"sub": None}, {"sub": ""}, {"sub": 7}, {"sub": "a\x00b"}, {"role": None}, {"role": 5}]
)
def test_signed_token_without_a_usable_user_or_role(ing, ev_settings, change):
    claims = jwt.decode(TokenService(ev_settings).issue(User("gw", "gateway")), SECRET, algorithms=["HS256"])
    claims = {k: v for k, v in {**claims, **change}.items() if v is not None}
    h = {"authorization": f"Bearer {jwt.encode(claims, SECRET, algorithm='HS256')}"}
    code = ing.post("/v1/telemetry", json={"readings": [reading()]}, headers=h).status_code
    assert code == (401 if "sub" in change else 403)


def test_machine_roles_cannot_use_the_console(client, settings):
    client.app.state.users = UserStore("r1:pw:robot,operator:operator-pass:operator")
    tok = client.post("/api/auth/login", json={"username": "r1", "password": "pw"}).json()["access_token"]
    assert client.get("/api/robots", headers={"authorization": f"Bearer {tok}"}).status_code == 403
    assert client.get("/api/robots", headers=login(client)).status_code == 200


def test_console_without_a_broker_reports_the_feed_as_disabled(client):
    r = client.get("/api/missions", headers=login(client))
    assert r.json() == {"enabled": False, "connected": False, "caught_up": False, "missions": [], "alerts": []}


def mission(version: int, state: str = "ASSIGNED") -> Event:
    d = MissionChanged(mission_id="m1", state=state, version=version, pickup="a", dropoff="b", priority=1, actor="t")
    return Event(f"mission.m1.{version}", "mission.changed", "dispatch", d)


def alert(state: str) -> Event:
    d = AlertChanged(alert_id="a1", robot_id="r1", rule="LOW_BATTERY", severity="warning", state=state, reading_seq=1)
    return Event(f"alert.a1.{state}", "alert.changed", "alerts", d)


def test_console_view_keeps_the_newest_version_whatever_the_order(ev_settings):
    f = ConsoleFeed(ev_settings, lambda e: None)
    assert [f.apply(mission(v)) for v in (2, 1, 2, 3)] == [True, False, False, True]
    assert f.missions["m1"]["version"] == 3
    assert [f.apply(alert(s)) for s in ("CLEARED", "OPEN", "CLEARED")] == [True, False, False]
    assert f.alerts["a1"]["state"] == "CLEARED"


def test_json_log_line_has_trace_id_and_context():
    fmt = telemetry.JsonFormatter("svc")
    rec = logging.LogRecord("x", logging.INFO, "", 0, "hello %s", ("w",), None)
    rec.ctx = {"event_id": "e1"}
    from roc.tracing import setup_tracing

    setup_tracing("t", None)
    with telemetry.span("s") as sp:
        out = json.loads(fmt.format(rec))
    assert out["trace_id"] == format(sp.get_span_context().trace_id, "032x")
    assert (out["msg"], out["event_id"], out["service"]) == ("hello w", "e1", "svc")


@pytest.mark.parametrize("step", [-1.5, 1.5])
def test_a_step_of_the_wall_clock_breaks_nothing(ing, ev_settings, monkeypatch, step):
    """Seen on a machine whose clock is stepped by 1.5 s: tokens, stamps and the dedupe window have to cope."""
    import datetime
    import time as t

    import jwt.api_jwt

    user = User("gw", "gateway")
    token = TokenService(ev_settings).issue(user)
    stamp, real = t.time(), t.time

    class Stepped(datetime.datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime.datetime.fromtimestamp(real() + step, tz)

    monkeypatch.setattr(t, "time", lambda: real() + step)
    monkeypatch.setattr(jwt.api_jwt, "datetime", Stepped)
    assert TokenService(ev_settings).decode(token)["sub"] == "gw"
    r = ing.post(
        "/v1/telemetry",
        json={"readings": [reading(stamp=stamp)]},
        headers={"authorization": f"Bearer {token}"},
    )
    assert r.status_code == 202
