import json
import time
from pathlib import Path

from conftest import login, wait_for


def test_grpc_roundtrip_telemetry_and_command(client, bridge):
    h = login(client)
    rob = client.get("/api/robots/t-001", headers=h).json()
    assert rob["summary"]["connected"] is True and rob["summary"]["kind"] == "test"
    seq0 = rob["telemetry"]["seq"]
    time.sleep(0.3)
    assert client.get("/api/robots/t-001", headers=h).json()["telemetry"]["seq"] > seq0

    traceparent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "arm"}, headers=h).json()["confirm_token"]
    r = client.post("/api/commands/confirm", json={"confirm_token": ct}, headers={**h, "traceparent": traceparent})
    assert r.json()["accepted"] is True
    cmd = bridge.commands[-1]
    assert cmd.kind == "arm" and cmd.command_id == r.json()["command_id"]
    # trace context propagated through the gRPC Command message
    assert cmd.trace["traceparent"].split("-")[1] == "0af7651916cd43dd8448eb211c80319c"


def test_api_span_exported_with_parent(client, bridge, settings):
    h = login(client)
    tp = "00-1111111111111111111111111111111a-2222222222222222-01"
    ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "arm"}, headers=h).json()["confirm_token"]
    client.post("/api/commands/confirm", json={"confirm_token": ct}, headers={**h, "traceparent": tp})
    from opentelemetry import trace

    trace.get_tracer_provider().force_flush()
    path = Path(settings.trace_file)
    assert wait_for(lambda: path.exists() and "1111111111111111111111111111111a" in path.read_text(), timeout=5)
    spans = [json.loads(line) for line in path.read_text().splitlines()]
    api = [s for s in spans if s["trace_id"] == "1111111111111111111111111111111a" and s["name"] == "api.command"]
    assert api and api[0]["parent_span_id"] == "2222222222222222"


def test_metrics_exposed(client, bridge):
    text = client.get("/metrics").text
    assert 'roc_robot_heartbeat_age_seconds{robot="t-001"}' in text
    assert 'roc_robot_battery_percent{robot="t-001"}' in text
    assert "roc_telemetry_messages_total" in text


def test_heartbeat_age_grows_when_telemetry_stops(client, bridge):
    bridge.heartbeat = False
    time.sleep(0.6)
    h = login(client)
    age = [r for r in client.get("/api/robots", headers=h).json() if r["robot_id"] == "t-001"][0]["heartbeat_age_s"]
    assert age >= 0.5


def test_websocket_streams_telemetry(client, bridge):
    h = login(client)
    tok = h["authorization"].split()[1]
    with client.websocket_connect(f"/ws/telemetry?token={tok}") as ws:
        assert ws.receive_json()["type"] == "hello"
        for _ in range(20):
            m = ws.receive_json()
            if m["type"] == "telemetry":
                assert m["robots"][0]["robot_id"] == "t-001"
                break
        else:
            raise AssertionError("no telemetry frame")
        ws.send_json({"type": "ping", "t": 123})
        for _ in range(50):
            m = ws.receive_json()
            if m["type"] == "pong":
                assert m["t"] == 123
                break
        else:
            raise AssertionError("no pong")
