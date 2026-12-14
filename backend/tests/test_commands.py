import time

import jwt
import pytest

from conftest import login, wait_for


@pytest.mark.parametrize(
    "body",
    [
        {"robot_id": "t-001", "kind": "takeoff", "params": {"alt_m": 500}},
        {"robot_id": "t-001", "kind": "takeoff", "params": {"alt_m": 0.2}},
        {"robot_id": "t-001", "kind": "goto", "params": {"lat": 42.0}},
        {"robot_id": "t-001", "kind": "goto", "params": {"lat": 95.0, "lon": 0.0}},
        {"robot_id": "t-001", "kind": "arm", "params": {"force": 1}},
        {"robot_id": "t-001", "kind": "selfdestruct"},
        {"robot_id": "", "kind": "arm"},
    ],
)
def test_command_validation_rejects(client, body):
    h = login(client)
    assert client.post("/api/commands", json=body, headers=h).status_code == 422


def test_unknown_robot_404(client):
    h = login(client)
    assert client.post("/api/commands", json={"robot_id": "ghost", "kind": "arm"}, headers=h).status_code == 404


def _send(client, h, body):
    r = client.post("/api/commands", json=body, headers=h)
    assert r.status_code == 200, r.text
    return client.post("/api/commands/confirm", json={"confirm_token": r.json()["confirm_token"]}, headers=h)


def test_confirm_flow_arm_takeoff_land(client, bridge):
    h = login(client)
    r = _send(client, h, {"robot_id": "t-001", "kind": "arm"})
    assert r.status_code == 200 and r.json()["accepted"] is True
    r = _send(client, h, {"robot_id": "t-001", "kind": "takeoff", "params": {"alt_m": 1.0}})
    assert r.json()["accepted"] is True
    assert wait_for(lambda: bridge.drone.mode == "HOLD", timeout=5)
    r = _send(client, h, {"robot_id": "t-001", "kind": "land"})
    assert r.json()["accepted"] is True


def test_state_machine_rejection_is_acked(client, bridge):
    h = login(client)
    r = _send(client, h, {"robot_id": "t-001", "kind": "land"})
    assert r.status_code == 200
    assert r.json()["accepted"] is False and "airborne" in r.json()["detail"]


def test_confirm_token_single_use(client, bridge):
    h = login(client)
    ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "arm"}, headers=h).json()["confirm_token"]
    assert client.post("/api/commands/confirm", json={"confirm_token": ct}, headers=h).status_code == 200
    assert client.post("/api/commands/confirm", json={"confirm_token": ct}, headers=h).status_code == 409


def test_confirm_token_expired(client, bridge, settings):
    h = login(client)
    tok = jwt.encode(
        {
            "sub": "operator",
            "typ": "confirm",
            "jti": "x",
            "exp": time.time() - 1,
            "cmd": {"robot_id": "t-001", "kind": "arm", "params": {}},
        },
        settings.jwt_secret,
        algorithm="HS256",
    )
    assert client.post("/api/commands/confirm", json={"confirm_token": tok}, headers=h).status_code == 401


def test_confirm_token_bound_to_user(client, bridge, settings, monkeypatch):
    h = login(client)
    tok = jwt.encode(
        {
            "sub": "someone-else",
            "typ": "confirm",
            "jti": "y",
            "exp": time.time() + 10,
            "cmd": {"robot_id": "t-001", "kind": "arm", "params": {}},
        },
        settings.jwt_secret,
        algorithm="HS256",
    )
    assert client.post("/api/commands/confirm", json={"confirm_token": tok}, headers=h).status_code == 403


def test_offline_robot_409(client, bridge):
    h = login(client)
    ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "arm"}, headers=h).json()["confirm_token"]
    bridge.stop()
    assert wait_for(lambda: not client.app.state.hub.robots["t-001"].connected, timeout=5)
    assert client.post("/api/commands/confirm", json={"confirm_token": ct}, headers=h).status_code == 409
