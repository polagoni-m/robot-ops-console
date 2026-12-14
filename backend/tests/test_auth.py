import jwt
import pytest
from starlette.websockets import WebSocketDisconnect

from conftest import login


def test_login_ok_and_me(client):
    h = login(client)
    r = client.get("/api/me", headers=h)
    assert r.json() == {"username": "operator", "role": "operator"}


def test_login_bad_password(client):
    r = client.post("/api/auth/login", json={"username": "operator", "password": "nope"})
    assert r.status_code == 401


def test_missing_and_tampered_token(client):
    assert client.get("/api/robots").status_code == 401
    h = login(client)
    tok = h["authorization"].split()[1]
    claims = jwt.decode(tok, options={"verify_signature": False})
    claims["role"] = "operator"
    forged = jwt.encode(claims, "wrong-secret", algorithm="HS256")
    assert client.get("/api/robots", headers={"authorization": f"Bearer {forged}"}).status_code == 401


def test_viewer_cannot_command(client):
    h = login(client, "viewer")
    assert client.get("/api/robots", headers=h).status_code == 200
    r = client.post("/api/commands", json={"robot_id": "x", "kind": "arm"}, headers=h)
    assert r.status_code == 403
    assert client.post("/api/robots/x/estop", headers=h).status_code == 403
    assert client.get("/api/robots/x/diagnostics", headers=h).status_code == 403


def test_confirm_token_not_accepted_as_access_token(client, bridge):
    h = login(client)
    ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "arm"}, headers=h).json()["confirm_token"]
    assert client.get("/api/robots", headers={"authorization": f"Bearer {ct}"}).status_code == 401


def test_websocket_requires_token(client):
    with pytest.raises(WebSocketDisconnect):
        with client.websocket_connect("/ws/telemetry?token=bad") as ws:
            ws.receive_json()
