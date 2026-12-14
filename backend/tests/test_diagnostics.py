import io
import json
import zipfile

from conftest import login


def test_diagnostics_bundle(client, bridge):
    h = login(client)
    ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "arm"}, headers=h).json()["confirm_token"]
    client.post("/api/commands/confirm", json={"confirm_token": ct}, headers=h)
    r = client.get("/api/robots/t-001/diagnostics", headers=h)
    assert r.status_code == 200
    assert r.headers["content-type"] == "application/zip"
    assert "diag_t-001_" in r.headers["content-disposition"]
    z = zipfile.ZipFile(io.BytesIO(r.content))
    names = set(z.namelist())
    assert {
        "manifest.json",
        "logs.txt",
        "events.jsonl",
        "metrics.prom",
        "telemetry.json",
        "config.json",
        "version.json",
    } <= names
    assert "operator sent arm" in z.read("logs.txt").decode()
    assert 'robot="t-001"' in z.read("metrics.prom").decode()
    cfg = json.loads(z.read("config.json"))
    assert cfg["jwt_secret"] == "***" and all(":***:" in u for u in cfg["users"])
    ver = json.loads(z.read("version.json"))
    assert ver["roc_version"] and ver["bridge_kind"] == "test"


def test_diagnostics_unknown_robot(client):
    h = login(client)
    assert client.get("/api/robots/nope/diagnostics", headers=h).status_code == 404
