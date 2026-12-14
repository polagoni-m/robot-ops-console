import asyncio

from conftest import login, wait_for
from roc.hub import PRIORITY_ESTOP, Hub


async def test_estop_preempts_queued_commands():
    hub = Hub()
    hub.connect("r1", "test")
    futs = [hub.enqueue(hub.new_command("r1", k, {})) for k in ("arm", "takeoff", "land")]
    est = hub.enqueue(hub.new_command("r1", "estop", {}))
    q = hub.robots["r1"].queue
    assert q.qsize() == 1
    first = q.get_nowait()
    assert first.priority == PRIORITY_ESTOP and first.command["kind"] == "estop"
    for f in futs:
        assert f.done() and f.result().accepted is False and "pre-empted" in f.result().detail
    assert not est.done()


async def test_two_estops_both_kept_in_order():
    hub = Hub()
    hub.connect("r1", "test")
    a = hub.new_command("r1", "estop", {})
    b = hub.new_command("r1", "estop", {})
    hub.enqueue(a)
    hub.enqueue(hub.new_command("r1", "arm", {}))
    hub.enqueue(b)
    q = hub.robots["r1"].queue
    got = [q.get_nowait().command["command_id"] for _ in range(q.qsize())]
    assert got == [a["command_id"], b["command_id"]]


async def test_estop_ahead_of_normal_in_priority_queue():
    hub = Hub()
    hub.connect("r1", "test")
    hub.enqueue(hub.new_command("r1", "arm", {}))
    await asyncio.sleep(0)
    hub.enqueue(hub.new_command("r1", "estop", {}))
    assert hub.robots["r1"].queue.get_nowait().command["kind"] == "estop"


def test_estop_api_no_confirmation_needed(client, bridge):
    h = login(client)
    r = client.post("/api/robots/t-001/estop", headers=h)
    assert r.status_code == 200 and r.json()["accepted"] is True
    assert wait_for(lambda: bridge.drone.mode == "ESTOP")
    # further commands are rejected by the robot until reset
    ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "arm"}, headers=h).json()["confirm_token"]
    r = client.post("/api/commands/confirm", json={"confirm_token": ct}, headers=h)
    assert r.json()["accepted"] is False
    ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "reset"}, headers=h).json()["confirm_token"]
    assert client.post("/api/commands/confirm", json={"confirm_token": ct}, headers=h).json()["accepted"] is True
