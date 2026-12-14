"""Regression tests: command timeouts and bridge reconnects."""

import time

from conftest import FakeBridge, login, wait_for
from roc.hub import Hub


async def test_timed_out_command_is_removed_from_queue():
    hub = Hub()
    hub.connect("r1", "test")
    cmd = hub.new_command("r1", "takeoff", {"alt_m": 10})
    ack = await hub.dispatch(cmd, 0.05)
    assert ack.accepted is False and ack.detail == "ack timeout"
    # the operator was told it failed, so the robot must never receive it afterwards
    assert hub.robots["r1"].queue.empty()


async def test_stale_stream_close_keeps_reconnected_robot_online():
    hub = Hub()
    first = hub.connect("r1", "test").session
    hub.enqueue(hub.new_command("r1", "arm", {}))
    second = hub.connect("r1", "test").session
    assert second == first + 1
    assert hub.robots["r1"].queue.qsize() == 1  # queued command carried over to the new stream
    hub.disconnect("r1", first)  # old stream finally notices it is dead
    assert hub.robots["r1"].connected is True
    assert hub.robots["r1"].queue.qsize() == 1
    hub.disconnect("r1", second)
    assert hub.robots["r1"].connected is False


def test_grpc_reconnect_old_stream_closing_does_not_take_robot_offline(client, bridge):
    h = login(client)
    hub = client.app.state.hub
    b2 = FakeBridge(client.app.state.grpc_port)
    b2.start()
    try:
        assert wait_for(lambda: hub.robots["t-001"].session == 2)
        bridge.stop()  # first stream ends after the second one registered
        time.sleep(0.5)
        assert hub.robots["t-001"].connected is True
        ct = client.post("/api/commands", json={"robot_id": "t-001", "kind": "arm"}, headers=h).json()["confirm_token"]
        r = client.post("/api/commands/confirm", json={"confirm_token": ct}, headers=h)
        assert r.status_code == 200 and r.json()["accepted"] is True
        assert b2.commands and b2.commands[-1].command_id == r.json()["command_id"]
    finally:
        b2.stop()


def test_grpc_hello_with_invalid_robot_id_is_rejected(client):
    b = FakeBridge(client.app.state.grpc_port, robot_id='bad"id/../x')
    b.start()
    time.sleep(0.5)
    b.stop()
    assert 'bad"id/../x' not in client.app.state.hub.robots
