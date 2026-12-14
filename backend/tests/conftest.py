from __future__ import annotations

import queue
import threading
import time

import grpc
import pytest
from fastapi.testclient import TestClient

from roc.app import create_app
from roc.config import Settings
from roc.grpc_service import dict_to_telemetry
from roc.sim.model import SimDrone
from roc.v1 import robot_pb2, robot_pb2_grpc


@pytest.fixture()
def settings(tmp_path, monkeypatch):
    monkeypatch.setenv("ROC_GRPC_BIND", "127.0.0.1:0")
    monkeypatch.setenv("ROC_TRACE_FILE", str(tmp_path / "traces" / "api.jsonl"))
    monkeypatch.setenv("ROC_JWT_SECRET", "test-secret")
    monkeypatch.setenv("ROC_ACK_TIMEOUT_S", "2.0")
    monkeypatch.setenv("ROC_DATA_DIR", str(tmp_path / "data"))
    return Settings()


@pytest.fixture()
def client(settings):
    app = create_app(settings)
    with TestClient(app) as c:
        yield c


def login(client: TestClient, user: str = "operator") -> dict:
    r = client.post("/api/auth/login", json={"username": user, "password": f"{user}-pass"})
    assert r.status_code == 200, r.text
    return {"authorization": f"Bearer {r.json()['access_token']}"}


class FakeBridge(threading.Thread):
    """Synchronous gRPC bridge with a SimDrone, run in a thread for tests."""

    def __init__(self, port: int, robot_id: str = "t-001", rate_hz: float = 20.0):
        super().__init__(daemon=True)
        self.port = port
        self.drone = SimDrone(robot_id)
        self.rate = rate_hz
        self.out: queue.Queue = queue.Queue()
        self.commands: list[robot_pb2.Command] = []
        self.stop_evt = threading.Event()
        self.heartbeat = True

    def _requests(self):
        yield robot_pb2.BridgeMessage(hello=robot_pb2.Hello(robot_id=self.drone.robot_id, kind="test"))
        while not self.stop_evt.is_set():
            try:
                yield self.out.get(timeout=0.05)
            except queue.Empty:
                continue

    def _telemetry_loop(self):
        while not self.stop_evt.is_set():
            self.drone.step(1 / self.rate)
            if self.heartbeat:
                self.out.put(robot_pb2.BridgeMessage(telemetry=dict_to_telemetry(self.drone.telemetry())))
            time.sleep(1 / self.rate)

    def run(self):
        threading.Thread(target=self._telemetry_loop, daemon=True).start()
        with grpc.insecure_channel(f"127.0.0.1:{self.port}") as ch:
            stub = robot_pb2_grpc.RobotLinkStub(ch)
            try:
                for msg in stub.Connect(self._requests()):
                    c = msg.command
                    self.commands.append(c)
                    ack = self.drone.command(c.kind, dict(c.params))
                    self.out.put(
                        robot_pb2.BridgeMessage(
                            ack=robot_pb2.CommandAck(
                                command_id=c.command_id,
                                robot_id=self.drone.robot_id,
                                accepted=ack.accepted,
                                detail=ack.detail,
                                robot_stamp=time.time(),
                            )
                        )
                    )
            except grpc.RpcError:
                pass

    def stop(self):
        self.stop_evt.set()


def wait_for(pred, timeout=5.0, interval=0.02):
    t0 = time.time()
    while time.time() - t0 < timeout:
        if pred():
            return True
        time.sleep(interval)
    return False


@pytest.fixture()
def bridge(client):
    port = client.app.state.grpc_port
    b = FakeBridge(port)
    b.start()
    h = login(client)
    assert wait_for(
        lambda: any(
            r["robot_id"] == "t-001" and r["battery_pct"] is not None
            for r in client.get("/api/robots", headers=h).json()
        )
    )
    yield b
    b.stop()
