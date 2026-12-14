"""ROS 2 -> gRPC bridge node (rclpy).

Subscribes to a robot's ROS 2 topics (see ros2_sim_robot.py for the interface), merges
them into roc.v1.Telemetry messages and streams them to the backend over gRPC.
Commands from the backend are published on /roc/<id>/cmd; acks on /roc/<id>/cmd_ack
are forwarded back. Telemetry is forwarded at the rate odometry arrives (capped by
--max-rate-hz).
"""

from __future__ import annotations

import argparse
import json
import math
import queue
import threading
import time

import grpc
import rclpy
from nav_msgs.msg import Odometry
from opentelemetry import trace
from rclpy.node import Node
from rclpy.qos import QoSProfile, ReliabilityPolicy
from sensor_msgs.msg import BatteryState
from std_msgs.msg import String

from ..tracing import extract_ctx, inject_dict, setup_tracing
from ..v1 import robot_pb2, robot_pb2_grpc

_STOP = object()


class Ros2Bridge(Node):
    def __init__(self, robot_id: str, target: str, max_rate_hz: float, trace_file: str | None):
        super().__init__(f"roc_bridge_{robot_id.replace('-', '_')}")
        self.robot_id = robot_id
        self.target = target
        self.min_period = 1.0 / max_rate_hz
        self.tracer = setup_tracing("roc-ros2-bridge", trace_file)
        self.out: queue.Queue = queue.Queue()
        self.status: dict = {}
        self.battery = 100.0
        self.last_sent = 0.0
        self.seq = 0
        self.inflight: dict[str, tuple] = {}
        ns = f"/roc/{robot_id.replace('-', '_')}"
        qos = QoSProfile(depth=10, reliability=ReliabilityPolicy.RELIABLE)
        self.cmd_pub = self.create_publisher(String, f"{ns}/cmd", qos)
        self.create_subscription(Odometry, f"{ns}/odom", self.on_odom, qos)
        self.create_subscription(BatteryState, f"{ns}/battery", self.on_battery, qos)
        self.create_subscription(String, f"{ns}/status", self.on_status, qos)
        self.create_subscription(String, f"{ns}/cmd_ack", self.on_ack, qos)
        self.grpc_thread = threading.Thread(target=self.grpc_loop, daemon=True)
        self.grpc_thread.start()

    # ---------------------------------------------------------------- ROS callbacks
    def on_battery(self, msg: BatteryState) -> None:
        self.battery = float(msg.percentage) * 100.0

    def on_status(self, msg: String) -> None:
        self.status = json.loads(msg.data)

    def on_odom(self, msg: Odometry) -> None:
        now = time.time()
        if now - self.last_sent < self.min_period or not self.status:
            return
        self.last_sent = now
        self.seq += 1
        p, q, v = msg.pose.pose.position, msg.pose.pose.orientation, msg.twist.twist.linear
        s = self.status
        t = robot_pb2.Telemetry(
            robot_id=self.robot_id,
            stamp=now,
            seq=self.seq,
            lat=s.get("lat", 0.0),
            lon=s.get("lon", 0.0),
            alt_m=p.z,
            x_m=p.x,
            y_m=p.y,
            yaw_rad=2 * math.atan2(q.z, q.w),
            vx=v.x,
            vy=v.y,
            vz=v.z,
            battery_pct=self.battery,
            armed=bool(s.get("armed")),
            mode=s.get("mode", "?"),
            status=s.get("status", "OK"),
            interventions=int(s.get("interventions", 0)),
            uptime_s=float(s.get("uptime_s", 0.0)),
            mission_s=float(s.get("mission_s", 0.0)),
        )
        self.out.put(robot_pb2.BridgeMessage(telemetry=t))

    def on_ack(self, msg: String) -> None:
        a = json.loads(msg.data)
        span = self.inflight.pop(a["command_id"], None)
        if span:
            span.set_attribute("command.accepted", a["accepted"])
            span.end()
        self.out.put(
            robot_pb2.BridgeMessage(
                ack=robot_pb2.CommandAck(
                    command_id=a["command_id"],
                    robot_id=self.robot_id,
                    accepted=a["accepted"],
                    detail=a["detail"],
                    robot_stamp=a["robot_stamp"],
                )
            )
        )

    # ---------------------------------------------------------------- gRPC side (own thread)
    def requests(self):
        yield robot_pb2.BridgeMessage(
            hello=robot_pb2.Hello(robot_id=self.robot_id, kind="ros2-bridge", version="0.1.0")
        )
        while True:
            m = self.out.get()
            if m is _STOP:
                return
            yield m

    def grpc_loop(self) -> None:
        while rclpy.ok():
            try:
                with grpc.insecure_channel(self.target) as ch:
                    stub = robot_pb2_grpc.RobotLinkStub(ch)
                    for msg in stub.Connect(self.requests()):
                        if msg.WhichOneof("msg") == "command":
                            self.forward_command(msg.command)
            except grpc.RpcError as e:
                self.get_logger().warning(f"gRPC stream error {e.code()}, retrying in 1 s")
                time.sleep(1.0)

    def forward_command(self, c: robot_pb2.Command) -> None:
        ctx = extract_ctx(dict(c.trace))
        span = self.tracer.start_span(
            "bridge.ros2_roundtrip", context=ctx, attributes={"robot.id": self.robot_id, "command.kind": c.kind}
        )
        self.inflight[c.command_id] = span
        with trace.use_span(span, end_on_exit=False):
            carrier = inject_dict()
        self.cmd_pub.publish(
            String(
                data=json.dumps(
                    {"command_id": c.command_id, "kind": c.kind, "params": dict(c.params), "trace": carrier}
                )
            )
        )


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--robot-id", default="ros-001")
    ap.add_argument("--target", default="127.0.0.1:17051")
    ap.add_argument("--max-rate-hz", type=float, default=20.0)
    ap.add_argument("--trace-file", default="traces/ros2-bridge.jsonl")
    a, ros_args = ap.parse_known_args()
    rclpy.init(args=ros_args)
    node = Ros2Bridge(a.robot_id, a.target, a.max_rate_hz, a.trace_file)
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.out.put(_STOP)
        node.destroy_node()
        rclpy.try_shutdown()


if __name__ == "__main__":
    main()
