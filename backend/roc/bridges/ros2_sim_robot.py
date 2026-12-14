"""Small ROS 2 simulated drone (rclpy) used instead of PX4 SITL to keep load low.

Publishes at --rate-hz (default 30):
  /roc/<id_with_underscores>/odom      nav_msgs/Odometry   (ENU, frame "map")
  /roc/<id_with_underscores>/battery   sensor_msgs/BatteryState
  /roc/<id_with_underscores>/status    std_msgs/String     JSON {mode, armed, interventions, uptime_s, mission_s, lat, lon, seq}
Subscribes:
  /roc/<id_with_underscores>/cmd       std_msgs/String     JSON {command_id, kind, params, trace}
Publishes acks on:
  /roc/<id_with_underscores>/cmd_ack   std_msgs/String     JSON {command_id, accepted, detail, robot_stamp, trace}
"""

from __future__ import annotations

import argparse
import json
import math
import time

import rclpy
from nav_msgs.msg import Odometry
from rclpy.node import Node
from rclpy.qos import QoSProfile, ReliabilityPolicy
from sensor_msgs.msg import BatteryState
from std_msgs.msg import String

from ..sim.model import SimDrone


class SimRobotNode(Node):
    def __init__(self, robot_id: str, rate_hz: float):
        super().__init__(f"roc_sim_{robot_id.replace('-', '_')}")
        self.drone = SimDrone(robot_id)
        ns = f"/roc/{robot_id.replace('-', '_')}"
        qos = QoSProfile(depth=10, reliability=ReliabilityPolicy.RELIABLE)
        self.odom_pub = self.create_publisher(Odometry, f"{ns}/odom", qos)
        self.bat_pub = self.create_publisher(BatteryState, f"{ns}/battery", qos)
        self.status_pub = self.create_publisher(String, f"{ns}/status", qos)
        self.ack_pub = self.create_publisher(String, f"{ns}/cmd_ack", qos)
        self.create_subscription(String, f"{ns}/cmd", self.on_cmd, qos)
        self.dt = 1.0 / rate_hz
        self.create_timer(self.dt, self.tick)

    def on_cmd(self, msg: String) -> None:
        c = json.loads(msg.data)
        ack = self.drone.command(c["kind"], c.get("params", {}))
        out = {
            "command_id": c["command_id"],
            "accepted": ack.accepted,
            "detail": ack.detail,
            "robot_stamp": time.time(),
            "trace": c.get("trace", {}),
        }
        self.ack_pub.publish(String(data=json.dumps(out)))

    def tick(self) -> None:
        d = self.drone
        d.step(self.dt)
        t = d.telemetry()
        now = self.get_clock().now().to_msg()
        o = Odometry()
        o.header.stamp = now
        o.header.frame_id = "map"
        o.child_frame_id = "base_link"
        o.pose.pose.position.x, o.pose.pose.position.y, o.pose.pose.position.z = d.x, d.y, d.z
        o.pose.pose.orientation.z = math.sin(d.yaw / 2)
        o.pose.pose.orientation.w = math.cos(d.yaw / 2)
        o.twist.twist.linear.x, o.twist.twist.linear.y, o.twist.twist.linear.z = d.vx, d.vy, d.vz
        self.odom_pub.publish(o)
        b = BatteryState()
        b.header.stamp = now
        b.percentage = float(d.battery / 100.0)
        b.voltage = float(12.6 * (0.8 + 0.2 * d.battery / 100.0))
        b.present = True
        self.bat_pub.publish(b)
        status = {
            k: t[k]
            for k in ("mode", "armed", "interventions", "uptime_s", "mission_s", "lat", "lon", "seq", "status", "stamp")
        }
        self.status_pub.publish(String(data=json.dumps(status)))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--robot-id", default="ros-001")
    ap.add_argument("--rate-hz", type=float, default=30.0)
    a, ros_args = ap.parse_known_args()
    rclpy.init(args=ros_args)
    node = SimRobotNode(a.robot_id, a.rate_hz)
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.try_shutdown()


if __name__ == "__main__":
    main()
