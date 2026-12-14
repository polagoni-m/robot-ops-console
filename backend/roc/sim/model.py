"""Kinematic multirotor model shared by the simulated fleet and the ROS 2 sim robot.

This is a deliberately simple point-mass model (no attitude dynamics): it is enough
to exercise the command state machine, telemetry pipeline and fleet metrics.
"""

from __future__ import annotations

import math
import random
import time
from dataclasses import dataclass, field

EARTH_R = 6_378_137.0

CLIMB_MPS = 2.0
DESCEND_MPS = 1.0
CRUISE_MPS = 5.0
ALT_MIN, ALT_MAX = 1.0, 120.0
GEOFENCE_M = 2000.0

AIRBORNE = {"TAKEOFF", "HOLD", "GOTO", "LANDING"}


def enu_to_latlon(home_lat: float, home_lon: float, x: float, y: float) -> tuple[float, float]:
    """Flat-earth conversion of local east/north metres to lat/lon degrees."""
    lat = home_lat + math.degrees(y / EARTH_R)
    lon = home_lon + math.degrees(x / (EARTH_R * math.cos(math.radians(home_lat))))
    return lat, lon


def latlon_to_enu(home_lat: float, home_lon: float, lat: float, lon: float) -> tuple[float, float]:
    y = math.radians(lat - home_lat) * EARTH_R
    x = math.radians(lon - home_lon) * EARTH_R * math.cos(math.radians(home_lat))
    return x, y


@dataclass
class Ack:
    accepted: bool
    detail: str


@dataclass
class SimDrone:
    robot_id: str
    home_lat: float = 42.3398
    home_lon: float = -71.0892
    x: float = 0.0
    y: float = 0.0
    z: float = 0.0
    yaw: float = 0.0
    vx: float = 0.0
    vy: float = 0.0
    vz: float = 0.0
    battery: float = 100.0
    armed: bool = False
    mode: str = "IDLE"
    target: tuple[float, float, float] | None = None
    interventions: int = 0
    mission_s: float = 0.0
    started: float = field(default_factory=time.time)
    drain_multiplier: float = 1.0
    seq: int = 0

    # ------------------------------------------------------------------ commands
    def command(self, kind: str, params: dict[str, float]) -> Ack:
        if kind == "estop":
            was_airborne = self.mode in AIRBORNE
            self.mode = "ESTOP"
            self.armed = False
            self.target = None
            self.vx = self.vy = self.vz = 0.0
            self.z = 0.0
            if was_airborne:
                self.interventions += 1
            return Ack(True, "e-stop engaged, motors cut")
        if self.mode == "ESTOP" and kind != "reset":
            return Ack(False, "robot is in ESTOP; send reset first")
        if kind == "reset":
            if self.mode != "ESTOP":
                return Ack(False, "reset only valid in ESTOP")
            self.mode = "IDLE"
            return Ack(True, "e-stop cleared")
        if kind == "arm":
            if self.mode not in ("IDLE",):
                return Ack(False, f"cannot arm in {self.mode}")
            if self.battery < 20.0:
                return Ack(False, f"battery too low to arm ({self.battery:.0f}%)")
            self.armed = True
            self.mode = "ARMED"
            return Ack(True, "armed")
        if kind == "takeoff":
            alt = float(params.get("alt_m", 10.0))
            if not (ALT_MIN <= alt <= ALT_MAX):
                return Ack(False, f"alt_m {alt} outside [{ALT_MIN}, {ALT_MAX}]")
            if self.mode != "ARMED":
                return Ack(False, f"takeoff requires ARMED, robot is {self.mode}")
            self.mode = "TAKEOFF"
            self.target = (self.x, self.y, alt)
            return Ack(True, f"taking off to {alt:.1f} m")
        if kind == "goto":
            if self.mode not in ("HOLD", "GOTO"):
                return Ack(False, f"goto requires airborne HOLD/GOTO, robot is {self.mode}")
            lat, lon = float(params["lat"]), float(params["lon"])
            alt = float(params.get("alt_m", self.z))
            x, y = latlon_to_enu(self.home_lat, self.home_lon, lat, lon)
            if math.hypot(x, y) > GEOFENCE_M:
                return Ack(False, "target outside geofence")
            self.mode = "GOTO"
            self.target = (x, y, alt)
            return Ack(True, f"going to {lat:.6f},{lon:.6f}")
        if kind == "land":
            if self.mode not in AIRBORNE:
                return Ack(False, f"land requires airborne, robot is {self.mode}")
            self.mode = "LANDING"
            self.target = (self.x, self.y, 0.0)
            return Ack(True, "landing")
        return Ack(False, f"unknown command {kind}")

    # ------------------------------------------------------------------ physics
    def step(self, dt: float) -> None:
        self.vx = self.vy = self.vz = 0.0
        if self.mode in ("TAKEOFF", "LANDING") and self.target:
            dz = self.target[2] - self.z
            rate = CLIMB_MPS if dz > 0 else DESCEND_MPS
            step = max(-rate * dt, min(rate * dt, dz))
            self.z += step
            self.vz = step / dt if dt > 0 else 0.0
            if abs(self.target[2] - self.z) < 1e-3:
                if self.mode == "TAKEOFF":
                    self.mode = "HOLD"
                else:
                    self.mode = "IDLE"
                    self.armed = False
                    self.target = None
        elif self.mode == "GOTO" and self.target:
            dx, dy, dz = self.target[0] - self.x, self.target[1] - self.y, self.target[2] - self.z
            dist = math.sqrt(dx * dx + dy * dy + dz * dz)
            if dist < 0.2:
                self.mode = "HOLD"
            else:
                s = min(CRUISE_MPS * dt, dist) / dist
                self.x += dx * s
                self.y += dy * s
                self.z += dz * s
                self.vx, self.vy, self.vz = dx * s / dt, dy * s / dt, dz * s / dt
                self.yaw = math.atan2(dy, dx)
        if self.mode in AIRBORNE:
            self.mission_s += dt
            drain = 0.08
        elif self.mode == "CHARGING":
            drain = -1.5
        else:
            drain = 0.004
        self.battery = max(0.0, min(100.0, self.battery - drain * self.drain_multiplier * dt))

    def telemetry(self) -> dict:
        self.seq += 1
        lat, lon = enu_to_latlon(self.home_lat, self.home_lon, self.x, self.y)
        status = "OK"
        if self.mode == "ESTOP":
            status = "FAULT"
        elif self.battery < 20.0:
            status = "DEGRADED"
        return {
            "robot_id": self.robot_id,
            "stamp": time.time(),
            "seq": self.seq,
            "lat": lat,
            "lon": lon,
            "alt_m": self.z,
            "x_m": self.x,
            "y_m": self.y,
            "yaw_rad": self.yaw,
            "vx": self.vx,
            "vy": self.vy,
            "vz": self.vz,
            "battery_pct": self.battery,
            "armed": self.armed,
            "mode": self.mode,
            "status": status,
            "interventions": self.interventions,
            "uptime_s": time.time() - self.started,
            "mission_s": self.mission_s,
        }


class AutoPilot:
    """Autonomous patrol loop used by the simulated fleet (no operator needed).

    Interventions are synthetic: a Poisson process with mean `mean_s_between_interventions`
    seconds of mission time, so MTBI dashboards have something to show.
    """

    def __init__(self, drone: SimDrone, rng: random.Random, mean_s_between_interventions: float = 900.0):
        self.d = drone
        self.rng = rng
        self.rate = 1.0 / mean_s_between_interventions
        self.waypoint_idx = 0
        r = rng.uniform(80, 400)
        phase = rng.uniform(0, 2 * math.pi)
        self.waypoints = [
            (r * math.cos(phase + k * math.pi / 2), r * math.sin(phase + k * math.pi / 2)) for k in range(4)
        ]
        self.paused = False

    def tick(self, dt: float) -> str | None:
        """Advance the mission; returns a log line when something notable happens."""
        d = self.d
        if self.paused or d.mode == "ESTOP":
            return None
        if d.mode in AIRBORNE and self.rng.random() < self.rate * dt:
            d.interventions += 1
            return "operator intervention (synthetic): manual hold requested"
        if d.mode == "IDLE":
            if d.battery < 30.0:
                d.mode = "CHARGING"
                return "battery low on ground, charging"
            self.waypoint_idx = 0
            d.command("arm", {})
            return None
        if d.mode == "CHARGING":
            if d.battery >= 99.0:
                d.mode = "IDLE"
                return "charged"
            return None
        if d.mode == "ARMED":
            d.command("takeoff", {"alt_m": self.rng.uniform(15, 40)})
            return "auto takeoff"
        if d.mode == "HOLD":
            if d.battery < 25.0:
                d.command("goto", _home_params(d))
                d.mode = "GOTO"
                self.waypoint_idx = -1
                return "low battery, returning home"
            if self.waypoint_idx == -1:
                d.command("land", {})
                return "landing at home"
            self.waypoint_idx = (self.waypoint_idx + 1) % len(self.waypoints)
            wx, wy = self.waypoints[self.waypoint_idx]
            lat, lon = enu_to_latlon(d.home_lat, d.home_lon, wx, wy)
            d.command("goto", {"lat": lat, "lon": lon, "alt_m": d.z})
        return None


def _home_params(d: SimDrone) -> dict[str, float]:
    return {"lat": d.home_lat, "lon": d.home_lon, "alt_m": max(d.z, 5.0)}
