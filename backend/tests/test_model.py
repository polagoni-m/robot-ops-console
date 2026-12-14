import pytest

from roc.sim.model import AutoPilot, SimDrone, enu_to_latlon, latlon_to_enu


def fly(d: SimDrone, seconds: float, dt: float = 0.05):
    for _ in range(int(seconds / dt)):
        d.step(dt)


def test_arm_takeoff_goto_land_cycle():
    d = SimDrone("r")
    assert d.command("takeoff", {"alt_m": 5}).accepted is False
    assert d.command("arm", {}).accepted
    assert d.command("takeoff", {"alt_m": 5}).accepted
    fly(d, 4)
    assert d.mode == "HOLD" and d.z == pytest.approx(5, abs=1e-3)
    lat, lon = enu_to_latlon(d.home_lat, d.home_lon, 20, 0)
    assert d.command("goto", {"lat": lat, "lon": lon, "alt_m": 5}).accepted
    fly(d, 6)
    assert d.mode == "HOLD" and d.x == pytest.approx(20, abs=0.3)
    assert d.command("land", {}).accepted
    fly(d, 7)
    assert d.mode == "IDLE" and not d.armed and d.mission_s > 0


def test_geofence_and_low_battery():
    d = SimDrone("r")
    d.battery = 10
    assert d.command("arm", {}).accepted is False
    d.battery = 90
    d.command("arm", {})
    d.command("takeoff", {"alt_m": 2})
    fly(d, 2)
    lat, lon = enu_to_latlon(d.home_lat, d.home_lon, 5000, 0)
    assert d.command("goto", {"lat": lat, "lon": lon}).accepted is False


def test_estop_counts_intervention_when_airborne():
    d = SimDrone("r")
    d.command("arm", {})
    d.command("takeoff", {"alt_m": 3})
    fly(d, 1)
    assert d.command("estop", {}).accepted
    assert d.mode == "ESTOP" and d.interventions == 1 and not d.armed
    assert d.command("arm", {}).accepted is False
    assert d.command("reset", {}).accepted and d.mode == "IDLE"


def test_latlon_roundtrip():
    lat, lon = enu_to_latlon(42.0, -71.0, 123.4, -56.7)
    x, y = latlon_to_enu(42.0, -71.0, lat, lon)
    assert x == pytest.approx(123.4, abs=1e-6) and y == pytest.approx(-56.7, abs=1e-6)


def test_autopilot_flies_and_returns():
    import random

    d = SimDrone("r", battery=100)
    ap = AutoPilot(d, random.Random(1), mean_s_between_interventions=1e9)
    for _ in range(int(120 / 0.1)):
        d.step(0.1)
        ap.tick(0.1)
    assert d.mission_s > 60
