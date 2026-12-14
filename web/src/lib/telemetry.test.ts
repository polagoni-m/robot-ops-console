import { describe, expect, it } from "vitest";
import { appendHistory, emptyHistory, healthOf, type Telemetry } from "./telemetry";

const t = (stamp: number, alt = 1): Telemetry => ({
  robot_id: "r", stamp, seq: stamp, lat: 0, lon: 0, alt_m: alt, x_m: 0, y_m: 0, yaw_rad: 0,
  vx: 3, vy: 4, vz: 0, battery_pct: 90, armed: true, mode: "HOLD", status: "OK",
  interventions: 0, uptime_s: 1, mission_s: 1,
});

describe("appendHistory", () => {
  it("appends and computes speed", () => {
    const h = appendHistory(emptyHistory(), t(100));
    expect(h.speed[0]).toBe(5);
  });
  it("drops samples outside the window and ignores stale ones", () => {
    let h = emptyHistory();
    for (let s = 0; s <= 100; s += 10) h = appendHistory(h, t(s), 30);
    expect(h.t).toEqual([70, 80, 90, 100]);
    expect(appendHistory(h, t(95))).toBe(h);
  });
});

describe("healthOf", () => {
  it("classifies", () => {
    const base = { connected: true, heartbeat_age_s: 0.1, battery_pct: 80, mode: "HOLD" };
    expect(healthOf(base)).toBe("OK");
    expect(healthOf({ ...base, heartbeat_age_s: 5 })).toBe("LOST");
    expect(healthOf({ ...base, connected: false })).toBe("LOST");
    expect(healthOf({ ...base, mode: "ESTOP" })).toBe("ESTOP");
    expect(healthOf({ ...base, battery_pct: 10 })).toBe("LOW_BATT");
  });
});
