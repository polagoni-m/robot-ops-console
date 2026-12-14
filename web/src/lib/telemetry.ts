export interface Telemetry {
  robot_id: string;
  stamp: number;
  seq: number;
  lat: number;
  lon: number;
  alt_m: number;
  x_m: number;
  y_m: number;
  yaw_rad: number;
  vx: number;
  vy: number;
  vz: number;
  battery_pct: number;
  armed: boolean;
  mode: string;
  status: string;
  interventions: number;
  uptime_s: number;
  mission_s: number;
}

export interface History {
  t: number[];
  alt: number[];
  battery: number[];
  speed: number[];
}

export const emptyHistory = (): History => ({ t: [], alt: [], battery: [], speed: [] });

/** Append a sample, dropping samples older than `windowS` seconds. Returns a new object. */
export function appendHistory(h: History, t: Telemetry, windowS = 60): History {
  if (h.t.length && t.stamp <= h.t[h.t.length - 1]) return h;
  const cut = t.stamp - windowS;
  let i = 0;
  while (i < h.t.length && h.t[i] < cut) i++;
  const speed = Math.hypot(t.vx, t.vy, t.vz);
  return {
    t: [...h.t.slice(i), t.stamp],
    alt: [...h.alt.slice(i), t.alt_m],
    battery: [...h.battery.slice(i), t.battery_pct],
    speed: [...h.speed.slice(i), speed],
  };
}

export function healthOf(r: { connected: boolean; heartbeat_age_s: number | null; battery_pct: number | null; mode: string | null }) {
  if (!r.connected || r.heartbeat_age_s === null || r.heartbeat_age_s > 2) return "LOST";
  if (r.mode === "ESTOP") return "ESTOP";
  if ((r.battery_pct ?? 100) < 20) return "LOW_BATT";
  return "OK";
}
