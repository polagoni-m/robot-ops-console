import { api, ApiError } from "./api";

export interface Mission {
  mission_id: string;
  state: "CREATED" | "ASSIGNED" | "EN_ROUTE" | "LOADED" | "COMPLETED" | "CANCELLED" | "FAILED";
  version: number;
  robot_id: string | null;
  pickup: string;
  dropoff: string;
  priority: number;
  reason: string | null;
  updated_at: number;
}
export interface MissionAlert {
  alert_id: string;
  robot_id: string;
  rule: string;
  severity: "warning" | "critical";
  state: "OPEN" | "CLEARED";
  mission_id: string | null;
  updated_at: number;
}
export interface MissionFeed {
  enabled: boolean;
  connected: boolean;
  caught_up: boolean;
  missions: Mission[];
  alerts: MissionAlert[];
}

const FINISHED = new Set(["COMPLETED", "CANCELLED", "FAILED"]);
export const isFinished = (m: Pick<Mission, "state">) => FINISHED.has(m.state);

/** Active missions first, newest change first within each group. */
export function sortMissions(ms: Mission[]): Mission[] {
  return [...ms].sort((a, b) => Number(isFinished(a)) - Number(isFinished(b)) || b.updated_at - a.updated_at);
}

/** Create a mission and assign it. The key makes a repeated create return the same mission. */
export async function createAndAssign(
  req: { pickup: string; dropoff: string; robot_id: string },
  token: string,
  key: string,
): Promise<Mission> {
  const m = await api<Mission>(
    "/dispatch/v1/missions",
    { method: "POST", headers: { "Idempotency-Key": key }, body: JSON.stringify({ pickup: req.pickup, dropoff: req.dropoff }) },
    token,
  );
  return api<Mission>(
    `/dispatch/v1/missions/${m.mission_id}/assign`,
    { method: "POST", headers: { "If-Match": `"${m.version}"` }, body: JSON.stringify({ robot_id: req.robot_id }) },
    token,
  );
}

/** Cancel based on the version on screen; the server refuses if the mission has moved on. */
export async function cancelMission(m: Mission, token: string): Promise<Mission> {
  try {
    return await api<Mission>(
      `/dispatch/v1/missions/${m.mission_id}/cancel`,
      { method: "POST", headers: { "If-Match": `"${m.version}"` }, body: "{}" },
      token,
    );
  } catch (e) {
    if (e instanceof ApiError && e.status === 412) throw new Error("The mission changed before the cancel arrived. Check it and try again.");
    throw e;
  }
}
