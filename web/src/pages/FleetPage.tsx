import { useQuery } from "@tanstack/react-query";
import { api, type Session } from "../lib/api";
import { healthOf } from "../lib/telemetry";

interface Row {
  robot_id: string;
  kind: string;
  connected: boolean;
  heartbeat_age_s: number | null;
  battery_pct: number | null;
  mode: string | null;
  status: string | null;
  uptime_s: number | null;
  mission_s: number;
  interventions: number;
  mtbi_s: number | null;
}
interface Health {
  robots: number;
  online: number;
  heartbeat_lost: number;
  low_battery: number;
  estop: number;
  fleet_mission_s: number;
  fleet_interventions: number;
  fleet_mtbi_s: number | null;
  telemetry_msgs_total: number;
}

const fmt = (v: number | null | undefined, d = 1) => (v === null || v === undefined ? "-" : v.toFixed(d));

async function downloadDiag(token: string, id: string) {
  const r = await fetch(`/api/robots/${id}/diagnostics`, { headers: { authorization: `Bearer ${token}` } });
  if (!r.ok) return alert(`diagnostics failed: ${r.status}`);
  const blob = await r.blob();
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = (r.headers.get("content-disposition") ?? "").split('filename="')[1]?.replace('"', "") || `diag_${id}.zip`;
  a.click();
  URL.revokeObjectURL(a.href);
}

export default function FleetPage({ session }: { session: Session }) {
  const rows = useQuery({ queryKey: ["robots"], queryFn: () => api<Row[]>("/api/robots", {}, session.token), refetchInterval: 1000 });
  const health = useQuery({ queryKey: ["fleet-health"], queryFn: () => api<Health>("/api/fleet/health", {}, session.token), refetchInterval: 1000 });
  const h = health.data;
  return (
    <div>
      {h && (
        <div className="row card mono" data-testid="fleet-health">
          <span>robots {h.robots}</span>
          <span className="badge ok">online {h.online}</span>
          <span className={`badge ${h.heartbeat_lost ? "bad" : "ok"}`}>heartbeat lost {h.heartbeat_lost}</span>
          <span className={`badge ${h.low_battery ? "warn" : "ok"}`}>low battery {h.low_battery}</span>
          <span className={`badge ${h.estop ? "bad" : "ok"}`}>e-stop {h.estop}</span>
          <span>fleet MTBI {h.fleet_mtbi_s ? `${(h.fleet_mtbi_s / 60).toFixed(1)} min` : "-"} (sim)</span>
        </div>
      )}
      <table data-testid="fleet-table">
        <thead>
          <tr>
            <th>robot</th><th>bridge</th><th>health</th><th>hb age s</th><th>battery %</th><th>mode</th><th>uptime s</th><th>mission s</th><th>interventions</th><th>MTBI s</th><th></th>
          </tr>
        </thead>
        <tbody>
          {(rows.data ?? []).map((r) => {
            const hs = healthOf(r);
            return (
              <tr key={r.robot_id} data-testid={`fleet-row-${r.robot_id}`}>
                <td>{r.robot_id}</td>
                <td>{r.kind}</td>
                <td><span className={`badge ${hs === "OK" ? "ok" : hs === "LOW_BATT" ? "warn" : "bad"}`}>{hs}</span></td>
                <td>{fmt(r.heartbeat_age_s, 2)}</td>
                <td>{fmt(r.battery_pct)}</td>
                <td>{r.mode}</td>
                <td>{fmt(r.uptime_s, 0)}</td>
                <td>{fmt(r.mission_s, 0)}</td>
                <td>{r.interventions}</td>
                <td>{fmt(r.mtbi_s, 0)}</td>
                <td>
                  {session.role === "operator" && (
                    <button onClick={() => downloadDiag(session.token, r.robot_id)} data-testid={`diag-${r.robot_id}`}>diagnostics</button>
                  )}
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
