import { useQuery } from "@tanstack/react-query";
import { useEffect, useState } from "react";
import LivePlot from "../components/LivePlot";
import CommandPanel from "../components/CommandPanel";
import { useTelemetry } from "../hooks/useTelemetry";
import { api, type Session } from "../lib/api";
import { appendHistory, emptyHistory, type History } from "../lib/telemetry";

interface RobotSummary {
  robot_id: string;
  kind: string;
  connected: boolean;
}

export default function TelemetryPage({ session }: { session: Session }) {
  const robots = useQuery({
    queryKey: ["robots"],
    queryFn: () => api<RobotSummary[]>("/api/robots", {}, session.token),
    refetchInterval: 5000,
  });
  const { robots: live, events } = useTelemetry();
  const ids = (robots.data ?? []).map((r) => r.robot_id);
  const [selected, setSelected] = useState<string>("");
  const robotId = selected || ids.find((i) => i.startsWith("demo")) || ids[0] || "";
  const t = live[robotId];
  const [hist, setHist] = useState<History>(emptyHistory());

  useEffect(() => setHist(emptyHistory()), [robotId]);
  useEffect(() => {
    if (t) setHist((h) => appendHistory(h, t, 60));
  }, [t]);

  return (
    <div className="grid">
      <div>
        <div className="row">
          <label>
            Robot{" "}
            <select value={robotId} onChange={(e) => setSelected(e.target.value)} data-testid="robot-select">
              {ids.map((i) => (
                <option key={i}>{i}</option>
              ))}
            </select>
          </label>
          {robots.isLoading && <span>loading robots...</span>}
          {robots.error && <span className="error">{(robots.error as Error).message}</span>}
        </div>
        <div className="card">
          <LivePlot title="altitude" unit="m" color="#4fc3f7" t={hist.t} y={hist.alt} />
          <LivePlot title="battery" unit="%" color="#81c784" t={hist.t} y={hist.battery} />
          <LivePlot title="speed" unit="m/s" color="#ffb74d" t={hist.t} y={hist.speed} />
        </div>
      </div>
      <div>
        {t && (
          <div className="card" data-testid="telemetry-card">
            <h3>Live state</h3>
            <div className="kv mono">
              <span>seq</span><span data-testid="tele-seq">{t.seq}</span>
              <span>mode</span><span data-testid="tele-mode">{t.mode}</span>
              <span>armed</span><span>{String(t.armed)}</span>
              <span>alt</span><span>{t.alt_m.toFixed(2)} m</span>
              <span>battery</span><span>{t.battery_pct.toFixed(1)} %</span>
              <span>position</span><span>{t.lat.toFixed(6)}, {t.lon.toFixed(6)}</span>
              <span>age</span><span>{Math.max(0, Date.now() / 1000 - t.stamp).toFixed(2)} s</span>
            </div>
          </div>
        )}
        {robotId && <CommandPanel session={session} robotId={robotId} />}
        <div className="card">
          <h3>Events</h3>
          <div className="mono" style={{ fontSize: 12, maxHeight: 200, overflow: "auto" }} data-testid="events">
            {events.filter((e) => e.robot_id === robotId).slice(0, 15).map((e, i) => (
              <div key={i}>
                {new Date(e.stamp * 1000).toISOString().slice(11, 23)} {e.kind} {e.command ?? ""} {e.accepted === undefined ? "" : e.accepted ? "ok" : "rejected"} {e.detail ?? ""}
              </div>
            ))}
          </div>
        </div>
      </div>
    </div>
  );
}
