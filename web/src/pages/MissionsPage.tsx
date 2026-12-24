import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { api, type Session } from "../lib/api";
import { cancelMission, createAndAssign, isFinished, sortMissions, type MissionFeed } from "../lib/missions";

export default function MissionsPage({ session }: { session: Session }) {
  const qc = useQueryClient();
  const feed = useQuery({
    queryKey: ["missions"],
    queryFn: () => api<MissionFeed>("/api/missions", {}, session.token),
    refetchInterval: 1000,
  });
  const [form, setForm] = useState({ pickup: "pit-1", dropoff: "crusher-1", robot_id: "" });
  const refresh = () => qc.invalidateQueries({ queryKey: ["missions"] });
  const create = useMutation({
    mutationFn: () => createAndAssign(form, session.token, crypto.randomUUID()),
    onSettled: refresh,
  });
  const cancel = useMutation({
    mutationFn: (m: MissionFeed["missions"][number]) => cancelMission(m, session.token),
    onSettled: refresh,
  });
  const operator = session.role === "operator";
  const error = create.error ?? cancel.error;

  if (!feed.data) return <p>{feed.error ? String(feed.error) : "Loading"}</p>;
  if (!feed.data.enabled) return <p data-testid="missions-disabled">The mission services are not configured (ROC_NATS_URL is empty).</p>;
  const open = feed.data.alerts.filter((a) => a.state === "OPEN");
  return (
    <div>
      <div className="row card">
        <span className={`badge ${feed.data.connected && feed.data.caught_up ? "ok" : "warn"}`} data-testid="feed-status">
          {feed.data.connected ? (feed.data.caught_up ? "event feed live" : "catching up") : "event feed offline"}
        </span>
        <span className={`badge ${open.length ? "bad" : "ok"}`} data-testid="open-alerts">open alerts {open.length}</span>
        {open.slice(0, 10).map((a) => (
          <span key={a.alert_id} className="mono">{a.robot_id}: {a.rule}</span>
        ))}
      </div>
      {operator && (
        <form
          className="row card"
          onSubmit={(e) => {
            e.preventDefault();
            create.mutate();
          }}
        >
          {(["pickup", "dropoff", "robot_id"] as const).map((k) => (
            <label key={k}>
              {k.replace("_id", "")}{" "}
              <input aria-label={k} required value={form[k]} onChange={(e) => setForm({ ...form, [k]: e.target.value })} />
            </label>
          ))}
          <button className="primary" disabled={create.isPending} data-testid="mission-create">Create and assign</button>
        </form>
      )}
      {error && <p className="error" role="alert">{error.message}</p>}
      <table data-testid="missions-table">
        <thead>
          <tr><th>mission</th><th>state</th><th>robot</th><th>route</th><th>version</th><th>reason</th><th></th></tr>
        </thead>
        <tbody>
          {sortMissions(feed.data.missions).slice(0, 200).map((m) => (
            <tr key={m.mission_id} data-testid={`mission-${m.robot_id ?? "none"}`}>
              <td className="mono">{m.mission_id}</td>
              <td><span className={`badge ${m.state === "FAILED" ? "bad" : m.state === "CANCELLED" ? "warn" : "ok"}`}>{m.state}</span></td>
              <td>{m.robot_id ?? "-"}</td>
              <td>{m.pickup} to {m.dropoff}</td>
              <td>{m.version}</td>
              <td>{m.reason ?? ""}</td>
              <td>{operator && !isFinished(m) && <button disabled={cancel.isPending} onClick={() => cancel.mutate(m)}>cancel</button>}</td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}
