import { useMutation } from "@tanstack/react-query";
import { useState } from "react";
import { api, newTrace, reportUiSpan, type Session } from "../lib/api";
import { summarize } from "../lib/stats";

interface Prepared {
  confirm_token: string;
  summary: string;
  expires_in: number;
}
interface Ack {
  command_id: string;
  accepted: boolean;
  detail: string;
  kind: string;
  server_ms: number;
}

const latencies: number[] = [];
declare global {
  interface Window {
    __rocCmdLatencies?: number[];
  }
}
window.__rocCmdLatencies = latencies;

export default function CommandPanel({ session, robotId }: { session: Session; robotId: string }) {
  const [alt, setAlt] = useState(10);
  const [lat, setLat] = useState("");
  const [lon, setLon] = useState("");
  const [pending, setPending] = useState<Prepared | null>(null);
  const [ack, setAck] = useState<(Ack & { rtt_ms: number }) | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [, force] = useState(0);
  const isOperator = session.role === "operator";

  const prepare = useMutation({
    mutationFn: (body: { kind: string; params?: Record<string, number> }) =>
      api<Prepared>("/api/commands", { method: "POST", body: JSON.stringify({ robot_id: robotId, ...body }) }, session.token),
    onSuccess: (p) => {
      setErr(null);
      setPending(p);
    },
    onError: (e) => setErr((e as Error).message),
  });

  async function send(path: string, body: unknown, name: string) {
    const tr = newTrace();
    const t0 = performance.now();
    const wall0 = Date.now(); // wall clock for cross-process span alignment (performance.timeOrigin can drift)
    try {
      const a = await api<Ack>(path, { method: "POST", body: body ? JSON.stringify(body) : undefined, headers: { traceparent: tr.traceparent } }, session.token);
      const t1 = performance.now();
      const rtt = t1 - t0;
      latencies.push(rtt);
      setAck({ ...a, rtt_ms: rtt });
      setErr(null);
      reportUiSpan({ trace_id: tr.traceId, span_id: tr.spanId, name, start_ms: wall0, end_ms: wall0 + (t1 - t0), attributes: { "robot.id": robotId, "command.accepted": a.accepted } }, session.token);
    } catch (e) {
      setErr((e as Error).message);
    }
    force((n) => n + 1);
  }

  const confirm = async () => {
    if (!pending) return;
    const p = pending;
    setPending(null);
    await send("/api/commands/confirm", { confirm_token: p.confirm_token }, "ui.confirm_command");
  };

  const estop = () => send(`/api/robots/${robotId}/estop`, null, "ui.estop");
  const s = summarize(latencies);

  return (
    <div className="card" data-testid="command-panel">
      <h3>Command {robotId}</h3>
      {!isOperator && <p className="error">Viewer role: commands disabled.</p>}
      <div className="row">
        <button disabled={!isOperator} onClick={() => prepare.mutate({ kind: "arm" })} data-testid="cmd-arm">Arm</button>
        <input type="number" value={alt} min={1} max={120} style={{ width: 60 }} onChange={(e) => setAlt(Number(e.target.value))} aria-label="takeoff altitude" />
        <button disabled={!isOperator} onClick={() => prepare.mutate({ kind: "takeoff", params: { alt_m: alt } })} data-testid="cmd-takeoff">Takeoff</button>
        <button disabled={!isOperator} onClick={() => prepare.mutate({ kind: "land" })} data-testid="cmd-land">Land</button>
        <button disabled={!isOperator} onClick={() => prepare.mutate({ kind: "reset" })} data-testid="cmd-reset">Reset</button>
      </div>
      <div className="row">
        <input placeholder="lat" value={lat} onChange={(e) => setLat(e.target.value)} style={{ width: 100 }} aria-label="goto lat" />
        <input placeholder="lon" value={lon} onChange={(e) => setLon(e.target.value)} style={{ width: 100 }} aria-label="goto lon" />
        <button disabled={!isOperator || !lat || !lon} onClick={() => prepare.mutate({ kind: "goto", params: { lat: Number(lat), lon: Number(lon), alt_m: alt } })} data-testid="cmd-goto">Go to</button>
      </div>
      <div className="row">
        <button className="danger" disabled={!isOperator} onClick={estop} data-testid="cmd-estop">E-STOP</button>
        <span style={{ fontSize: 12, color: "#8a94a8" }}>no confirmation, pre-empts queued commands</span>
      </div>
      {ack && (
        <div data-testid="ack" data-accepted={String(ack.accepted)} data-kind={ack.kind} className="mono" style={{ fontSize: 13 }}>
          ack {ack.kind}: <b className={ack.accepted ? "" : "error"}>{ack.accepted ? "ACCEPTED" : "REJECTED"}</b> - {ack.detail}
          <br />
          round trip (click to ack): <span data-testid="rtt">{ack.rtt_ms.toFixed(1)}</span> ms (server {ack.server_ms.toFixed(1)} ms)
        </div>
      )}
      {s.n > 1 && (
        <div className="mono" style={{ fontSize: 12, color: "#8a94a8" }} data-testid="rtt-stats">
          n={s.n} p50={s.p50.toFixed(1)} ms p95={s.p95.toFixed(1)} ms
        </div>
      )}
      {err && <p className="error" data-testid="cmd-error">{err}</p>}
      {pending && (
        <div className="dialog-backdrop">
          <div className="dialog" role="dialog" aria-label="confirm command">
            <h3>Confirm command</h3>
            <p className="mono" data-testid="confirm-summary">{pending.summary}</p>
            <p style={{ fontSize: 12 }}>Token expires in {pending.expires_in}s.</p>
            <div className="row">
              <button className="primary" onClick={confirm} data-testid="confirm-yes">Confirm</button>
              <button onClick={() => setPending(null)} data-testid="confirm-no">Cancel</button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
