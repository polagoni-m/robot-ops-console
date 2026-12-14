import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from "react";
import type { Telemetry } from "../lib/telemetry";

export interface FleetEvent {
  type: "event";
  robot_id: string;
  kind: "command" | "ack";
  command_id: string;
  command?: string;
  accepted?: boolean;
  detail?: string;
  stamp: number;
}

interface TelemetryState {
  connected: boolean;
  robots: Record<string, Telemetry>;
  events: FleetEvent[];
  frames: number;
  lastFrameAt: number;
}

const Ctx = createContext<TelemetryState | null>(null);

/** One WebSocket per session; batches arrive at ~20 Hz with only robots that changed. */
export function TelemetryProvider({ token, children }: { token: string; children: ReactNode }) {
  const [state, setState] = useState<TelemetryState>({
    connected: false, robots: {}, events: [], frames: 0, lastFrameAt: 0,
  });
  const retry = useRef(0);

  useEffect(() => {
    let ws: WebSocket | null = null;
    let closed = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const connect = () => {
      const proto = location.protocol === "https:" ? "wss" : "ws";
      ws = new WebSocket(`${proto}://${location.host}/ws/telemetry?token=${encodeURIComponent(token)}`);
      ws.onopen = () => {
        retry.current = 0;
        setState((s) => ({ ...s, connected: true }));
      };
      ws.onmessage = (ev) => {
        const msg = JSON.parse(ev.data);
        if (msg.type === "telemetry") {
          setState((s) => {
            const robots = { ...s.robots };
            for (const t of msg.robots as Telemetry[]) robots[t.robot_id] = t;
            return { ...s, robots, frames: s.frames + 1, lastFrameAt: performance.now() };
          });
        } else if (msg.type === "event") {
          setState((s) => ({ ...s, events: [msg as FleetEvent, ...s.events].slice(0, 50) }));
        }
      };
      ws.onclose = (ev) => {
        setState((s) => ({ ...s, connected: false }));
        // 4401: token rejected or expired; retrying with the same token cannot succeed
        if (!closed && ev.code !== 4401) {
          retry.current = Math.min(retry.current + 1, 5);
          timer = setTimeout(connect, 250 * 2 ** retry.current);
        }
      };
    };
    connect();
    return () => {
      closed = true;
      clearTimeout(timer);
      ws?.close();
    };
  }, [token]);

  return <Ctx.Provider value={state}>{children}</Ctx.Provider>;
}

export function useTelemetry() {
  const v = useContext(Ctx);
  if (!v) throw new Error("useTelemetry outside TelemetryProvider");
  return v;
}
