export interface Session {
  token: string;
  role: "viewer" | "operator";
  username: string;
}

const KEY = "roc.session";

export function loadSession(): Session | null {
  const s = sessionStorage.getItem(KEY);
  return s ? (JSON.parse(s) as Session) : null;
}

export function saveSession(s: Session | null) {
  if (s) sessionStorage.setItem(KEY, JSON.stringify(s));
  else sessionStorage.removeItem(KEY);
}

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
  }
}

export async function api<T>(path: string, init: RequestInit = {}, token?: string): Promise<T> {
  const headers = new Headers(init.headers);
  if (token) headers.set("authorization", `Bearer ${token}`);
  if (init.body && !headers.has("content-type")) headers.set("content-type", "application/json");
  const r = await fetch(path, { ...init, headers });
  if (!r.ok) {
    let detail = r.statusText;
    try {
      const j = await r.json();
      detail = typeof j.detail === "string" ? j.detail : JSON.stringify(j.detail);
    } catch {
      /* not JSON */
    }
    throw new ApiError(r.status, detail);
  }
  return (await r.json()) as T;
}

export async function login(username: string, password: string): Promise<Session> {
  const j = await api<{ access_token: string; role: Session["role"]; username: string }>("/api/auth/login", {
    method: "POST",
    body: JSON.stringify({ username, password }),
  });
  return { token: j.access_token, role: j.role, username: j.username };
}

function hex(bytes: number) {
  const a = new Uint8Array(bytes);
  crypto.getRandomValues(a);
  return Array.from(a, (b) => b.toString(16).padStart(2, "0")).join("");
}

/** W3C trace context for a browser-side root span. */
export function newTrace() {
  const traceId = hex(16);
  const spanId = hex(8);
  return { traceId, spanId, traceparent: `00-${traceId}-${spanId}-01` };
}

export function reportUiSpan(
  span: {
    trace_id: string;
    span_id: string;
    name: string;
    start_ms: number;
    end_ms: number;
    attributes?: Record<string, string | number | boolean>;
  },
  token: string,
) {
  void fetch("/api/traces/ui", {
    method: "POST",
    headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
    body: JSON.stringify(span),
  }).catch(() => undefined);
}
