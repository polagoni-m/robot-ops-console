import { useState, type FormEvent } from "react";
import { login, type Session } from "../lib/api";

export default function LoginPage({ onLogin }: { onLogin: (s: Session) => void }) {
  const [username, setUsername] = useState("operator");
  const [password, setPassword] = useState("");
  const [err, setErr] = useState<string | null>(null);

  const submit = async (e: FormEvent) => {
    e.preventDefault();
    setErr(null);
    try {
      onLogin(await login(username, password));
    } catch (ex) {
      setErr((ex as Error).message);
    }
  };

  return (
    <form className="card login" onSubmit={submit}>
      <h3>Robot Ops Console - sign in</h3>
      <input aria-label="username" value={username} onChange={(e) => setUsername(e.target.value)} />
      <input aria-label="password" type="password" value={password} onChange={(e) => setPassword(e.target.value)} />
      <button className="primary" type="submit">
        Sign in
      </button>
      {err && <p className="error">{err}</p>}
      <p style={{ fontSize: 12, color: "#8a94a8" }}>Local demo users: operator / viewer (see README).</p>
    </form>
  );
}
