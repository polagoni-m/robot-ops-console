import { useEffect, useState } from "react";
import { loadSession, saveSession, type Session } from "./lib/api";
import { TelemetryProvider, useTelemetry } from "./hooks/useTelemetry";
import LoginPage from "./pages/LoginPage";
import TelemetryPage from "./pages/TelemetryPage";
import MapPage from "./pages/MapPage";
import PointCloudPage from "./pages/PointCloudPage";
import VideoPage from "./pages/VideoPage";
import FleetPage from "./pages/FleetPage";
import MissionsPage from "./pages/MissionsPage";

const PAGES = {
  telemetry: "Telemetry & Command",
  map: "Map",
  pointcloud: "Point Cloud",
  video: "Video",
  fleet: "Fleet Health",
  missions: "Missions",
} as const;
type PageKey = keyof typeof PAGES;

function currentPage(): PageKey {
  const h = location.hash.replace(/^#\/?/, "").split("?")[0];
  return (h in PAGES ? h : "telemetry") as PageKey;
}

function LinkBadge() {
  const { connected, frames } = useTelemetry();
  return (
    <span className={`badge ${connected ? "ok" : "bad"}`} data-testid="ws-status" data-frames={frames}>
      {connected ? "telemetry live" : "telemetry offline"}
    </span>
  );
}

export default function App() {
  const [session, setSession] = useState<Session | null>(loadSession());
  const [page, setPage] = useState<PageKey>(currentPage());

  useEffect(() => {
    const on = () => setPage(currentPage());
    window.addEventListener("hashchange", on);
    return () => window.removeEventListener("hashchange", on);
  }, []);

  if (!session)
    return (
      <LoginPage
        onLogin={(s) => {
          saveSession(s);
          setSession(s);
        }}
      />
    );

  return (
    <TelemetryProvider token={session.token}>
      <header className="topbar">
        <strong>Robot Ops Console</strong>
        <nav>
          {(Object.keys(PAGES) as PageKey[]).map((k) => (
            <a key={k} href={`#/${k}`} className={k === page ? "active" : ""} data-testid={`nav-${k}`}>
              {PAGES[k]}
            </a>
          ))}
        </nav>
        <LinkBadge />
        <span className="user" data-testid="user">
          {session.username} ({session.role})
        </span>
        <button
          onClick={() => {
            saveSession(null);
            setSession(null);
          }}
        >
          Log out
        </button>
      </header>
      <main>
        {page === "telemetry" && <TelemetryPage session={session} />}
        {page === "map" && <MapPage />}
        {page === "pointcloud" && <PointCloudPage />}
        {page === "video" && <VideoPage session={session} />}
        {page === "fleet" && <FleetPage session={session} />}
        {page === "missions" && <MissionsPage session={session} />}
      </main>
    </TelemetryProvider>
  );
}
