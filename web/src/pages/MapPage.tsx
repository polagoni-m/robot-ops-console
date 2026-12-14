import L from "leaflet";
import { useEffect, useRef, useState } from "react";
import { useTelemetry } from "../hooks/useTelemetry";

const TILE_URL = import.meta.env.VITE_TILE_URL ?? "https://tile.openstreetmap.org/{z}/{x}/{y}.png";

/** Offline fallback: canvas tiles with a grid and tile coordinates, no network needed. */
const GridLayer = L.GridLayer.extend({
  createTile(coords: L.Coords) {
    const tile = document.createElement("canvas");
    const size = (this as L.GridLayer).getTileSize();
    tile.width = size.x;
    tile.height = size.y;
    const ctx = tile.getContext("2d")!;
    ctx.fillStyle = "#1d2433";
    ctx.fillRect(0, 0, size.x, size.y);
    ctx.strokeStyle = "#33405a";
    ctx.strokeRect(0, 0, size.x, size.y);
    ctx.fillStyle = "#4b5875";
    ctx.font = "11px monospace";
    ctx.fillText(`${coords.z}/${coords.x}/${coords.y}`, 6, 14);
    return tile;
  },
});

const colors: Record<string, string> = { OK: "#66bb6a", DEGRADED: "#ffca28", FAULT: "#ef5350" };

export default function MapPage() {
  const el = useRef<HTMLDivElement>(null);
  const map = useRef<L.Map | null>(null);
  const markers = useRef<Map<string, L.CircleMarker>>(new Map());
  const { robots } = useTelemetry();
  const offlineParam = new URLSearchParams(location.hash.split("?")[1] ?? "").get("offline") === "1";
  const [tiles, setTiles] = useState<"osm" | "offline">(offlineParam || !TILE_URL ? "offline" : "osm");

  useEffect(() => {
    if (!el.current) return;
    const m = L.map(el.current, { zoomControl: true }).setView([42.3398, -71.0892], 14);
    map.current = m;
    let layer: L.Layer;
    if (tiles === "osm") {
      const osm = L.tileLayer(TILE_URL, { maxZoom: 19, attribution: "&copy; OpenStreetMap contributors" });
      let errors = 0;
      osm.on("tileerror", () => {
        if (++errors >= 4) setTiles("offline");
      });
      layer = osm;
    } else {
      layer = new (GridLayer as unknown as new () => L.GridLayer)();
    }
    layer.addTo(m);
    const mk = markers.current;
    return () => {
      m.remove();
      mk.clear();
    };
  }, [tiles]);

  useEffect(() => {
    const m = map.current;
    if (!m) return;
    for (const t of Object.values(robots)) {
      let mk = markers.current.get(t.robot_id);
      if (!mk) {
        mk = L.circleMarker([t.lat, t.lon], { radius: 6, weight: 1, fillOpacity: 0.9 }).addTo(m);
        mk.bindTooltip(t.robot_id);
        markers.current.set(t.robot_id, mk);
      }
      mk.setLatLng([t.lat, t.lon]);
      mk.setStyle({ color: colors[t.status] ?? "#90a4ae", fillColor: colors[t.status] ?? "#90a4ae" });
    }
  }, [robots]);

  return (
    <div>
      <div className="row">
        <span>
          Tiles: <b data-testid="tile-mode">{tiles}</b>
        </span>
        <button onClick={() => setTiles(tiles === "osm" ? "offline" : "osm")}>toggle tiles</button>
        <span data-testid="marker-count">{Object.keys(robots).length}</span> robots
      </div>
      <div id="map" ref={el} data-testid="map" />
    </div>
  );
}
