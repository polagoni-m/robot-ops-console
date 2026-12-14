import { useEffect, useRef, useState } from "react";
import * as THREE from "three";
import { OrbitControls } from "three/examples/jsm/controls/OrbitControls.js";
import { heightColors } from "../lib/colormap";
import { boxLineVertices, parseKittiBin, type Box3D } from "../lib/kitti";

interface FrameInfo {
  name: string;
  points: number;
  boxes: number;
  source: string;
}

export interface PcStats {
  fps: number;
  renderer: string;
  vendor: string;
  points: number;
  frame: string;
  boxes: number;
  samples: number[];
}
declare global {
  interface Window {
    __pcStats?: PcStats;
  }
}

export default function PointCloudPage() {
  const wrap = useRef<HTMLDivElement>(null);
  const [frames, setFrames] = useState<FrameInfo[]>([]);
  const [idx, setIdx] = useState(0);
  const [playing, setPlaying] = useState(false);
  const [pointSize, setPointSize] = useState(1.5);
  const [stats, setStats] = useState<PcStats | null>(null);
  const sceneRef = useRef<{ scene: THREE.Scene; cloud: THREE.Group; material: THREE.PointsMaterial } | null>(null);
  const bench = new URLSearchParams(location.hash.split("?")[1] ?? "").get("bench") === "1";

  useEffect(() => {
    fetch("/api/pointcloud/frames")
      .then((r) => r.json())
      .then(setFrames)
      .catch(() => setFrames([]));
  }, []);

  // renderer + loop
  useEffect(() => {
    const host = wrap.current;
    if (!host) return;
    const renderer = new THREE.WebGLRenderer({ antialias: false });
    renderer.setPixelRatio(1);
    renderer.setSize(host.clientWidth, host.clientHeight);
    host.appendChild(renderer.domElement);
    const gl = renderer.getContext();
    const dbg = gl.getExtension("WEBGL_debug_renderer_info");
    const rendererName = dbg ? String(gl.getParameter(dbg.UNMASKED_RENDERER_WEBGL)) : String(gl.getParameter(gl.RENDERER));
    const vendor = dbg ? String(gl.getParameter(dbg.UNMASKED_VENDOR_WEBGL)) : String(gl.getParameter(gl.VENDOR));

    const scene = new THREE.Scene();
    scene.background = new THREE.Color("#0b0e14");
    const camera = new THREE.PerspectiveCamera(60, host.clientWidth / host.clientHeight, 0.1, 500);
    camera.up.set(0, 0, 1);
    camera.position.set(-25, -10, 20);
    const controls = new OrbitControls(camera, renderer.domElement);
    controls.target.set(10, 0, 0);
    controls.update();
    const cloud = new THREE.Group();
    scene.add(cloud);
    scene.add(new THREE.AxesHelper(2));
    const material = new THREE.PointsMaterial({ size: 1.5, sizeAttenuation: false, vertexColors: true });
    sceneRef.current = { scene, cloud, material };

    let raf = 0;
    let count = 0;
    let last = performance.now();
    const samples: number[] = [];
    const loop = () => {
      raf = requestAnimationFrame(loop);
      if (bench) {
        const a = performance.now() / 4000;
        camera.position.set(10 + 35 * Math.cos(a), 35 * Math.sin(a), 20);
        camera.lookAt(10, 0, 0);
      } else controls.update();
      renderer.render(scene, camera);
      count++;
      const now = performance.now();
      if (now - last >= 1000) {
        const fps = (count * 1000) / (now - last);
        samples.push(fps);
        count = 0;
        last = now;
        const pts = cloud.children.reduce((n, c) => n + ((c as THREE.Points).isPoints ? (c as THREE.Points).geometry.attributes.position.count : 0), 0);
        const s: PcStats = { fps, renderer: rendererName, vendor, points: pts, frame: cloud.userData.frame ?? "", boxes: cloud.userData.boxes ?? 0, samples: [...samples] };
        window.__pcStats = s;
        setStats(s);
      }
    };
    loop();
    const onResize = () => {
      renderer.setSize(host.clientWidth, host.clientHeight);
      camera.aspect = host.clientWidth / host.clientHeight;
      camera.updateProjectionMatrix();
    };
    window.addEventListener("resize", onResize);
    return () => {
      cancelAnimationFrame(raf);
      window.removeEventListener("resize", onResize);
      renderer.dispose();
      host.removeChild(renderer.domElement);
    };
  }, [bench]);

  // load the selected frame
  useEffect(() => {
    const f = frames[idx];
    const s = sceneRef.current;
    if (!f || !s) return;
    let cancelled = false;
    Promise.all([
      fetch(`/api/pointcloud/frames/${f.name}.bin`).then((r) => r.arrayBuffer()),
      fetch(`/api/pointcloud/frames/${f.name}/boxes`).then((r) => r.json() as Promise<Box3D[]>),
    ]).then(([buf, boxes]) => {
      if (cancelled) return;
      const { xyz, raw } = parseKittiBin(buf);
      s.cloud.children.forEach((c) => {
        (c as THREE.Mesh).geometry?.dispose();
      });
      s.cloud.clear();
      const g = new THREE.BufferGeometry();
      g.setAttribute("position", new THREE.BufferAttribute(xyz, 3));
      g.setAttribute("color", new THREE.BufferAttribute(heightColors(raw), 3));
      s.cloud.add(new THREE.Points(g, s.material));
      const lineMat = new THREE.LineBasicMaterial({ color: 0xffeb3b });
      for (const b of boxes) {
        const lg = new THREE.BufferGeometry();
        lg.setAttribute("position", new THREE.BufferAttribute(boxLineVertices(b), 3));
        s.cloud.add(new THREE.LineSegments(lg, lineMat));
      }
      s.cloud.userData.frame = f.name;
      s.cloud.userData.boxes = boxes.length;
    });
    return () => {
      cancelled = true;
    };
  }, [frames, idx]);

  useEffect(() => {
    if (sceneRef.current) sceneRef.current.material.size = pointSize;
  }, [pointSize]);

  useEffect(() => {
    if (!playing || frames.length < 2) return;
    const id = setInterval(() => setIdx((i) => (i + 1) % frames.length), 500);
    return () => clearInterval(id);
  }, [playing, frames.length]);

  return (
    <div>
      <div className="row">
        <button onClick={() => setPlaying(!playing)} disabled={frames.length < 2}>{playing ? "Pause" : "Play"}</button>
        <select value={idx} onChange={(e) => setIdx(Number(e.target.value))} data-testid="frame-select">
          {frames.map((f, i) => (
            <option key={f.name} value={i}>{f.name}</option>
          ))}
        </select>
        <label>
          point size <input type="range" min={1} max={5} step={0.5} value={pointSize} onChange={(e) => setPointSize(Number(e.target.value))} />
        </label>
        {frames[idx] && <span style={{ fontSize: 12, color: "#8a94a8" }}>boxes: {frames[idx].source}</span>}
      </div>
      <div className="pc-wrap" ref={wrap} data-testid="pc-canvas">
        <div className="overlay mono" data-testid="pc-stats" data-fps={stats?.fps.toFixed(1) ?? ""} data-points={stats?.points ?? 0} data-boxes={stats?.boxes ?? 0}>
          {frames.length === 0 && <div>no frames: run scripts/prepare_kitti.py</div>}
          {stats && (
            <>
              <div>{stats.fps.toFixed(1)} fps | {stats.points.toLocaleString()} pts | {stats.boxes} boxes</div>
              <div>{stats.renderer}</div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
