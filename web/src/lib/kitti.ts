export interface Box3D {
  label: string;
  center: [number, number, number]; // velodyne frame, metres (box centre)
  size: [number, number, number]; // length (x), width (y), height (z)
  yaw: number; // rotation about +z, radians
}

/** KITTI velodyne .bin = float32 [x, y, z, reflectance] per point. */
export function parseKittiBin(buf: ArrayBuffer): { xyz: Float32Array; intensity: Float32Array; raw: Float32Array } {
  const raw = new Float32Array(buf);
  const n = Math.floor(raw.length / 4);
  const xyz = new Float32Array(n * 3);
  const intensity = new Float32Array(n);
  for (let i = 0; i < n; i++) {
    xyz[i * 3] = raw[i * 4];
    xyz[i * 3 + 1] = raw[i * 4 + 1];
    xyz[i * 3 + 2] = raw[i * 4 + 2];
    intensity[i] = raw[i * 4 + 3];
  }
  return { xyz, intensity, raw };
}

/** 8 corners: bottom face (z-) counter-clockwise, then top face (z+). */
export function boxCorners(b: Box3D): [number, number, number][] {
  const [l, w, h] = b.size;
  const c = Math.cos(b.yaw);
  const s = Math.sin(b.yaw);
  const local: [number, number][] = [
    [l / 2, w / 2],
    [-l / 2, w / 2],
    [-l / 2, -w / 2],
    [l / 2, -w / 2],
  ];
  const out: [number, number, number][] = [];
  for (const dz of [-h / 2, h / 2]) {
    for (const [x, y] of local) {
      out.push([b.center[0] + c * x - s * y, b.center[1] + s * x + c * y, b.center[2] + dz]);
    }
  }
  return out;
}

export const BOX_EDGES: [number, number][] = [
  [0, 1], [1, 2], [2, 3], [3, 0],
  [4, 5], [5, 6], [6, 7], [7, 4],
  [0, 4], [1, 5], [2, 6], [3, 7],
];

/** Flattened line-segment vertex array (24 vertices * 3) for a box. */
export function boxLineVertices(b: Box3D): Float32Array {
  const c = boxCorners(b);
  const out = new Float32Array(BOX_EDGES.length * 6);
  BOX_EDGES.forEach(([a, z], i) => {
    out.set(c[a], i * 6);
    out.set(c[z], i * 6 + 3);
  });
  return out;
}
