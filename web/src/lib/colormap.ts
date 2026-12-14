/** Turbo-like colormap approximation: t in [0,1] -> [r,g,b] in [0,1]. */
export function turbo(t: number): [number, number, number] {
  const x = Math.min(1, Math.max(0, t));
  const r = 0.1357 + x * (4.5974 - x * (42.3277 - x * (130.5887 - x * (150.5666 - x * 58.1375))));
  const g = 0.0914 + x * (2.1856 + x * (4.8052 - x * (14.0195 - x * (4.2109 + x * 2.7747))));
  const b = 0.1067 + x * (12.5925 - x * (60.1097 - x * (109.0745 - x * (88.5066 - x * 26.8183))));
  const c = (v: number) => Math.min(1, Math.max(0, v));
  return [c(r), c(g), c(b)];
}

/** Map heights (metres, sensor frame) to colours; KITTI HDL-64 sits ~1.73 m above ground. */
export function heightColors(points: Float32Array, stride = 4, zMin = -2.0, zMax = 1.5): Float32Array {
  const n = Math.floor(points.length / stride);
  const out = new Float32Array(n * 3);
  for (let i = 0; i < n; i++) {
    const [r, g, b] = turbo((points[i * stride + 2] - zMin) / (zMax - zMin));
    out[i * 3] = r;
    out[i * 3 + 1] = g;
    out[i * 3 + 2] = b;
  }
  return out;
}
