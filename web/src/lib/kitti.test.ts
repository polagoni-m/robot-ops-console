import { describe, expect, it } from "vitest";
import { boxCorners, boxLineVertices, parseKittiBin } from "./kitti";
import { heightColors, turbo } from "./colormap";

describe("kitti", () => {
  it("parses xyzi float32", () => {
    const f = new Float32Array([1, 2, 3, 0.5, 4, 5, 6, 0.25]);
    const p = parseKittiBin(f.buffer);
    expect(Array.from(p.xyz)).toEqual([1, 2, 3, 4, 5, 6]);
    expect(Array.from(p.intensity)).toEqual([0.5, 0.25]);
  });
  it("box corners respect size and yaw", () => {
    const c = boxCorners({ label: "Car", center: [10, 0, 0], size: [4, 2, 1.5], yaw: Math.PI / 2 });
    expect(c).toHaveLength(8);
    // yaw 90deg: length now along y
    const ys = c.map((p) => p[1]);
    expect(Math.max(...ys) - Math.min(...ys)).toBeCloseTo(4);
    const zs = c.map((p) => p[2]);
    expect(Math.max(...zs) - Math.min(...zs)).toBeCloseTo(1.5);
  });
  it("12 edges -> 72 floats", () => {
    expect(boxLineVertices({ label: "x", center: [0, 0, 0], size: [1, 1, 1], yaw: 0 })).toHaveLength(72);
  });
});

describe("colormap", () => {
  it("clamps and returns valid rgb", () => {
    for (const t of [-1, 0, 0.5, 1, 2]) turbo(t).forEach((v) => expect(v >= 0 && v <= 1).toBe(true));
  });
  it("low heights are bluer than high heights", () => {
    const c = heightColors(new Float32Array([0, 0, -2, 0, 0, 0, 1.5, 0]));
    expect(c[2]).toBeGreaterThan(c[5]);
    expect(c[3]).toBeGreaterThan(c[0]);
  });
});
