import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const HERE = path.dirname(fileURLToPath(import.meta.url));

export const RESULTS = path.resolve(HERE, "../../../results");
export const IMG = path.resolve(HERE, "../../../docs/img");

export function writeResult(name: string, data: unknown) {
  fs.mkdirSync(RESULTS, { recursive: true });
  fs.writeFileSync(path.join(RESULTS, name), JSON.stringify(data, null, 2) + "\n");
}

export function pct(v: number[], p: number) {
  const s = [...v].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.max(0, Math.ceil((p / 100) * s.length) - 1))];
}

export function stats(v: number[]) {
  return { n: v.length, p50: pct(v, 50), p95: pct(v, 95), p99: pct(v, 99), min: Math.min(...v), max: Math.max(...v), mean: v.reduce((a, b) => a + b, 0) / v.length };
}
