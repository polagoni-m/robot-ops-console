/** Nearest-rank percentile on a copy of the input (p in [0, 100]). */
export function percentile(values: number[], p: number): number {
  if (values.length === 0) return NaN;
  const s = [...values].sort((a, b) => a - b);
  const rank = Math.ceil((p / 100) * s.length);
  return s[Math.min(s.length - 1, Math.max(0, rank - 1))];
}

export function summarize(values: number[]) {
  return {
    n: values.length,
    p50: percentile(values, 50),
    p95: percentile(values, 95),
    p99: percentile(values, 99),
    min: values.length ? Math.min(...values) : NaN,
    max: values.length ? Math.max(...values) : NaN,
    mean: values.length ? values.reduce((a, b) => a + b, 0) / values.length : NaN,
  };
}

/** Fixed-capacity ring buffer of numeric samples. */
export class Ring {
  private buf: number[] = [];
  constructor(readonly capacity: number) {}
  push(v: number) {
    this.buf.push(v);
    if (this.buf.length > this.capacity) this.buf.shift();
  }
  values() {
    return this.buf;
  }
  get length() {
    return this.buf.length;
  }
}
