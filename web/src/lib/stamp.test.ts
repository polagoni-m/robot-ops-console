import { describe, expect, it } from "vitest";
import { BITS, BLOCK, decodeStamp, unwrapStamp } from "./stamp";

function strip(ms: number) {
  const W = BITS * BLOCK;
  const px = new Uint8Array(W * 2 * BLOCK);
  for (let i = 0; i < BITS; i++) {
    const bit = Math.floor(ms / 2 ** (BITS - 1 - i)) % 2;
    for (let y = 0; y < 2 * BLOCK; y++)
      for (let x = i * BLOCK; x < (i + 1) * BLOCK; x++) px[y * W + x] = (y < BLOCK ? bit : 1 - bit) * 255;
  }
  return (x: number, y: number) => px[y * W + x];
}

describe("decodeStamp", () => {
  it("round-trips a 40-bit timestamp", () => {
    const ms = 1_765_700_000_123 % 2 ** 40;
    expect(decodeStamp(strip(ms))).toBe(ms);
  });
  it("rejects an all-black strip", () => {
    expect(decodeStamp(() => 0)).toBeNull();
  });
  it("unwraps against the local clock", () => {
    const now = 1_765_700_000_500;
    expect(unwrapStamp(now % 2 ** 40 - 80, now)).toBe(now - 80);
  });
});
