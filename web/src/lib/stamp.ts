/**
 * Decoder for the timestamp strip the backend paints into each WebRTC frame
 * (see backend/roc/webrtc.py): 40 blocks of 16 px, row 0 = bits (MSB first),
 * row 1 = inverted bits used as a validity check.
 */
export const BITS = 40;
export const BLOCK = 16;

/** `lum(x, y)` returns 0..255 luminance of the rendered frame at pixel (x, y). */
export function decodeStamp(lum: (x: number, y: number) => number): number | null {
  let ms = 0;
  for (let i = 0; i < BITS; i++) {
    const cx = i * BLOCK + BLOCK / 2;
    const a = lum(cx, BLOCK / 2) > 127;
    const b = lum(cx, BLOCK + BLOCK / 2) > 127;
    if (a === b) return null;
    ms = ms * 2 + (a ? 1 : 0);
  }
  return ms;
}

/** Recover full unix ms from the 40-bit value using the local clock as reference. */
export function unwrapStamp(ms40: number, nowMs: number): number {
  const span = 2 ** BITS;
  const base = nowMs - (nowMs % span);
  let t = base + ms40;
  if (t > nowMs + span / 2) t -= span;
  return t;
}

export function imageDataLum(img: { data: Uint8ClampedArray; width: number }) {
  return (x: number, y: number) => {
    const i = (Math.round(y) * img.width + Math.round(x)) * 4;
    const d = img.data;
    return 0.299 * d[i] + 0.587 * d[i + 1] + 0.114 * d[i + 2];
  };
}
