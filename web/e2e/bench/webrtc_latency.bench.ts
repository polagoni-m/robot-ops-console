import { expect, test } from "@playwright/test";
import { loginAs } from "../helpers";
import { stats, writeResult } from "./util";

test("WebRTC capture-to-render latency", async ({ page }) => {
  const seconds = Number(process.env.RTC_SECONDS ?? 30);
  await loginAs(page, "operator");
  await page.getByTestId("nav-video").click();
  await expect(page.getByTestId("rtc-state")).toHaveText("connected", { timeout: 20_000 });
  await page.waitForTimeout(3000); // let the jitter buffer settle
  await page.evaluate(() => {
    window.__videoLatencies!.length = 0;
    window.__videoDecodeFailures = 0;
  });
  await page.waitForTimeout(seconds * 1000);
  const r = await page.evaluate(async () => {
    const v = document.querySelector("video") as HTMLVideoElement;
    return { lat: [...window.__videoLatencies!], fails: window.__videoDecodeFailures!, w: v.videoWidth, h: v.videoHeight };
  });
  writeResult("webrtc_latency.json", {
    description: "aiortc synthetic 640x360@30fps test pattern with capture time (unix ms) encoded in a 40-bit block strip; browser decodes each rendered frame (requestVideoFrameCallback) and subtracts from Date.now(). Same host, loopback. Includes encode (VP8, software), RTP, jitter buffer, decode, render callback. Excludes camera exposure and display scan-out.",
    source: "synthetic test pattern (no camera)",
    video: `${r.w}x${r.h}`,
    duration_s: seconds,
    frames_decoded: r.lat.length,
    decode_failures: r.fails,
    latency_ms: stats(r.lat),
    time: new Date().toISOString(),
  });
});
