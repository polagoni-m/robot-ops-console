import { expect, test } from "@playwright/test";
import { loginAs } from "../helpers";
import { stats, writeResult } from "./util";

test("point cloud render fps", async ({ page }) => {
  const seconds = Number(process.env.PC_SECONDS ?? 20);
  await loginAs(page, "operator");
  await page.goto("/#/pointcloud?bench=1");
  const s = page.getByTestId("pc-stats");
  await expect.poll(async () => Number(await s.getAttribute("data-points")), { timeout: 30_000 }).toBeGreaterThan(100_000);
  await page.waitForTimeout(2000);
  await page.evaluate(() => (window.__pcStats!.samples.length = 0));
  await page.waitForTimeout(seconds * 1000);
  const st = await page.evaluate(() => window.__pcStats!);
  const viewport = page.viewportSize();
  const fpsSamples = st.samples.slice(1); // first sample straddles the reset
  writeResult("pointcloud_fps_browser.json", {
    description: "three.js Points (1 draw call, vertex colours by height) + box LineSegments, camera orbiting every frame, requestAnimationFrame-paced; 1 s fps samples",
    browser: "Playwright Chromium headless shell",
    webgl_renderer: st.renderer,
    webgl_vendor: st.vendor,
    viewport,
    frame: st.frame,
    points: st.points,
    boxes: st.boxes,
    fps: stats(fpsSamples),
    time: new Date().toISOString(),
  });
});
