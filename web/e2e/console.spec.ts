import { expect, test } from "@playwright/test";
import { confirmedCommand, loginAs, selectRobot } from "./helpers";

test("login, live telemetry updates, confirmed command gets an ack", async ({ page }) => {
  await loginAs(page, "operator");
  await selectRobot(page, "demo-000");
  const seq1 = Number(await page.getByTestId("tele-seq").textContent());
  await expect.poll(async () => Number(await page.getByTestId("tele-seq").textContent())).toBeGreaterThan(seq1 + 5);
  await expect(page.getByTestId("plot-altitude")).not.toHaveAttribute("data-points", "0");

  // make sure the robot is in a known state, then arm with confirmation
  await page.getByTestId("cmd-estop").click();
  await expect(page.getByTestId("ack")).toHaveAttribute("data-kind", "estop");
  await confirmedCommand(page, "cmd-reset", "reset");
  await expect(page.getByTestId("ack")).toHaveAttribute("data-accepted", "true");
  await confirmedCommand(page, "cmd-arm", "arm");
  await expect(page.getByTestId("ack")).toHaveAttribute("data-accepted", "true");
  await expect(page.getByTestId("tele-mode")).toHaveText("ARMED");
  const rtt = Number(await page.getByTestId("rtt").textContent());
  expect(rtt).toBeGreaterThan(0);
  await expect(page.getByTestId("events")).toContainText("arm");
});

test("cancelling the confirmation dialog sends nothing", async ({ page }) => {
  await loginAs(page, "operator");
  await selectRobot(page, "demo-001");
  await page.getByTestId("cmd-land").click();
  await expect(page.getByRole("dialog")).toBeVisible();
  await page.getByTestId("confirm-no").click();
  await expect(page.getByRole("dialog")).toBeHidden();
  await expect(page.getByTestId("ack")).toHaveCount(0);
});

test("e-stop pre-empts flight and blocks re-arm until reset", async ({ page }) => {
  await loginAs(page, "operator");
  await selectRobot(page, "demo-001");
  await page.getByTestId("cmd-estop").click();
  await expect(page.getByTestId("ack")).toHaveAttribute("data-kind", "estop");
  await confirmedCommand(page, "cmd-reset", "reset");
  await confirmedCommand(page, "cmd-arm", "arm");
  await page.getByLabel("takeoff altitude").fill("30");
  await confirmedCommand(page, "cmd-takeoff", "takeoff");
  await expect(page.getByTestId("ack")).toHaveAttribute("data-accepted", "true");
  await expect(page.getByTestId("tele-mode")).toHaveText("TAKEOFF");
  await page.getByTestId("cmd-estop").click();
  await expect(page.getByTestId("ack")).toHaveAttribute("data-kind", "estop");
  await expect(page.getByTestId("ack")).toHaveAttribute("data-accepted", "true");
  await expect(page.getByTestId("tele-mode")).toHaveText("ESTOP");
  await confirmedCommand(page, "cmd-arm", "arm");
  await expect(page.getByTestId("ack")).toHaveAttribute("data-accepted", "false");
  await confirmedCommand(page, "cmd-reset", "reset");
  await expect(page.getByTestId("tele-mode")).toHaveText("IDLE");
});

test("viewer role can watch but not command", async ({ page }) => {
  await loginAs(page, "viewer");
  await selectRobot(page, "demo-000");
  await expect(page.getByTestId("cmd-arm")).toBeDisabled();
  await expect(page.getByTestId("cmd-estop")).toBeDisabled();
});

test("point cloud viewer renders a KITTI frame with boxes", async ({ page }) => {
  await loginAs(page, "operator");
  await page.getByTestId("nav-pointcloud").click();
  const stats = page.getByTestId("pc-stats");
  await expect.poll(async () => Number(await stats.getAttribute("data-points")), { timeout: 20_000 }).toBeGreaterThan(100_000);
  await expect.poll(async () => Number(await stats.getAttribute("data-boxes"))).toBeGreaterThan(0);
  await expect.poll(async () => Number(await stats.getAttribute("data-fps"))).toBeGreaterThan(0);
});

test("map shows robots with the offline tile fallback", async ({ page }) => {
  await loginAs(page, "operator");
  await page.goto("/#/map?offline=1");
  await expect(page.getByTestId("tile-mode")).toHaveText("offline");
  await expect(page.locator("#map path.leaflet-interactive").first()).toBeVisible();
  expect(await page.locator("#map path.leaflet-interactive").count()).toBeGreaterThanOrEqual(2);
});

test("fleet table and diagnostics bundle download", async ({ page }) => {
  await loginAs(page, "operator");
  await page.getByTestId("nav-fleet").click();
  await expect(page.getByTestId("fleet-row-demo-000")).toBeVisible();
  await expect(page.getByTestId("fleet-health")).toContainText("robots");
  const dl = page.waitForEvent("download");
  await page.getByTestId("diag-demo-000").click();
  const d = await dl;
  expect(d.suggestedFilename()).toMatch(/^diag_demo-000_.*\.zip$/);
});

test("WebRTC video connects and timestamp strip decodes", async ({ page }) => {
  await loginAs(page, "operator");
  await page.getByTestId("nav-video").click();
  await expect(page.getByTestId("rtc-state")).toHaveText("connected", { timeout: 20_000 });
  await expect.poll(async () => Number(await page.getByTestId("video-latency").getAttribute("data-n")), { timeout: 20_000 }).toBeGreaterThan(0);
});
