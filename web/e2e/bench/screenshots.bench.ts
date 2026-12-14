import { expect, test } from "@playwright/test";
import path from "node:path";
import { confirmedCommand, loginAs, selectRobot } from "../helpers";
import { IMG } from "./util";

test("README screenshots", async ({ page }) => {
  await loginAs(page, "operator");
  await selectRobot(page, "demo-001");
  await page.getByTestId("cmd-estop").click();
  await confirmedCommand(page, "cmd-reset", "reset");
  await confirmedCommand(page, "cmd-arm", "arm");
  await page.getByLabel("takeoff altitude").fill("25");
  await confirmedCommand(page, "cmd-takeoff", "takeoff");
  await page.waitForTimeout(8000);
  await page.getByTestId("cmd-land").click();
  await page.screenshot({ path: path.join(IMG, "telemetry_confirm.png") });
  await page.getByTestId("confirm-no").click();

  await page.goto("/#/pointcloud");
  await expect.poll(async () => Number(await page.getByTestId("pc-stats").getAttribute("data-points")), { timeout: 30_000 }).toBeGreaterThan(100_000);
  await page.waitForTimeout(1500);
  await page.screenshot({ path: path.join(IMG, "pointcloud.png") });

  await page.goto("/#/map?offline=1");
  await page.waitForTimeout(1500);
  await page.screenshot({ path: path.join(IMG, "map_offline.png") });

  await page.goto("/#/fleet");
  await expect(page.getByTestId("fleet-table")).toBeVisible();
  await page.waitForTimeout(1500);
  await page.screenshot({ path: path.join(IMG, "fleet.png") });

  await page.goto("/#/video");
  await expect(page.getByTestId("rtc-state")).toHaveText("connected", { timeout: 20_000 });
  await page.waitForTimeout(4000);
  await page.screenshot({ path: path.join(IMG, "video.png") });

  if (process.env.GRAFANA_URL) {
    await page.goto(`${process.env.GRAFANA_URL}/d/roc-fleet/robot-ops-fleet-health?orgId=1&kiosk&refresh=5s`);
    await page.waitForTimeout(6000);
    await page.screenshot({ path: path.join(IMG, "grafana.png") });
  }
});
