import { expect, test } from "@playwright/test";
import { confirmedCommand, loginAs, selectRobot } from "../helpers";
import { stats, writeResult } from "./util";

// UI click -> ack: in-page time from the Confirm / E-STOP click handler to the parsed ack response.
// Also records Playwright-observed time from click() until the ack is rendered in the DOM.
test("UI command round trip", async ({ page }) => {
  const cycles = Number(process.env.UI_CYCLES ?? 100);
  await loginAs(page, "operator");
  await selectRobot(page, "demo-000");
  await page.getByTestId("cmd-estop").click();
  await confirmedCommand(page, "cmd-reset", "reset");
  await page.evaluate(() => (window.__rocCmdLatencies!.length = 0));
  const domMs: number[] = [];
  for (let i = 0; i < cycles; i++) {
    for (const [btn, kind, confirm] of [["cmd-arm", "arm", true], ["cmd-estop", "estop", false], ["cmd-reset", "reset", true]] as const) {
      if (confirm) {
        await page.getByTestId(btn).click();
        await expect(page.getByRole("dialog")).toBeVisible();
      }
      const before = await page.getByTestId("ack").getAttribute("data-kind").catch(() => null);
      const target = confirm ? page.getByTestId("confirm-yes") : page.getByTestId(btn);
      const t0 = Date.now();
      await target.click();
      await expect(page.getByTestId("ack")).toHaveAttribute("data-kind", kind);
      domMs.push(Date.now() - t0);
      void before;
      await expect(page.getByTestId("ack")).toHaveAttribute("data-accepted", "true");
    }
  }
  const inPage = await page.evaluate(() => window.__rocCmdLatencies!);
  writeResult("ui_command_latency.json", {
    description: "Headless Chromium (Playwright). in_page: confirm/e-stop click handler -> ack HTTP response parsed (performance.now). playwright_observed: click() call -> ack rendered (includes Playwright protocol overhead).",
    commands: inPage.length,
    in_page_ms: stats(inPage),
    playwright_observed_ms: stats(domMs),
    robot: "demo-000 (simulated, no autopilot)",
    time: new Date().toISOString(),
  });
});
