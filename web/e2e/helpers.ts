import { expect, type Page } from "@playwright/test";

export async function loginAs(page: Page, user: "operator" | "viewer", hash = "") {
  await page.goto(`/${hash}`);
  await page.getByLabel("username").fill(user);
  await page.getByLabel("password").fill(`${user}-pass`);
  await page.getByRole("button", { name: "Sign in" }).click();
  await expect(page.getByTestId("user")).toContainText(user);
  await expect(page.getByTestId("ws-status")).toHaveText("telemetry live");
}

export async function selectRobot(page: Page, id: string) {
  await expect(page.getByTestId("robot-select").locator(`option[value="${id}"], option:text-is("${id}")`)).toHaveCount(1);
  await page.getByTestId("robot-select").selectOption(id);
  await expect(page.getByTestId("tele-seq")).not.toHaveText("");
}

/** prepare -> confirmation dialog -> confirm -> wait for a new ack of `kind`. */
export async function confirmedCommand(page: Page, button: string, kind: string) {
  await page.getByTestId(button).click();
  await expect(page.getByRole("dialog")).toBeVisible();
  await expect(page.getByTestId("confirm-summary")).toContainText(kind);
  await page.getByTestId("confirm-yes").click();
  await expect(page.getByRole("dialog")).toBeHidden();
  await expect(page.getByTestId("ack")).toHaveAttribute("data-kind", kind);
}
