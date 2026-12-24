// The Missions page against the running event services (deploy/events/compose.yaml):
//   ROC_API_URL=http://127.0.0.1:18003 ROC_DISPATCH_URL=http://127.0.0.1:18001 \
//   E2E_USERS="$(sed -n 's/^ROC_USERS=//p' ../deploy/events/.env)" npx playwright test --project=events
import { expect, test, type Page } from "@playwright/test";

async function signIn(page: Page, role: "operator" | "viewer") {
  const entry = (process.env.E2E_USERS ?? "").split(",").find((u) => u.endsWith(`:${role}`));
  if (!entry) throw new Error("E2E_USERS is not set");
  const [name, password] = entry.split(":");
  await page.goto("/");
  await page.getByLabel("username").fill(name);
  await page.getByLabel("password").fill(password);
  await page.getByRole("button", { name: /log ?in|sign ?in/i }).click();
  await page.getByRole("link", { name: /missions/i }).or(page.getByRole("button", { name: /missions/i })).click();
}

test("an operator creates, sees and cancels a mission; the view is fed by events", async ({ page }) => {
  await signIn(page, "operator");
  await expect(page.getByTestId("feed-status")).toHaveText("event feed live");
  const robot = `ui-${Date.now().toString(36)}`;
  await page.getByLabel("robot_id").fill(robot);
  await page.getByTestId("mission-create").click();
  const row = page.getByTestId(`mission-${robot}`);
  await expect(row).toContainText("ASSIGNED");
  await row.getByRole("button", { name: "cancel" }).click();
  await expect(row).toContainText("CANCELLED");
  await expect(row).toContainText("cancelled by operator");
});

test("a robot that is busy cannot take a second mission", async ({ page }) => {
  await signIn(page, "operator");
  const robot = `ui-${Date.now().toString(36)}b`;
  await page.getByLabel("robot_id").fill(robot);
  await page.getByTestId("mission-create").click();
  await expect(page.getByTestId(`mission-${robot}`)).toContainText("ASSIGNED");
  await page.getByTestId("mission-create").click();
  await expect(page.getByRole("alert")).toContainText("already has an active mission");
});

test("a viewer can watch but not dispatch", async ({ page }) => {
  await signIn(page, "viewer");
  await expect(page.getByTestId("missions-table")).toBeVisible();
  await expect(page.getByTestId("mission-create")).toHaveCount(0);
});
