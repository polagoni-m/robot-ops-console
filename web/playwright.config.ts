import { defineConfig, devices } from "@playwright/test";

// Backend + simulated robots are started by scripts/e2e.sh (or scripts/stack.sh up).
export default defineConfig({
  testDir: "e2e",
  timeout: 60_000,
  retries: 0,
  workers: 1,
  reporter: [["list"], ["json", { outputFile: "test-results/report.json" }]],
  use: {
    baseURL: process.env.ROC_WEB_URL ?? "http://127.0.0.1:17173",
    viewport: { width: 1280, height: 800 },
    launchOptions: { args: ["--enable-unsafe-swiftshader", "--ignore-gpu-blocklist", "--autoplay-policy=no-user-gesture-required"] },
  },
  webServer: {
    command: "npm run preview",
    url: "http://127.0.0.1:17173",
    reuseExistingServer: true,
    timeout: 60_000,
  },
  projects: [
    { name: "e2e", testMatch: /.*\.spec\.ts/, use: { ...devices["Desktop Chrome"], viewport: { width: 1280, height: 800 } } },
    { name: "bench", testMatch: /bench\/.*\.bench\.ts/, timeout: 600_000, use: { ...devices["Desktop Chrome"], viewport: { width: 1280, height: 800 } } },
    { name: "events", testMatch: /events\/.*\.events\.ts/, use: { ...devices["Desktop Chrome"], viewport: { width: 1280, height: 800 } } },
  ],
});
