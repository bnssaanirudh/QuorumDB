import { defineConfig } from "@playwright/test";

export default defineConfig({
  testDir: "./e2e",
  timeout: 45_000,
  retries: 0,
  use: {
    baseURL: process.env.QDB_BASE_URL ?? "http://127.0.0.1:8090",
    headless: true,
    channel: "chrome",
    viewport: { width: 1440, height: 900 },
  },
});
