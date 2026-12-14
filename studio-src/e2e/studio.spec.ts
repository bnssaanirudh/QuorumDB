import { writeFileSync } from "node:fs";
import { expect, test } from "@playwright/test";

test("live QuorumDB Studio browser-to-cluster E2E workflow & screenshots", async ({ page }) => {
  const adminToken = process.env.QDB_ADMIN_TOKEN;
  if (!adminToken) {
    test.skip(true, "Set QDB_ADMIN_TOKEN against a running dev_edition.py cluster to run live browser E2E");
    return;
  }

  // 1. Public Website + Docs Search + Evidence Center (/v1/evidence fallback)
  await page.goto("/");
  await expect(page.getByRole("link", { name: /Launch Studio/i })).toBeVisible();
  await expect(page.locator("#evidenceStatusBadge")).toContainText("VERIFIED ARTIFACTS LOADED");
  await expect(page.locator("#explorerBody")).toContainText("etcd 3.7.4");
  await page.locator("#docsSearchInput").fill("RequestId");
  await expect(page.locator("#docsSearchGrid")).toContainText("Consistency & Batch Semantics");

  // 2. Open QuorumDB Studio & inspect honest pre-auth state
  await page.goto("/studio/");
  await expect(page.getByText("Live Cluster Overview")).toBeVisible();

  // 3. Setup Wizard -> Cookie Session Auth + Connection Diagnostics + 8-step Smoke
  await page.getByRole("button", { name: "Setup & Diagnostics" }).click();
  await page.locator("#onboardToken").fill(adminToken);
  await page.getByRole("button", { name: "Verify & Start Session" }).click();
  await expect(page.getByText(/Authenticated as role/)).toBeVisible();

  await page.getByRole("button", { name: /Run Diagnostics/i }).click();
  await expect(page.getByText(/Quorum & Leader Availability/)).toBeVisible();

  await page.getByRole("button", { name: /Run 8-Step Live Verification/i }).click();
  await expect(page.getByText(/DONE in/)).toBeVisible();

  // Verify Live Overview updates immediately with SSE & live telemetry after auth
  await page.getByRole("button", { name: "Overview" }).click();
  await expect(page.getByText("Quorum Healthy")).toBeVisible();
  await expect(page.getByText(/3\/3 reachable/)).toBeVisible();
  await page.screenshot({ path: "../artifacts/studio_overview_live.png", fullPage: false });

  // 4. Reload browser page -> verify cookie session & CSRF token survive reload, then mutate in Data Explorer
  await page.reload();
  await expect(page.getByText("Quorum Healthy")).toBeVisible();
  await page.getByRole("button", { name: "Data Explorer" }).click();
  await page.getByRole("button", { name: "Scan" }).click();
  await expect(page.getByText("onboarding:hello")).toBeVisible();
  await page.getByRole("button", { name: "New", exact: true }).click();
  await page.getByPlaceholder("record:key").fill("e2e:reload_csrf");
  await page.locator("textarea").fill("csrf-survived-reload");
  await page.getByRole("button", { name: /Put \(Replicated Commit\)/i }).click();
  await expect(page.getByText("e2e:reload_csrf")).toBeVisible();
  await page.screenshot({ path: "../artifacts/studio_data_explorer.png", fullPage: false });

  // 5. Query Workbench -> Native Grammar Execution
  await page.getByRole("button", { name: "Query Workbench" }).click();
  await page.getByRole("button", { name: "CLUSTER STATUS" }).click();
  await page.getByRole("button", { name: "Execute" }).click();
  await expect(page.locator("pre").first()).toContainText('"ok": true');

  // 6. Transaction Builder -> Atomic Batch -> Request Inspector
  await page.getByRole("button", { name: "Transaction Builder" }).click();
  await page.getByRole("button", { name: "Commit Atomic Batch" }).click();
  await expect(page.getByText(/PayloadHash:/)).toBeVisible();
  await page.getByRole("button", { name: "Open in Request Inspector" }).click();
  await page.getByRole("button", { name: "Resolve Outcome" }).click();
  await expect(page.getByText(/Transaction already committed atomically/)).toBeVisible();
  await page.screenshot({ path: "../artifacts/studio_resolver.png", fullPage: false });

  // 7. Consensus Topology (React Flow) & Storage Forensics
  await page.getByRole("button", { name: "Cluster & Consensus" }).click();
  await expect(page.getByText("Cluster Topology & Consensus Inspector")).toBeVisible();
  await page.screenshot({ path: "../artifacts/studio_topology.png", fullPage: false });

  // 8. Live Leader Failover E2E inside Browser (when QDB_FAILOVER_TRIGGER_FILE is provided)
  const triggerFile = process.env.QDB_FAILOVER_TRIGGER_FILE;
  if (triggerFile) {
    await page.getByRole("button", { name: "Overview" }).click();
    await expect(page.getByText(/3\/3 reachable/)).toBeVisible();
    writeFileSync(triggerFile, "kill-leader", "utf-8");

    // SSE pushes degraded-but-quorum state (2/3 reachable, 1 Offline, new leader elected)
    await expect(page.getByText(/2\/3 reachable/)).toBeVisible({ timeout: 10_000 });
    await expect(page.getByText(/Offline/)).toBeVisible({ timeout: 10_000 });
    await page.screenshot({ path: "../artifacts/studio_failover_live.png", fullPage: false });

    // Continue writes & reads seamlessly in Data Explorer while 1 node is down
    await page.getByRole("button", { name: "Data Explorer" }).click();
    await page.getByRole("button", { name: "New", exact: true }).click();
    await page.getByPlaceholder("record:key").fill("e2e:post_failover");
    await page.locator("textarea").fill("survived-leader-kill");
    await page.getByRole("button", { name: /Put \(Replicated Commit\)/i }).click();
    await expect(page.getByText("e2e:post_failover")).toBeVisible();
    await expect(page.getByText("e2e:reload_csrf")).toBeVisible();
  }
});
