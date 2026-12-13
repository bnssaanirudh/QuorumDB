import { describe, expect, it, vi, beforeEach } from "vitest";
import { render, screen, fireEvent } from "@testing-library/react";
import { QueryClient, QueryClientProvider } from "@tanstack/react-query";
import { App } from "../App";
import { DataExplorerView } from "../views/DataExplorerView";
import { TransactionsView } from "../views/TransactionsView";
import { ResolverView } from "../views/ResolverView";
import { gateway } from "../lib/gateway";

beforeEach(() => {
  vi.restoreAllMocks();
  // Minimal EventSource stub for jsdom
  (globalThis as unknown as { EventSource: unknown }).EventSource = class {
    addEventListener() {}
    close() {}
  };
});

describe("QuorumDB Studio UI", () => {
  it("renders honest Unavailable states when gateway is disconnected and supports theme + command palette", () => {
    vi.spyOn(gateway, "authMe").mockResolvedValue({
      ok: true,
      authenticated: false,
      role: "Anonymous",
      auth_mode: "unauthenticated",
    });
    vi.spyOn(gateway, "clusterStatus").mockRejectedValue(new Error("connect ECONNREFUSED"));

    const qc = new QueryClient();
    render(
      <QueryClientProvider client={qc}>
        <App />
      </QueryClientProvider>,
    );

    expect(screen.getByText("Live Cluster Overview")).toBeInTheDocument();
    expect(screen.getByText("DISCONNECTED")).toBeInTheDocument();
    expect(screen.getAllByText("Unavailable").length).toBeGreaterThanOrEqual(3);

    fireEvent.click(screen.getByRole("button", { name: "Toggle color theme" }));
    expect(document.documentElement.classList.contains("dark")).toBe(false);

    fireEvent.keyDown(window, { key: "k", ctrlKey: true });
    expect(screen.getByRole("dialog", { name: "Command Palette" })).toBeInTheDocument();
  });

  it("safely renders XSS-like payloads in Data Explorer without HTML injection", async () => {
    vi.spyOn(gateway, "scan").mockResolvedValue({
      ok: true,
      namespace: "sec",
      count: 1,
      has_more: false,
      next_cursor_b64: null,
      leader_hint: 1,
      entries: [
        {
          key_utf8: "<script>window.__xss=1</script>",
          key_b64: "PHNjcmlwdD53aW5kb3cuX194c3M9MTwvc2NyaXB0Pg==",
          value_utf8: "<img src=x onerror=alert(1)>",
          value_b64: "PGltZyBzcmM9eCBvbmVycm9yPWFsZXJ0KDEpPg==",
          value_bytes: 27,
        },
      ],
    });

    render(<DataExplorerView namespace="sec" onNamespaceChange={() => {}} />);
    fireEvent.click(screen.getByRole("button", { name: "Scan" }));
    expect(await screen.findByText("<script>window.__xss=1</script>")).toBeInTheDocument();
    expect((window as unknown as { __xss?: number }).__xss).toBeUndefined();
  });

  it("submits atomic batch via Transaction Builder and inspects outcome in Resolver", async () => {
    vi.spyOn(gateway, "submitBatch").mockResolvedValue({
      ok: true,
      namespace: "ledger",
      request_id: "tx-abc",
      payload_hash: "deadbeef",
      status: { Committed: { applied_sequence: 42 } },
      latency_ms: 4,
    });
    const inspectSpy = vi.fn();

    render(<TransactionsView namespace="ledger" onInspectRequest={inspectSpy} />);
    fireEvent.click(screen.getByRole("button", { name: "Commit Atomic Batch" }));
    expect(await screen.findByText(/PayloadHash: deadbeef/)).toBeInTheDocument();
    fireEvent.click(screen.getByRole("button", { name: "Open in Request Inspector" }));
    expect(inspectSpy).toHaveBeenCalledWith("tx-abc", "deadbeef");

    vi.spyOn(gateway, "resolveRequest").mockResolvedValue({
      ok: true,
      request_id: "tx-abc",
      payload_hash: "deadbeef",
      status: { Committed: { applied_sequence: 42 } },
      leader_hint: 1,
    });
    render(<ResolverView initialRequestId="tx-abc" initialPayloadHash="deadbeef" />);
    fireEvent.click(screen.getByRole("button", { name: "Resolve Outcome" }));
    expect(await screen.findByText(/Transaction already committed atomically/)).toBeInTheDocument();
  });
});
