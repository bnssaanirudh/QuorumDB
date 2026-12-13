import { describe, expect, it } from "vitest";
import {
  QuorumAuthError,
  QuorumGatewayClient,
  QuorumUnavailableError,
} from "../src/index.js";

describe("QuorumGatewayClient", () => {
  it("retries transient 503 on idempotent reads and attaches auth header", async () => {
    let calls = 0;
    const mockFetch: typeof fetch = async (input, init) => {
      calls += 1;
      const auth = (init?.headers as Record<string, string>)["Authorization"];
      expect(auth).toBe("Bearer ro-secret");
      if (calls === 1) {
        return new Response(JSON.stringify({ ok: false, error: "quorum unavailable" }), {
          status: 503,
          headers: { "Content-Type": "application/json" },
        });
      }
      return new Response(
        JSON.stringify({
          ok: true,
          found: true,
          namespace: "app",
          key: "user:1",
          value_utf8: "alice",
          value_b64: "YWxpY2U=",
          value_bytes: 5,
        }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };

    const cli = new QuorumGatewayClient({
      baseUrl: "http://127.0.0.1:8090",
      token: "ro-secret",
      maxRetries: 2,
      fetchImpl: mockFetch,
    });
    const res = await cli.get("app", "user:1");
    expect(calls).toBe(2);
    expect(res.found).toBe(true);
    expect(res.value_utf8).toBe("alice");
  });

  it("fails fast on 403 Forbidden without retrying", async () => {
    let calls = 0;
    const mockFetch: typeof fetch = async () => {
      calls += 1;
      return new Response(JSON.stringify({ ok: false, error: "forbidden: insufficient role permissions" }), {
        status: 403,
        headers: { "Content-Type": "application/json" },
      });
    };

    const cli = new QuorumGatewayClient({
      baseUrl: "http://127.0.0.1:8090",
      token: "ro-secret",
      maxRetries: 3,
      fetchImpl: mockFetch,
    });
    await expect(cli.put("app", "k", "v", { requestId: "r-1" })).rejects.toBeInstanceOf(QuorumAuthError);
    expect(calls).toBe(1);
  });

  it("encodes binary bytes to base64 on put and propagates AbortSignal", async () => {
    let capturedBody = "";
    const mockFetch: typeof fetch = async (_u, init) => {
      capturedBody = String(init?.body ?? "");
      return new Response(
        JSON.stringify({ ok: true, namespace: "bin", request_id: "r1", payload_hash: "abc", status: "Committed" }),
        { status: 200, headers: { "Content-Type": "application/json" } },
      );
    };
    const cli = new QuorumGatewayClient({ baseUrl: "http://127.0.0.1:8090", fetchImpl: mockFetch });
    const out = await cli.put("bin", "raw", new Uint8Array([0, 255, 65]), { requestId: "r1" });
    expect(out.ok).toBe(true);
    expect(JSON.parse(capturedBody).value_b64).toBe("AP9B");

    const ctrl = new AbortController();
    ctrl.abort();
    await expect(cli.health({ signal: ctrl.signal })).rejects.toMatchObject({ code: "ABORTED" });
  });

  it("throws QuorumUnavailableError when retries exhaust", async () => {
    const mockFetch: typeof fetch = async () =>
      new Response(JSON.stringify({ ok: false, error: "not_leader" }), { status: 503 });
    const cli = new QuorumGatewayClient({
      baseUrl: "http://127.0.0.1:8090",
      maxRetries: 1,
      fetchImpl: mockFetch,
    });
    await expect(cli.clusterStatus()).rejects.toBeInstanceOf(QuorumUnavailableError);
  });
});
