import type {
  AuditEventItem,
  AuthSessionInfo,
  BatchOpItem,
  ClusterStatusPayload,
  ConnectionDiagnoseResult,
  GetRecordResponse,
  RequestResolveResponse,
  ScanResponse,
  SnapshotExportResponse,
  WriteResponse,
} from "../types/api";

class GatewayClient {
  private baseUrl = "";
  private csrfToken: string | null = null;
  private bearerToken: string | null = null;

  configure(opts: { baseUrl?: string; bearerToken?: string | null }) {
    if (opts.baseUrl !== undefined) {
      this.baseUrl = opts.baseUrl.replace(/\/+$/, "");
    }
    if (opts.bearerToken !== undefined) {
      this.bearerToken = opts.bearerToken ? opts.bearerToken.trim() : null;
    }
  }

  getBaseUrl(): string {
    return this.baseUrl;
  }

  hasMemoryToken(): boolean {
    return Boolean(this.bearerToken);
  }

  async req<T>(path: string, init: RequestInit = {}): Promise<T> {
    const headers = new Headers(init.headers);
    if (this.bearerToken) {
      headers.set("Authorization", `Bearer ${this.bearerToken}`);
    }
    if (this.csrfToken && init.method && !["GET", "HEAD", "OPTIONS"].includes(init.method.toUpperCase())) {
      headers.set("X-CSRF-Token", this.csrfToken);
    }
    const res = await fetch(`${this.baseUrl}${path}`, {
      ...init,
      headers,
      credentials: "include",
      cache: "no-store",
    });
    const text = await res.text();
    let body: Record<string, unknown> = {};
    if (text.length > 0) {
      try {
        const parsed: unknown = JSON.parse(text);
        body = typeof parsed === "object" && parsed !== null ? (parsed as Record<string, unknown>) : { data: parsed };
      } catch {
        body = { raw: text };
      }
    }
    if (!res.ok) {
      const errField = body["error"];
      const msg =
        typeof errField === "string"
          ? errField
          : typeof errField === "object" && errField !== null && "message" in errField
            ? String((errField as { message: unknown }).message)
            : `HTTP ${res.status}`;
      throw new Error(msg);
    }
    return body as T;
  }

  async loginSession(token: string): Promise<AuthSessionInfo> {
    const res = await this.req<AuthSessionInfo>("/v1/auth/session", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ token }),
    });
    if (res.csrf_token) {
      this.csrfToken = res.csrf_token;
    }
    // Clear raw secret from JS memory when cookie session succeeded
    this.bearerToken = null;
    return res;
  }

  async logoutSession(): Promise<void> {
    try {
      await this.req("/v1/auth/session", { method: "DELETE" });
    } finally {
      this.csrfToken = null;
      this.bearerToken = null;
    }
  }

  async authMe(): Promise<AuthSessionInfo> {
    const res = await this.req<AuthSessionInfo>("/v1/auth/me");
    if (res.csrf_token) {
      this.csrfToken = res.csrf_token;
    }
    return res;
  }

  clusterStatus(): Promise<ClusterStatusPayload> {
    return this.req("/v1/clusters/default/status");
  }

  diagnoseConnection(endpoints: string[], timeoutMs = 2500): Promise<ConnectionDiagnoseResult> {
    return this.req("/v1/connections/diagnose", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ endpoints, timeout_ms: timeoutMs }),
    });
  }

  namespaces(): Promise<{ ok: boolean; namespaces: string[]; truncated: boolean }> {
    return this.req("/v1/namespaces");
  }

  scan(ns: string, prefix: string, cursorB64: string | null, limit: number): Promise<ScanResponse> {
    const q = new URLSearchParams({ limit: String(limit) });
    if (prefix) q.set("prefix", prefix);
    if (cursorB64) q.set("cursor_b64", cursorB64);
    return this.req(`/v1/kv/${encodeURIComponent(ns)}?${q.toString()}`);
  }

  getRecord(ns: string, key: string): Promise<GetRecordResponse> {
    return this.req(`/v1/kv/${encodeURIComponent(ns)}/${encodeURIComponent(key)}`);
  }

  putRecord(ns: string, key: string, value: string, requestId?: string, valueB64?: string): Promise<WriteResponse> {
    const headers: Record<string, string> = { "Content-Type": "application/json" };
    if (requestId) headers["Idempotency-Key"] = requestId;
    const payload = valueB64 ? { value_b64: valueB64, request_id: requestId } : { value, request_id: requestId };
    return this.req(`/v1/kv/${encodeURIComponent(ns)}/${encodeURIComponent(key)}`, {
      method: "PUT",
      headers,
      body: JSON.stringify(payload),
    });
  }

  deleteRecord(ns: string, key: string, requestId?: string): Promise<WriteResponse> {
    const headers: Record<string, string> = {};
    if (requestId) headers["Idempotency-Key"] = requestId;
    return this.req(`/v1/kv/${encodeURIComponent(ns)}/${encodeURIComponent(key)}`, {
      method: "DELETE",
      headers,
    });
  }

  submitBatch(ns: string, ops: BatchOpItem[], requestId?: string): Promise<WriteResponse> {
    return this.req(`/v1/kv/${encodeURIComponent(ns)}/batch`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        request_id: requestId || undefined,
        ops: ops.map((o) =>
          o.op === "put"
            ? { op: "put", key: o.key, value: o.value }
            : { op: "delete", key: o.key },
        ),
      }),
    });
  }

  resolveRequest(requestId: string, payloadHash: string): Promise<RequestResolveResponse> {
    const q = new URLSearchParams({ request_id: requestId, payload_hash: payloadHash });
    return this.req(`/v1/requests/resolve?${q.toString()}`);
  }

  executeCommand(command: string, namespace: string): Promise<Record<string, unknown>> {
    return this.req("/v1/command", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ command, namespace }),
    });
  }

  exportSnapshot(): Promise<SnapshotExportResponse> {
    return this.req("/v1/snapshots/export", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: "{}",
    });
  }

  auditEvents(): Promise<{ ok: boolean; events: AuditEventItem[] }> {
    return this.req("/v1/audit");
  }

  evidenceSummary(): Promise<{ ok: boolean; available: boolean; data: Record<string, unknown> }> {
    return this.req("/v1/evidence");
  }

  openApiSpec(): Promise<Record<string, unknown>> {
    return this.req("/v1/openapi.json");
  }
}

export const gateway = new GatewayClient();
