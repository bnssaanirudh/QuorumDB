export interface QuorumClientOptions {
  baseUrl: string;
  token?: string;
  csrfToken?: string;
  useCookieSession?: boolean;
  timeoutMs?: number;
  maxRetries?: number;
  fetchImpl?: typeof fetch;
}

export interface RequestOptions {
  signal?: AbortSignal;
  requestId?: string;
  timeoutMs?: number;
}

export class QuorumError extends Error {
  readonly status: number;
  readonly code: string;
  readonly retryable: boolean;

  constructor(message: string, status = 0, code = "QUORUM_ERROR", retryable = false) {
    super(message);
    this.name = "QuorumError";
    this.status = status;
    this.code = code;
    this.retryable = retryable;
  }
}

export class QuorumAuthError extends QuorumError {
  constructor(message: string, status: number) {
    super(message, status, status === 403 ? "FORBIDDEN" : "UNAUTHORIZED", false);
    this.name = "QuorumAuthError";
  }
}

export class QuorumValidationError extends QuorumError {
  constructor(message: string, status = 400) {
    super(message, status, "VALIDATION_ERROR", false);
    this.name = "QuorumValidationError";
  }
}

export class QuorumConflictError extends QuorumError {
  constructor(message: string) {
    super(message, 409, "CONFLICT", false);
    this.name = "QuorumConflictError";
  }
}

export class QuorumUnavailableError extends QuorumError {
  constructor(message: string, status = 503) {
    super(message, status, "UNAVAILABLE", true);
    this.name = "QuorumUnavailableError";
  }
}

export interface ClusterNodeStatus {
  endpoint: string;
  connected: boolean;
  node_id: number | null;
  role: "Leader" | "Follower" | "Candidate" | null;
  term: number | null;
  commit_index: number | null;
  last_applied: number | null;
  replication_lag: number;
  leader_hint: number | null;
  wal_bytes: number | null;
  sstable_count: number | null;
  metrics: Record<string, number> | null;
  error: string | null;
}

export interface ClusterStatusResponse {
  ok?: boolean;
  leader_id: number | null;
  term: number;
  sample_ts_ms?: number;
  nodes: ClusterNodeStatus[];
}

export interface RecordEntry {
  key_utf8: string | null;
  key_b64: string;
  value_utf8: string | null;
  value_b64: string;
  value_bytes: number;
}

export interface GetRecordResult {
  ok: boolean;
  found: boolean;
  namespace: string;
  key: string;
  value_utf8?: string | null;
  value_b64?: string;
  value_bytes?: number;
  leader_hint?: number | null;
}

export interface ScanPageResult {
  ok: boolean;
  namespace: string;
  count: number;
  has_more: boolean;
  next_cursor_b64: string | null;
  leader_hint: number | null;
  entries: RecordEntry[];
}

export type BatchOp =
  | { op: "put"; key: string; value?: string; value_b64?: string }
  | { op: "delete"; key: string };

export interface WriteOutcome {
  ok: boolean;
  namespace: string;
  request_id: string;
  payload_hash: string;
  status: unknown;
  latency_ms?: number;
}

export interface ResolveOutcome {
  ok: boolean;
  request_id: string;
  status: unknown;
  leader_hint: number | null;
  retention_note?: string;
}

export interface DiagnosticCheck {
  step: string;
  ok: boolean;
  detail: string;
  duration_ms: number;
}

export interface DiagnoseResponse {
  ok: boolean;
  checks: DiagnosticCheck[];
  leader_id?: number | null;
  cluster_id?: string | null;
}

function bytesToBase64(bytes: Uint8Array): string {
  const g = globalThis as {
    Buffer?: { from(input: Uint8Array): { toString(encoding: string): string } };
  };
  if (g.Buffer) {
    return g.Buffer.from(bytes).toString("base64");
  }
  let bin = "";
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i] ?? 0);
  }
  return btoa(bin);
}

export class QuorumGatewayClient {
  private readonly baseUrl: string;
  private token?: string;
  private csrfToken?: string;
  private readonly useCookieSession: boolean;
  private readonly timeoutMs: number;
  private readonly maxRetries: number;
  private readonly fetchImpl: typeof fetch;

  constructor(options: QuorumClientOptions) {
    this.baseUrl = options.baseUrl.replace(/\/+$/, "");
    this.token = options.token;
    this.csrfToken = options.csrfToken;
    this.useCookieSession = options.useCookieSession ?? false;
    this.timeoutMs = options.timeoutMs ?? 5000;
    this.maxRetries = Math.max(0, options.maxRetries ?? 2);
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch;
  }

  setToken(token: string | undefined): void {
    this.token = token;
  }

  setCsrfToken(csrf: string | undefined): void {
    this.csrfToken = csrf;
  }

  private async request<T>(
    method: string,
    path: string,
    body?: unknown,
    opts?: RequestOptions,
    retryableMethod = method === "GET",
  ): Promise<T> {
    const attempts = retryableMethod ? this.maxRetries + 1 : 1;
    let lastError: Error | undefined;

    for (let attempt = 0; attempt < attempts; attempt++) {
      if (opts?.signal?.aborted) {
        throw new QuorumError("Request aborted", 0, "ABORTED", false);
      }

      const headers: Record<string, string> = {};
      if (this.token) {
        headers["Authorization"] = `Bearer ${this.token}`;
      }
      if (this.csrfToken && method !== "GET" && method !== "HEAD") {
        headers["X-CSRF-Token"] = this.csrfToken;
      }
      if (opts?.requestId) {
        headers["Idempotency-Key"] = opts.requestId;
      }
      let serializedBody: string | undefined;
      if (body !== undefined) {
        headers["Content-Type"] = "application/json";
        serializedBody = JSON.stringify(body);
      }

      const timeoutCtrl = new AbortController();
      const timer = setTimeout(() => timeoutCtrl.abort(), opts?.timeoutMs ?? this.timeoutMs);
      const onExternalAbort = () => timeoutCtrl.abort();
      opts?.signal?.addEventListener("abort", onExternalAbort, { once: true });

      try {
        const res = await this.fetchImpl(`${this.baseUrl}${path}`, {
          method,
          headers,
          body: serializedBody,
          credentials: this.useCookieSession ? "include" : "same-origin",
          signal: timeoutCtrl.signal,
        });
        const text = await res.text();
        let parsed: Record<string, unknown> = {};
        if (text.length > 0) {
          try {
            const j: unknown = JSON.parse(text);
            parsed = typeof j === "object" && j !== null ? (j as Record<string, unknown>) : { data: j };
          } catch {
            parsed = { raw: text };
          }
        }

        if (res.ok) {
          return parsed as T;
        }

        const errObj = parsed["error"];
        const errMsg =
          typeof errObj === "string"
            ? errObj
            : typeof errObj === "object" && errObj !== null && "message" in errObj
              ? String((errObj as { message: unknown }).message)
              : `HTTP ${res.status}`;

        if (res.status === 401 || res.status === 403) {
          throw new QuorumAuthError(errMsg, res.status);
        }
        if (res.status === 409) {
          throw new QuorumConflictError(errMsg);
        }
        if (res.status === 400 || res.status === 422) {
          throw new QuorumValidationError(errMsg, res.status);
        }
        if (res.status === 503 || res.status === 504 || res.status === 429) {
          throw new QuorumUnavailableError(errMsg, res.status);
        }
        throw new QuorumError(errMsg, res.status, "HTTP_ERROR", false);
      } catch (err) {
        if (err instanceof QuorumAuthError || err instanceof QuorumValidationError || err instanceof QuorumConflictError) {
          throw err;
        }
        if (opts?.signal?.aborted) {
          throw new QuorumError("Request aborted", 0, "ABORTED", false);
        }
        const wrapped =
          err instanceof QuorumError
            ? err
            : new QuorumUnavailableError(err instanceof Error ? err.message : String(err));
        lastError = wrapped;
        if (attempt + 1 < attempts && wrapped.retryable) {
          await new Promise((r) => setTimeout(r, 80 * (attempt + 1)));
          continue;
        }
        throw wrapped;
      } finally {
        clearTimeout(timer);
        opts?.signal?.removeEventListener("abort", onExternalAbort);
      }
    }

    throw lastError ?? new QuorumUnavailableError("Request exhausted retries");
  }

  health(opts?: RequestOptions): Promise<Record<string, unknown>> {
    return this.request("GET", "/v1/health", undefined, opts, true);
  }

  async loginSession(token: string, opts?: RequestOptions): Promise<{ role: string; csrf_token: string }> {
    const res = await this.request<{ role: string; csrf_token: string }>(
      "POST",
      "/v1/auth/session",
      { token },
      opts,
      false,
    );
    this.csrfToken = res.csrf_token;
    return res;
  }

  logoutSession(opts?: RequestOptions): Promise<{ ok: boolean }> {
    return this.request("DELETE", "/v1/auth/session", undefined, opts, false);
  }

  clusterStatus(opts?: RequestOptions): Promise<ClusterStatusResponse> {
    return this.request("GET", "/v1/clusters/default/status", undefined, opts, true);
  }

  diagnoseConnection(endpoints: string[], timeoutMs = 2500, opts?: RequestOptions): Promise<DiagnoseResponse> {
    return this.request("POST", "/v1/connections/diagnose", { endpoints, timeout_ms: timeoutMs }, opts, false);
  }

  get(namespace: string, key: string, opts?: RequestOptions): Promise<GetRecordResult> {
    return this.request(
      "GET",
      `/v1/kv/${encodeURIComponent(namespace)}/${encodeURIComponent(key)}`,
      undefined,
      opts,
      true,
    );
  }

  put(namespace: string, key: string, value: string | Uint8Array, opts?: RequestOptions): Promise<WriteOutcome> {
    const payload =
      value instanceof Uint8Array
        ? { value_b64: bytesToBase64(value), request_id: opts?.requestId }
        : { value, request_id: opts?.requestId };
    return this.request(
      "PUT",
      `/v1/kv/${encodeURIComponent(namespace)}/${encodeURIComponent(key)}`,
      payload,
      opts,
      Boolean(opts?.requestId),
    );
  }

  delete(namespace: string, key: string, opts?: RequestOptions): Promise<WriteOutcome> {
    return this.request(
      "DELETE",
      `/v1/kv/${encodeURIComponent(namespace)}/${encodeURIComponent(key)}`,
      undefined,
      opts,
      Boolean(opts?.requestId),
    );
  }

  scan(
    namespace: string,
    params?: { prefix?: string; cursorB64?: string; limit?: number },
    opts?: RequestOptions,
  ): Promise<ScanPageResult> {
    const qs = new URLSearchParams();
    if (params?.prefix) qs.set("prefix", params.prefix);
    if (params?.cursorB64) qs.set("cursor_b64", params.cursorB64);
    if (params?.limit !== undefined) qs.set("limit", String(params.limit));
    const q = qs.toString();
    return this.request(
      "GET",
      `/v1/kv/${encodeURIComponent(namespace)}${q ? `?${q}` : ""}`,
      undefined,
      opts,
      true,
    );
  }

  batchCommit(namespace: string, ops: BatchOp[], opts?: RequestOptions): Promise<WriteOutcome> {
    return this.request(
      "POST",
      `/v1/kv/${encodeURIComponent(namespace)}/batch`,
      { request_id: opts?.requestId, ops },
      opts,
      Boolean(opts?.requestId),
    );
  }

  resolveRequest(requestId: string, payloadHash: string, opts?: RequestOptions): Promise<ResolveOutcome> {
    const qs = new URLSearchParams({ payload_hash: payloadHash });
    return this.request(
      "GET",
      `/v1/txn/${encodeURIComponent(requestId)}?${qs.toString()}`,
      undefined,
      opts,
      true,
    );
  }

  executeCommand(command: string, namespace = "default", opts?: RequestOptions): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/command", { command, namespace }, opts, false);
  }

  exportSnapshot(opts?: RequestOptions): Promise<Record<string, unknown>> {
    return this.request("POST", "/v1/snapshots/export", {}, opts, false);
  }
}
