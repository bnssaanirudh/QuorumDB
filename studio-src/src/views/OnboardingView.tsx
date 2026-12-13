import { useState } from "react";
import { CheckCircle2, Play, ShieldAlert, Terminal, XCircle } from "lucide-react";
import { gateway } from "../lib/gateway";
import type { ConnectionDiagnoseResult, StudioViewId } from "../types/api";

export function OnboardingView({
  namespace,
  onSignedIn,
  onNavigate,
}: {
  namespace: string;
  onSignedIn: () => void;
  onNavigate: (v: StudioViewId) => void;
}) {
  const [mode, setMode] = useState<"existing" | "local" | "docker">("existing");
  const [endpointsText, setEndpointsText] = useState("127.0.0.1:7101, 127.0.0.1:7102, 127.0.0.1:7103");
  const [tokenInput, setTokenInput] = useState("");
  const [authStatus, setAuthStatus] = useState<string | null>(null);
  const [diag, setDiag] = useState<ConnectionDiagnoseResult | null>(null);
  const [diagErr, setDiagErr] = useState<string | null>(null);
  const [diagBusy, setDiagBusy] = useState(false);

  const [stepStartMs] = useState(() => Date.now());
  const [completedSteps, setCompletedSteps] = useState<Record<number, boolean>>({});
  const [walkthroughOut, setWalkthroughOut] = useState<string>("");

  async function runLogin(e: React.FormEvent) {
    e.preventDefault();
    setAuthStatus(null);
    try {
      const info = await gateway.loginSession(tokenInput);
      setTokenInput(""); // Do not retain raw secret input
      setAuthStatus(`Authenticated as role ${info.role} via HttpOnly session cookie.`);
      setCompletedSteps((s) => ({ ...s, 1: true }));
      onSignedIn();
    } catch (err) {
      setAuthStatus(`Authentication failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async function runDiagnostics() {
    setDiagBusy(true);
    setDiagErr(null);
    try {
      const list = endpointsText
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
      const res = await gateway.diagnoseConnection(list, 2500);
      setDiag(res);
      if (res.ok && res.quorum_available) {
        setCompletedSteps((s) => ({ ...s, 1: true }));
      }
    } catch (err) {
      setDiagErr(err instanceof Error ? err.message : String(err));
    } finally {
      setDiagBusy(false);
    }
  }

  async function runGuidedFirstOps() {
    const t0 = performance.now();
    const lines: string[] = [];
    try {
      const key = "onboarding:hello";
      const rid = `onboard-${Date.now()}`;
      const p1 = await gateway.putRecord(namespace, key, "quorum-verified-v1", rid);
      lines.push(`1. PUT ${namespace}/${key} -> committed (payload_hash=${p1.payload_hash.slice(0, 12)}…)`);
      setCompletedSteps((s) => ({ ...s, 2: true, 3: true }));

      const g1 = await gateway.getRecord(namespace, key);
      lines.push(`2. ReadIndex GET -> found=${g1.found}, value="${g1.value_utf8}"`);
      setCompletedSteps((s) => ({ ...s, 4: true }));

      await gateway.putRecord(namespace, key, "quorum-verified-v2", `${rid}-upd`);
      lines.push(`3. Updated ${key} -> "quorum-verified-v2"`);
      setCompletedSteps((s) => ({ ...s, 5: true }));

      const batch = await gateway.submitBatch(
        namespace,
        [
          { id: "1", op: "put", key: "onboarding:acct_a", value: "900" },
          { id: "2", op: "put", key: "onboarding:acct_b", value: "1100" },
        ],
        `onboard-batch-${Date.now()}`,
      );
      lines.push(`4. Atomic BatchCommit (2 ops) -> req_id=${batch.request_id}`);
      setCompletedSteps((s) => ({ ...s, 6: true }));

      const resolved = await gateway.resolveRequest(batch.request_id, batch.payload_hash);
      lines.push(`5. Request Resolve -> status=${JSON.stringify(resolved.status)}`);
      setCompletedSteps((s) => ({ ...s, 7: true }));

      const status = await gateway.clusterStatus();
      lines.push(`6. Cluster Health -> Leader=Node ${status.leader_id}, Term=${status.term}, Up=${status.nodes.filter((n) => n.connected).length}/${status.nodes.length}`);
      setCompletedSteps((s) => ({ ...s, 8: true }));

      const totalMs = Math.round(performance.now() - t0);
      const sinceOpenSec = Math.round((Date.now() - stepStartMs) / 1000);
      lines.push(`DONE in ${totalMs} ms (${sinceOpenSec}s since opening wizard).`);
      setWalkthroughOut(lines.join("\n"));
    } catch (err) {
      lines.push(`FAILED: ${err instanceof Error ? err.message : String(err)}`);
      setWalkthroughOut(lines.join("\n"));
    }
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Customer Onboarding &amp; Connection Diagnostics</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Start a self-hosted cluster, verify TLS/quorum reachability via SSRF-guarded server probes, sign in safely, and verify your first database operations.
        </p>
      </div>

      {/* Mode Tabs */}
      <div className="flex flex-wrap gap-2">
        {[
          { id: "existing" as const, label: "Connect Existing Cluster" },
          { id: "local" as const, label: "Local Developer Edition CLI" },
          { id: "docker" as const, label: "Self-Hosted Docker Compose" },
        ].map((t) => (
          <button
            key={t.id}
            type="button"
            onClick={() => setMode(t.id)}
            className={`rounded-lg px-3 py-1.5 text-sm border ${
              mode === t.id
                ? "border-emerald-500 bg-emerald-500/15 text-emerald-700 dark:text-[#5EFF88]"
                : "border-slate-300 dark:border-emerald-950"
            }`}
          >
            {t.label}
          </button>
        ))}
      </div>

      {mode === "local" && (
        <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-2">
          <div className="flex items-center gap-2 text-sm font-semibold">
            <Terminal className="h-4 w-4 text-emerald-500" />
            <span>Launch Local 3-Node mTLS + Gateway + Studio</span>
          </div>
          <pre className="rounded-lg bg-slate-900 text-emerald-300 p-3 font-mono text-xs overflow-x-auto">
{`cargo build --release --workspace --locked
python3 scripts/dev_edition.py
# Studio opens on http://127.0.0.1:8090/studio/ with ephemeral RO / RW / ADMIN tokens printed once.`}
          </pre>
        </div>
      )}

      {mode === "docker" && (
        <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-2">
          <div className="flex items-center gap-2 text-sm font-semibold">
            <Terminal className="h-4 w-4 text-emerald-500" />
            <span>Launch Hardened Docker Compose Developer Edition</span>
          </div>
          <pre className="rounded-lg bg-slate-900 text-emerald-300 p-3 font-mono text-xs overflow-x-auto">
{`python3 scripts/gen_dev_certs.py --out-dir infra/certs --env-out infra/.env --nodes 3
docker compose --env-file infra/.env -f infra/docker-compose.yml -f infra/docker-compose.developer-edition.yml up -d --build
# Open http://127.0.0.1:8090/studio/ and paste QUORUM_ADMIN_TOKENS from infra/.env below.`}
          </pre>
        </div>
      )}

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* Authentication & Cookie Session */}
        <form
          onSubmit={runLogin}
          className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4"
        >
          <h2 className="text-base font-semibold">1. Authenticate Session (HttpOnly + CSRF)</h2>
          <p className="text-xs text-slate-500 dark:text-slate-400">
            Tokens are validated against the live cluster via <code className="font-mono">POST /v1/auth/session</code> and stored only in an <code className="font-mono">HttpOnly; SameSite=Strict</code> gateway cookie—never in URLs, localStorage, or sessionStorage.
          </p>
          <div>
            <label htmlFor="onboardToken" className="block text-xs font-medium mb-1">
              RBAC Bearer Token (RO / RW / Admin)
            </label>
            <input
              id="onboardToken"
              type="password"
              required
              autoComplete="off"
              value={tokenInput}
              onChange={(e) => setTokenInput(e.target.value)}
              placeholder="Paste token from dev_edition.py or infra/.env"
              className="w-full rounded-lg border border-slate-300 bg-slate-50 px-3 py-2 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
            />
          </div>
          <div className="flex items-center gap-3">
            <button
              type="submit"
              className="rounded-lg bg-emerald-600 px-4 py-2 text-xs font-semibold text-white hover:bg-emerald-500 dark:bg-[#5EFF88] dark:text-[#071A0E]"
            >
              Verify &amp; Start Session
            </button>
            <button
              type="button"
              onClick={() => onNavigate("access")}
              className="text-xs underline text-slate-500"
            >
              View Role Permissions
            </button>
          </div>
          {authStatus && <p className="font-mono text-xs text-emerald-700 dark:text-[#5EFF88]">{authStatus}</p>}
        </form>

        {/* SSRF-Guarded Connection Diagnostics */}
        <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4">
          <div className="flex items-center justify-between">
            <h2 className="text-base font-semibold">2. Live Connection Diagnostics</h2>
            <span className="inline-flex items-center gap-1 text-[11px] font-mono text-slate-400">
              <ShieldAlert className="h-3.5 w-3.5" /> SSRF Guarded
            </span>
          </div>
          <div>
            <label htmlFor="diagEndpoints" className="block text-xs font-medium mb-1">
              Cluster Node RPC Endpoints (comma-separated host:port)
            </label>
            <input
              id="diagEndpoints"
              value={endpointsText}
              onChange={(e) => setEndpointsText(e.target.value)}
              className="w-full rounded-lg border border-slate-300 bg-slate-50 px-3 py-2 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
            />
          </div>
          <button
            type="button"
            disabled={diagBusy}
            onClick={runDiagnostics}
            className="rounded-lg border border-emerald-600/40 bg-emerald-600/10 px-4 py-2 text-xs font-semibold text-emerald-700 hover:bg-emerald-600/20 dark:border-[#5EFF88]/40 dark:text-[#5EFF88]"
          >
            {diagBusy ? "Probing Cluster…" : "Run Diagnostics (DNS, TCP, TLS, Auth, Quorum)"}
          </button>
          {diagErr && <p className="text-xs text-red-500 font-mono">{diagErr}</p>}
          {diag && (
            <ul className="space-y-1.5 text-xs font-mono">
              {diag.checks.map((c, idx) => (
                <li key={idx} className="flex items-center justify-between rounded border border-slate-200 px-2.5 py-1.5 dark:border-emerald-950">
                  <span className="flex items-center gap-2">
                    {c.ok ? <CheckCircle2 className="h-3.5 w-3.5 text-emerald-500" /> : <XCircle className="h-3.5 w-3.5 text-red-500" />}
                    <span>{c.step}: {c.detail}</span>
                  </span>
                  <span className="text-slate-400">{c.duration_ms} ms</span>
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>

      {/* First Database Operation Guided Runner */}
      <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-base font-semibold">3. Verify First Database Operations (Live Smoke Runner)</h2>
            <p className="text-xs text-slate-500">Executes real Put, ReadIndex Get, Update, Atomic Batch, Request Resolve, and Cluster Status on namespace <code className="font-mono">{namespace}</code>.</p>
          </div>
          <button
            type="button"
            onClick={runGuidedFirstOps}
            className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-2 text-xs font-semibold text-white hover:bg-emerald-500 dark:bg-[#5EFF88] dark:text-[#071A0E]"
          >
            <Play className="h-3.5 w-3.5" /> Run 8-Step Live Verification
          </button>
        </div>

        <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 text-xs">
          {[
            "1. Connect & Auth",
            "2. Namespace Select",
            "3. Create Record",
            "4. ReadIndex Get",
            "5. Update Record",
            "6. Atomic Batch",
            "7. Resolve RequestId",
            "8. Inspect Health",
          ].map((label, i) => (
            <div
              key={label}
              className={`rounded-lg border px-2.5 py-2 font-mono ${
                completedSteps[i + 1]
                  ? "border-emerald-500/50 bg-emerald-500/10 text-emerald-700 dark:text-[#5EFF88]"
                  : "border-slate-200 text-slate-500 dark:border-emerald-950"
              }`}
            >
              {completedSteps[i + 1] ? "✓ " : "○ "}
              {label}
            </div>
          ))}
        </div>

        {walkthroughOut && (
          <pre className="rounded-lg bg-slate-900 text-slate-100 p-3 font-mono text-xs overflow-x-auto whitespace-pre-wrap">
            {walkthroughOut}
          </pre>
        )}
      </div>
    </div>
  );
}
