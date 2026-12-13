import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { LogOut, RefreshCw, ShieldCheck } from "lucide-react";
import { gateway } from "../lib/gateway";
import type { AuthSessionInfo } from "../types/api";

export function AccessAuditView({
  session,
  onSessionChanged,
}: {
  session?: AuthSessionInfo;
  onSessionChanged: () => void;
}) {
  const [token, setToken] = useState("");
  const [msg, setMsg] = useState<string | null>(null);

  const auditQuery = useQuery({
    queryKey: ["audit-events"],
    queryFn: () => gateway.auditEvents(),
    retry: false,
  });

  async function signIn(e: React.FormEvent) {
    e.preventDefault();
    setMsg(null);
    try {
      const res = await gateway.loginSession(token);
      setToken("");
      setMsg(`Cookie session active (role=${res.role}, CSRF token issued).`);
      onSessionChanged();
      auditQuery.refetch();
    } catch (err) {
      setMsg(`Rejected: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async function signOut() {
    await gateway.logoutSession();
    setMsg("Session invalidated.");
    onSessionChanged();
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Access Management &amp; Security Audit Log</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          RBAC permissions (<code className="font-mono">ReadOnly</code>, <code className="font-mono">ReadWrite</code>, <code className="font-mono">Admin</code>, <code className="font-mono">PeerRaft</code>) are enforced authoritatively by <code className="font-mono">quorum-server</code> via constant-time token comparison and mTLS SAN identity binding.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        <form
          onSubmit={signIn}
          className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4"
        >
          <div className="flex items-center justify-between">
            <h2 className="text-base font-semibold flex items-center gap-2">
              <ShieldCheck className="h-4 w-4 text-emerald-500" /> Session Credentials
            </h2>
            <span className="font-mono text-xs rounded border border-slate-300 px-2 py-0.5 dark:border-emerald-950">
              Verified Role: {session?.role ?? "Unknown"}
            </span>
          </div>
          <input
            type="password"
            value={token}
            onChange={(e) => setToken(e.target.value)}
            placeholder="Enter RBAC token (ro-*, rw-*, adm-*)"
            className="w-full rounded-lg border border-slate-300 bg-slate-50 px-3 py-2 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
          />
          <div className="flex gap-2">
            <button
              type="submit"
              className="rounded-lg bg-emerald-600 px-4 py-2 text-xs font-semibold text-white dark:bg-[#5EFF88] dark:text-[#071A0E]"
            >
              Establish Cookie Session
            </button>
            <button
              type="button"
              onClick={signOut}
              className="inline-flex items-center gap-1 rounded-lg border border-slate-300 px-3 py-2 text-xs dark:border-emerald-950"
            >
              <LogOut className="h-3.5 w-3.5" /> Sign Out
            </button>
          </div>
          {msg && <p className="font-mono text-xs text-emerald-600 dark:text-[#5EFF88]">{msg}</p>}
        </form>

        <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714]">
          <h2 className="text-base font-semibold mb-3">Server-Enforced RBAC Capability Matrix</h2>
          <table className="w-full text-left font-mono text-xs">
            <thead className="border-b border-slate-200 text-slate-500 dark:border-emerald-950">
              <tr>
                <th className="py-1.5">Role</th>
                <th className="py-1.5">Permitted RPC / REST Operations</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-200 dark:divide-emerald-950/50">
              <tr><td className="py-2 font-semibold">ReadOnly</td><td className="py-2">GET, SCAN, Request Resolve, Cluster Status</td></tr>
              <tr><td className="py-2 font-semibold">ReadWrite</td><td className="py-2">ReadOnly + PUT, DELETE, Atomic BatchCommit</td></tr>
              <tr><td className="py-2 font-semibold">Admin</td><td className="py-2">ReadWrite + SnapshotExport, /metrics, Audit Log</td></tr>
              <tr><td className="py-2 font-semibold">PeerRaft</td><td className="py-2">Internal AppendEntries / RequestVote / InstallSnapshot (+ SAN check)</td></tr>
            </tbody>
          </table>
        </div>
      </div>

      {/* Audit Events */}
      <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold">Gateway Security Audit Trail (Redacted Tokens)</h2>
          <button
            type="button"
            onClick={() => auditQuery.refetch()}
            className="inline-flex items-center gap-1 rounded border border-slate-300 px-2.5 py-1 text-xs dark:border-emerald-950"
          >
            <RefreshCw className="h-3 w-3" /> Refresh
          </button>
        </div>
        {auditQuery.isError ? (
          <p className="font-mono text-xs text-amber-500">
            Audit stream requires Admin permissions or active session ({(auditQuery.error as Error).message}).
          </p>
        ) : (
          <div className="overflow-x-auto">
            <table className="w-full text-left font-mono text-xs">
              <thead className="border-b border-slate-200 text-slate-500 dark:border-emerald-950">
                <tr>
                  <th className="py-2 pr-3">Time</th>
                  <th className="py-2 pr-3">Action</th>
                  <th className="py-2 pr-3">Role</th>
                  <th className="py-2 pr-3">Outcome</th>
                  <th className="py-2">Detail</th>
                </tr>
              </thead>
              <tbody className="divide-y divide-slate-200 dark:divide-emerald-950/50">
                {(auditQuery.data?.events ?? []).map((ev, i) => (
                  <tr key={i}>
                    <td className="py-1.5 pr-3">{new Date(ev.ts_ms).toLocaleTimeString()}</td>
                    <td className="py-1.5 pr-3">{ev.action}</td>
                    <td className="py-1.5 pr-3">{ev.actor_role}</td>
                    <td className="py-1.5 pr-3">{ev.outcome}</td>
                    <td className="py-1.5">{ev.detail}</td>
                  </tr>
                ))}
                {(auditQuery.data?.events.length ?? 0) === 0 && (
                  <tr>
                    <td colSpan={5} className="py-4 text-center text-slate-500">No gateway audit events recorded in current process lifetime.</td>
                  </tr>
                )}
              </tbody>
            </table>
          </div>
        )}
      </div>
    </div>
  );
}
