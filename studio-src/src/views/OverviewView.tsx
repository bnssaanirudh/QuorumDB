import { useMemo, useState } from "react";
import type { ClusterStatusPayload, TelemetryPoint } from "../types/api";

function Sparkline({
  points,
  accessor,
  label,
  unit,
  color = "#5EFF88",
}: {
  points: TelemetryPoint[];
  accessor: (p: TelemetryPoint) => number;
  label: string;
  unit: string;
  color?: string;
}) {
  const vals = points.map(accessor);
  const latest = vals[vals.length - 1];
  const min = vals.length ? Math.min(...vals) : 0;
  const max = vals.length ? Math.max(...vals) : 1;
  const span = Math.max(1, max - min);

  const path = vals
    .map((v, idx) => {
      const x = vals.length <= 1 ? 0 : (idx / (vals.length - 1)) * 280;
      const y = 62 - ((v - min) / span) * 52;
      return `${idx === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(" ");

  return (
    <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714]">
      <div className="flex items-baseline justify-between">
        <span className="text-xs font-medium text-slate-500 dark:text-slate-400">{label}</span>
        <span className="font-mono text-sm font-semibold">
          {latest !== undefined ? `${latest.toLocaleString()} ${unit}` : "Unavailable"}
        </span>
      </div>
      <svg viewBox="0 0 280 70" className="mt-2 h-16 w-full overflow-visible" aria-label={label}>
        {vals.length > 1 ? (
          <path d={path} fill="none" stroke={color} strokeWidth="2" strokeLinecap="round" />
        ) : (
          <text x="4" y="38" className="fill-slate-400 text-[11px] font-mono">
            Awaiting samples…
          </text>
        )}
      </svg>
      <div className="flex justify-between font-mono text-[10px] text-slate-400">
        <span>min {vals.length ? min.toLocaleString() : "—"}</span>
        <span>samples: {vals.length}</span>
        <span>max {vals.length ? max.toLocaleString() : "—"}</span>
      </div>
    </div>
  );
}

export function OverviewView({
  cluster,
  history,
  isStale,
  sseConnected,
}: {
  cluster?: ClusterStatusPayload;
  history: TelemetryPoint[];
  isStale: boolean;
  sseConnected: boolean;
}) {
  const [windowMin, setWindowMin] = useState<5 | 60>(5);

  const windowed = useMemo(() => {
    const cutoff = Date.now() - windowMin * 60_000;
    return history.filter((h) => h.ts_ms >= cutoff);
  }, [history, windowMin]);

  const nodes = cluster?.nodes ?? [];
  const up = nodes.filter((n) => n.connected);
  const leader = nodes.find((n) => n.role === "Leader");
  const majority = Math.floor(nodes.length / 2) + 1;
  const quorumOk = nodes.length > 0 && up.length >= majority && leader !== undefined;

  const leaderCommit = Math.max(0, ...up.map((n) => n.commit_index ?? 0));
  const maxApplied = Math.max(0, ...up.map((n) => n.last_applied ?? 0));
  const maxLag = up.length ? Math.max(...up.map((n) => n.replication_lag)) : null;

  const totalWal = up.length ? up.reduce((s, n) => s + (n.wal_bytes ?? 0), 0) : null;
  const totalSst = up.length ? up.reduce((s, n) => s + (n.sstable_count ?? 0), 0) : null;
  const promAvailable = up.some((n) => n.metrics !== null);
  const totalRaftLog = promAvailable
    ? up.reduce((s, n) => s + (n.metrics?.quorum_raft_log_bytes ?? 0), 0)
    : null;
  const totalCompactions = promAvailable
    ? up.reduce((s, n) => s + (n.metrics?.quorum_compactions_total ?? 0), 0)
    : null;
  const totalLsmCompactions = promAvailable
    ? up.reduce((s, n) => s + (n.metrics?.quorum_lsm_compactions_total ?? 0), 0)
    : null;
  const totalRpcs = promAvailable
    ? up.reduce((s, n) => s + (n.metrics?.quorum_rpc_requests_total ?? 0), 0)
    : null;
  const totalRpcErrors = promAvailable
    ? up.reduce((s, n) => s + (n.metrics?.quorum_rpc_errors_total ?? 0), 0)
    : null;
  const maxCommitLatMs = promAvailable
    ? Math.max(0, ...up.map((n) => n.metrics?.quorum_write_commit_latency_max_ms ?? 0))
    : null;

  const tsLabel = cluster?.sample_ts_ms
    ? new Date(cluster.sample_ts_ms).toLocaleTimeString()
    : "Unavailable";

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Live Cluster Overview</h1>
          <p className="text-sm text-slate-500 dark:text-slate-400">
            Real-time Raft consensus, storage telemetry, and health from connected <code className="font-mono">quorum-server</code> nodes.
          </p>
        </div>
        <div className="flex items-center gap-2 text-xs font-mono">
          <span className="rounded border border-slate-300 px-2.5 py-1 dark:border-emerald-950">
            Updated: {tsLabel} ({sseConnected ? "SSE" : "Poll"})
            {isStale ? " · STALE" : ""}
          </span>
          <button
            type="button"
            onClick={() => setWindowMin(5)}
            className={`rounded px-2.5 py-1 border ${windowMin === 5 ? "border-emerald-500 bg-emerald-500/15 text-emerald-700 dark:text-[#5EFF88]" : "border-slate-300 dark:border-emerald-950"}`}
          >
            5m Buffer
          </button>
          <button
            type="button"
            onClick={() => setWindowMin(60)}
            className={`rounded px-2.5 py-1 border ${windowMin === 60 ? "border-emerald-500 bg-emerald-500/15 text-emerald-700 dark:text-[#5EFF88]" : "border-slate-300 dark:border-emerald-950"}`}
          >
            1h Buffer
          </button>
        </div>
      </div>

      {/* KPI Grid */}
      <div className="grid grid-cols-2 md:grid-cols-4 gap-4">
        <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714]">
          <div className="text-xs text-slate-500 dark:text-slate-400">Quorum Health</div>
          <div className={`mt-1 text-lg font-semibold ${quorumOk ? "text-emerald-600 dark:text-[#5EFF88]" : "text-red-500"}`}>
            {nodes.length === 0 ? "Unavailable" : quorumOk ? "Quorum Healthy" : "Quorum Degraded"}
          </div>
          <div className="mt-1 font-mono text-xs text-slate-400">
            {up.length}/{nodes.length} reachable (need {majority})
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714]">
          <div className="text-xs text-slate-500 dark:text-slate-400">Leader &amp; Raft Term</div>
          <div className="mt-1 font-mono text-lg font-semibold">
            {leader ? `Node ${leader.node_id}` : "No Leader"} · T{cluster?.term ?? "—"}
          </div>
          <div className="mt-1 font-mono text-xs text-slate-400">
            Commit {leaderCommit} / Applied {maxApplied}
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714]">
          <div className="text-xs text-slate-500 dark:text-slate-400">Max Follower Lag / WAL</div>
          <div className="mt-1 font-mono text-lg font-semibold">
            {maxLag !== null ? `${maxLag} entries` : "Unavailable"}
          </div>
          <div className="mt-1 font-mono text-xs text-slate-400">
            WAL: {totalWal !== null ? `${(totalWal / 1024).toFixed(1)} KiB` : "Unavailable"} · SSTs: {totalSst ?? "Unavailable"}
          </div>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714]">
          <div className="text-xs text-slate-500 dark:text-slate-400">Raft Log &amp; Compaction</div>
          <div className="mt-1 font-mono text-lg font-semibold">
            {totalRaftLog !== null ? `${(totalRaftLog / 1024).toFixed(1)} KiB` : "Admin Token Required"}
          </div>
          <div className="mt-1 font-mono text-xs text-slate-400">
            Compactions: {totalCompactions !== null ? `${totalCompactions} Raft · ${totalLsmCompactions ?? 0} LSM` : "Unavailable"}
            {totalRpcs !== null ? ` · RPCs ${totalRpcs} (errs ${totalRpcErrors ?? 0}, max ${maxCommitLatMs ?? 0}ms)` : ""}
          </div>
        </div>
      </div>

      {/* Live Telemetry Sparklines */}
      <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
        <Sparkline points={windowed} accessor={(p) => p.commit_index} label="Commit Index Progress" unit="idx" />
        <Sparkline points={windowed} accessor={(p) => Math.round(p.wal_bytes / 1024)} label="Cluster WAL Footprint" unit="KiB" color="#38bdf8" />
        <Sparkline points={windowed} accessor={(p) => Math.round(p.raft_log_bytes / 1024)} label="Retained Raft Log Bytes" unit="KiB" color="#a78bfa" />
      </div>

      <p className="text-xs text-slate-500 dark:text-slate-400">
        Telemetry retention note: charts plot live SSE/poll samples captured during this active Studio session (last {windowMin}m). Long-term TSDB retention requires external Prometheus + Grafana (<code className="font-mono">infra/observability/</code>).
      </p>

      {/* Node Matrix */}
      <div className="rounded-xl border border-slate-200 bg-white overflow-x-auto dark:border-emerald-950/80 dark:bg-[#111714]">
        <table className="w-full text-left text-sm">
          <thead className="border-b border-slate-200 text-xs uppercase text-slate-500 dark:border-emerald-950">
            <tr>
              <th className="px-4 py-3">Node</th>
              <th className="px-4 py-3">Endpoint</th>
              <th className="px-4 py-3">Status</th>
              <th className="px-4 py-3">Role / Term</th>
              <th className="px-4 py-3">Commit / Applied</th>
              <th className="px-4 py-3">Lag</th>
              <th className="px-4 py-3">WAL / SSTables</th>
              <th className="px-4 py-3">Snapshot Index</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-200 font-mono text-xs dark:divide-emerald-950/50">
            {nodes.map((n) => (
              <tr key={n.endpoint}>
                <td className="px-4 py-3 font-semibold">{n.node_id !== null ? `node-${n.node_id}` : "—"}</td>
                <td className="px-4 py-3">{n.endpoint}</td>
                <td className="px-4 py-3">
                  <span className={n.connected ? "text-emerald-600 dark:text-[#5EFF88]" : "text-red-500"}>
                    {n.connected ? "Online" : `Offline (${n.error ?? "unreachable"})`}
                  </span>
                </td>
                <td className="px-4 py-3">{n.role ?? "—"} / {n.term ?? "—"}</td>
                <td className="px-4 py-3">{n.commit_index ?? "—"} / {n.last_applied ?? "—"}</td>
                <td className="px-4 py-3">{n.connected ? n.replication_lag : "—"}</td>
                <td className="px-4 py-3">
                  {n.wal_bytes !== null ? `${n.wal_bytes.toLocaleString()} B` : "—"} / {n.sstable_count ?? "—"}
                </td>
                <td className="px-4 py-3">
                  {n.metrics?.quorum_snapshot_last_index !== undefined
                    ? n.metrics.quorum_snapshot_last_index
                    : "Unavailable"}
                </td>
              </tr>
            ))}
            {nodes.length === 0 && (
              <tr>
                <td colSpan={8} className="px-4 py-6 text-center text-slate-500">
                  Cluster telemetry unavailable. Check gateway connection or authenticate in Setup / Access.
                </td>
              </tr>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
}
