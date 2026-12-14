import { useState } from "react";
import type { AlertItem, ClusterStatusPayload } from "../types/api";

export function MonitoringAlertsView({
  cluster,
  alerts,
  lagThreshold,
  walThresholdKb,
  onChangeThresholds,
}: {
  cluster?: ClusterStatusPayload;
  alerts: AlertItem[];
  lagThreshold: number;
  walThresholdKb: number;
  onChangeThresholds: (lag: number, walKb: number) => void;
}) {
  const [lagInput, setLagInput] = useState(lagThreshold);
  const [walInput, setWalInput] = useState(walThresholdKb);
  const nodes = cluster?.nodes ?? [];

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Monitoring &amp; Threshold Alerts</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Evaluates live node telemetry (<code className="font-mono">/metrics</code> Admin counters &amp; Raft lag) against configurable thresholds. Missing Prometheus counters display <code className="font-mono">Unavailable</code> rather than fabricated zeroes.
        </p>
      </div>

      {/* Threshold Controls */}
      <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] flex flex-wrap items-end gap-4">
        <div>
          <label className="block text-xs text-slate-500 mb-1">Max Lag Threshold (entries)</label>
          <input
            type="number"
            min={1}
            value={lagInput}
            onChange={(e) => setLagInput(Number(e.target.value))}
            className="w-36 rounded-lg border border-slate-300 bg-slate-50 px-3 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
          />
        </div>
        <div>
          <label className="block text-xs text-slate-500 mb-1">WAL Size Threshold (KiB)</label>
          <input
            type="number"
            min={16}
            value={walInput}
            onChange={(e) => setWalInput(Number(e.target.value))}
            className="w-36 rounded-lg border border-slate-300 bg-slate-50 px-3 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
          />
        </div>
        <button
          type="button"
          onClick={() => onChangeThresholds(lagInput, walInput)}
          className="rounded-lg bg-emerald-600 px-4 py-1.5 text-xs font-semibold text-white dark:bg-[#5EFF88] dark:text-[#071A0E]"
        >
          Apply Alert Rules
        </button>
      </div>

      {/* Active Alerts */}
      <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] space-y-2">
        <h2 className="text-sm font-semibold">Active Deduplicated Alerts ({alerts.length})</h2>
        {alerts.length === 0 ? (
          <p className="text-xs text-emerald-600 dark:text-[#5EFF88]">All monitored conditions nominal.</p>
        ) : (
          <ul className="space-y-1.5 font-mono text-xs">
            {alerts.map((a) => (
              <li key={a.id} className="rounded border border-amber-500/40 bg-amber-500/10 px-3 py-2">
                <strong>[{a.severity.toUpperCase()}]</strong> {a.title} — {a.detail} ({new Date(a.ts_ms).toLocaleTimeString()})
              </li>
            ))}
          </ul>
        )}
      </div>

      {/* Prometheus Metrics Grid */}
      <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] overflow-x-auto">
        <h2 className="text-sm font-semibold mb-3">Per-Node Prometheus Exposition Matrix</h2>
        <table className="w-full text-left font-mono text-xs">
          <thead className="border-b border-slate-200 text-slate-500 dark:border-emerald-950">
            <tr>
              <th className="py-2 pr-3">Metric Gauge / Counter</th>
              {nodes.map((n) => (
                <th key={n.endpoint} className="py-2 px-3">node-{n.node_id ?? "?"} ({n.endpoint})</th>
              ))}
            </tr>
          </thead>
          <tbody className="divide-y divide-slate-200 dark:divide-emerald-950/50">
            {[
              ["quorum_node_is_leader", (n: (typeof nodes)[number]) => n.metrics?.quorum_node_is_leader],
              ["quorum_raft_term", (n: (typeof nodes)[number]) => n.metrics?.quorum_raft_term],
              ["quorum_commit_index", (n: (typeof nodes)[number]) => n.metrics?.quorum_commit_index],
              ["quorum_last_applied", (n: (typeof nodes)[number]) => n.metrics?.quorum_last_applied],
              ["quorum_raft_first_index", (n: (typeof nodes)[number]) => n.metrics?.quorum_raft_first_index],
              ["quorum_raft_segments", (n: (typeof nodes)[number]) => n.metrics?.quorum_raft_segments],
              ["quorum_raft_log_bytes", (n: (typeof nodes)[number]) => n.metrics?.quorum_raft_log_bytes],
              ["quorum_compactions_total", (n: (typeof nodes)[number]) => n.metrics?.quorum_compactions_total],
              ["quorum_snapshots_installed_total", (n: (typeof nodes)[number]) => n.metrics?.quorum_snapshots_installed_total],
              ["quorum_wal_bytes", (n: (typeof nodes)[number]) => n.metrics?.quorum_wal_bytes],
              ["quorum_sstable_count", (n: (typeof nodes)[number]) => n.metrics?.quorum_sstable_count],
              ["quorum_lsm_compactions_total", (n: (typeof nodes)[number]) => n.metrics?.quorum_lsm_compactions_total],
              ["quorum_lsm_compaction_last_ms", (n: (typeof nodes)[number]) => n.metrics?.quorum_lsm_compaction_last_ms],
              ["quorum_rpc_requests_total", (n: (typeof nodes)[number]) => n.metrics?.quorum_rpc_requests_total],
              ["quorum_rpc_errors_total", (n: (typeof nodes)[number]) => n.metrics?.quorum_rpc_errors_total],
              ["quorum_write_commits_total", (n: (typeof nodes)[number]) => n.metrics?.quorum_write_commits_total],
              ["quorum_write_commit_latency_sum_ms", (n: (typeof nodes)[number]) => n.metrics?.quorum_write_commit_latency_sum_ms],
              ["quorum_write_commit_latency_max_ms", (n: (typeof nodes)[number]) => n.metrics?.quorum_write_commit_latency_max_ms],
              ["quorum_raft_elections_total", (n: (typeof nodes)[number]) => n.metrics?.quorum_raft_elections_total],
            ].map(([name, fn]) => (
              <tr key={name as string}>
                <td className="py-2 pr-3 text-slate-400">{name as string}</td>
                {nodes.map((n) => {
                  const val = (fn as (node: (typeof nodes)[number]) => number | undefined)(n);
                  return (
                    <td key={n.endpoint} className="py-2 px-3">
                      {val !== undefined ? val.toLocaleString() : "Unavailable"}
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
