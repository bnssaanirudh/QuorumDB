import { useMemo, useState } from "react";
import { Background, Controls, type Edge, type Node, ReactFlow } from "@xyflow/react";
import "@xyflow/react/dist/style.css";
import type { ClusterStatusPayload } from "../types/api";

export function ClusterTopologyView({
  cluster,
  termHistory,
}: {
  cluster?: ClusterStatusPayload;
  termHistory: Array<{ ts_ms: number; term: number; leader_id: number | null; note: string }>;
}) {
  const [selectedEndpoint, setSelectedEndpoint] = useState<string | null>(null);
  const clusterNodes = cluster?.nodes ?? [];

  const { nodes, edges } = useMemo(() => {
    const rfNodes: Node[] = clusterNodes.map((n, idx) => {
      const angle = (idx / Math.max(1, clusterNodes.length)) * Math.PI * 2 - Math.PI / 2;
      const x = 250 + Math.cos(angle) * 180;
      const y = 160 + Math.sin(angle) * 110;
      const isLeader = n.role === "Leader";
      return {
        id: n.endpoint,
        position: { x, y },
        data: {
          label: (
            <div className="text-left font-mono text-[11px] leading-snug">
              <div className="font-bold">
                {n.node_id !== null ? `Node ${n.node_id}` : n.endpoint} ({n.role ?? "Offline"})
              </div>
              <div>T{n.term ?? "—"} · C{n.commit_index ?? "—"}/A{n.last_applied ?? "—"}</div>
              <div>Lag: {n.connected ? n.replication_lag : "unreachable"}</div>
            </div>
          ),
        },
        style: {
          background: !n.connected ? "#2a1215" : isLeader ? "#0b2e1b" : "#111714",
          color: !n.connected ? "#fca5a5" : isLeader ? "#5EFF88" : "#e2e8f0",
          border: `1.5px solid ${!n.connected ? "#ef4444" : isLeader ? "#5EFF88" : "#1f3529"}`,
          borderRadius: 12,
          padding: 10,
          width: 195,
        },
      };
    });

    const leader = clusterNodes.find((n) => n.role === "Leader" && n.connected);
    const rfEdges: Edge[] = leader
      ? clusterNodes
          .filter((n) => n.endpoint !== leader.endpoint)
          .map((f) => ({
            id: `${leader.endpoint}->${f.endpoint}`,
            source: leader.endpoint,
            target: f.endpoint,
            animated: f.connected,
            label: f.connected ? `lag ${f.replication_lag}` : "disconnected",
            style: { stroke: f.connected ? "#5EFF88" : "#ef4444", strokeWidth: 1.8 },
          }))
      : [];

    return { nodes: rfNodes, edges: rfEdges };
  }, [clusterNodes]);

  const selected = clusterNodes.find((n) => n.endpoint === selectedEndpoint) ?? clusterNodes[0];

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Cluster Topology &amp; Consensus Inspector</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Static cluster membership (<code className="font-mono">{clusterNodes.length || "—"}</code> validated nodes; dynamic reconfiguration disabled by design). Production node killing/membership editing is intentionally omitted outside isolated Labs.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-3 gap-5">
        <div className="lg:col-span-2 h-[400px] rounded-xl border border-slate-200 bg-[#0B0F0D] overflow-hidden dark:border-emerald-950/80">
          {clusterNodes.length > 0 ? (
            <ReactFlow
              nodes={nodes}
              edges={edges}
              onNodeClick={(_e, node) => setSelectedEndpoint(node.id)}
              fitView
            >
              <Background color="#1b2d23" gap={18} />
              <Controls />
            </ReactFlow>
          ) : (
            <div className="flex h-full items-center justify-center text-sm text-slate-400">
              No live node topology available. Connect via Setup &amp; Diagnostics.
            </div>
          )}
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] space-y-3">
          <h2 className="text-sm font-semibold">Selected Node Diagnostics</h2>
          {selected ? (
            <dl className="grid grid-cols-2 gap-2 font-mono text-xs">
              <dt className="text-slate-500">Node ID</dt><dd>{selected.node_id ?? "—"}</dd>
              <dt className="text-slate-500">Endpoint</dt><dd className="truncate">{selected.endpoint}</dd>
              <dt className="text-slate-500">Role</dt><dd>{selected.role ?? "Offline"}</dd>
              <dt className="text-slate-500">Term</dt><dd>{selected.term ?? "—"}</dd>
              <dt className="text-slate-500">Commit / Applied</dt><dd>{selected.commit_index ?? "—"} / {selected.last_applied ?? "—"}</dd>
              <dt className="text-slate-500">Replication Lag</dt><dd>{selected.replication_lag}</dd>
              <dt className="text-slate-500">WAL / SSTables</dt><dd>{selected.wal_bytes ?? "—"} B / {selected.sstable_count ?? "—"}</dd>
              <dt className="text-slate-500">Snapshot Index</dt><dd>{selected.metrics?.quorum_snapshot_last_index ?? "Unavailable"}</dd>
            </dl>
          ) : (
            <p className="text-xs text-slate-500">Click any node in the graph.</p>
          )}

          <div className="border-t border-slate-200 pt-3 dark:border-emerald-950">
            <h3 className="text-xs font-semibold uppercase tracking-wider text-slate-500 mb-2">Observed Term &amp; Leader Transitions</h3>
            {termHistory.length === 0 ? (
              <p className="text-xs text-slate-500">Awaiting first observed transition.</p>
            ) : (
              <ul className="max-h-36 overflow-y-auto space-y-1 font-mono text-[11px]">
                {termHistory.map((ev, i) => (
                  <li key={i} className="rounded border border-slate-200 px-2 py-1 dark:border-emerald-950">
                    {new Date(ev.ts_ms).toLocaleTimeString()} · T{ev.term} · Leader {ev.leader_id ?? "none"} ({ev.note})
                  </li>
                ))}
              </ul>
            )}
          </div>
        </div>
      </div>
    </div>
  );
}
