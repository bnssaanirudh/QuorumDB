import { useState } from "react";
import { Download, ShieldCheck } from "lucide-react";
import { gateway } from "../lib/gateway";
import type { SnapshotExportResponse } from "../types/api";

export function BackupsRecoveryView() {
  const [exportRes, setExportRes] = useState<SnapshotExportResponse | null>(null);
  const [busy, setBusy] = useState(false);
  const [err, setErr] = useState<string | null>(null);
  const [snapPath, setSnapPath] = useState("/var/lib/quorumdb/backups/snap.qsnap");
  const [clusterId, setClusterId] = useState("quorumdb-compose");
  const [confirmOffline, setConfirmOffline] = useState(false);

  async function runExport() {
    setBusy(true);
    setErr(null);
    try {
      const res = await gateway.exportSnapshot();
      setExportRes(res);
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  function downloadExport() {
    if (!exportRes) return;
    const blob = new Blob([JSON.stringify(exportRes, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `quorumdb-export-${exportRes.manifest.cluster_id}-idx${exportRes.manifest.read_index}.json`;
    a.click();
    URL.revokeObjectURL(url);
  }

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Backups &amp; Safe Disaster Recovery Center</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          QuorumDB strictly separates (1) Raft consensus <code className="font-mono">InstallSnapshot</code> (<code className="font-mono">QSNP</code>), (2) Admin <code className="font-mono">ReadIndex</code> linearizable snapshot export, and (3) controlled offline disaster recovery (<code className="font-mono">quorum restore-cluster</code>). Online overwriting of an active cluster member is rejected by design.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-6">
        {/* Admin Snapshot Export */}
        <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4">
          <h2 className="text-base font-semibold">1. Admin Linearizable Snapshot Export</h2>
          <p className="text-xs text-slate-500">
            Requires an <code className="font-mono">Admin</code> RBAC session. Acquires a Raft quorum <code className="font-mono">ReadIndex</code> barrier and streams an <code className="font-mono">ImmutableSnapshotView</code> with CRC32C &amp; SHA-256 checksums.
          </p>
          <div className="flex flex-wrap gap-2">
            <button
              type="button"
              disabled={busy}
              onClick={runExport}
              className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-2 text-xs font-semibold text-white hover:bg-emerald-500 dark:bg-[#5EFF88] dark:text-[#071A0E]"
            >
              <ShieldCheck className="h-3.5 w-3.5" /> {busy ? "Streaming ReadIndex Export…" : "Run Verified Snapshot Export"}
            </button>
            {exportRes && (
              <button
                type="button"
                onClick={downloadExport}
                className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-2 text-xs dark:border-emerald-950"
              >
                <Download className="h-3.5 w-3.5" /> Download Export Bundle
              </button>
            )}
          </div>
          {err && <div className="rounded border border-red-500/40 bg-red-500/10 p-3 font-mono text-xs text-red-500">{err}</div>}
          {exportRes && (
            <div className="rounded-lg border border-emerald-500/40 bg-emerald-500/10 p-4 font-mono text-xs space-y-1.5">
              <div><strong>Cluster:</strong> {exportRes.manifest.cluster_id} (Leader node-{exportRes.manifest.leader_node_id}, Term {exportRes.manifest.raft_term})</div>
              <div><strong>ReadIndex:</strong> {exportRes.manifest.read_index} · <strong>Total Entries:</strong> {exportRes.exported_entries_total}</div>
              <div className="break-all"><strong>SHA-256:</strong> {exportRes.manifest.sha256_digest}</div>
              <div><strong>CRC32C:</strong> {exportRes.manifest.crc32c_digest}</div>
            </div>
          )}
        </div>

        {/* Controlled Offline Cluster Restoration Wizard */}
        <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4">
          <h2 className="text-base font-semibold">2. Controlled Offline Cluster Restoration Wizard</h2>
          <p className="text-xs text-slate-500">
            Generates verified CLI commands to bootstrap a clean target cluster from a <code className="font-mono">.qsnap</code> archive. Point-in-time arbitrary timestamp recovery is not supported.
          </p>
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <div>
              <label className="block text-xs text-slate-500 mb-1">Verified QSNP File Path</label>
              <input
                value={snapPath}
                onChange={(e) => setSnapPath(e.target.value)}
                className="w-full rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
              />
            </div>
            <div>
              <label className="block text-xs text-slate-500 mb-1">Target Cluster ID</label>
              <input
                value={clusterId}
                onChange={(e) => setClusterId(e.target.value)}
                className="w-full rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
              />
            </div>
          </div>

          <label className="flex items-center gap-2 text-xs">
            <input
              type="checkbox"
              checked={confirmOffline}
              onChange={(e) => setConfirmOffline(e.target.checked)}
            />
            <span>I confirm target data directories are empty and stopped (offline cold bootstrap).</span>
          </label>

          {confirmOffline && (
            <pre className="rounded-lg bg-slate-900 p-3 font-mono text-xs text-emerald-300 overflow-x-auto">
{`# Run identically on each empty replica directory (node1..node3) before booting quorum-server:
for i in 1 2 3; do
  quorum --db "/var/lib/quorumdb/node\${i}" restore-cluster \\
    --snapshot "${snapPath}" \\
    --cluster-id "${clusterId}"
done`}
            </pre>
          )}
        </div>
      </div>
    </div>
  );
}
