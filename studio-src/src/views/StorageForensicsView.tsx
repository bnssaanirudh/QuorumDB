import { useState } from "react";
import type { ClusterStatusPayload } from "../types/api";

const BINARY_FORMATS = [
  {
    id: "qrlg",
    name: "Segmented Raft Log (QRLG / QRSD v1)",
    fields: [
      { label: "Segment Header", bytes: "Magic 'QRSD' (4B) + Version=1 (2B) + FirstIndex (u64)" },
      { label: "Record Frame", bytes: "PayloadLen (u32) + EntryIndex (u64) + EntryTerm (u64) + CRC32C (u32)" },
      { label: "Guarantee", bytes: "Bounded memory via sparse offset index; torn tails truncated cleanly on reopen." },
    ],
  },
  {
    id: "qrhs",
    name: "Raft Hard State (QRHS v1)",
    fields: [
      { label: "Layout", bytes: "Magic 'QRHS' + Version=1 + Term (u64) + VotedFor (Option<u64>) + CRC32C" },
      { label: "Publication", bytes: "Write tmp -> sync -> atomic rename -> dir sync before vote/AppendEntries ack." },
    ],
  },
  {
    id: "qwal",
    name: "LSM Write-Ahead Log (QWAL Batch v1)",
    fields: [
      { label: "Batch Frame", bytes: "Length + Flags (Batch) + Sequence (u64) + Ops[u:* + o:* + s:applied_raft] + CRC32C" },
      { label: "Invariant", bytes: "User keys + RequestId idempotency record + applied Raft index commit atomically." },
    ],
  },
  {
    id: "qsnp",
    name: "Consensus Snapshot (QSNP v1)",
    fields: [
      { label: "Header + Stream", bytes: "ClusterId + LastIdx + LastTerm + KeyCount + Chunked KV Pairs + SHA-256 Digest" },
      { label: "Compaction Safety", bytes: "Retained Raft segments deleted strictly after durable snapshot manifest publish." },
    ],
  },
];

export function StorageForensicsView({ cluster }: { cluster?: ClusterStatusPayload }) {
  const [selectedFmt, setSelectedFmt] = useState("qrlg");
  const nodes = cluster?.nodes ?? [];
  const activeFmt = BINARY_FORMATS.find((f) => f.id === selectedFmt) ?? BINARY_FORMATS[0]!;

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Read-Only Storage Forensics</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Bounded structural counters from Raft persistence &amp; LSM storage engines. Customer key/value payloads are omitted here, and arbitrary server filesystem browsing is disabled.
        </p>
      </div>

      <div className="grid grid-cols-1 md:grid-cols-3 gap-4">
        {nodes.map((n) => (
          <div key={n.endpoint} className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] space-y-2">
            <div className="flex items-center justify-between font-mono text-xs font-semibold">
              <span>node-{n.node_id ?? "?"} ({n.endpoint})</span>
              <span className={n.connected ? "text-emerald-600 dark:text-[#5EFF88]" : "text-red-500"}>
                {n.connected ? n.role : "Offline"}
              </span>
            </div>
            <dl className="grid grid-cols-2 gap-1.5 font-mono text-xs">
              <dt className="text-slate-500">WAL Size</dt><dd>{n.wal_bytes !== null ? `${n.wal_bytes.toLocaleString()} B` : "Unavailable"}</dd>
              <dt className="text-slate-500">SSTable Count</dt><dd>{n.sstable_count ?? "Unavailable"}</dd>
              <dt className="text-slate-500">Raft Segments</dt><dd>{n.metrics?.quorum_raft_segments ?? "Unavailable"}</dd>
              <dt className="text-slate-500">Raft Log Bytes</dt><dd>{n.metrics?.quorum_raft_log_bytes !== undefined ? `${n.metrics.quorum_raft_log_bytes.toLocaleString()} B` : "Unavailable"}</dd>
              <dt className="text-slate-500">First Retained Idx</dt><dd>{n.metrics?.quorum_raft_first_index ?? "Unavailable"}</dd>
              <dt className="text-slate-500">Snapshot Last Idx</dt><dd>{n.metrics?.quorum_snapshot_last_index ?? "Unavailable"}</dd>
              <dt className="text-slate-500">Compactions</dt><dd>{n.metrics?.quorum_compactions_total ?? "Unavailable"}</dd>
              <dt className="text-slate-500">Installs</dt><dd>{n.metrics?.quorum_snapshots_installed_total ?? "Unavailable"}</dd>
            </dl>
          </div>
        ))}
      </div>

      {/* Binary Format Inspector */}
      <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <h2 className="text-sm font-semibold">On-Disk Binary Frame Anatomy Inspector</h2>
          <div className="flex flex-wrap gap-1.5">
            {BINARY_FORMATS.map((f) => (
              <button
                key={f.id}
                type="button"
                onClick={() => setSelectedFmt(f.id)}
                className={`rounded-lg px-2.5 py-1 font-mono text-xs border ${
                  selectedFmt === f.id
                    ? "border-emerald-500 bg-emerald-500/15 text-emerald-700 dark:text-[#5EFF88]"
                    : "border-slate-300 dark:border-emerald-950"
                }`}
              >
                {f.id.toUpperCase()}
              </button>
            ))}
          </div>
        </div>
        <div className="rounded-lg border border-slate-200 bg-slate-50 p-4 dark:border-emerald-950 dark:bg-[#080C0A] space-y-2">
          <div className="font-semibold text-sm">{activeFmt.name}</div>
          {activeFmt.fields.map((fld) => (
            <div key={fld.label} className="grid grid-cols-1 sm:grid-cols-4 gap-2 font-mono text-xs border-t border-slate-200 pt-2 dark:border-emerald-950/60">
              <span className="text-emerald-700 dark:text-[#5EFF88]">{fld.label}</span>
              <span className="sm:col-span-3">{fld.bytes}</span>
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
