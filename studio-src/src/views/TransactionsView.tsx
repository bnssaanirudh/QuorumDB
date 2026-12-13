import { useState } from "react";
import { ArrowDown, ArrowUp, Plus, Send, Trash2 } from "lucide-react";
import { gateway } from "../lib/gateway";
import type { BatchOpItem, WriteResponse } from "../types/api";

export function TransactionsView({
  namespace,
  onInspectRequest,
}: {
  namespace: string;
  onInspectRequest: (reqId: string, payloadHash: string) => void;
}) {
  const [ops, setOps] = useState<BatchOpItem[]>([
    { id: "1", op: "put", key: "acct:checking", value: "900" },
    { id: "2", op: "put", key: "acct:savings", value: "1100" },
  ]);
  const [reqId, setReqId] = useState(`batch-${Date.now()}`);
  const [busy, setBusy] = useState(false);
  const [outcome, setOutcome] = useState<WriteResponse | null>(null);
  const [err, setErr] = useState<string | null>(null);

  function addOp() {
    setOps((prev) => [...prev, { id: String(Date.now() + prev.length), op: "put", key: "", value: "" }]);
  }

  function moveOp(idx: number, dir: -1 | 1) {
    const next = idx + dir;
    if (next < 0 || next >= ops.length) return;
    const copy = [...ops];
    const tmp = copy[idx]!;
    copy[idx] = copy[next]!;
    copy[next] = tmp;
    setOps(copy);
  }

  async function submit() {
    setBusy(true);
    setErr(null);
    setOutcome(null);
    try {
      const cleaned = ops.filter((o) => o.key.trim().length > 0);
      if (cleaned.length === 0) throw new Error("At least one operation with a non-empty key is required.");
      const res = await gateway.submitBatch(namespace, cleaned, reqId.trim() || undefined);
      setOutcome(res);
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Atomic Transaction Workbench</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Compose an atomic write batch committed in a single Raft log entry and applied atomically via <code className="font-mono">QWAL Batch</code>. Multi-statement cross-RPC interactive SQL transactions are not supported.
        </p>
      </div>

      <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4">
        <div className="flex flex-wrap items-end justify-between gap-3">
          <div className="flex-1 min-w-[240px]">
            <label className="block text-xs text-slate-500 mb-1">Client RequestId (Idempotency Key)</label>
            <div className="flex gap-2">
              <input
                value={reqId}
                onChange={(e) => setReqId(e.target.value)}
                className="flex-1 rounded-lg border border-slate-300 bg-slate-50 px-3 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
              />
              <button
                type="button"
                onClick={() => setReqId(`batch-${crypto.randomUUID().slice(0, 12)}`)}
                className="rounded-lg border border-slate-300 px-2.5 py-1.5 text-xs dark:border-emerald-950"
              >
                New ID
              </button>
            </div>
          </div>
          <div className="font-mono text-xs text-slate-500">Namespace: <strong>{namespace}</strong> · {ops.length} op(s)</div>
        </div>

        <div className="space-y-2">
          {ops.map((item, idx) => (
            <div key={item.id} className="flex flex-wrap items-center gap-2 rounded-lg border border-slate-200 p-2.5 dark:border-emerald-950">
              <select
                value={item.op}
                onChange={(e) =>
                  setOps((prev) => prev.map((x, i) => (i === idx ? { ...x, op: e.target.value as "put" | "delete" } : x)))
                }
                className="rounded border border-slate-300 px-2 py-1 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
              >
                <option value="put">PUT</option>
                <option value="delete">DELETE</option>
              </select>
              <input
                placeholder="key"
                value={item.key}
                onChange={(e) => setOps((prev) => prev.map((x, i) => (i === idx ? { ...x, key: e.target.value } : x)))}
                className="flex-1 min-w-[140px] rounded border border-slate-300 bg-slate-50 px-2.5 py-1 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
              />
              {item.op === "put" && (
                <input
                  placeholder="value"
                  value={item.value}
                  onChange={(e) => setOps((prev) => prev.map((x, i) => (i === idx ? { ...x, value: e.target.value } : x)))}
                  className="flex-1 min-w-[160px] rounded border border-slate-300 bg-slate-50 px-2.5 py-1 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
                />
              )}
              <button type="button" aria-label="Move up" onClick={() => moveOp(idx, -1)} className="rounded p-1 hover:bg-white/10">
                <ArrowUp className="h-3.5 w-3.5" />
              </button>
              <button type="button" aria-label="Move down" onClick={() => moveOp(idx, 1)} className="rounded p-1 hover:bg-white/10">
                <ArrowDown className="h-3.5 w-3.5" />
              </button>
              <button
                type="button"
                aria-label="Remove op"
                onClick={() => setOps((prev) => prev.filter((_, i) => i !== idx))}
                className="rounded p-1 text-red-500 hover:bg-red-500/10"
              >
                <Trash2 className="h-3.5 w-3.5" />
              </button>
            </div>
          ))}
        </div>

        <div className="flex flex-wrap gap-2">
          <button
            type="button"
            onClick={addOp}
            className="inline-flex items-center gap-1 rounded-lg border border-slate-300 px-3 py-1.5 text-xs dark:border-emerald-950"
          >
            <Plus className="h-3.5 w-3.5" /> Add Operation
          </button>
          <button
            type="button"
            disabled={busy}
            onClick={submit}
            className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-1.5 text-xs font-semibold text-white hover:bg-emerald-500 dark:bg-[#5EFF88] dark:text-[#071A0E]"
          >
            <Send className="h-3.5 w-3.5" /> {busy ? "Replicating Quorum Batch…" : "Commit Atomic Batch"}
          </button>
        </div>

        {err && <div className="rounded border border-red-500/40 bg-red-500/10 p-3 font-mono text-xs text-red-500">{err}</div>}
        {outcome && (
          <div className="rounded-lg border border-emerald-500/40 bg-emerald-500/10 p-4 font-mono text-xs space-y-2">
            <div>Outcome: {JSON.stringify(outcome.status)} · Latency: {outcome.latency_ms ?? "—"} ms</div>
            <div>RequestId: {outcome.request_id}</div>
            <div>PayloadHash: {outcome.payload_hash}</div>
            <button
              type="button"
              onClick={() => onInspectRequest(outcome.request_id, outcome.payload_hash)}
              className="rounded border border-emerald-500/60 px-3 py-1 text-emerald-800 dark:text-[#5EFF88]"
            >
              Open in Request Inspector
            </button>
          </div>
        )}
      </div>
    </div>
  );
}
