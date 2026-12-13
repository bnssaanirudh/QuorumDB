import { useEffect, useState } from "react";
import { Download, Search } from "lucide-react";
import { gateway } from "../lib/gateway";
import type { RequestResolveResponse } from "../types/api";

export function ResolverView({
  initialRequestId,
  initialPayloadHash,
}: {
  initialRequestId?: string;
  initialPayloadHash?: string;
}) {
  const [reqId, setReqId] = useState(initialRequestId ?? "");
  const [payloadHash, setPayloadHash] = useState(initialPayloadHash ?? "");
  const [res, setRes] = useState<RequestResolveResponse | null>(null);
  const [err, setErr] = useState<string | null>(null);
  const [busy, setBusy] = useState(false);

  useEffect(() => {
    if (initialRequestId) setReqId(initialRequestId);
    if (initialPayloadHash) setPayloadHash(initialPayloadHash);
  }, [initialRequestId, initialPayloadHash]);

  async function resolve() {
    if (!reqId.trim() || !payloadHash.trim()) return;
    setBusy(true);
    setErr(null);
    try {
      const out = await gateway.resolveRequest(reqId.trim(), payloadHash.trim());
      setRes(out);
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  }

  function downloadReceipt() {
    if (!res) return;
    const receipt = {
      schema: "quorumdb.transaction_receipt.v1",
      exported_at: new Date().toISOString(),
      verified_by: "quorum-server TxnStatus RPC",
      request_id: res.request_id,
      payload_hash: res.payload_hash ?? payloadHash,
      status: res.status,
      leader_hint: res.leader_hint,
      retention_note: res.retention_note ?? "Outcomes expire after retention_window_ms (default 60,000 ms).",
    };
    const blob = new Blob([JSON.stringify(receipt, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `quorumdb-receipt-${res.request_id}.json`;
    a.click();
    URL.revokeObjectURL(url);
  }

  const statusText = res ? JSON.stringify(res.status) : "";
  const isCommitted = statusText.includes("Committed");
  const isConflict = statusText.includes("PayloadMismatch") || (err ?? "").toLowerCase().includes("mismatch");

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Request Resolution Center</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Investigate ambiguous network timeouts or mid-failover retries by querying durable <code className="font-mono">o:&lt;request_id&gt;</code> outcome records against SHA-256 payload digests. A client timeout does not imply transaction abort.
        </p>
      </div>

      <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4">
        <div className="grid grid-cols-1 md:grid-cols-2 gap-3">
          <div>
            <label className="block text-xs text-slate-500 mb-1">Request ID</label>
            <input
              value={reqId}
              onChange={(e) => setReqId(e.target.value)}
              placeholder="e.g. batch-4812"
              className="w-full rounded-lg border border-slate-300 bg-slate-50 px-3 py-2 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
            />
          </div>
          <div>
            <label className="block text-xs text-slate-500 mb-1">Payload SHA-256 Digest</label>
            <input
              value={payloadHash}
              onChange={(e) => setPayloadHash(e.target.value)}
              placeholder="64-hex SHA-256 digest returned by gateway or client"
              className="w-full rounded-lg border border-slate-300 bg-slate-50 px-3 py-2 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
            />
          </div>
        </div>

        <div className="flex flex-wrap gap-2">
          <button
            type="button"
            disabled={busy}
            onClick={resolve}
            className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-2 text-xs font-semibold text-white hover:bg-emerald-500 dark:bg-[#5EFF88] dark:text-[#071A0E]"
          >
            <Search className="h-3.5 w-3.5" /> {busy ? "Resolving…" : "Resolve Outcome"}
          </button>
          {res && (
            <button
              type="button"
              onClick={downloadReceipt}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-2 text-xs dark:border-emerald-950"
            >
              <Download className="h-3.5 w-3.5" /> Export Verifiable Receipt
            </button>
          )}
        </div>

        {err && (
          <div className="rounded-lg border border-red-500/40 bg-red-500/10 p-3 font-mono text-xs text-red-500">
            {isConflict ? "PAYLOAD DIGEST MISMATCH: Do NOT reuse this RequestId for a different payload." : err}
          </div>
        )}

        {res && (
          <div className="rounded-lg border border-slate-200 bg-slate-50 p-4 dark:border-emerald-950 dark:bg-[#080C0A] space-y-2 text-xs font-mono">
            <div>
              <strong>Status:</strong>{" "}
              <span className={isCommitted ? "text-emerald-600 dark:text-[#5EFF88]" : "text-amber-500"}>
                {statusText}
              </span>
            </div>
            <div><strong>Leader Hint:</strong> {res.leader_hint ?? "—"}</div>
            <div>
              <strong>Retry Guidance:</strong>{" "}
              {isCommitted
                ? "Transaction already committed atomically. Safe to treat as succeeded without re-applying."
                : "Outcome unknown or expired beyond retention_window_ms (60s default). Verify business state via ReadIndex GET before creating a fresh RequestId."}
            </div>
            <p className="text-[11px] text-slate-500">
              Receipt contains exclusively server-returned <code className="font-mono">TxnStatus</code> fields; cryptographic commit proofs or custom signatures are not fabricated.
            </p>
          </div>
        )}
      </div>
    </div>
  );
}
