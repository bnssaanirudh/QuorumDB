import { useMemo, useState } from "react";
import {
  createColumnHelper,
  flexRender,
  getCoreRowModel,
  getSortedRowModel,
  type SortingState,
  useReactTable,
} from "@tanstack/react-table";
import { Copy, Download, Plus, RefreshCw, Trash2, Upload } from "lucide-react";
import { gateway } from "../lib/gateway";
import type { ExplorerEntry } from "../types/api";

type ValueRepr = "text" | "json" | "number" | "hex" | "base64";

const colHelper = createColumnHelper<ExplorerEntry>();

function toHex(b64: string): string {
  try {
    const raw = atob(b64);
    return Array.from(raw, (c) => c.charCodeAt(0).toString(16).padStart(2, "0")).join(" ");
  } catch {
    return "";
  }
}

export function DataExplorerView({
  namespace,
  onNamespaceChange,
}: {
  namespace: string;
  onNamespaceChange: (ns: string) => void;
}) {
  const [prefix, setPrefix] = useState("");
  const [limit, setLimit] = useState(25);
  const [cursorStack, setCursorStack] = useState<Array<string | null>>([null]);
  const [rows, setRows] = useState<ExplorerEntry[]>([]);
  const [nextCursor, setNextCursor] = useState<string | null>(null);
  const [hasMore, setHasMore] = useState(false);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [sorting, setSorting] = useState<SortingState>([]);
  const [knownNamespaces, setKnownNamespaces] = useState<string[]>([]);

  // Inspector / Editor
  const [editKey, setEditKey] = useState("");
  const [editVal, setEditVal] = useState("");
  const [origVal, setOrigVal] = useState<string | null>(null);
  const [editB64, setEditB64] = useState("");
  const [repr, setRepr] = useState<ValueRepr>("text");
  const [reqId, setReqId] = useState("");
  const [opResult, setOpResult] = useState<string | null>(null);
  const [confirmDelete, setConfirmDelete] = useState(false);

  // Bulk JSONL / CSV bounded import
  const [importOpen, setImportOpen] = useState(false);
  const [importText, setImportText] = useState('{"key":"sample:1","value":"alpha"}\n{"key":"sample:2","value":"beta"}');
  const [importFmt, setImportFmt] = useState<"jsonl" | "csv">("jsonl");
  const [importReport, setImportReport] = useState<string | null>(null);

  const currentCursor = cursorStack[cursorStack.length - 1] ?? null;

  async function loadPage(cursor: string | null, resetStack = false) {
    setLoading(true);
    setError(null);
    try {
      const res = await gateway.scan(namespace, prefix, cursor, limit);
      setRows(res.entries);
      setNextCursor(res.next_cursor_b64);
      setHasMore(res.has_more);
      if (resetStack) setCursorStack([null]);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setLoading(false);
    }
  }

  async function discoverNamespaces() {
    try {
      const res = await gateway.namespaces();
      setKnownNamespaces(res.namespaces);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    }
  }

  const columns = useMemo(
    () => [
      colHelper.accessor((r) => r.key_utf8 ?? `[b64:${r.key_b64}]`, {
        id: "key",
        header: "Key",
        cell: (info) => <code className="font-mono text-xs">{info.getValue()}</code>,
      }),
      colHelper.accessor((r) => r.value_utf8 ?? `[binary:${r.value_b64.slice(0, 24)}…]`, {
        id: "preview",
        header: "Value Preview",
        cell: (info) => {
          const val = info.getValue();
          return <span className="font-mono text-xs text-slate-600 dark:text-slate-300">{val.slice(0, 80)}{val.length > 80 ? "…" : ""}</span>;
        },
      }),
      colHelper.accessor("value_bytes", {
        header: "Bytes",
        cell: (info) => <span className="font-mono text-xs">{info.getValue()}</span>,
      }),
      colHelper.display({
        id: "actions",
        header: "Actions",
        cell: ({ row }) => {
          const item = row.original;
          return (
            <button
              type="button"
              onClick={() => {
                setEditKey(item.key_utf8 ?? "");
                setEditVal(item.value_utf8 ?? "");
                setOrigVal(item.value_utf8 ?? null);
                setEditB64(item.value_b64);
                setConfirmDelete(false);
              }}
              className="rounded border border-slate-300 px-2 py-0.5 text-xs hover:border-emerald-500 dark:border-emerald-950"
            >
              Inspect
            </button>
          );
        },
      }),
    ],
    [],
  );

  const table = useReactTable({
    data: rows,
    columns,
    state: { sorting },
    onSortingChange: setSorting,
    getCoreRowModel: getCoreRowModel(),
    getSortedRowModel: getSortedRowModel(),
  });

  async function saveRecord() {
    if (!editKey.trim()) return;
    setOpResult(null);
    try {
      const res = await gateway.putRecord(namespace, editKey, editVal, reqId.trim() || undefined);
      setOpResult(`Committed request_id=${res.request_id} (payload_hash=${res.payload_hash})`);
      setOrigVal(editVal);
      await loadPage(currentCursor);
    } catch (err) {
      setOpResult(`Write failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async function executeDelete() {
    if (!editKey.trim()) return;
    setOpResult(null);
    try {
      const res = await gateway.deleteRecord(namespace, editKey, reqId.trim() || undefined);
      setOpResult(`Deleted key=${editKey} (request_id=${res.request_id})`);
      setConfirmDelete(false);
      await loadPage(currentCursor);
    } catch (err) {
      setOpResult(`Delete failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  async function runBoundedImport() {
    setImportReport(null);
    const lines = importText.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
    if (lines.length === 0) return;
    const items: Array<{ key: string; value: string }> = [];
    try {
      for (const line of lines) {
        if (importFmt === "jsonl") {
          const obj = JSON.parse(line) as { key?: unknown; value?: unknown };
          if (typeof obj.key !== "string" || typeof obj.value !== "string") {
            throw new Error(`Invalid JSONL row (needs string key & value): ${line}`);
          }
          items.push({ key: obj.key, value: obj.value });
        } else {
          const idx = line.indexOf(",");
          if (idx <= 0) throw new Error(`Invalid CSV line (expected key,value): ${line}`);
          items.push({ key: line.slice(0, idx), value: line.slice(idx + 1) });
        }
      }
      // Bounded chunks of 50 operations per atomic BatchCommit (explicitly NOT globally atomic across chunks)
      let chunks = 0;
      for (let i = 0; i < items.length; i += 50) {
        const chunk = items.slice(i, i + 50);
        await gateway.submitBatch(
          namespace,
          chunk.map((c, j) => ({ id: `${i + j}`, op: "put" as const, key: c.key, value: c.value })),
          `import-${Date.now()}-${chunks}`,
        );
        chunks += 1;
      }
      setImportReport(`Imported ${items.length} keys across ${chunks} atomic batch chunk(s). Note: multi-chunk imports are atomic per chunk, not cross-chunk.`);
      await loadPage(null, true);
    } catch (err) {
      setImportReport(`Import aborted: ${err instanceof Error ? err.message : String(err)}`);
    }
  }

  function exportPageJson() {
    const blob = new Blob([JSON.stringify(rows, null, 2)], { type: "application/json" });
    const url = URL.createObjectURL(blob);
    const a = document.createElement("a");
    a.href = url;
    a.download = `quorumdb-${namespace}-page.json`;
    a.click();
    URL.revokeObjectURL(url);
  }

  function renderFormattedValue(): string {
    if (repr === "text") return editVal;
    if (repr === "hex") return toHex(editB64);
    if (repr === "base64") return editB64;
    if (repr === "number") {
      const n = Number(editVal);
      return Number.isFinite(n) ? `${n} (parsed numeric representation)` : "Not a valid finite number";
    }
    try {
      return JSON.stringify(JSON.parse(editVal), null, 2);
    } catch {
      return "Invalid JSON bytes";
    }
  }

  return (
    <div className="space-y-5">
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">Data Explorer</h1>
          <p className="text-sm text-slate-500 dark:text-slate-400">
            Linearizable <code className="font-mono">ReadIndex</code> paginated scan and binary-safe record inspector. Sorting applies within the loaded page only.
          </p>
        </div>
        <div className="flex flex-wrap gap-2">
          <button
            type="button"
            onClick={() => setImportOpen((v) => !v)}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-1.5 text-xs dark:border-emerald-950"
          >
            <Upload className="h-3.5 w-3.5" /> Bulk Import
          </button>
          <button
            type="button"
            onClick={exportPageJson}
            className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-1.5 text-xs dark:border-emerald-950"
          >
            <Download className="h-3.5 w-3.5" /> Export Page JSON
          </button>
        </div>
      </div>

      {/* Query Bar */}
      <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] flex flex-wrap items-end gap-3">
        <div>
          <label className="block text-xs text-slate-500 mb-1">Namespace</label>
          <div className="flex gap-1">
            <input
              value={namespace}
              onChange={(e) => onNamespaceChange(e.target.value)}
              className="w-36 rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
            />
            <button
              type="button"
              onClick={discoverNamespaces}
              title="Discover namespaces via bounded scan"
              className="rounded-lg border border-slate-300 px-2 text-xs dark:border-emerald-950"
            >
              List
            </button>
          </div>
        </div>
        <div className="flex-1 min-w-[180px]">
          <label className="block text-xs text-slate-500 mb-1">Prefix Filter</label>
          <input
            value={prefix}
            onChange={(e) => setPrefix(e.target.value)}
            placeholder="e.g. user: or acct:"
            className="w-full rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
          />
        </div>
        <div>
          <label className="block text-xs text-slate-500 mb-1">Page Size</label>
          <select
            value={limit}
            onChange={(e) => setLimit(Number(e.target.value))}
            className="rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
          >
            {[10, 25, 50, 100, 250].map((n) => (
              <option key={n} value={n}>{n}</option>
            ))}
          </select>
        </div>
        <button
          type="button"
          onClick={() => loadPage(null, true)}
          className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-1.5 text-xs font-semibold text-white hover:bg-emerald-500 dark:bg-[#5EFF88] dark:text-[#071A0E]"
        >
          <RefreshCw className={`h-3.5 w-3.5 ${loading ? "animate-spin" : ""}`} /> Scan
        </button>
      </div>

      {knownNamespaces.length > 0 && (
        <div className="flex flex-wrap items-center gap-1.5 text-xs">
          <span className="text-slate-500">Discovered namespaces:</span>
          {knownNamespaces.map((ns) => (
            <button
              key={ns}
              type="button"
              onClick={() => onNamespaceChange(ns)}
              className="rounded-full border border-emerald-500/30 bg-emerald-500/10 px-2.5 py-0.5 font-mono text-emerald-700 dark:text-[#5EFF88]"
            >
              {ns}
            </button>
          ))}
        </div>
      )}

      {importOpen && (
        <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] space-y-3">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold">Bounded Bulk Import (Atomic per 50-op chunk)</h2>
            <select
              value={importFmt}
              onChange={(e) => setImportFmt(e.target.value as "jsonl" | "csv")}
              className="rounded border border-slate-300 px-2 py-1 text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
            >
              <option value="jsonl">JSONL (&#123;&quot;key&quot;,&quot;value&quot;&#125;)</option>
              <option value="csv">CSV (key,value)</option>
            </select>
          </div>
          <textarea
            rows={4}
            value={importText}
            onChange={(e) => setImportText(e.target.value)}
            className="w-full rounded-lg border border-slate-300 bg-slate-50 p-2.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
          />
          <div className="flex items-center gap-3">
            <button
              type="button"
              onClick={runBoundedImport}
              className="rounded-lg bg-emerald-600 px-3 py-1.5 text-xs font-semibold text-white dark:bg-[#5EFF88] dark:text-[#071A0E]"
            >
              Execute Chunked Import
            </button>
            {importReport && <span className="font-mono text-xs">{importReport}</span>}
          </div>
        </div>
      )}

      {error && <div className="rounded-lg border border-red-500/40 bg-red-500/10 p-3 font-mono text-xs text-red-500">{error}</div>}

      <div className="grid grid-cols-1 lg:grid-cols-5 gap-5">
        {/* Table */}
        <div className="lg:col-span-3 rounded-xl border border-slate-200 bg-white dark:border-emerald-950/80 dark:bg-[#111714] overflow-hidden">
          <table className="w-full text-left text-sm">
            <thead className="border-b border-slate-200 text-xs uppercase text-slate-500 dark:border-emerald-950">
              {table.getHeaderGroups().map((hg) => (
                <tr key={hg.id}>
                  {hg.headers.map((h) => (
                    <th
                      key={h.id}
                      onClick={h.column.getToggleSortingHandler()}
                      className="px-4 py-2.5 cursor-pointer select-none"
                    >
                      {flexRender(h.column.columnDef.header, h.getContext())}
                    </th>
                  ))}
                </tr>
              ))}
            </thead>
            <tbody className="divide-y divide-slate-200 dark:divide-emerald-950/50">
              {table.getRowModel().rows.map((r) => (
                <tr key={r.id} className="hover:bg-slate-50 dark:hover:bg-white/[0.02]">
                  {r.getVisibleCells().map((c) => (
                    <td key={c.id} className="px-4 py-2.5">
                      {flexRender(c.column.columnDef.cell, c.getContext())}
                    </td>
                  ))}
                </tr>
              ))}
              {rows.length === 0 && (
                <tr>
                  <td colSpan={4} className="px-4 py-8 text-center text-xs text-slate-500">
                    {loading ? "Scanning…" : "No entries loaded. Click Scan to query this namespace."}
                  </td>
                </tr>
              )}
            </tbody>
          </table>
          <div className="flex items-center justify-between border-t border-slate-200 px-4 py-2.5 text-xs dark:border-emerald-950">
            <span className="font-mono text-slate-500">Showing {rows.length} record(s) · Page {cursorStack.length}</span>
            <div className="flex gap-2">
              <button
                type="button"
                disabled={cursorStack.length <= 1}
                onClick={() => {
                  const prevStack = cursorStack.slice(0, -1);
                  setCursorStack(prevStack);
                  loadPage(prevStack[prevStack.length - 1] ?? null);
                }}
                className="rounded border border-slate-300 px-2.5 py-1 disabled:opacity-40 dark:border-emerald-950"
              >
                Prev
              </button>
              <button
                type="button"
                disabled={!hasMore || !nextCursor}
                onClick={() => {
                  if (nextCursor) {
                    setCursorStack((s) => [...s, nextCursor]);
                    loadPage(nextCursor);
                  }
                }}
                className="rounded border border-slate-300 px-2.5 py-1 disabled:opacity-40 dark:border-emerald-950"
              >
                Next
              </button>
            </div>
          </div>
        </div>

        {/* Record Value Editor */}
        <div className="lg:col-span-2 rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] space-y-3">
          <div className="flex items-center justify-between">
            <h2 className="text-sm font-semibold">Record Inspector &amp; Editor</h2>
            <button
              type="button"
              onClick={() => {
                setEditKey("");
                setEditVal("");
                setOrigVal(null);
                setEditB64("");
                setConfirmDelete(false);
              }}
              className="inline-flex items-center gap-1 rounded border border-slate-300 px-2 py-0.5 text-xs dark:border-emerald-950"
            >
              <Plus className="h-3 w-3" /> New
            </button>
          </div>

          <div>
            <label className="block text-xs text-slate-500 mb-1">Key</label>
            <div className="flex gap-1">
              <input
                value={editKey}
                onChange={(e) => setEditKey(e.target.value)}
                placeholder="record:key"
                className="flex-1 rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
              />
              <button
                type="button"
                onClick={() => navigator.clipboard?.writeText(editKey)}
                title="Copy key"
                className="rounded border border-slate-300 px-2 dark:border-emerald-950"
              >
                <Copy className="h-3.5 w-3.5" />
              </button>
            </div>
          </div>

          <div>
            <div className="flex items-center justify-between mb-1">
              <label className="text-xs text-slate-500">Representation (Raw storage is untyped bytes)</label>
              <select
                value={repr}
                onChange={(e) => setRepr(e.target.value as ValueRepr)}
                className="rounded border border-slate-300 px-1.5 py-0.5 font-mono text-[11px] dark:border-emerald-950 dark:bg-[#080C0A]"
              >
                <option value="text">Text (UTF-8)</option>
                <option value="json">JSON</option>
                <option value="number">Numeric</option>
                <option value="hex">Hex</option>
                <option value="base64">Base64</option>
              </select>
            </div>
            {repr === "text" ? (
              <textarea
                rows={5}
                value={editVal}
                onChange={(e) => setEditVal(e.target.value)}
                className="w-full rounded-lg border border-slate-300 bg-slate-50 p-2.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
              />
            ) : (
              <pre className="max-h-40 overflow-auto rounded-lg border border-slate-200 bg-slate-100 p-2.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]">
                {renderFormattedValue()}
              </pre>
            )}
          </div>

          {origVal !== null && origVal !== editVal && (
            <div className="rounded border border-amber-500/30 bg-amber-500/10 p-2 font-mono text-[11px]">
              <div>- old: {origVal.slice(0, 60)}</div>
              <div className="text-emerald-600 dark:text-[#5EFF88]">+ new: {editVal.slice(0, 60)}</div>
            </div>
          )}

          <div>
            <label className="block text-xs text-slate-500 mb-1">Idempotency RequestId (Optional)</label>
            <input
              value={reqId}
              onChange={(e) => setReqId(e.target.value)}
              placeholder="auto-generated if empty"
              className="w-full rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
            />
          </div>

          <div className="flex flex-wrap gap-2">
            <button
              type="button"
              onClick={saveRecord}
              className="rounded-lg bg-emerald-600 px-3 py-1.5 text-xs font-semibold text-white hover:bg-emerald-500 dark:bg-[#5EFF88] dark:text-[#071A0E]"
            >
              Put (Replicated Commit)
            </button>
            {!confirmDelete ? (
              <button
                type="button"
                disabled={!editKey}
                onClick={() => setConfirmDelete(true)}
                className="inline-flex items-center gap-1 rounded-lg border border-red-500/40 px-3 py-1.5 text-xs text-red-500 disabled:opacity-40"
              >
                <Trash2 className="h-3.5 w-3.5" /> Delete
              </button>
            ) : (
              <button
                type="button"
                onClick={executeDelete}
                className="rounded-lg bg-red-600 px-3 py-1.5 text-xs font-semibold text-white"
              >
                Confirm Tombstone Delete
              </button>
            )}
          </div>
          {opResult && <p className="font-mono text-xs text-emerald-700 dark:text-[#5EFF88]">{opResult}</p>}
        </div>
      </div>
    </div>
  );
}
