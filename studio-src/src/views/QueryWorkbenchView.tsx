import { useState } from "react";
import { Play, Save, Terminal } from "lucide-react";
import { gateway } from "../lib/gateway";

const TEMPLATES = [
  { label: "SCAN prefix", cmd: "SCAN prefix=user: limit=20" },
  { label: "PUT record", cmd: 'PUT app:greeting "hello-quorum"' },
  { label: "GET record", cmd: "GET app:greeting" },
  { label: "DELETE record", cmd: "DELETE app:greeting" },
  { label: "CLUSTER STATUS", cmd: "CLUSTER STATUS" },
  { label: "ATOMIC BATCH", cmd: 'BATCH [{"op":"put","key":"acct:1","value":"500"},{"op":"put","key":"acct:2","value":"500"}]' },
];

export function QueryWorkbenchView({ namespace }: { namespace: string }) {
  const [command, setCommand] = useState("SCAN limit=25");
  const [result, setResult] = useState<string>("");
  const [durationMs, setDurationMs] = useState<number | null>(null);
  const [running, setRunning] = useState(false);
  const [history, setHistory] = useState<string[]>([]);
  const [saved, setSaved] = useState<Array<{ label: string; cmd: string }>>(TEMPLATES);

  async function runCmd() {
    if (!command.trim()) return;
    setRunning(true);
    const t0 = performance.now();
    try {
      const res = await gateway.executeCommand(command, namespace);
      setDurationMs(Math.round(performance.now() - t0));
      setResult(JSON.stringify(res, null, 2));
      setHistory((h) => [command, ...h.filter((x) => x !== command)].slice(0, 15));
    } catch (err) {
      setDurationMs(Math.round(performance.now() - t0));
      setResult(JSON.stringify({ ok: false, error: err instanceof Error ? err.message : String(err) }, null, 2));
    } finally {
      setRunning(false);
    }
  }

  return (
    <div className="space-y-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Native Query Workbench</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Executes QuorumDB&apos;s native command grammar directly over the authenticated REST gateway (<code className="font-mono">POST /v1/command</code>). QuorumDB does not expose SQL; all commands map directly to <code className="font-mono">ReadIndex</code> reads and <code className="font-mono">BatchCommit</code> mutations.
        </p>
      </div>

      <div className="flex flex-wrap gap-2">
        {saved.map((t) => (
          <button
            key={t.label}
            type="button"
            onClick={() => setCommand(t.cmd)}
            className="rounded-lg border border-slate-300 bg-white px-2.5 py-1 font-mono text-xs hover:border-emerald-500 dark:border-emerald-950 dark:bg-[#111714]"
          >
            {t.label}
          </button>
        ))}
      </div>

      <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714] space-y-3">
        <div className="flex items-center justify-between text-xs text-slate-500">
          <span className="flex items-center gap-1.5 font-mono">
            <Terminal className="h-3.5 w-3.5 text-emerald-500" />
            Namespace: <strong>{namespace}</strong> · Grammar: GET | PUT | DELETE | SCAN | BATCH | STATUS | CLUSTER STATUS | REQUEST RESOLVE
          </span>
          <span>Shortcut: Ctrl+Enter</span>
        </div>

        <textarea
          rows={4}
          value={command}
          onChange={(e) => setCommand(e.target.value)}
          onKeyDown={(e) => {
            if ((e.ctrlKey || e.metaKey) && e.key === "Enter") {
              e.preventDefault();
              runCmd();
            }
          }}
          className="w-full rounded-lg border border-slate-300 bg-slate-900 text-emerald-200 p-3 font-mono text-xs outline-none focus:border-emerald-500 dark:border-emerald-950"
        />

        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex gap-2">
            <button
              type="button"
              disabled={running}
              onClick={runCmd}
              className="inline-flex items-center gap-1.5 rounded-lg bg-emerald-600 px-4 py-1.5 text-xs font-semibold text-white hover:bg-emerald-500 dark:bg-[#5EFF88] dark:text-[#071A0E]"
            >
              <Play className="h-3.5 w-3.5" /> {running ? "Executing…" : "Execute"}
            </button>
            <button
              type="button"
              onClick={() => {
                const name = command.split(/\s+/)[0] || "Custom";
                setSaved((s) => [...s, { label: `${name} (${s.length + 1})`, cmd: command }]);
              }}
              className="inline-flex items-center gap-1.5 rounded-lg border border-slate-300 px-3 py-1.5 text-xs dark:border-emerald-950"
            >
              <Save className="h-3.5 w-3.5" /> Save Snippet
            </button>
          </div>
          {durationMs !== null && <span className="font-mono text-xs text-slate-400">Elapsed: {durationMs} ms</span>}
        </div>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-4 gap-5">
        <div className="lg:col-span-3 rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714]">
          <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-500 mb-2">Execution Output</h2>
          <pre className="max-h-96 overflow-auto rounded-lg bg-slate-950 p-3 font-mono text-xs text-slate-100">
            {result || "Run a command above to inspect server response JSON."}
          </pre>
        </div>

        <div className="rounded-xl border border-slate-200 bg-white p-4 dark:border-emerald-950/80 dark:bg-[#111714]">
          <h2 className="text-xs font-semibold uppercase tracking-wider text-slate-500 mb-2">Recent History</h2>
          {history.length === 0 ? (
            <p className="text-xs text-slate-500">No executed commands yet.</p>
          ) : (
            <ul className="space-y-1.5">
              {history.map((h, i) => (
                <li key={i}>
                  <button
                    type="button"
                    onClick={() => setCommand(h)}
                    className="w-full truncate rounded border border-slate-200 px-2 py-1 text-left font-mono text-[11px] hover:border-emerald-500 dark:border-emerald-950"
                  >
                    {h}
                  </button>
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>
    </div>
  );
}
