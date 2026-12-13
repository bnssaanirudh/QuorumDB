export function CloudSettingsView({
  theme,
  onToggleTheme,
  pollMs,
  onChangePollMs,
}: {
  theme: "dark" | "light";
  onToggleTheme: () => void;
  pollMs: number;
  onChangePollMs: (ms: number) => void;
}) {
  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Studio Preferences &amp; QuorumDB Cloud Status</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Configure UI display preferences and inspect availability boundaries between Self-Hosted Edition and future QuorumDB Cloud.
        </p>
      </div>

      <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-4">
        <h2 className="text-base font-semibold">Display &amp; Telemetry Cadence</h2>
        <div className="flex flex-wrap items-center gap-6 text-sm">
          <div className="flex items-center gap-3">
            <span>Theme:</span>
            <button
              type="button"
              onClick={onToggleTheme}
              className="rounded-lg border border-slate-300 px-3 py-1.5 font-mono text-xs dark:border-emerald-950"
            >
              {theme === "dark" ? "Obsidian Dark (Switch to Emerald Light)" : "Emerald Light (Switch to Dark)"}
            </button>
          </div>
          <div className="flex items-center gap-3">
            <span>Fallback Poll Cadence:</span>
            <select
              value={pollMs}
              onChange={(e) => onChangePollMs(Number(e.target.value))}
              className="rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
            >
              <option value={2000}>2 seconds</option>
              <option value={5000}>5 seconds</option>
              <option value={15000}>15 seconds</option>
            </select>
          </div>
        </div>
      </div>

      <div className="rounded-xl border border-amber-500/40 bg-amber-500/5 p-5 space-y-2">
        <div className="font-mono text-xs font-semibold uppercase tracking-wider text-amber-500">
          QuorumDB Cloud — Managed Provisioning Not Provisioned (Roadmap Preview Only)
        </div>
        <p className="text-sm text-slate-600 dark:text-slate-300">
          This release targets the <strong>Self-Hosted Developer Edition</strong>. Multi-tenant hosted cloud provisioning, cloud billing, and remote multi-region VM creation are intentionally unavailable and are not simulated.
        </p>
        <p className="font-mono text-xs text-slate-500">
          Planned Cloud Control-Plane Lifecycle States: Requested → Provisioning → Ready (Readiness Gate Verified) → Degraded → Decommissioning → Deleted.
        </p>
      </div>
    </div>
  );
}
