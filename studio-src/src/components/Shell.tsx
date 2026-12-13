import React from "react";
import {
  Activity,
  Bell,
  BookOpen,
  Boxes,
  CheckCircle2,
  Cloud,
  Command as CommandIcon,
  Database,
  FileSearch,
  GitBranch,
  HardDrive,
  History,
  Menu,
  Moon,
  Search,
  ShieldCheck,
  Sun,
  Terminal,
  Wrench,
  X,
} from "lucide-react";
import type { AlertItem, AuthRole, ClusterStatusPayload, StudioViewId } from "../types/api";

export interface NavItem {
  id: StudioViewId;
  label: string;
  group: "Operations" | "Reliability & Storage" | "Platform & Security";
  icon: React.ComponentType<{ className?: string }>;
  keywords: string;
}

export const NAV_ITEMS: NavItem[] = [
  { id: "overview", label: "Overview", group: "Operations", icon: Activity, keywords: "dashboard telemetry health sse metrics" },
  { id: "onboarding", label: "Setup & Diagnostics", group: "Operations", icon: CheckCircle2, keywords: "connect wizard tls dns doctor quickstart" },
  { id: "clusters", label: "Cluster & Consensus", group: "Operations", icon: GitBranch, keywords: "raft topology reactflow term leader lag" },
  { id: "explorer", label: "Data Explorer", group: "Operations", icon: Database, keywords: "keys namespaces prefix scan table editor csv jsonl" },
  { id: "workbench", label: "Query Workbench", group: "Operations", icon: Terminal, keywords: "command put get delete scan cli grammar" },
  { id: "transactions", label: "Transaction Builder", group: "Operations", icon: Boxes, keywords: "atomic batch commit idempotency" },
  { id: "resolver", label: "Request Inspector", group: "Operations", icon: FileSearch, keywords: "ambiguous requestid receipt payload hash" },
  { id: "monitoring", label: "Monitoring & Alerts", group: "Reliability & Storage", icon: Bell, keywords: "prometheus alerts threshold quorum lag" },
  { id: "backups", label: "Backups & Recovery", group: "Reliability & Storage", icon: History, keywords: "snapshot export restore-cluster disaster recovery" },
  { id: "forensics", label: "Storage Forensics", group: "Reliability & Storage", icon: HardDrive, keywords: "wal qwal sstable raft segment manifest" },
  { id: "access", label: "Access & Audit", group: "Platform & Security", icon: ShieldCheck, keywords: "rbac token auth session audit logs" },
  { id: "developer", label: "Developer Tools", group: "Platform & Security", icon: Wrench, keywords: "openapi sdk python typescript rust docs" },
  { id: "cloud", label: "Cloud & Settings", group: "Platform & Security", icon: Cloud, keywords: "theme settings cloud preview self-hosted" },
];

export class StudioErrorBoundary extends React.Component<
  { children: React.ReactNode },
  { error: Error | null }
> {
  constructor(props: { children: React.ReactNode }) {
    super(props);
    this.state = { error: null };
  }

  static getDerivedStateFromError(error: Error) {
    return { error };
  }

  render() {
    if (this.state.error) {
      return (
        <div className="m-6 rounded-xl border border-red-500/40 bg-red-950/30 p-6 text-red-100">
          <h2 className="text-lg font-semibold">Studio Render Error</h2>
          <p className="mt-2 font-mono text-sm text-red-200">{this.state.error.message}</p>
          <button
            type="button"
            onClick={() => this.setState({ error: null })}
            className="mt-4 rounded-lg bg-red-500/20 px-3 py-1.5 text-sm font-medium hover:bg-red-500/30"
          >
            Reset View
          </button>
        </div>
      );
    }
    return this.props.children;
  }
}

interface ShellProps {
  activeView: StudioViewId;
  onSelectView: (id: StudioViewId) => void;
  namespace: string;
  onChangeNamespace: (ns: string) => void;
  theme: "dark" | "light";
  onToggleTheme: () => void;
  cluster?: ClusterStatusPayload;
  sseConnected: boolean;
  isStale: boolean;
  role: AuthRole;
  alerts: AlertItem[];
  children: React.ReactNode;
}

export function Shell({
  activeView,
  onSelectView,
  namespace,
  onChangeNamespace,
  theme,
  onToggleTheme,
  cluster,
  sseConnected,
  isStale,
  role,
  alerts,
  children,
}: ShellProps) {
  const [sidebarOpen, setSidebarOpen] = React.useState(false);
  const [paletteOpen, setPaletteOpen] = React.useState(false);
  const [alertsOpen, setAlertsOpen] = React.useState(false);
  const [paletteQuery, setPaletteQuery] = React.useState("");

  React.useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setPaletteOpen((v) => !v);
      } else if (e.key === "Escape") {
        setPaletteOpen(false);
        setAlertsOpen(false);
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);

  const currentNav = NAV_ITEMS.find((n) => n.id === activeView) ?? NAV_ITEMS[0]!;
  const groups: Array<NavItem["group"]> = ["Operations", "Reliability & Storage", "Platform & Security"];
  const filteredNav = NAV_ITEMS.filter(
    (n) =>
      n.label.toLowerCase().includes(paletteQuery.toLowerCase()) ||
      n.keywords.toLowerCase().includes(paletteQuery.toLowerCase()),
  );

  const onlineNodes = cluster?.nodes.filter((n) => n.connected).length ?? 0;
  const totalNodes = cluster?.nodes.length ?? 0;

  return (
    <div className="min-h-screen bg-slate-50 text-slate-900 dark:bg-[#0B0F0D] dark:text-slate-100 flex">
      {/* Sidebar */}
      <aside
        aria-label="Primary Studio Navigation"
        className={`fixed inset-y-0 left-0 z-40 w-64 transform border-r border-slate-200 bg-white transition-transform dark:border-emerald-950/70 dark:bg-[#0E1411] lg:static lg:translate-x-0 ${
          sidebarOpen ? "translate-x-0" : "-translate-x-full"
        } flex flex-col`}
      >
        <div className="flex items-center justify-between border-b border-slate-200 px-4 py-4 dark:border-emerald-950/70">
          <div className="flex items-center gap-2.5">
            <span className="inline-flex h-7 w-7 items-center justify-center rounded-md bg-emerald-500/20 text-emerald-700 dark:text-[#5EFF88] font-mono font-bold text-sm border border-emerald-500/40">
              Q
            </span>
            <div>
              <div className="text-sm font-semibold tracking-tight">QuorumDB Studio</div>
              <div className="font-mono text-[11px] text-slate-500 dark:text-emerald-300/70">
                v0.3.0 Self-Hosted
              </div>
            </div>
          </div>
          <button
            type="button"
            aria-label="Close navigation"
            className="rounded p-1 lg:hidden hover:bg-slate-100 dark:hover:bg-white/5"
            onClick={() => setSidebarOpen(false)}
          >
            <X className="h-4 w-4" />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto px-3 py-3 space-y-5">
          {groups.map((grp) => (
            <div key={grp}>
              <div className="px-2 pb-1.5 text-[11px] font-semibold uppercase tracking-wider text-slate-400 dark:text-slate-500">
                {grp}
              </div>
              <div className="space-y-0.5">
                {NAV_ITEMS.filter((i) => i.group === grp).map((item) => {
                  const Icon = item.icon;
                  const active = item.id === activeView;
                  return (
                    <button
                      key={item.id}
                      type="button"
                      onClick={() => {
                        onSelectView(item.id);
                        setSidebarOpen(false);
                      }}
                      className={`w-full flex items-center gap-2.5 rounded-lg px-2.5 py-2 text-left text-sm transition ${
                        active
                          ? "bg-emerald-600/10 text-emerald-800 font-medium border border-emerald-600/30 dark:bg-[#5EFF88]/10 dark:text-[#5EFF88] dark:border-[#5EFF88]/30"
                          : "text-slate-600 hover:bg-slate-100 dark:text-slate-300 dark:hover:bg-white/5"
                      }`}
                    >
                      <Icon className="h-4 w-4 shrink-0" />
                      <span className="truncate">{item.label}</span>
                    </button>
                  );
                })}
              </div>
            </div>
          ))}
        </div>

        <div className="border-t border-slate-200 p-3 text-xs dark:border-emerald-950/70 space-y-2">
          <div className="flex items-center justify-between">
            <span className="text-slate-500 dark:text-slate-400">Active Namespace</span>
            <span className="font-mono text-emerald-700 dark:text-[#5EFF88]">{namespace}</span>
          </div>
          <input
            aria-label="Active namespace"
            value={namespace}
            onChange={(e) => onChangeNamespace(e.target.value)}
            className="w-full rounded-md border border-slate-300 bg-slate-50 px-2.5 py-1 font-mono text-xs dark:border-emerald-950 dark:bg-[#080C0A]"
          />
          <a
            href="/"
            className="flex items-center gap-1.5 text-slate-500 hover:text-emerald-700 dark:text-slate-400 dark:hover:text-[#5EFF88]"
          >
            <BookOpen className="h-3.5 w-3.5" />
            <span>Website, Evidence &amp; Labs</span>
          </a>
        </div>
      </aside>

      {/* Main Content */}
      <div className="flex-1 flex flex-col min-w-0">
        <header className="sticky top-0 z-30 border-b border-slate-200 bg-white/90 backdrop-blur dark:border-emerald-950/70 dark:bg-[#0B0F0D]/90 px-4 py-2.5 flex flex-wrap items-center justify-between gap-3">
          <div className="flex items-center gap-3">
            <button
              type="button"
              aria-label="Open navigation"
              onClick={() => setSidebarOpen(true)}
              className="rounded-md p-1.5 lg:hidden hover:bg-slate-100 dark:hover:bg-white/5"
            >
              <Menu className="h-5 w-5" />
            </button>
            <nav aria-label="Breadcrumb" className="flex items-center gap-2 text-sm">
              <span className="text-slate-400 dark:text-slate-500">default</span>
              <span className="text-slate-400">/</span>
              <span className="font-semibold">{currentNav.label}</span>
            </nav>
          </div>

          <div className="flex items-center gap-2">
            <button
              type="button"
              onClick={() => setPaletteOpen(true)}
              className="hidden sm:flex items-center gap-2 rounded-lg border border-slate-300 bg-slate-50 px-2.5 py-1.5 text-xs text-slate-600 hover:border-emerald-500/50 dark:border-emerald-950 dark:bg-[#111714] dark:text-slate-300"
            >
              <Search className="h-3.5 w-3.5" />
              <span>Command Palette</span>
              <kbd className="rounded bg-slate-200 px-1 py-0.5 font-mono text-[10px] dark:bg-black/40">Ctrl+K</kbd>
            </button>

            <span
              className={`inline-flex items-center gap-1.5 rounded-full px-2.5 py-1 font-mono text-xs border ${
                onlineNodes > 0 && !isStale
                  ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-700 dark:text-[#5EFF88]"
                  : isStale
                    ? "border-amber-500/40 bg-amber-500/10 text-amber-600 dark:text-amber-300"
                    : "border-red-500/40 bg-red-500/10 text-red-600 dark:text-red-300"
              }`}
            >
              <span className={`h-2 w-2 rounded-full ${onlineNodes > 0 ? "bg-emerald-500 dark:bg-[#5EFF88]" : "bg-red-500"}`} />
              {onlineNodes > 0
                ? `${sseConnected ? "SSE LIVE" : "POLL"} · ${onlineNodes}/${totalNodes} up · Leader ${cluster?.leader_id ?? "—"} · T${cluster?.term ?? 0}`
                : "DISCONNECTED"}
            </span>

            <span className="rounded-md border border-slate-300 px-2 py-1 font-mono text-xs dark:border-emerald-950">
              {role}
            </span>

            <button
              type="button"
              aria-label="Open alert notifications"
              onClick={() => setAlertsOpen((v) => !v)}
              className="relative rounded-lg border border-slate-300 p-1.5 hover:bg-slate-100 dark:border-emerald-950 dark:hover:bg-white/5"
            >
              <Bell className="h-4 w-4" />
              {alerts.length > 0 && (
                <span className="absolute -top-1 -right-1 inline-flex h-4 min-w-[16px] items-center justify-center rounded-full bg-amber-500 px-1 text-[10px] font-bold text-black">
                  {alerts.length}
                </span>
              )}
            </button>

            <button
              type="button"
              aria-label="Toggle color theme"
              onClick={onToggleTheme}
              className="rounded-lg border border-slate-300 p-1.5 hover:bg-slate-100 dark:border-emerald-950 dark:hover:bg-white/5"
            >
              {theme === "dark" ? <Sun className="h-4 w-4" /> : <Moon className="h-4 w-4" />}
            </button>
          </div>
        </header>

        {alertsOpen && (
          <div
            role="region"
            aria-label="Active Cluster Alerts"
            className="border-b border-slate-200 bg-slate-100/80 px-5 py-3 dark:border-emerald-950 dark:bg-[#101813]"
          >
            <div className="flex items-center justify-between mb-2">
              <span className="text-xs font-semibold uppercase tracking-wider">Measured Cluster Notifications</span>
              <button type="button" onClick={() => setAlertsOpen(false)} className="text-xs underline">
                Dismiss
              </button>
            </div>
            {alerts.length === 0 ? (
              <p className="text-xs text-slate-500">No threshold violations detected across reachable nodes.</p>
            ) : (
              <ul className="space-y-1.5 text-xs">
                {alerts.map((a) => (
                  <li key={a.id} className="flex items-center justify-between rounded border border-amber-500/30 bg-amber-500/10 px-3 py-1.5">
                    <span>
                      <strong className="uppercase mr-2">[{a.severity}]</strong>
                      {a.title} — {a.detail}
                    </span>
                    <span className="font-mono text-[11px] opacity-75">
                      {new Date(a.ts_ms).toLocaleTimeString()}
                    </span>
                  </li>
                ))}
              </ul>
            )}
          </div>
        )}

        <main className="flex-1 p-4 md:p-6 max-w-[1440px] w-full mx-auto">
          <StudioErrorBoundary>{children}</StudioErrorBoundary>
        </main>
      </div>

      {/* Command Palette Modal */}
      {paletteOpen && (
        <div
          role="dialog"
          aria-modal="true"
          aria-label="Command Palette"
          className="fixed inset-0 z-50 flex items-start justify-center bg-black/60 pt-20 px-4"
          onClick={() => setPaletteOpen(false)}
        >
          <div
            className="w-full max-w-lg rounded-xl border border-slate-300 bg-white shadow-2xl dark:border-emerald-900 dark:bg-[#111714]"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center gap-2 border-b border-slate-200 px-3 py-2.5 dark:border-emerald-950">
              <CommandIcon className="h-4 w-4 text-slate-400" />
              <input
                autoFocus
                placeholder="Jump to QuorumDB Studio view…"
                value={paletteQuery}
                onChange={(e) => setPaletteQuery(e.target.value)}
                className="w-full bg-transparent text-sm outline-none"
              />
              <button type="button" onClick={() => setPaletteOpen(false)} className="text-xs text-slate-400">
                ESC
              </button>
            </div>
            <div className="max-h-80 overflow-y-auto p-2 space-y-1">
              {filteredNav.map((item) => {
                const Icon = item.icon;
                return (
                  <button
                    key={item.id}
                    type="button"
                    onClick={() => {
                      onSelectView(item.id);
                      setPaletteOpen(false);
                      setPaletteQuery("");
                    }}
                    className="w-full flex items-center justify-between rounded-lg px-3 py-2 text-sm hover:bg-emerald-500/10 text-left"
                  >
                    <span className="flex items-center gap-2.5">
                      <Icon className="h-4 w-4 text-emerald-600 dark:text-[#5EFF88]" />
                      <span>{item.label}</span>
                    </span>
                    <span className="text-xs text-slate-400">{item.group}</span>
                  </button>
                );
              })}
              {filteredNav.length === 0 && (
                <div className="px-3 py-4 text-center text-xs text-slate-500">No matching views</div>
              )}
            </div>
          </div>
        </div>
      )}
    </div>
  );
}
