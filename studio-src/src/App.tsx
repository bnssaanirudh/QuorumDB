import { useEffect, useMemo, useRef, useState } from "react";
import { useQuery, useQueryClient } from "@tanstack/react-query";
import { Shell } from "./components/Shell";
import { gateway } from "./lib/gateway";
import type { AlertItem, ClusterStatusPayload, StudioViewId, TelemetryPoint } from "./types/api";
import { AccessAuditView } from "./views/AccessAuditView";
import { BackupsRecoveryView } from "./views/BackupsRecoveryView";
import { CloudSettingsView } from "./views/CloudSettingsView";
import { ClusterTopologyView } from "./views/ClusterTopologyView";
import { DataExplorerView } from "./views/DataExplorerView";
import { DeveloperToolsView } from "./views/DeveloperToolsView";
import { MonitoringAlertsView } from "./views/MonitoringAlertsView";
import { OnboardingView } from "./views/OnboardingView";
import { OverviewView } from "./views/OverviewView";
import { QueryWorkbenchView } from "./views/QueryWorkbenchView";
import { ResolverView } from "./views/ResolverView";
import { StorageForensicsView } from "./views/StorageForensicsView";
import { TransactionsView } from "./views/TransactionsView";

export function App() {
  const queryClient = useQueryClient();
  const [activeView, setActiveView] = useState<StudioViewId>("overview");
  const [namespace, setNamespace] = useState("default");
  const [theme, setTheme] = useState<"dark" | "light">(() => {
    return (localStorage.getItem("qdb_studio_theme") as "dark" | "light") || "dark";
  });
  const [pollMs, setPollMs] = useState(5000);
  const [authRevision, setAuthRevision] = useState(0);
  const [sseConnected, setSseConnected] = useState(false);
  const [sseCluster, setSseCluster] = useState<ClusterStatusPayload | undefined>(undefined);
  const [history, setHistory] = useState<TelemetryPoint[]>([]);
  const [termHistory, setTermHistory] = useState<Array<{ ts_ms: number; term: number; leader_id: number | null; note: string }>>([]);
  const lastTermRef = useRef<number | null>(null);
  const lastLeaderRef = useRef<number | null>(null);

  const [lagThreshold, setLagThreshold] = useState(50);
  const [walThresholdKb, setWalThresholdKb] = useState(65536);

  const [resolvePrefill, setResolvePrefill] = useState<{ reqId: string; payloadHash: string }>({
    reqId: "",
    payloadHash: "",
  });

  useEffect(() => {
    localStorage.setItem("qdb_studio_theme", theme);
    document.documentElement.classList.toggle("dark", theme === "dark");
  }, [theme]);

  const authQuery = useQuery({
    queryKey: ["auth-me"],
    queryFn: () => gateway.authMe(),
    refetchInterval: 15000,
    retry: false,
  });

  const statusQuery = useQuery({
    queryKey: ["cluster-status"],
    queryFn: () => gateway.clusterStatus(),
    refetchInterval: sseConnected ? false : pollMs,
    retry: false,
  });

  const cluster = useMemo(() => {
    if (!sseCluster) return statusQuery.data;
    if (!statusQuery.data) return sseCluster;
    return (statusQuery.data.sample_ts_ms ?? 0) > (sseCluster.sample_ts_ms ?? 0)
      ? statusQuery.data
      : sseCluster;
  }, [sseCluster, statusQuery.data]);

  const refreshAuthAndTelemetry = () => {
    setSseCluster(undefined);
    setSseConnected(false);
    setAuthRevision((r) => r + 1);
    queryClient.invalidateQueries({ queryKey: ["auth-me"] });
    queryClient.invalidateQueries({ queryKey: ["cluster-status"] });
  };

  // Live SSE telemetry stream (/v1/events/stream), opened when authenticated
  useEffect(() => {
    if (!authQuery.data?.authenticated) {
      setSseConnected(false);
      return;
    }
    const es = new EventSource("/v1/events/stream", { withCredentials: true });
    es.addEventListener("telemetry", (ev) => {
      try {
        const parsed = JSON.parse((ev as MessageEvent).data) as ClusterStatusPayload;
        setSseCluster(parsed);
        setSseConnected(true);
      } catch {
        // Ignore malformed frame
      }
    });
    es.onopen = () => setSseConnected(true);
    es.onerror = () => setSseConnected(false);
    return () => es.close();
  }, [authQuery.data?.authenticated, authQuery.data?.role, authRevision]);

  // Append live sample points & track real term/leader transitions
  useEffect(() => {
    if (!cluster) return;
    const up = cluster.nodes.filter((n) => n.connected);
    const commitIdx = Math.max(0, ...up.map((n) => n.commit_index ?? 0));
    const appliedIdx = Math.max(0, ...up.map((n) => n.last_applied ?? 0));
    const walBytes = up.reduce((s, n) => s + (n.wal_bytes ?? 0), 0);
    const raftBytes = up.reduce((s, n) => s + (n.metrics?.quorum_raft_log_bytes ?? 0), 0);
    setHistory((prev) =>
      [...prev, { ts_ms: cluster.sample_ts_ms || Date.now(), commit_index: commitIdx, last_applied: appliedIdx, wal_bytes: walBytes, raft_log_bytes: raftBytes, reachable: up.length }].slice(-720),
    );

    if (lastTermRef.current !== cluster.term || lastLeaderRef.current !== cluster.leader_id) {
      const note = lastTermRef.current === null ? "initial observation" : "leader/term change";
      lastTermRef.current = cluster.term;
      lastLeaderRef.current = cluster.leader_id;
      setTermHistory((prev) => [{ ts_ms: Date.now(), term: cluster.term, leader_id: cluster.leader_id, note }, ...prev].slice(0, 50));
    }
  }, [cluster]);

  const isStale = Boolean(cluster?.sample_ts_ms && Date.now() - cluster.sample_ts_ms > 12_000);

  const alerts = useMemo<AlertItem[]>(() => {
    if (!cluster) return [];
    const list: AlertItem[] = [];
    const up = cluster.nodes.filter((n) => n.connected);
    const majority = Math.floor(cluster.nodes.length / 2) + 1;
    if (cluster.nodes.length > 0 && up.length < majority) {
      list.push({
        id: "quorum-lost",
        severity: "critical",
        title: "Quorum Unavailable",
        detail: `Only ${up.length}/${cluster.nodes.length} nodes reachable (majority ${majority} needed).`,
        ts_ms: cluster.sample_ts_ms,
      });
    }
    for (const n of cluster.nodes) {
      if (!n.connected) {
        list.push({
          id: `down-${n.endpoint}`,
          severity: "warning",
          title: `Node Disconnected (${n.endpoint})`,
          detail: n.error ?? "TCP/mTLS handshake failed",
          ts_ms: cluster.sample_ts_ms,
        });
      } else {
        if (n.replication_lag > lagThreshold) {
          list.push({
            id: `lag-${n.endpoint}`,
            severity: "warning",
            title: `High Replication Lag (node-${n.node_id ?? "?"})`,
            detail: `${n.replication_lag} entries behind leader (threshold ${lagThreshold})`,
            ts_ms: cluster.sample_ts_ms,
          });
        }
        if ((n.wal_bytes ?? 0) > walThresholdKb * 1024) {
          list.push({
            id: `wal-${n.endpoint}`,
            severity: "info",
            title: `WAL Threshold Exceeded (node-${n.node_id ?? "?"})`,
            detail: `${Math.round((n.wal_bytes ?? 0) / 1024)} KiB > ${walThresholdKb} KiB`,
            ts_ms: cluster.sample_ts_ms,
          });
        }
      }
    }
    return list;
  }, [cluster, lagThreshold, walThresholdKb]);

  return (
    <Shell
      activeView={activeView}
      onSelectView={setActiveView}
      namespace={namespace}
      onChangeNamespace={setNamespace}
      theme={theme}
      onToggleTheme={() => setTheme((t) => (t === "dark" ? "light" : "dark"))}
      cluster={cluster}
      sseConnected={sseConnected}
      isStale={isStale}
      role={authQuery.data?.role ?? "Anonymous"}
      alerts={alerts}
    >
      {activeView === "overview" && (
        <OverviewView cluster={cluster} history={history} isStale={isStale} sseConnected={sseConnected} />
      )}
      {activeView === "onboarding" && (
        <OnboardingView
          namespace={namespace}
          onSignedIn={refreshAuthAndTelemetry}
          onNavigate={setActiveView}
        />
      )}
      {activeView === "clusters" && <ClusterTopologyView cluster={cluster} termHistory={termHistory} />}
      {activeView === "explorer" && (
        <DataExplorerView namespace={namespace} onNamespaceChange={setNamespace} />
      )}
      {activeView === "workbench" && <QueryWorkbenchView namespace={namespace} />}
      {activeView === "transactions" && (
        <TransactionsView
          namespace={namespace}
          onInspectRequest={(reqId, payloadHash) => {
            setResolvePrefill({ reqId, payloadHash });
            setActiveView("resolver");
          }}
        />
      )}
      {activeView === "resolver" && (
        <ResolverView
          initialRequestId={resolvePrefill.reqId}
          initialPayloadHash={resolvePrefill.payloadHash}
        />
      )}
      {activeView === "monitoring" && (
        <MonitoringAlertsView
          cluster={cluster}
          alerts={alerts}
          lagThreshold={lagThreshold}
          walThresholdKb={walThresholdKb}
          onChangeThresholds={(lag, walKb) => {
            setLagThreshold(lag);
            setWalThresholdKb(walKb);
          }}
        />
      )}
      {activeView === "backups" && <BackupsRecoveryView />}
      {activeView === "forensics" && <StorageForensicsView cluster={cluster} />}
      {activeView === "access" && (
        <AccessAuditView
          session={authQuery.data}
          onSessionChanged={refreshAuthAndTelemetry}
        />
      )}
      {activeView === "developer" && <DeveloperToolsView namespace={namespace} />}
      {activeView === "cloud" && (
        <CloudSettingsView
          theme={theme}
          onToggleTheme={() => setTheme((t) => (t === "dark" ? "light" : "dark"))}
          pollMs={pollMs}
          onChangePollMs={setPollMs}
        />
      )}
    </Shell>
  );
}
