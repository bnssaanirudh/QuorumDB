export type StudioViewId =
  | "overview"
  | "onboarding"
  | "clusters"
  | "explorer"
  | "workbench"
  | "transactions"
  | "resolver"
  | "monitoring"
  | "backups"
  | "forensics"
  | "access"
  | "developer"
  | "cloud";

export type AuthRole = "ReadOnly" | "ReadWrite" | "Admin" | "LegacyFull" | "Anonymous" | "OpenAccess";

export interface AuthSessionInfo {
  ok: boolean;
  authenticated: boolean;
  role: AuthRole;
  auth_mode: "cookie" | "bearer" | "open_cluster" | "unauthenticated";
  csrf_token?: string;
  expires_at?: number;
  cluster_reachable?: boolean;
}

export interface NodeMetrics {
  quorum_node_is_leader?: number;
  quorum_raft_term?: number;
  quorum_commit_index?: number;
  quorum_last_applied?: number;
  quorum_raft_first_index?: number;
  quorum_raft_segments?: number;
  quorum_raft_log_bytes?: number;
  quorum_snapshot_last_index?: number;
  quorum_compactions_total?: number;
  quorum_compaction_last_ms?: number;
  quorum_compaction_last_snapshot_bytes?: number;
  quorum_snapshots_installed_total?: number;
  quorum_install_snapshot_last_ms?: number;
  quorum_wal_bytes?: number;
  quorum_sstable_count?: number;
  quorum_lsm_compactions_total?: number;
  quorum_lsm_compaction_last_ms?: number;
  quorum_rpc_requests_total?: number;
  quorum_rpc_errors_total?: number;
  quorum_write_commits_total?: number;
  quorum_write_commit_latency_sum_ms?: number;
  quorum_write_commit_latency_max_ms?: number;
  quorum_raft_elections_total?: number;
}

export interface ClusterNodeSnapshot {
  endpoint: string;
  connected: boolean;
  node_id: number | null;
  role: "Leader" | "Follower" | "Candidate" | null;
  term: number | null;
  commit_index: number | null;
  last_applied: number | null;
  replication_lag: number;
  leader_hint: number | null;
  wal_bytes: number | null;
  sstable_count: number | null;
  metrics: NodeMetrics | null;
  error: string | null;
}

export interface ClusterStatusPayload {
  ok?: boolean;
  cluster_id?: string;
  leader_id: number | null;
  term: number;
  sample_ts_ms: number;
  quorum_available?: boolean;
  configured_nodes?: number;
  reachable_nodes?: number;
  nodes: ClusterNodeSnapshot[];
}

export interface TelemetryPoint {
  ts_ms: number;
  commit_index: number;
  last_applied: number;
  wal_bytes: number;
  raft_log_bytes: number;
  reachable: number;
}

export interface DiagnosticCheck {
  step: string;
  ok: boolean;
  detail: string;
  duration_ms: number;
}

export interface ConnectionDiagnoseResult {
  ok: boolean;
  leader_id: number | null;
  cluster_id: string | null;
  quorum_available: boolean;
  checks: DiagnosticCheck[];
}

export interface ExplorerEntry {
  key_utf8: string | null;
  key_b64: string;
  value_utf8: string | null;
  value_b64: string;
  value_bytes: number;
}

export interface ScanResponse {
  ok: boolean;
  namespace: string;
  count: number;
  has_more: boolean;
  next_cursor_b64: string | null;
  leader_hint: number | null;
  entries: ExplorerEntry[];
}

export interface GetRecordResponse {
  ok: boolean;
  found: boolean;
  namespace: string;
  key: string;
  value_utf8?: string | null;
  value_b64?: string;
  value_bytes?: number;
  leader_hint?: number | null;
}

export interface WriteResponse {
  ok: boolean;
  namespace: string;
  request_id: string;
  payload_hash: string;
  status: unknown;
  latency_ms?: number;
}

export interface BatchOpItem {
  id: string;
  op: "put" | "delete";
  key: string;
  value: string;
}

export interface RequestResolveResponse {
  ok: boolean;
  request_id: string;
  payload_hash?: string;
  status: unknown;
  leader_hint: number | null;
  resolved_at_ms?: number;
  retention_note?: string;
}

export interface SnapshotExportResponse {
  ok: boolean;
  manifest: {
    cluster_id: string;
    leader_node_id: number;
    raft_term: number;
    read_index: number;
    entry_count: number;
    crc32c_digest: string;
    sha256_digest: string;
  };
  exported_entries_total: number;
  preview_entries: Array<{ key_utf8: string; key_b64: string; value_bytes: number }>;
}

export interface AuditEventItem {
  ts_ms: number;
  correlation_id: string;
  action: string;
  actor_role: string;
  outcome: string;
  detail: string;
}

export interface AlertItem {
  id: string;
  severity: "critical" | "warning" | "info";
  title: string;
  detail: string;
  ts_ms: number;
}
