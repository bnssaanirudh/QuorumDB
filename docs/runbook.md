# QuorumDB Operational Runbook (`v0.3.0`)

## 1. Starting a 3-Node or 5-Node Secured Cluster

```sh
# 1. Generate local mTLS CA, node SAN certs (`quorumdb-node-<id>`), and RBAC tokens
python3 scripts/gen_dev_certs.py --out-dir infra/certs --env-out infra/.env --nodes 3

# 2. Launch nodes (repeating --peer for each peer id=host:port)
quorum-server --node-id 1 --cluster-id prod-a --listen 127.0.0.1:7101 --metrics-addr 127.0.0.1:9101 \
  --peer 2=127.0.0.1:7102 --peer 3=127.0.0.1:7103 --data-dir ./data/n1 \
  --tls-ca infra/certs/ca.crt.pem --tls-cert infra/certs/node1.crt.pem --tls-key infra/certs/node1.key.pem \
  --require-client-mtls --ro-token "$RO" --rw-token "$RW" --admin-token "$ADM" --peer-token "$PEER"
```

## 2. Monitoring Health & Failover

- **Liveness (`/health`):** Returns `200 OK {"status":"ok"}` unauthenticated (safe for Docker `HEALTHCHECK`); returns full `{role, term, commit_index, last_applied, leader_hint}` when presented with a Read/Admin Bearer token.
- **Prometheus (`/metrics`):** Requires `Admin` Bearer token (`--admin-token` / `--auth-token`). Inspect `quorum_node_is_leader`, `quorum_raft_term`, `quorum_commit_index - quorum_last_applied`, `quorum_raft_log_bytes`, and `quorum_compactions_total`.
- **Live Web Control Plane:** `python3 scripts/serve_ui.py --port 8080 --cluster-endpoints 127.0.0.1:7101=127.0.0.1:9101,...`

## 3. Resolving Poisoned or Corrupted Node Directories

- QuorumDB fails closed on interior WAL/SSTable/QRLG checksum mismatches or missing SSTables and transitions `/health` to `503 Service Unavailable`.
- **Never** run `SnapshotRestore` against an active clustered peer (`quorum-server` rejects it).
- Replace the failed node or wipe its data directory cleanly and restart; as long as a cluster majority remains healthy, the leader brings the empty/lagging follower up via `AppendEntries` or `InstallSnapshot`.

## 4. Disaster Recovery After Total Majority Loss

1. Locate the highest-index verified `.qsnap` file (`snap-*.qsnap`) from the surviving/archived node directory matching `--cluster-id`.
2. Stop any surviving old nodes cleanly and allocate **empty** target directories on the replacement hosts (`n1`, `n2`, `n3`).
3. Bootstrap every replacement node offline:
   ```sh
   quorum --db ./data/n1 restore-cluster --snapshot ./snap-xxx.qsnap --cluster-id <cluster_id>
   ```
4. Start the replacement cluster with identical static `--cluster-id` and `--peer` configuration.

## 5. Certificate Rotation & Restart Compatibility

- Renewed CA/leaf certificates with the same CA bundle and matching `quorumdb-node-<id>` SAN require a rolling node restart (restart followers one by one while quorum stays healthy, then step down/restart the leader).
- Never alter `--cluster-id`, `--node-id`, or member IDs on an existing data directory without running offline disaster recovery (`QRMB` `cluster_membership.json` rejects mismatched restarts).
