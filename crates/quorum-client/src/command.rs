//! Native QuorumDB command parser & executor for the Query Workbench (Track H).

use quorum_core::types::WriteOp;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{ClientError, ClusterClient};

#[derive(Deserialize)]
struct BatchOpInput {
    op: String,
    key: String,
    value: Option<String>,
}

fn tokenize(input: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut in_quotes = false;
    let mut escaped = false;

    for c in input.chars() {
        if escaped {
            cur.push(c);
            escaped = false;
            continue;
        }
        if c == '\\' && in_quotes {
            escaped = true;
            continue;
        }
        if c == '"' {
            in_quotes = !in_quotes;
            continue;
        }
        if !in_quotes && c.is_whitespace() {
            if !cur.is_empty() {
                tokens.push(std::mem::take(&mut cur));
            }
            continue;
        }
        cur.push(c);
    }
    if in_quotes {
        return Err("unterminated double quote in command".to_string());
    }
    if !cur.is_empty() {
        tokens.push(cur);
    }
    Ok(tokens)
}

pub fn execute_native_command(
    client: &ClusterClient,
    namespace: &str,
    raw_command: &str,
    auth_token: Option<&str>,
) -> Result<Value, ClientError> {
    let trimmed = raw_command.trim();
    if trimmed.is_empty() {
        return Err(ClientError::BadRequest("empty command".to_string()));
    }
    let upper = trimmed.to_ascii_uppercase();

    if upper == "STATUS" || upper == "CLUSTER STATUS" {
        let nodes = client.cluster_status(auth_token);
        return Ok(json!({ "ok": true, "command": "CLUSTER STATUS", "nodes": nodes }));
    }

    if let Some(rest) = trimmed
        .strip_prefix("BATCH ")
        .or_else(|| trimmed.strip_prefix("batch "))
    {
        let items: Vec<BatchOpInput> = serde_json::from_str(rest.trim())
            .map_err(|e| ClientError::BadRequest(format!("invalid BATCH JSON array: {e}")))?;
        let mut ops = Vec::with_capacity(items.len());
        for item in items {
            match item.op.to_ascii_lowercase().as_str() {
                "put" => ops.push(WriteOp::Put {
                    key: item.key.into_bytes(),
                    value: item.value.unwrap_or_default().into_bytes(),
                }),
                "delete" => ops.push(WriteOp::Delete {
                    key: item.key.into_bytes(),
                }),
                other => {
                    return Err(ClientError::BadRequest(format!(
                        "unsupported BATCH op '{other}'"
                    )))
                }
            }
        }
        let (rid, phash, st) = client.batch_commit(namespace, None, ops, auth_token)?;
        return Ok(json!({
            "ok": true,
            "command": "BATCH",
            "namespace": namespace,
            "request_id": rid,
            "payload_hash": phash,
            "status": st,
        }));
    }

    let tokens = tokenize(trimmed).map_err(ClientError::BadRequest)?;
    let verb = tokens[0].to_ascii_uppercase();
    match verb.as_str() {
        "GET" => {
            if tokens.len() != 2 {
                return Err(ClientError::BadRequest("Usage: GET <key>".to_string()));
            }
            let (val, leader_hint) = client.get(namespace, tokens[1].as_bytes(), auth_token)?;
            Ok(json!({
                "ok": true,
                "command": "GET",
                "namespace": namespace,
                "key": tokens[1],
                "found": val.is_some(),
                "value_utf8": val.as_ref().and_then(|v| String::from_utf8(v.clone()).ok()),
                "value_bytes": val.as_ref().map_or(0, Vec::len),
                "leader_hint": leader_hint,
            }))
        }
        "PUT" => {
            if tokens.len() != 3 {
                return Err(ClientError::BadRequest(
                    "Usage: PUT <key> \"<value>\"".to_string(),
                ));
            }
            let ops = vec![WriteOp::Put {
                key: tokens[1].as_bytes().to_vec(),
                value: tokens[2].as_bytes().to_vec(),
            }];
            let (rid, phash, st) = client.batch_commit(namespace, None, ops, auth_token)?;
            Ok(json!({
                "ok": true,
                "command": "PUT",
                "namespace": namespace,
                "key": tokens[1],
                "request_id": rid,
                "payload_hash": phash,
                "status": st,
            }))
        }
        "DELETE" => {
            if tokens.len() != 2 {
                return Err(ClientError::BadRequest("Usage: DELETE <key>".to_string()));
            }
            let ops = vec![WriteOp::Delete {
                key: tokens[1].as_bytes().to_vec(),
            }];
            let (rid, phash, st) = client.batch_commit(namespace, None, ops, auth_token)?;
            Ok(json!({
                "ok": true,
                "command": "DELETE",
                "namespace": namespace,
                "key": tokens[1],
                "request_id": rid,
                "payload_hash": phash,
                "status": st,
            }))
        }
        "SCAN" => {
            let mut prefix = String::new();
            let mut limit = 50usize;
            for tok in &tokens[1..] {
                if let Some(p) = tok.strip_prefix("prefix=") {
                    prefix = p.to_string();
                } else if let Some(l) = tok.strip_prefix("limit=") {
                    limit = l
                        .parse::<usize>()
                        .map_err(|_| ClientError::BadRequest(format!("invalid limit '{l}'")))?
                        .clamp(1, 500);
                } else {
                    return Err(ClientError::BadRequest(
                        "Usage: SCAN [prefix=<p>] [limit=<n>]".to_string(),
                    ));
                }
            }
            let (rows, has_more, leader_hint) =
                client.scan(namespace, prefix.into_bytes(), None, limit, auth_token)?;
            let out: Vec<Value> = rows
                .into_iter()
                .map(|(k, v)| {
                    json!({
                        "key_utf8": String::from_utf8_lossy(&k),
                        "value_utf8": String::from_utf8(v.clone()).ok(),
                        "value_bytes": v.len(),
                    })
                })
                .collect();
            Ok(json!({
                "ok": true,
                "command": "SCAN",
                "namespace": namespace,
                "count": out.len(),
                "has_more": has_more,
                "leader_hint": leader_hint,
                "entries": out,
            }))
        }
        "REQUEST" if tokens.len() == 4 && tokens[1].eq_ignore_ascii_case("RESOLVE") => {
            let (st, leader_hint) = client.resolve_txn(&tokens[2], &tokens[3], auth_token)?;
            Ok(json!({
                "ok": true,
                "command": "REQUEST RESOLVE",
                "request_id": tokens[2],
                "status": st,
                "leader_hint": leader_hint,
            }))
        }
        _ => Err(ClientError::BadRequest(format!(
            "Unsupported command '{}'. Allowed: GET, PUT, DELETE, SCAN, BATCH, CLUSTER STATUS, REQUEST RESOLVE",
            tokens[0]
        ))),
    }
}
