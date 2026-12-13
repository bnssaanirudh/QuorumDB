//! Configurable static cluster membership validation and persistence (Track F).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::net::{SocketAddr, ToSocketAddrs};
use std::path::Path;

use quorum_core::error::{EngineError, Result};
use quorum_core::raft::NodeId;
use quorum_core::wal::sync_dir;
use serde::{Deserialize, Serialize};

pub const MEMBERSHIP_FILE: &str = "cluster_membership.json";
const MEMBERSHIP_MAGIC: [u8; 4] = *b"QRMB";
const MEMBERSHIP_VERSION: u16 = 1;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StaticMembership {
    pub format_version: u16,
    pub cluster_id: String,
    pub node_id: NodeId,
    pub member_ids: Vec<NodeId>,
}

/// Resolved or hostname-based peer endpoint (`ip:port` or `dns-name:port`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerEndpoint {
    pub node_id: NodeId,
    pub raw_addr: String,
    pub cached_addr: Option<SocketAddr>,
}

impl PeerEndpoint {
    pub fn from_socket_addr(node_id: NodeId, addr: SocketAddr) -> Self {
        Self {
            node_id,
            raw_addr: addr.to_string(),
            cached_addr: Some(addr),
        }
    }

    pub fn from_raw(node_id: NodeId, raw: String) -> std::result::Result<Self, String> {
        let trimmed = raw.trim();
        let Some((host, port_str)) = trimmed.rsplit_once(':') else {
            return Err(format!("invalid peer endpoint '{raw}', expected host:port"));
        };
        if host.is_empty() || port_str.parse::<u16>().is_err() {
            return Err(format!("invalid peer endpoint '{raw}', expected host:port"));
        }
        let cached = trimmed.parse::<SocketAddr>().ok();
        Ok(Self {
            node_id,
            raw_addr: trimmed.to_string(),
            cached_addr: cached,
        })
    }

    pub fn resolve(&mut self) -> std::io::Result<SocketAddr> {
        if let Some(addr) = self.cached_addr {
            return Ok(addr);
        }
        let mut addrs = self.raw_addr.to_socket_addrs()?;
        let picked = addrs.next().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::AddrNotAvailable,
                format!("DNS returned no address for {}", self.raw_addr),
            )
        })?;
        // Only cache static IP literals or resolved addresses cleanly (re-resolve on reconnect on DNS changes).
        if self.raw_addr.parse::<SocketAddr>().is_ok() {
            self.cached_addr = Some(picked);
        }
        Ok(picked)
    }
}

/// Validate static cluster configuration (`1`, `3`, or `5` members), check duplicate IDs/endpoints,
/// and enforce consistency against any previously persisted `cluster_membership.json`.
pub fn validate_and_persist_membership(
    data_dir: &Path,
    cluster_id: &str,
    node_id: NodeId,
    peers: &HashMap<NodeId, PeerEndpoint>,
) -> Result<StaticMembership> {
    if cluster_id.is_empty() || cluster_id.len() > 128 {
        return Err(EngineError::InvalidInput(
            "cluster_id length must be in 1..=128".to_string(),
        ));
    }
    if node_id == 0 {
        return Err(EngineError::InvalidInput(
            "node_id must be >= 1".to_string(),
        ));
    }
    if peers.contains_key(&node_id) {
        return Err(EngineError::InvalidInput(format!(
            "peers map must not contain self node_id {node_id}"
        )));
    }

    let mut seen_addrs = HashSet::new();
    let mut member_set = BTreeSet::new();
    member_set.insert(node_id);
    for (&pid, ep) in peers {
        if pid == 0 {
            return Err(EngineError::InvalidInput(
                "peer node_id must be >= 1".to_string(),
            ));
        }
        if !seen_addrs.insert(ep.raw_addr.clone()) {
            return Err(EngineError::InvalidInput(format!(
                "duplicate peer address '{}' in cluster configuration",
                ep.raw_addr
            )));
        }
        member_set.insert(pid);
    }

    let cluster_size = member_set.len();
    if !matches!(cluster_size, 1 | 3 | 5) {
        return Err(EngineError::InvalidInput(format!(
            "unsupported static cluster size {cluster_size}; supported static sizes are 1, 3, or 5"
        )));
    }

    let expected = StaticMembership {
        format_version: MEMBERSHIP_VERSION,
        cluster_id: cluster_id.to_string(),
        node_id,
        member_ids: member_set.into_iter().collect(),
    };

    if let Some(existing) = load_membership_if_exists(data_dir)? {
        if existing.cluster_id != expected.cluster_id
            || existing.node_id != expected.node_id
            || existing.member_ids != expected.member_ids
        {
            return Err(EngineError::InvalidInput(format!(
                "incompatible cluster membership on startup: persisted (cluster={}, node={}, members={:?}), configured (cluster={}, node={}, members={:?})",
                existing.cluster_id,
                existing.node_id,
                existing.member_ids,
                expected.cluster_id,
                expected.node_id,
                expected.member_ids
            )));
        }
        return Ok(existing);
    }

    save_membership_atomic(data_dir, &expected)?;
    Ok(expected)
}

pub fn load_membership_if_exists(dir: &Path) -> Result<Option<StaticMembership>> {
    let path = dir.join(MEMBERSHIP_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let mut f = File::open(&path).map_err(|source| EngineError::Io {
        op: "open cluster_membership.json",
        source,
    })?;
    let mut bytes = Vec::new();
    f.read_to_end(&mut bytes)
        .map_err(|source| EngineError::Io {
            op: "read cluster_membership.json",
            source,
        })?;
    if bytes.len() < 12 || bytes[0..4] != MEMBERSHIP_MAGIC {
        return Err(EngineError::Corruption {
            file: MEMBERSHIP_FILE.to_string(),
            offset: 0,
            detail: "invalid cluster_membership magic".to_string(),
        });
    }
    let len = u32::from_le_bytes(bytes[4..8].try_into().expect("4B")) as usize;
    if 8 + len + 4 != bytes.len() {
        return Err(EngineError::Corruption {
            file: MEMBERSHIP_FILE.to_string(),
            offset: 4,
            detail: "invalid cluster_membership length".to_string(),
        });
    }
    let crc_pos = 8 + len;
    let expected_crc = u32::from_le_bytes(bytes[crc_pos..crc_pos + 4].try_into().expect("4B"));
    if crc32c::crc32c(&bytes[..crc_pos]) != expected_crc {
        return Err(EngineError::Corruption {
            file: MEMBERSHIP_FILE.to_string(),
            offset: crc_pos as u64,
            detail: "cluster_membership CRC32C mismatch".to_string(),
        });
    }
    let parsed: StaticMembership =
        serde_json::from_slice(&bytes[8..crc_pos]).map_err(|e| EngineError::Corruption {
            file: MEMBERSHIP_FILE.to_string(),
            offset: 8,
            detail: format!("invalid cluster_membership JSON: {e}"),
        })?;
    if parsed.format_version != MEMBERSHIP_VERSION {
        return Err(EngineError::UnsupportedFormat {
            file: MEMBERSHIP_FILE.to_string(),
            found: u32::from(parsed.format_version),
        });
    }
    Ok(Some(parsed))
}

fn save_membership_atomic(dir: &Path, m: &StaticMembership) -> Result<()> {
    let payload = serde_json::to_vec(m).map_err(|e| EngineError::InvalidInput(e.to_string()))?;
    let len_u32 = u32::try_from(payload.len())
        .map_err(|_| EngineError::InvalidInput("membership exceeds u32".to_string()))?;
    let mut buf = Vec::with_capacity(8 + payload.len() + 4);
    buf.extend_from_slice(&MEMBERSHIP_MAGIC);
    buf.extend_from_slice(&len_u32.to_le_bytes());
    buf.extend_from_slice(&payload);
    let crc = crc32c::crc32c(&buf);
    buf.extend_from_slice(&crc.to_le_bytes());

    let tmp = dir.join("tmp.cluster_membership");
    let dst = dir.join(MEMBERSHIP_FILE);
    let mut f = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp)
        .map_err(|source| EngineError::Io {
            op: "create tmp.cluster_membership",
            source,
        })?;
    f.write_all(&buf).map_err(|source| EngineError::Io {
        op: "write tmp.cluster_membership",
        source,
    })?;
    f.sync_all().map_err(|source| EngineError::Io {
        op: "sync tmp.cluster_membership",
        source,
    })?;
    drop(f);
    std::fs::rename(&tmp, &dst).map_err(|source| EngineError::Io {
        op: "rename tmp.cluster_membership",
        source,
    })?;
    sync_dir(dir)
}
