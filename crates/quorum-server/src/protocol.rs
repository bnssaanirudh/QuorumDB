use std::io::{Read, Write};

use quorum_core::raft::{LogIndex, NodeId, RaftLogEntry, RaftRpc, Role, Term};
use quorum_core::raft_storage::snapshot::SnapshotMeta;
use quorum_core::txn::{PayloadHash, RequestId, RequestStatus};
use quorum_core::types::WriteOp;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub const WIRE_PROTOCOL_VERSION: u16 = 1;

fn b64_encode(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = chunk[0] as u32;
        let b1 = if chunk.len() > 1 { chunk[1] as u32 } else { 0 };
        let b2 = if chunk.len() > 2 { chunk[2] as u32 } else { 0 };
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((n >> 18) & 63) as usize] as char);
        out.push(TABLE[((n >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((n >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(n & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn b64_decode(s: &str) -> Result<Vec<u8>, String> {
    fn val(b: u8) -> Result<u32, String> {
        match b {
            b'A'..=b'Z' => Ok((b - b'A') as u32),
            b'a'..=b'z' => Ok((b - b'a' + 26) as u32),
            b'0'..=b'9' => Ok((b - b'0' + 52) as u32),
            b'+' => Ok(62),
            b'/' => Ok(63),
            _ => Err("invalid base64 byte".to_string()),
        }
    }
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err("invalid base64 length".to_string());
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    for chunk in bytes.as_chunks::<4>().0 {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        if chunk[2] == b'=' && chunk[3] == b'=' {
            let v = (a << 18) | (b << 12);
            out.push((v >> 16) as u8);
        } else if chunk[3] == b'=' {
            let c = val(chunk[2])?;
            let v = (a << 18) | (b << 12) | (c << 6);
            out.push((v >> 16) as u8);
            out.push(((v >> 8) & 0xFF) as u8);
        } else {
            let c = val(chunk[2])?;
            let d = val(chunk[3])?;
            let v = (a << 18) | (b << 12) | (c << 6) | d;
            out.push((v >> 16) as u8);
            out.push(((v >> 8) & 0xFF) as u8);
            out.push((v & 0xFF) as u8);
        }
    }
    Ok(out)
}

#[derive(Serialize, Deserialize)]
struct WireLogEntry {
    index: LogIndex,
    term: Term,
    command_b64: String,
}

#[derive(Serialize, Deserialize)]
enum WireRaftRpc {
    RequestVote {
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteResp {
        term: Term,
        voter_id: NodeId,
        vote_granted: bool,
    },
    AppendEntries {
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<WireLogEntry>,
        leader_commit: LogIndex,
        read_barrier_seq: Option<u64>,
    },
    AppendEntriesResp {
        term: Term,
        follower_id: NodeId,
        success: bool,
        match_index: LogIndex,
        read_barrier_seq: Option<u64>,
    },
    InstallSnapshot {
        term: Term,
        leader_id: NodeId,
        meta: SnapshotMeta,
        offset: u64,
        data_b64: String,
        done: bool,
    },
    InstallSnapshotResp {
        term: Term,
        follower_id: NodeId,
        snapshot_id: String,
        last_included_index: LogIndex,
        accepted: bool,
        next_offset: u64,
        installed: bool,
    },
}

mod b64_rpc {
    use super::*;

    pub fn serialize<S: Serializer>(rpc: &RaftRpc, ser: S) -> Result<S::Ok, S::Error> {
        let w = match rpc {
            RaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => WireRaftRpc::RequestVote {
                term: *term,
                candidate_id: *candidate_id,
                last_log_index: *last_log_index,
                last_log_term: *last_log_term,
            },
            RaftRpc::RequestVoteResp {
                term,
                voter_id,
                vote_granted,
            } => WireRaftRpc::RequestVoteResp {
                term: *term,
                voter_id: *voter_id,
                vote_granted: *vote_granted,
            },
            RaftRpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_barrier_seq,
            } => WireRaftRpc::AppendEntries {
                term: *term,
                leader_id: *leader_id,
                prev_log_index: *prev_log_index,
                prev_log_term: *prev_log_term,
                entries: entries
                    .iter()
                    .map(|e| WireLogEntry {
                        index: e.index,
                        term: e.term,
                        command_b64: b64_encode(&e.command),
                    })
                    .collect(),
                leader_commit: *leader_commit,
                read_barrier_seq: *read_barrier_seq,
            },
            RaftRpc::AppendEntriesResp {
                term,
                follower_id,
                success,
                match_index,
                read_barrier_seq,
            } => WireRaftRpc::AppendEntriesResp {
                term: *term,
                follower_id: *follower_id,
                success: *success,
                match_index: *match_index,
                read_barrier_seq: *read_barrier_seq,
            },
            RaftRpc::InstallSnapshot {
                term,
                leader_id,
                meta,
                offset,
                data,
                done,
            } => WireRaftRpc::InstallSnapshot {
                term: *term,
                leader_id: *leader_id,
                meta: meta.clone(),
                offset: *offset,
                data_b64: b64_encode(data),
                done: *done,
            },
            RaftRpc::InstallSnapshotResp {
                term,
                follower_id,
                snapshot_id,
                last_included_index,
                accepted,
                next_offset,
                installed,
            } => WireRaftRpc::InstallSnapshotResp {
                term: *term,
                follower_id: *follower_id,
                snapshot_id: snapshot_id.clone(),
                last_included_index: *last_included_index,
                accepted: *accepted,
                next_offset: *next_offset,
                installed: *installed,
            },
        };
        w.serialize(ser)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<RaftRpc, D::Error> {
        let w = WireRaftRpc::deserialize(de)?;
        Ok(match w {
            WireRaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => RaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            },
            WireRaftRpc::RequestVoteResp {
                term,
                voter_id,
                vote_granted,
            } => RaftRpc::RequestVoteResp {
                term,
                voter_id,
                vote_granted,
            },
            WireRaftRpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_barrier_seq,
            } => {
                let mut out = Vec::with_capacity(entries.len());
                for e in entries {
                    let command = b64_decode(&e.command_b64).map_err(serde::de::Error::custom)?;
                    out.push(RaftLogEntry {
                        index: e.index,
                        term: e.term,
                        command,
                    });
                }
                RaftRpc::AppendEntries {
                    term,
                    leader_id,
                    prev_log_index,
                    prev_log_term,
                    entries: out,
                    leader_commit,
                    read_barrier_seq,
                }
            }
            WireRaftRpc::AppendEntriesResp {
                term,
                follower_id,
                success,
                match_index,
                read_barrier_seq,
            } => RaftRpc::AppendEntriesResp {
                term,
                follower_id,
                success,
                match_index,
                read_barrier_seq,
            },
            WireRaftRpc::InstallSnapshot {
                term,
                leader_id,
                meta,
                offset,
                data_b64,
                done,
            } => RaftRpc::InstallSnapshot {
                term,
                leader_id,
                meta,
                offset,
                data: b64_decode(&data_b64).map_err(serde::de::Error::custom)?,
                done,
            },
            WireRaftRpc::InstallSnapshotResp {
                term,
                follower_id,
                snapshot_id,
                last_included_index,
                accepted,
                next_offset,
                installed,
            } => RaftRpc::InstallSnapshotResp {
                term,
                follower_id,
                snapshot_id,
                last_included_index,
                accepted,
                next_offset,
                installed,
            },
        })
    }
}

mod b64_kv_list {
    use super::*;

    pub fn serialize<S: Serializer>(
        entries: &[(Vec<u8>, Vec<u8>)],
        ser: S,
    ) -> Result<S::Ok, S::Error> {
        let encoded: Vec<(String, String)> = entries
            .iter()
            .map(|(k, v)| (b64_encode(k), b64_encode(v)))
            .collect();
        encoded.serialize(ser)
    }

    type KvPairs = Vec<(Vec<u8>, Vec<u8>)>;

    pub fn deserialize<'de, D: Deserializer<'de>>(de: D) -> Result<KvPairs, D::Error> {
        let pairs: Vec<(String, String)> = Vec::deserialize(de)?;
        let mut out = Vec::with_capacity(pairs.len());
        for (kb, vb) in pairs {
            let k = b64_decode(&kb).map_err(serde::de::Error::custom)?;
            let v = b64_decode(&vb).map_err(serde::de::Error::custom)?;
            out.push((k, v));
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireRequest {
    Raft {
        from_node: NodeId,
        #[serde(with = "b64_rpc")]
        rpc: RaftRpc,
        #[serde(default)]
        auth_token: Option<String>,
    },
    Get {
        protocol_version: u16,
        namespace: String,
        key: Vec<u8>,
        auth_token: Option<String>,
    },
    Scan {
        protocol_version: u16,
        namespace: String,
        #[serde(default)]
        prefix: Vec<u8>,
        #[serde(default)]
        start_after: Option<Vec<u8>>,
        limit: usize,
        auth_token: Option<String>,
    },
    BatchCommit {
        protocol_version: u16,
        namespace: String,
        request_id: RequestId,
        payload_hash: PayloadHash,
        operations: Vec<WriteOp>,
        auth_token: Option<String>,
    },
    TxnStatus {
        protocol_version: u16,
        request_id: RequestId,
        payload_hash: PayloadHash,
        auth_token: Option<String>,
    },
    ClusterStatus {
        auth_token: Option<String>,
    },
    SnapshotExport {
        auth_token: Option<String>,
    },
    SnapshotExportStream {
        auth_token: Option<String>,
        #[serde(default)]
        chunk_entries: Option<usize>,
    },
    SnapshotRestore {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        expected_digest: String,
        auth_token: Option<String>,
    },
    WhoAmI {
        protocol_version: u16,
        auth_token: Option<String>,
    },
    ListNamespaces {
        protocol_version: u16,
        max_scan: usize,
        auth_token: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportManifest {
    pub cluster_id: String,
    pub leader_node_id: NodeId,
    pub raft_term: Term,
    pub read_index: LogIndex,
    pub entry_count: u64,
    pub sha256_digest: String,
    pub crc32c_digest: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireResponse {
    Ack,
    Get {
        ok: bool,
        value: Option<Vec<u8>>,
        leader_hint: Option<NodeId>,
        error: Option<String>,
    },
    Scan {
        ok: bool,
        #[serde(with = "b64_kv_list")]
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        has_more: bool,
        leader_hint: Option<NodeId>,
        error: Option<String>,
    },
    Txn {
        ok: bool,
        status: Option<RequestStatus>,
        leader_hint: Option<NodeId>,
        error: Option<String>,
    },
    ClusterStatus {
        node_id: NodeId,
        role: Role,
        term: Term,
        commit_index: LogIndex,
        last_applied: LogIndex,
        leader_hint: Option<NodeId>,
        wal_bytes: u64,
        sstable_count: usize,
    },
    SnapshotExport {
        ok: bool,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        digest: String,
        error: Option<String>,
    },
    SnapshotExportChunk {
        ok: bool,
        chunk_seq: u64,
        #[serde(with = "b64_kv_list")]
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        manifest: Option<ExportManifest>,
        done: bool,
        error: Option<String>,
    },
    Simple {
        ok: bool,
        error: Option<String>,
    },
    WhoAmI {
        ok: bool,
        role: Option<String>,
        cluster_id: Option<String>,
        error: Option<String>,
    },
    Namespaces {
        ok: bool,
        namespaces: Vec<String>,
        truncated: bool,
        error: Option<String>,
    },
}

pub fn write_frame<W: Write, T: Serialize>(stream: &mut W, msg: &T) -> std::io::Result<()> {
    let payload = serde_json::to_vec(msg).map_err(std::io::Error::other)?;
    if payload.len() > MAX_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "frame exceeds MAX_FRAME_BYTES",
        ));
    }
    let len = (payload.len() as u32).to_le_bytes();
    stream.write_all(&len)?;
    stream.write_all(&payload)?;
    stream.flush()
}

pub fn read_frame<R: Read, T: for<'de> Deserialize<'de>>(stream: &mut R) -> std::io::Result<T> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
    read_frame_body(stream, len_buf)
}

/// Read one length-prefixed frame, returning `Ok(None)` ONLY if an idle read timeout/WouldBlock
/// occurs before any header byte arrives. Any timeout/WouldBlock *mid-frame* returns `Err` so
/// stream framing can never desynchronize across subsequent loops.
pub fn read_frame_or_idle<R: Read, T: for<'de> Deserialize<'de>>(
    stream: &mut R,
) -> std::io::Result<Option<T>> {
    let mut len_buf = [0u8; 4];
    match stream.read(&mut len_buf[..1]) {
        Ok(0) => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "eof before frame header",
            ));
        }
        Ok(_) => {}
        Err(e)
            if e.kind() == std::io::ErrorKind::WouldBlock
                || e.kind() == std::io::ErrorKind::TimedOut =>
        {
            return Ok(None);
        }
        Err(e) => return Err(e),
    }
    stream.read_exact(&mut len_buf[1..])?;
    read_frame_body(stream, len_buf).map(Some)
}

fn read_frame_body<R: Read, T: for<'de> Deserialize<'de>>(
    stream: &mut R,
    len_buf: [u8; 4],
) -> std::io::Result<T> {
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid frame length {len}"),
        ));
    }
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf)?;
    serde_json::from_slice(&buf).map_err(std::io::Error::other)
}
