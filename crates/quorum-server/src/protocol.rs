use std::io::{Read, Write};
use std::net::TcpStream;

use quorum_core::raft::{LogIndex, NodeId, RaftRpc, Role, Term};
use quorum_core::txn::{PayloadHash, RequestId, RequestStatus};
use quorum_core::types::WriteOp;
use serde::{Deserialize, Serialize};

pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub const WIRE_PROTOCOL_VERSION: u16 = 1;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum WireRequest {
    Raft {
        from_node: NodeId,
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
    SnapshotRestore {
        entries: Vec<(Vec<u8>, Vec<u8>)>,
        expected_digest: String,
        auth_token: Option<String>,
    },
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
    Simple {
        ok: bool,
        error: Option<String>,
    },
}

pub fn write_frame<T: Serialize>(stream: &mut TcpStream, msg: &T) -> std::io::Result<()> {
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

pub fn read_frame<T: for<'de> Deserialize<'de>>(stream: &mut TcpStream) -> std::io::Result<T> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf)?;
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
