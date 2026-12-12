"""QuorumDB Python SDK speaking the framed TCP protocol of quorum-server (Phase 2B)."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import socket
import struct
import time
from typing import Optional
import uuid

WIRE_PROTOCOL_VERSION = 1
MAX_FRAME_BYTES = 8 * 1024 * 1024


@dataclass(frozen=True)
class WriteOp:
    kind: str  # "put" | "delete"
    key: bytes
    value: Optional[bytes] = None

    def to_wire(self) -> dict:
        if self.kind == "put":
            return {"Put": {"key": list(self.key), "value": list(self.value or b"")}}
        if self.kind == "delete":
            return {"Delete": {"key": list(self.key)}}
        raise ValueError(f"unsupported op kind: {self.kind}")


def compute_payload_hash(namespace: str, ops: list[WriteOp]) -> str:
    canonical = json.dumps(
        [namespace, [op.to_wire() for op in ops]],
        separators=(",", ":"),
        ensure_ascii=False,
    ).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


class QuorumClient:
    """Cluster-aware QuorumDB client with bounded RequestId retry resolution."""

    def __init__(
        self,
        endpoints: list[tuple[str, int]],
        namespace: str = "default",
        auth_token: Optional[str] = None,
        timeout_sec: float = 3.0,
    ) -> None:
        self.endpoints = list(endpoints)
        self.namespace = namespace
        self.auth_token = auth_token
        self.timeout_sec = timeout_sec

    def _rpc(self, host: str, port: int, msg: dict) -> object:
        payload = json.dumps(msg, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        if len(payload) > MAX_FRAME_BYTES:
            raise ValueError(f"request frame exceeds MAX_FRAME_BYTES ({len(payload)} > {MAX_FRAME_BYTES})")
        frame = struct.pack("<I", len(payload)) + payload
        with socket.create_connection((host, port), timeout=self.timeout_sec) as sock:
            sock.settimeout(self.timeout_sec)
            sock.sendall(frame)
            len_buf = self._recv_exact(sock, 4)
            (resp_len,) = struct.unpack("<I", len_buf)
            if resp_len == 0 or resp_len > MAX_FRAME_BYTES:
                raise ValueError(f"invalid response frame length {resp_len}")
            body = self._recv_exact(sock, resp_len)
            return json.loads(body.decode("utf-8"))

    @staticmethod
    def _recv_exact(sock: socket.socket, n: int) -> bytes:
        chunks = bytearray()
        while len(chunks) < n:
            part = sock.recv(n - len(chunks))
            if not part:
                raise ConnectionError("unexpected EOF from quorum-server")
            chunks.extend(part)
        return bytes(chunks)

    def batch_commit(
        self,
        ops: list[WriteOp],
        request_id: Optional[str] = None,
        max_attempts: int = 10,
    ) -> dict:
        rid = request_id or str(uuid.uuid4())
        phash = compute_payload_hash(self.namespace, ops)
        wire_ops = [op.to_wire() for op in ops]
        msg = {
            "BatchCommit": {
                "protocol_version": WIRE_PROTOCOL_VERSION,
                "namespace": self.namespace,
                "request_id": rid,
                "payload_hash": phash,
                "operations": wire_ops,
                "auth_token": self.auth_token,
            }
        }
        return self._retry_across_endpoints(msg, max_attempts)

    def get(self, key: bytes, max_attempts: int = 10) -> Optional[bytes]:
        msg = {
            "Get": {
                "protocol_version": WIRE_PROTOCOL_VERSION,
                "namespace": self.namespace,
                "key": list(key),
                "auth_token": self.auth_token,
            }
        }
        resp = self._retry_across_endpoints(msg, max_attempts)
        inner = resp.get("Get", {})
        if not inner.get("ok"):
            raise RuntimeError(inner.get("error", "get failed"))
        val = inner.get("value")
        return bytes(val) if val is not None else None

    def txn_status(self, request_id: str, payload_hash: str, max_attempts: int = 10) -> dict:
        msg = {
            "TxnStatus": {
                "protocol_version": WIRE_PROTOCOL_VERSION,
                "request_id": request_id,
                "payload_hash": payload_hash,
                "auth_token": self.auth_token,
            }
        }
        return self._retry_across_endpoints(msg, max_attempts)

    def cluster_status(self) -> list[dict]:
        out = []
        for host, port in self.endpoints:
            try:
                resp = self._rpc(host, port, {"ClusterStatus": {"auth_token": self.auth_token}})
                if isinstance(resp, dict) and "ClusterStatus" in resp:
                    out.append({"endpoint": f"{host}:{port}", **resp["ClusterStatus"]})
                elif isinstance(resp, dict) and "Simple" in resp:
                    simple = resp["Simple"]
                    if not simple.get("ok"):
                        raise RuntimeError(simple.get("error", "cluster_status rejected"))
            except OSError as exc:
                out.append({"endpoint": f"{host}:{port}", "error": str(exc)})
        return out

    def _retry_across_endpoints(self, msg: dict, max_attempts: int) -> dict:
        last_err = "no endpoints reachable"
        for attempt in range(max_attempts):
            for host, port in self.endpoints:
                try:
                    resp = self._rpc(host, port, msg)
                    if resp == "Ack":
                        return {"Ack": None}
                    if not isinstance(resp, dict):
                        raise RuntimeError(f"unexpected wire response: {resp!r}")
                    body = next(iter(resp.values()))
                    if not isinstance(body, dict):
                        return resp
                    if body.get("ok"):
                        return resp
                    last_err = body.get("error") or "unknown error"
                    if last_err.lower() not in {
                        "not_leader",
                        "quorum unavailable",
                        "quorum_timeout",
                        "commit_timeout",
                    }:
                        raise RuntimeError(last_err)
                except OSError as exc:
                    last_err = str(exc)
            time.sleep(min(0.1 * (attempt + 1), 0.5))
        raise TimeoutError(f"exhausted {max_attempts} attempts: {last_err}")
