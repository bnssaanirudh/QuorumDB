"""QuorumDB Python SDK speaking the framed TCP protocol of quorum-server (Phase 2B)."""

from __future__ import annotations

import base64
from dataclasses import dataclass
import hashlib
import json
import socket
import ssl
import struct
import time
from typing import Optional
import urllib.request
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
        tls_ca_file: Optional[str] = None,
        tls_cert_file: Optional[str] = None,
        tls_key_file: Optional[str] = None,
        tls_server_hostname: Optional[str] = None,
    ) -> None:
        self.endpoints = list(endpoints)
        self.namespace = namespace
        self.auth_token = auth_token
        self.timeout_sec = timeout_sec
        self.tls_ca_file = tls_ca_file
        self.tls_cert_file = tls_cert_file
        self.tls_key_file = tls_key_file
        self.tls_server_hostname = tls_server_hostname
        self._ssl_ctx: Optional[ssl.SSLContext] = None
        if tls_ca_file is not None or tls_cert_file is not None or tls_key_file is not None:
            ctx = ssl.create_default_context(
                ssl.Purpose.SERVER_AUTH,
                cafile=tls_ca_file,
            )
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.check_hostname = True
            ctx.verify_mode = ssl.CERT_REQUIRED
            if tls_cert_file is not None:
                ctx.load_cert_chain(certfile=tls_cert_file, keyfile=tls_key_file)
            self._ssl_ctx = ctx
        self._conns: dict[tuple[str, int], socket.socket] = {}
        self._preferred_endpoint: Optional[tuple[str, int]] = None

    def close(self) -> None:
        for sock in self._conns.values():
            try:
                sock.close()
            except OSError:
                pass
        self._conns.clear()

    def __enter__(self) -> "QuorumClient":
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def __del__(self) -> None:
        self.close()

    def _get_or_connect(self, host: str, port: int) -> socket.socket:
        ep = (host, port)
        sock = self._conns.get(ep)
        if sock is None:
            sock = socket.create_connection(ep, timeout=self.timeout_sec)
            sock.settimeout(self.timeout_sec)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            if self._ssl_ctx is not None:
                server_name = self.tls_server_hostname or host
                try:
                    sock = self._ssl_ctx.wrap_socket(sock, server_hostname=server_name)
                except BaseException:
                    try:
                        sock.close()
                    except OSError:
                        pass
                    raise
            self._conns[ep] = sock
        return sock

    def _drop_conn(self, host: str, port: int) -> None:
        ep = (host, port)
        sock = self._conns.pop(ep, None)
        if sock is not None:
            try:
                sock.close()
            except OSError:
                pass

    def _rpc(self, host: str, port: int, msg: dict) -> object:
        payload = json.dumps(msg, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        if len(payload) > MAX_FRAME_BYTES:
            raise ValueError(f"request frame exceeds MAX_FRAME_BYTES ({len(payload)} > {MAX_FRAME_BYTES})")
        frame = struct.pack("<I", len(payload)) + payload
        for attempt in range(2):
            sock = self._get_or_connect(host, port)
            try:
                sock.sendall(frame)
                len_buf = self._recv_exact(sock, 4)
                (resp_len,) = struct.unpack("<I", len_buf)
                if resp_len == 0 or resp_len > MAX_FRAME_BYTES:
                    raise ValueError(f"invalid response frame length {resp_len}")
                body = self._recv_exact(sock, resp_len)
                return json.loads(body.decode("utf-8"))
            except ssl.SSLError:
                self._drop_conn(host, port)
                raise
            except (OSError, ConnectionError):
                self._drop_conn(host, port)
                if attempt == 1:
                    raise
        raise ConnectionError("failed to complete RPC")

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

    def scan_prefix(
        self,
        prefix: bytes = b"",
        start_after: Optional[bytes] = None,
        limit: int = 100,
        max_attempts: int = 10,
    ) -> tuple[list[tuple[bytes, bytes]], bool]:
        msg = {
            "Scan": {
                "protocol_version": WIRE_PROTOCOL_VERSION,
                "namespace": self.namespace,
                "prefix": list(prefix),
                "start_after": list(start_after) if start_after is not None else None,
                "limit": limit,
                "auth_token": self.auth_token,
            }
        }
        resp = self._retry_across_endpoints(msg, max_attempts)
        inner = resp.get("Scan", {})
        if not inner.get("ok"):
            raise RuntimeError(inner.get("error", "scan failed"))
        pairs = [
            (base64.b64decode(kb), base64.b64decode(vb))
            for kb, vb in inner.get("entries", [])
        ]
        return pairs, bool(inner.get("has_more", False))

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
            except ssl.SSLError:
                raise
            except OSError as exc:
                out.append({"endpoint": f"{host}:{port}", "error": str(exc)})
        return out

    def _ordered_endpoints(self) -> list[tuple[str, int]]:
        if self._preferred_endpoint in self.endpoints:
            return [self._preferred_endpoint] + [
                ep for ep in self.endpoints if ep != self._preferred_endpoint
            ]
        return list(self.endpoints)

    def _retry_across_endpoints(self, msg: dict, max_attempts: int) -> dict:
        last_err = "no endpoints reachable"
        for attempt in range(max_attempts):
            for host, port in self._ordered_endpoints():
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
                        self._preferred_endpoint = (host, port)
                        return resp
                    if self._preferred_endpoint == (host, port):
                        self._preferred_endpoint = None
                    last_err = body.get("error") or "unknown error"
                    if last_err.lower() not in {
                        "not_leader",
                        "quorum unavailable",
                        "quorum_timeout",
                        "commit_timeout",
                    }:
                        raise RuntimeError(last_err)
                except ssl.SSLError:
                    raise
                except OSError as exc:
                    if self._preferred_endpoint == (host, port):
                        self._preferred_endpoint = None
                    last_err = str(exc)
            time.sleep(min(0.1 * (attempt + 1), 0.5))
        raise TimeoutError(f"exhausted {max_attempts} attempts: {last_err}")

    def fetch_metrics(self, host: str, metrics_port: int) -> str:
        """Fetch `/metrics` from a node HTTP endpoint with optional Bearer token auth."""
        url = f"http://{host}:{metrics_port}/metrics"
        headers = {}
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"
        req = urllib.request.Request(url, headers=headers)
        with urllib.request.urlopen(req, timeout=self.timeout_sec) as resp:
            return resp.read().decode("utf-8")
