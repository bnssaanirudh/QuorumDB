"""Unit tests for QuorumDB Python SDK (`quorumdb`)."""

from __future__ import annotations

import hashlib
import json
import ssl
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from quorumdb import QuorumClient, WriteOp, compute_payload_hash


class QuorumSdkUnitTests(unittest.TestCase):
    def test_write_op_and_payload_hash_deterministic(self) -> None:
        ops = [WriteOp("put", b"k1", b"v1"), WriteOp("delete", b"k2")]
        h1 = compute_payload_hash("ns1", ops)
        h2 = compute_payload_hash("ns1", ops)
        h3 = compute_payload_hash("ns2", ops)
        self.assertEqual(len(h1), 64)
        self.assertEqual(h1, h2)
        self.assertNotEqual(h1, h3)

    def test_scan_prefix_decodes_base64_pairs(self) -> None:
        cli = QuorumClient([("127.0.0.1", 7101)], namespace="app")
        fake_resp = {
            "Scan": {
                "ok": True,
                "entries": [["dXNlcjox", "YWxpY2U="]],
                "has_more": True,
            }
        }
        with patch.object(cli, "_rpc", return_value=fake_resp):
            rows, has_more = cli.scan_prefix(b"user:", limit=10)
        self.assertTrue(has_more)
        self.assertEqual(rows, [(b"user:1", b"alice")])

    def test_tls_error_not_swallowed_by_retry_loop(self) -> None:
        cli = QuorumClient([("127.0.0.1", 7101), ("127.0.0.1", 7102)], namespace="app")
        with (
            patch.object(cli, "_rpc", side_effect=ssl.SSLCertVerificationError("bad ca")),
            self.assertRaises(ssl.SSLError),
        ):
            cli.get(b"k1", max_attempts=5)

    def test_payload_hash_matches_wire_canonical_json(self) -> None:
        ops = [WriteOp("put", b"a", b"1")]
        expected = json.dumps(["d", [{"Put": {"key": [97], "value": [49]}}]], separators=(",", ":"))
        self.assertEqual(
            compute_payload_hash("d", ops),
            hashlib.sha256(expected.encode("utf-8")).hexdigest(),
        )


if __name__ == "__main__":
    unittest.main()
