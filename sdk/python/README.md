# QuorumDB Python SDK (`quorumdb`)

Zero-dependency stdlib Python SDK (`>=3.10`) speaking QuorumDB's length-prefixed JSON protocol over TCP or Rustls TLS/mTLS.

```python
from quorumdb import QuorumClient, WriteOp

with QuorumClient(
    [("127.0.0.1", 7101), ("127.0.0.1", 7102), ("127.0.0.1", 7103)],
    namespace="ledger",
    auth_token="...",
    tls_ca_file="infra/certs/ca.crt.pem",
    tls_cert_file="infra/certs/client.crt.pem",
    tls_key_file="infra/certs/client.key.pem",
) as client:
    client.batch_commit([WriteOp("put", b"acct:1", b"500")], request_id="tx-1")
    rows, has_more = client.scan_prefix(b"acct:", limit=50)
```
