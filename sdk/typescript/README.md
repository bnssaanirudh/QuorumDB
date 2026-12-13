# `@quorumdb/client` (TypeScript / JavaScript SDK)

Typed HTTP/1.1 client for QuorumDB via `quorum-gateway` (`v0.3.0`).

```ts
import { QuorumGatewayClient } from "@quorumdb/client";

const db = new QuorumGatewayClient({
  baseUrl: "http://127.0.0.1:8090",
  token: process.env.QUORUM_RW_TOKEN,
});

await db.put("ledger", "acct:1", "1000", { requestId: "tx-1" });
const page = await db.scan("ledger", { prefix: "acct:", limit: 50 });
```
