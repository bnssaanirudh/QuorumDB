import { useState } from "react";
import { useQuery } from "@tanstack/react-query";
import { Copy } from "lucide-react";
import { gateway } from "../lib/gateway";

export function DeveloperToolsView({ namespace }: { namespace: string }) {
  const [tab, setTab] = useState<"ts" | "py" | "rust" | "cli">("ts");
  const specQuery = useQuery({
    queryKey: ["openapi-spec"],
    queryFn: () => gateway.openApiSpec(),
  });

  const snippets: Record<typeof tab, string> = {
    ts: `import { QuorumGatewayClient } from "@quorumdb/client";

const client = new QuorumGatewayClient({
  baseUrl: "${window.location.origin}",
  token: process.env.QUORUM_RW_TOKEN,
});

await client.put("${namespace}", "order:1001", "confirmed", { requestId: "tx-1001" });
const page = await client.scan("${namespace}", { prefix: "order:", limit: 25 });`,
    py: `from quorumdb import QuorumClient, WriteOp

with QuorumClient(
    [("127.0.0.1", 7101), ("127.0.0.1", 7102), ("127.0.0.1", 7103)],
    namespace="${namespace}",
    auth_token=os.environ["QUORUM_RW_TOKENS"],
    tls_ca_file="infra/certs/ca.crt.pem",
    tls_cert_file="infra/certs/client.crt.pem",
    tls_key_file="infra/certs/client.key.pem",
) as db:
    db.batch_commit([WriteOp("put", b"order:1001", b"confirmed")], request_id="tx-1001")`,
    rust: `use quorum_client::{ClusterClient, NodeTarget};

let client = ClusterClient::new(vec![NodeTarget::new("127.0.0.1:7101")], tls_cfg, timeout)?;
let status = client.cluster_status(token.as_deref());`,
    cli: `quorum cluster health --endpoints 127.0.0.1:7101,127.0.0.1:7102 --tls-ca infra/certs/ca.crt.pem
quorum cluster put --namespace ${namespace} --key order:1001 --value confirmed
quorum cluster scan --namespace ${namespace} --prefix order: --limit 25`,
  };

  return (
    <div className="space-y-6">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Developer Tools &amp; OpenAPI Reference</h1>
        <p className="text-sm text-slate-500 dark:text-slate-400">
          Live OpenAPI 3.1 contract fetched directly from <code className="font-mono">GET /v1/openapi.json</code> alongside TypeScript, Python, Rust, and CLI integration snippets.
        </p>
      </div>

      <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex gap-2">
            {(
              [
                ["ts", "TypeScript (@quorumdb/client)"],
                ["py", "Python SDK"],
                ["rust", "Rust (quorum-client)"],
                ["cli", "Cluster CLI"],
              ] as const
            ).map(([id, label]) => (
              <button
                key={id}
                type="button"
                onClick={() => setTab(id)}
                className={`rounded-lg px-3 py-1.5 text-xs border ${
                  tab === id
                    ? "border-emerald-500 bg-emerald-500/15 text-emerald-700 dark:text-[#5EFF88]"
                    : "border-slate-300 dark:border-emerald-950"
                }`}
              >
                {label}
              </button>
            ))}
          </div>
          <button
            type="button"
            onClick={() => navigator.clipboard?.writeText(snippets[tab])}
            className="inline-flex items-center gap-1 rounded border border-slate-300 px-2.5 py-1 text-xs dark:border-emerald-950"
          >
            <Copy className="h-3.5 w-3.5" /> Copy
          </button>
        </div>
        <pre className="rounded-lg bg-slate-900 p-4 font-mono text-xs text-emerald-200 overflow-x-auto">
          {snippets[tab]}
        </pre>
      </div>

      <div className="rounded-xl border border-slate-200 bg-white p-5 dark:border-emerald-950/80 dark:bg-[#111714] space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-sm font-semibold">Live Gateway OpenAPI 3.1 Specification</h2>
          <a href="/v1/openapi.json" target="_blank" rel="noreferrer" className="font-mono text-xs underline text-emerald-600 dark:text-[#5EFF88]">
            /v1/openapi.json
          </a>
        </div>
        <pre className="max-h-80 overflow-auto rounded-lg bg-slate-950 p-3 font-mono text-xs text-slate-200">
          {specQuery.data ? JSON.stringify(specQuery.data, null, 2) : "Loading OpenAPI descriptor…"}
        </pre>
      </div>
    </div>
  );
}
