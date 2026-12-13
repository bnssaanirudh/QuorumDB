# ADR-0007: Axum REST/SSE Gateway (`quorum-gateway`), Dedicated `quorum-client`, and React+TypeScript Studio

- **Status:** Accepted (`v0.3.0` Developer Edition)
- **Context:** QuorumDB uses a synchronous length-prefixed JSON wire protocol over TCP/Rustls (`quorum-server`) which browsers cannot speak directly without a proxy, and duplicating TCP/mTLS/leader-caching logic across CLI and HTTP gateway increases drift risk.
- **Decision:**
  1. Extract leader-caching TCP/mTLS networking, SSRF-guarded diagnostics, and native command parsing into `crates/quorum-client` (`#![forbid(unsafe_code)]`), shared by both `quorum-cli` (`quorum cluster`) and `quorum-gateway`.
  2. Build `crates/quorum-gateway` on **Axum 0.8 + Tokio** serving versioned `/v1/*` JSON endpoints, real SSE `/v1/events/stream`, `HttpOnly; SameSite=Strict` cookie sessions with `X-CSRF-Token` validation, OpenAPI 3.1 (`/v1/openapi.json`), and compiled static assets (`web/` at `/`, `studio/` at `/studio/`).
  3. Build **QuorumDB Studio** (`studio-src/`) using React 18, TypeScript (strict), Tailwind CSS, TanStack Query, TanStack Table, and React Flow (`@xyflow/react`), compiling to static assets bundled cleanly into the multi-stage Docker runtime image (`infra/Dockerfile`) so zero Node.js runtime is needed in production containers.
- **Trade-Offs:** Synchronous upstream TCP/mTLS calls inside `quorum-client` execute inside `tokio::task::spawn_blocking` rather than rewriting the core wire protocol to async Tokio yet. Every operational screen reads directly from `quorum-server` with zero gateway-local customer data caching or mocked responses.
