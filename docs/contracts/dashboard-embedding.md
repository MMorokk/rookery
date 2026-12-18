# Embedded Dashboard Integration Contract (`rookery-server` ↔ `dashboard`)

Status: accepted interface hook (Task 10). `crates/rookery-server` is owned by Task 7 and does not yet expose an Axum router on this branch, so the embedding hook is specified here without modifying Task 7's crate.

## 1. Build artifact contract

- **Build command:** `./dashboard/build.sh` (runs `npm ci --no-audit --no-fund && npm run build` inside `dashboard/`).
- **Output directory:** `dashboard/dist/` (relative to repository root; `../../dashboard/dist` from `crates/rookery-server/`).
- **Base path:** `/` (`base: "/"` in `dashboard/vite.config.ts`).
- **Entry file:** `dashboard/dist/index.html`.
- **Hashed static assets:** `dashboard/dist/assets/*` (safe for `Cache-Control: public, max-age=31536000, immutable`). `index.html` must be served with `Cache-Control: no-store`.
- **Dev tolerance:** `dashboard/dist/` is gitignored. Builds without the `embed-dashboard` feature MUST compile cleanly when `dashboard/dist/` does not exist.

## 2. Cargo feature hook for `crates/rookery-server/Cargo.toml`

`rust-embed = "8.14.0"` is already declared in the root `[workspace.dependencies]`. Add an optional dependency and feature in `crates/rookery-server/Cargo.toml`:

```toml
[features]
default = []
embed-dashboard = ["dep:rust-embed"]

[dependencies]
rust-embed = { workspace = true, optional = true }
```

Release builds run `./dashboard/build.sh` before `cargo build --release --features rookery-server/embed-dashboard`.

## 3. Axum asset-serving hook

Mount dashboard static serving as a fallback **only** for non-API paths so `/v1/*` and `/worker/v1/*` always resolve to JSON API handlers (never returning `index.html` on API 404s):

```rust
#[cfg(feature = "embed-dashboard")]
#[derive(rust_embed::Embed)]
#[folder = "../../dashboard/dist"]
struct DashboardAssets;
```

Serving rules for `GET /` and `GET /{*path}` (when `path` does not start with `v1/` or `worker/`):
1. Look up `path` (or `"index.html"` for empty path) in `DashboardAssets::get`.
2. If not found and `path` has no file extension (SPA client route), fall back to `DashboardAssets::get("index.html")`. Otherwise return `404 Not Found`.
3. When compiled without `embed-dashboard`, return `503 Service Unavailable` with plain-text guidance (`Dashboard assets are not embedded in this build; run ./dashboard/build.sh and rebuild with --features embed-dashboard`).
4. Set MIME type by extension (`.html`, `.js`, `.css`, `.svg`, `.json`, `.ico`, `.map`; default `application/octet-stream`).
5. **Mandatory security headers** on every dashboard response:
   - `Content-Security-Policy: default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'self'`
   - `X-Content-Type-Options: nosniff`
   - `X-Frame-Options: DENY`
   - `Referrer-Policy: no-referrer`
6. **Host / Origin enforcement:** apply the same loopback `Host` validation used by the operator API; CORS remains disabled.

## 4. Auth bootstrap & SSE contract expected by the SPA

- **Session probe:** on load, the SPA calls `GET /v1/daemon/status` with `credentials: "same-origin"`.
  - `200 OK` → enters dashboard and opens `GET /v1/events`.
  - `401 Unauthorized` → renders the one-time bootstrap code form (`AuthBootstrap`).
- **One-time bootstrap:** the SPA posts `POST /v1/auth/bootstrap` with JSON body `{"code":"<single-use-code>"}` and `credentials: "same-origin"`. The daemon validates the single-use code (TTL ≤ 60 s), returns `200 OK` (`{"ok":true}`) with `Set-Cookie: <session>; HttpOnly; SameSite=Strict; Path=/`.
- **Zero URL secrets:** the SPA never reads `code` or `token` from query strings or URL fragments; `rookery dashboard --web` prints the code in the terminal and opens the plain loopback URL (`http://127.0.0.1:<port>/`).
- **SSE resume:** the SPA opens `GET /v1/events` (or `GET /v1/events?run=<run_id>`) with `Accept: text/event-stream`, `credentials: "same-origin"`, and `Last-Event-ID: <sequence>` on reconnect. Each frame carries `id: <Event.sequence>` and `data: <Event JSON>`.
