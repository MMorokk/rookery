# dashboard

Embedded React + TypeScript + Vite operator dashboard for `rookery` (Task 10).

## Security & Architecture Invariants

- **Operator API only:** communicates strictly with same-origin `/v1/*` endpoints documented in [`docs/contracts/operator-api.md`](../docs/contracts/operator-api.md). Never accesses provider credentials, local files, or arbitrary shell commands.
- **One-time auth bootstrap without URL secrets:** exchanges a single-use code from `rookery dashboard --web` via `POST /v1/auth/bootstrap` JSON body for an `HttpOnly; SameSite=Strict` loopback session cookie. Any credential-like parameter in `window.location.search` or `window.location.hash` is rejected and scrubbed via `history.replaceState`.
- **Live SSE updates:** subscribes to `GET /v1/events` via same-origin streaming `fetch` with explicit `Last-Event-ID` resume and immediate HTTP `401` session-expiry detection.
- **Plain-text rendering of untrusted output:** all agent output, goals, plan content, diffs, findings, messages, and diagnostics render through `<SafeText />` (React text nodes with control-character and Unicode bidi-override scrubbing; zero `dangerouslySetInnerHTML`, `innerHTML`, or HTML/Markdown sinks).

## Commands (inside `nix-shell`)

```sh
nix-shell --run './dashboard/build.sh'
nix-shell --run 'cd dashboard && npm run format:check'
nix-shell --run 'cd dashboard && npm run typecheck'
nix-shell --run 'cd dashboard && npm test'
nix-shell --run 'cd dashboard && npm run build'
```

## Embedding into `rookery-server`

`npm run build` outputs static assets to `dashboard/dist/` (`index.html` + `assets/*`, Vite `base: "/"`).
See [`docs/contracts/dashboard-embedding.md`](../docs/contracts/dashboard-embedding.md) for the exact `rookery-server` Cargo feature (`embed-dashboard`) and Axum asset-serving hook once Task 7 lands.
