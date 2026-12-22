# Account proxy contract (spec 7.7 tier 1)

Accepted with ADR 0016. Code: `rookery_server::account_proxy`
(`mod.rs`, `credentials.rs`, `switch.rs`). Adapter side:
`rookery_adapters` `command.rs` (`proxy_env`). Core side:
`WorkerAssignment.account_proxy: Option<AccountProxyEndpoint>`.

**Status: inactive. Every harness is `ProxyCompat::Unverified`. Live gate
unverified.** No worker is bound to the proxy until a live attended check
(below) moves a harness to `Verified`. Until then pooled work uses tier 2
(route switch at a checkpoint) and tier 3 (provider switch), as Task 7
built them. Under ruling R21, a pool enables tier 2 even with
`resilience.enabled = false`.

## Compatibility table

`PROXY_COMPAT` is a `const` in `account_proxy/mod.rs`. Only a `Verified`
harness may use tier 1.

| Harness | Compat | Why |
| --- | --- | --- |
| claude-code | Unverified | Base-URL override is documented. Subscription traffic through a proxy that swaps the credential is not verified (see the findings below). |
| codex | Unverified | `openai_base_url` is documented. Proxying ChatGPT-login traffic is not verified. |
| antigravity | Unverified | Not researched. |
| qwen-code, opencode | Incompatible | They use local endpoints only, and pools hold cloud accounts. |

`AccountProxy::set_compat_for_tests` exists only behind the `test-seams`
feature.

## Interfaces

- `SecretString`: holds a secret in memory only. `Debug` and `Display`
  print `[redacted]`. It is zeroized on drop (`zeroize`, ruling R6), is
  neither `Serialize` nor `Deserialize`, and compares in constant time.
- `CredentialSource::load(&ProfileName) -> Result<LoadedCredential,
  ProxyError>`.
  - `LoadedCredential { secret, expires_at: Option<Timestamp>, header:
    Bearer | ApiKey }`. `expires_at = None` means the credential never
    expires (an API key).
  - `is_valid_at(now)` holds when `expires_at > now + 60 s`.
  - `LoginStoreSource` is the production source. It reads the login store
    read-only and refuses anything it cannot vouch for:
    - Claude Code: `<dir>/.credentials.json`, fields
      `claudeAiOauth.accessToken` and `claudeAiOauth.expiresAt` (Unix ms).
      A store without a readable expiry is refused, and so is a keychain
      login.
    - Codex: `<dir>/auth.json`. Only a non-empty `OPENAI_API_KEY` is used,
      as a bearer credential with no expiry. ChatGPT tokens have no
      documented expiry field, so they are refused. A keyring store is
      refused.
    - The field names are not documented (live gate unverified).
  - `FakeCredentialSource` is a test double (`test-seams` only).
- `choose_member(pool, bindings, current, exhausted, usage, cooling,
  creds_valid) -> MemberChoice::{Stay, SwitchTo(p), FallBackToRoute(reason)}`
  is a pure function.
  - It leaves the current member when any of these holds:
    - The provider sent a typed quota exhaustion.
    - The reported usage is at or above `pool.switch_point(binding)`, the
      lower of the pool threshold and the member's operator cap (spec 7.8).
    - The member is cooling down.
    - Its credential is not valid.
    - It has a cap that cannot be enforced (a cap with unknown usage and
      no `allow_unknown_usage`).
  - The new member is the eligible member with the most headroom. Members
    with unknown usage rank after every member with known headroom. Ties
    keep pool priority order.
  - When no member is eligible, it returns `FallBackToRoute`.
  - Usage outside `[0, 1]`, or a non-finite value, counts as unknown.
- `AccountProxy::bind_worker(worker, pool, upstream, WorkerContext) ->
  ProxyHandle { endpoint, worker_token }` refuses in these cases:
  - a local-only project
  - an unknown pool
  - `in_session = false`
  - any member whose harness is not `Verified`
  - an upstream that is not http(s)
  - a pool whose members use different harnesses
  - a worker that is already bound
- Each bound worker gets its own listener on `127.0.0.1:0`. Its token is
  `rkp_` followed by 256 random bits. The token is registered with the
  process-wide redactor while the worker is bound.
- `unbind_worker` revokes a worker. It sets the worker's `revoked` flag,
  removes it from the live set, unregisters the token and shuts the
  listener down gracefully, so open keep-alive connections close. Every
  request checks the flag and the live set before buffering and again
  right before the upstream send, so a connection kept open across the
  revocation gets a `401` and never reaches the upstream. It runs from
  `Scheduler::revoke_worker_access`, the single path that revokes a
  worker's credentials. The scheduler binds the proxy last, right before
  `adapter.start`, so no early return can leak a listener.
- `set_attempt(worker, settle_key)` is called once the launch's settlement
  key exists.
- There is no mid-run local-only switch. The run's policy is a snapshot
  taken at run start; `tier1_pool`, the bind check and the per-request
  check of the bound context cover local-only projects.
- `tier1_pool(machine, profile, harness, runtime, local_only, compat)`
  returns the pool only when all of these hold:
  - The harness is `Verified`.
  - The runtime is native. A loopback listener cannot be reached from a
    container or VM.
  - The project is not local-only.
  - The profile is a cloud member of a pool with `in_session = true`.

## Request handling

1. The proxy authenticates `Authorization: Bearer <token>` or
   `x-api-key: <token>` with a constant-time compare. A missing or wrong
   token gets a generic `401`.
2. A local-only project gets a generic `403`.
3. Only the endpoints in `PROXY_ENDPOINTS` are relayed (method and exact
   path; a query string is allowed). Anything else gets a generic `403` and
   never reaches the upstream:
   - Claude Code: `POST /v1/messages`, `POST /v1/messages/count_tokens`.
   - Codex: `POST /responses` (relative to `openai_base_url`, whose
     upstream is `https://api.openai.com/v1`).
   At most 16 requests per worker are buffered at once; more get a generic
   `503`. The upstream response head and each later read time out after
   300 s (`502`).
4. The body is buffered, at most 32 MiB, so that the proxy can retry once.
5. The proxy picks a member with `choose_member`. The inputs are:
   - every member's credential, loaded fresh for each request on the
     blocking thread pool (a panic there becomes a generic `502`)
   - cooling, from the health registry (`is_available` on the member's
     account bucket) plus the proxy's own record of typed exhaustions
   - the shared map of usage fractions
6. The proxy forwards the request:
   - It copies the method, path and query to the upstream.
   - It copies every header except hop-by-hop headers (including every
     header named in `Connection`, in both directions), `host`, the
     worker's `authorization`, `x-api-key` and `proxy-authorization`,
     `content-length`, and `accept-encoding`. Dropping `accept-encoding`
     keeps error bodies identity-encoded so they can be scrubbed.
   - It adds the member's credential as one sensitive header value.
   - The HTTP client follows no redirects and ignores `HTTP(S)_PROXY`.
7. On every response, the proxy reads the member's usage fraction from the
   headers (see below). It then:
   - updates the usage map
   - calls `Registry::observe_usage`
   - calls `record_threshold` at or above the switch point, so tier 2
     routing avoids the member too
   - emits `ProxyEvent::Served`
8. A `429` is buffered (at most 256 KiB) before any byte reaches the
   worker.
   - It is a typed quota exhaustion if either holds:
     - `rookery_adapters::classify_error` returns `QuotaExhausted` with
       `Confidence::Typed`.
     - The header `anthropic-ratelimit-unified-status: rejected` is set
       (live gate unverified).
   - On a typed exhaustion, the member gets a cooldown in the health
     registry, until `Retry-After` or `min_cooldown_seconds`. The request
     is then retried **once** on the next member.
   - A plain throttle is passed through and not retried.
   - When the retry also fails, or when no member remains, the upstream
     `429` goes back to the worker.
9. An upstream `401` or `403` is buffered before any byte reaches the
   worker. The member is skipped for `min_cooldown_seconds` (never
   refreshed), `ProxyEvent::CredentialRejected` becomes a warning
   diagnostic, and the request is retried **once** on the next member.
   When that also fails, the worker gets a generic `503`, never the
   upstream auth error: the harness would otherwise report `AuthRequired`
   against its launch route for another account's credential.
   Any other `4xx` or `5xx` is buffered and returned. Before that, every
   loaded credential and the worker token are replaced with `[redacted]`.
10. A `2xx` response is streamed through unchanged. Once streaming begins,
   nothing is retried. A stream that breaks mid-way reaches the worker as
   a broken stream.
11. When `choose_member` returns `FallBackToRoute`:
    - The proxy emits `ProxyEvent::FellBack` once per worker. `LedgerSink`
      flags the worker in `Scheduler::proxy_fallbacks` and emits a warning
      diagnostic.
    - If the current member reached its operator cap (`effective_cap`),
      the request is refused with a generic `503` (spec 7.8, "checks
      before every request"). `ProxyEvent::CapReached` becomes a warning
      diagnostic with the overshoot, once per worker.
    - If only the pool threshold was reached, the current member's
      credential is still valid and the provider has not refused it, the
      in-flight turn finishes on that member. Otherwise the worker gets a
      generic `503`, its harness reports an error, and the normal
      checkpointed failure path runs.
    - A switch the cap triggered carries the reason "operator cap".
    - At the end of the turn the scheduler sets `handoff_due`, and the
      spec 7.9 handoff runs.
12. A panic in the handler is caught. The worker gets a generic `502` and
    the log gets one warning line with no payload.

Errors the proxy creates are JSON with a fixed message, in the form
`{"type":"error","error":{"type":…,"message":"account proxy: …"}}`. They
never contain credentials, header values or upstream error text.

## Usage accounting without double counting

- A proxy observation flows through the existing idempotent ledger path,
  `RuntimeRecordStore::record_usage_once`.
  - The key is `UsageKey { attempt: <launch settle key>, provider_event:
    "proxy:<worker>:<seq>" }`.
  - The row carries only `account_quota_bp`, its own dimension: the
    growth, in basis points, of the serving member's reported quota
    fraction since this worker last saw that member. Preflight and quota
    holds never read it (they read `quota_units`). The fraction is an
    account-wide level, so when several workers share one account each
    worker's delta also contains the others' growth in between:
    attribution is approximate.
  - The row's `route` is the member's route on the launch model, so the
    usage is attributed to the account that served it.
  - Rows with zero growth are not written.
- The harness's per-turn report stays the only source of tokens and cost,
  under its own keys (`record_turn_usage`).
- For a proxied worker, the scheduler removes `quota_units` and
  `quota_used_bp` from the harness report before recording it. The proxy
  knows which account served each request; the harness would attribute
  the usage to the launch account.
- The two sources therefore never debit the same dimension, and their
  keys never collide. A replayed observation hits its key and writes
  nothing.

## Step 0 findings (documentation only, 2026-12-22)

No live request was made. No login store was opened. The harness commands
were run only with `--help`, under a scratch `HOME`, `CLAUDE_CONFIG_DIR`
and `CODEX_HOME`. The pinned versions are Claude Code 2.1.337 and Codex
0.174.0 (`docs/contracts/adapters.md`). Codex 0.174.0 is the binary from
`shell.nix`. The `claude` on PATH is the system install, and its version
was not checked.

### Claude Code

| Question | Finding | Source | Status |
| --- | --- | --- | --- |
| Base-URL override | `ANTHROPIC_BASE_URL` "override[s] the API endpoint to route requests through a proxy or gateway". | env-vars doc | Documented |
| Override with subscription (OAuth) login | Setting only `ANTHROPIC_BASE_URL` keeps the saved claude.ai login active. `Authorization` then carries the login's token, and `anthropic-beta` carries an OAuth capability value that the upstream requires (a gateway that strips it gets `401`). With a gateway credential (`ANTHROPIC_AUTH_TOKEN`), requests carry that credential instead of the subscription login. | llm-gateway, llm-gateway-protocol docs | Documented. A proxy that swaps in a member's OAuth token under a worker-held `ANTHROPIC_AUTH_TOKEN` is **unverified**. Unknown whether the harness then still sends the OAuth `anthropic-beta` value; the value itself is not documented. |
| Credential headers | `ANTHROPIC_AUTH_TOKEN` is sent as `Authorization: Bearer`, and ranks 2nd in auth precedence. `ANTHROPIC_API_KEY` is sent as `X-Api-Key`, ranks 3rd, and is always used in `-p` mode. `CLAUDE_CODE_OAUTH_TOKEN` ranks 5th. The subscription login ranks 7th. | iam doc ("Authentication precedence") | Documented |
| Usage/limit response headers | Claude Code reads `anthropic-ratelimit-unified-*` on success, to show plan usage, and on `429`, to tell a plan limit from a throttle. Also `retry-after` (integer seconds) and `x-should-retry`. The individual header names and value formats are **not documented**. The proxy reads `anthropic-ratelimit-unified-5h-utilization` and `-7d-utilization` (fractions) and `anthropic-ratelimit-unified-status: rejected`. | llm-gateway-protocol doc ("Response headers") | Prefix documented. Names unverified. |
| Login store | Linux: `~/.claude/.credentials.json`, mode `0600`, kept under `CLAUDE_CONFIG_DIR` when that is set. macOS: the Keychain, keyed to the config dir, with a file fallback. Field names are not documented. | iam doc ("Credential management") | Path documented. Format unverified. |
| Token refresh by the harness | The harness refreshes logins itself. "Expired sign-in: … Claude Code can't refresh it" implies an automatic refresh. A profile login is "refresh[ed] automatically". "Using Claude Code doesn't extend the login" applies to the long-term sign-in end date. A refresh rotates the stored token. A proxy that read a store being refreshed by another process could pick up a token the provider has since rotated out, so the proxy never refreshes and fails closed (60 s margin, tier 2). | iam doc | Documented in part. Rotation semantics unverified. |
| Other | `--bare`: "Anthropic auth is strictly ANTHROPIC_API_KEY or apiKeyHelper (OAuth and keychain are never read)". `claude setup-token` creates a one-year OAuth token (subscription) and stores nothing. `apiKeyHelper` can supply a rotating credential. | `claude --help`, iam doc | Documented |

### Codex

| Question | Finding | Source | Status |
| --- | --- | --- | --- |
| Base-URL override | `openai_base_url`: "Base URL override for the built-in `openai` model provider". Ignored in project-local config. Custom `model_providers.<id>.base_url` with `env_key` or `requires_openai_auth`. Nothing documents an `OPENAI_BASE_URL` environment variable. | config-reference doc | Documented. The adapter passes `-c openai_base_url=…` in argv; the URL is not secret. |
| Override with ChatGPT login | `requires_openai_auth = true` "uses OpenAI authentication … useful when you access OpenAI models through an LLM proxy server". `env_key` and `experimental_bearer_token` take precedence over ChatGPT sign-in. Whether ChatGPT-plan traffic goes to `openai_base_url` or to a separate ChatGPT backend is not documented. | auth doc | **Unverified** |
| Credential headers | API keys and the app-server WebSocket use `Authorization: Bearer`. The header for ChatGPT-mode model requests is not documented. | auth, app-server docs | Unverified |
| Usage/limit headers | App-server notifications report usage on the harness side: `account/rateLimits/read` ("fetch ChatGPT rate limits") and `account/rateLimits/updated`. No HTTP response header is documented. The proxy's `x-codex-primary-used-percent` and `x-codex-secondary-used-percent` are undocumented guesses. | app-server doc | Unverified |
| Login store | `cli_auth_credentials_store = file | keyring | auto | ephemeral`. `file` keeps `auth.json` under `CODEX_HOME` (default `~/.codex`), in plain text. The sample config marks `file` as the default. The field names are not documented. | auth doc, config sample | Path documented. Format unverified. |
| Token refresh | "Codex refreshes tokens automatically during use before they expire" (ChatGPT sign-in). App-server `account/read` with `refreshToken: true` forces a refresh. | auth, app-server docs | Documented |
| Alternative to an HTTP proxy | App-server "ChatGPT external tokens" (`chatgptAuthTokens`, experimental): the host supplies an access token and account ID, and must answer `account/chatgptAuthTokens/refresh` after an authorization error. This could switch accounts in-session without an HTTP proxy, but it requires the host to own refresh, which spec 7.7 forbids unless that refresh is verified safe. | app-server doc | Recorded for a later decision |

### Consequences

- Both harnesses stay `Unverified`, so tier 1 is inactive.
- `LoginStoreSource` refuses every store whose expiry it cannot read, so
  the proxy never needs to refresh a token.
- The daemon does not install an `AccountProxy` by default
  (`Scheduler::set_account_proxy` is never called in production). Two
  steps come first: a verified harness, and a machine-config field naming
  each member's login directory. `ProfileBinding` has no such field yet.

Sources:
- <https://code.claude.com/docs/en/env-vars>
- <https://code.claude.com/docs/en/iam>
- <https://code.claude.com/docs/en/llm-gateway>
- <https://code.claude.com/docs/en/llm-gateway-protocol>
- <https://learn.chatgpt.com/docs/auth> (redirected from developers.openai.com/codex/auth)
- <https://learn.chatgpt.com/docs/config-file/config-reference.md>
- <https://learn.chatgpt.com/docs/app-server>
- `claude --help`, `claude auth --help`, `claude setup-token --help`,
  `codex --help`, `codex login --help`, `codex app-server --help`

## Live verification checklist (attended, not yet run)

Run every step only with the operator present and approving. Use one
existing account, one tiny request, and no `login` or `logout`. Never
print, copy or commit the contents of a login store, and never print a
request header that carries a credential.

1. **Version.** `claude --version` and `codex --version` must match the
   pins (2.1.337, 0.174.0). If they differ, stop and record the
   difference.
2. **Recording proxy.** Start a loopback recorder that logs only header
   *names*, the presence of `authorization`, `x-api-key` and
   `anthropic-beta`, the `anthropic-beta` values with any token-shaped
   value redacted, and the names and values of the response headers that
   start with `anthropic-ratelimit-` or `x-codex-`. Use a test build of the
   proxy whose `CredentialSource` returns the operator's existing login
   token for the single member: the store is read in memory and nothing is
   written.
3. **Claude Code base URL plus subscription.** Run, with the existing
   config dir:
   `ANTHROPIC_BASE_URL=http://127.0.0.1:<port> claude -p "reply ok" --model <pinned model>`.
   Without `ANTHROPIC_AUTH_TOKEN`, confirm:
   - the request reaches the recorder;
   - which header carries the login token;
   - the exact OAuth `anthropic-beta` value;
   - the names and value formats of the `anthropic-ratelimit-unified-*`
     headers.
4. **Claude Code with a worker token.** Repeat step 3 with
   `ANTHROPIC_AUTH_TOKEN=<random rkp_ token>`. The proxy replaces the
   header with the login token. Confirm whether the harness still sends
   the OAuth `anthropic-beta` value, and whether the upstream accepts the
   request.
   - If it does not, record the value the proxy would need to add. Do
     **not** add an undocumented value without the operator's approval.
5. **Refresh behaviour, Claude Code.** Record the store's file
   modification time and `claude auth status --text` before and after
   steps 3 and 4. Never read the file's contents. Confirm the login is
   unchanged and no refresh happened. If a refresh happened, record it:
   it means the expiry margin must cover refresh timing.
6. **Codex.** Repeat steps 3 to 5 with
   `codex exec -c openai_base_url="http://127.0.0.1:<port>" "reply ok"`
   on the existing login:
   - Confirm whether ChatGPT-mode traffic honours `openai_base_url`.
   - Record which header carries the token and which usage headers
     return.
   - Record whether `auth.json` changed: compare its modification time
     only.
7. **Store format.** Using a jq filter that prints only key paths and
   value types, never values, confirm these field paths:
   - `claudeAiOauth.accessToken` (string) and `claudeAiOauth.expiresAt`
     (number, ms) in `.credentials.json`;
   - `OPENAI_API_KEY` and `tokens.*` in `auth.json`.
8. **Record and decide.** Update this file, `PROXY_COMPAT`,
   `usage_fraction`, `typed_quota` and `LoginStoreSource` to the confirmed
   facts, and extend `PROXY_ENDPOINTS` with every endpoint the recorder saw
   the harness call (the table only lists the documented inference paths).
   Mark a harness `Verified` only if steps 3–7 all pass for it **and** the
   blocking prerequisites below are fixed in the same change. Then add the
   login-directory machine-config field and install the proxy in
   `DaemonState`.

   Blocking prerequisites (final review, 2026-12-22), fixed before any
   harness is marked `Verified` or the proxy is installed:
   - **403 handling.** An upstream `403` is treated as a credential failure
     and puts a pool-wide cooldown on the member (Task 9 deferred). A `403`
     can also be a per-request or per-model denial; classify it like the
     adapters do and cool down only what failed.
   - **Per-request login-store reads.** `view()` reads every member's login
     store from disk on every request (M4); cache it with change detection.
   - **Codex quota classification.** `typed_quota` classifies with
     `HarnessKind::ClaudeCode` even for Codex members (M4); use the member's
     harness.
9. **Not checkable on one account.** A switch between two accounts of one
   provider (AP-02 live) needs a second account. It stays "live gate
   unverified" until one is available.
