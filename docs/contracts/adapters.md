# Native adapters

Construct a `rookery_adapters::NativeAdapter::new(harness)` for each entry in
`HarnessKind::ALL`. For local routes call `with_local_model(model_ref, model)`
with the actual Ollama model tag from the authorized machine registry. Pass
only validated assignments and a `BoundLauncher` for that worker. Executable
paths must be absolute in the worker runtime. MCP command arguments use guest
paths. Place the scoped credential file under the workspace config directory.
The adapter passes its path in `ROOKERY_CREDENTIAL_FILE`, mapping it to
`/worker` for OCI and VM workers. The runtime owns checkout, home, credential
provisioning, environment filtering, and process-tree isolation.

## Pins and wire behavior

The pins match `config/dependencies.lock.toml`. A successful version check
does not promote a harness to verified status. All live gates are unverified.

| Harness | Version | Input, events and resume |
| --- | --- | --- |
| [Claude Code](https://code.claude.com/docs/en/headless) | 2.1.337 | Print mode, verbose NDJSON, user messages over stdin, system init, assistant blocks, result, --resume. Dedicated CLAUDE_CONFIG_DIR and strict MCP settings. |
| [Codex](https://developers.openai.com/codex/app-server/) | 0.174.0 | app-server stdio v2. initialize, initialized, thread/start or thread/resume, turn/start and turn/interrupt. Check returned model, cwd, sandbox and on-request policy before use. |
| [Antigravity](https://antigravity.google/docs/cli/headless/) | 1.5.21 | agy stream-json on both pipes, event=user, init, step_update, result, --conversation. Disable slash commands and request sandboxing. Plan mode for readers. Only authorized writable assignments can accept an accept-edits init. |
| [Qwen Code](https://qwenlm.github.io/qwen-code-docs/en/users/features/headless/) | 0.28.7 | Plain stdin to a fresh headless process per turn, stream-json output, --resume with the session ID. Explicit OpenAI-compatible local URL and model, advisor off. |
| [OpenCode](https://opencode.ai/docs/cli/) | 2.5.0 | run --standalone --format json with stdin and --session. Inline [provider configuration](https://opencode.ai/docs/config/) restricts discovery to Ollama. |

The broker owns the durable inbox. A busy session returns Queued. Idle delivery
uses a new turn, including a resumed process for serial drivers. No adapter
claims native delivery acknowledgment or steering. Require explicit consumption
through the broker. Event queues hold 128 entries, protocol lines and turn
inputs are bounded to 1 MiB, and stderr is drained separately and discarded.
Unsupported permission exchanges stop the session. Codex command and file
requests receive opaque per-session IDs. The daemon must consult policy and
the operator before calling respond_approval. A response consumes its ID.
Never authorize from an event summary, prompt or peer message.

## Verification and limitations

Identity reports have automatic=false. The daemon must require attended account,
billing, model and broker verification before sending task content. Never
infer a login from a configured account alias. Local discovery uses a bounded,
proxy-free GET of [Ollama tags](https://docs.ollama.com/api/tags) with redirects
disabled, restricted to loopback or private IP origins. Listing a model proves
only that the server advertises it. The daemon and guest must reach the same
trusted endpoint. Isolated guests generally cannot reach host loopback.
Authorize and verify network access independently and deny cloud egress for
local-only assignments. Do not mount ambient credentials or permit project
settings to override trusted local bindings. Local Claude is disabled.

Version output, effective permissions, live account and billing identity,
actual sandboxing, MCP registration, local provider selection, usage fields,
tool calls, cancellation, multi-account isolation and resumed conversations
remain live gate unverified. In particular the installed help supports agy
session settings, but MCP settings compatibility and exact permission labels
must be confirmed before relying on them. Unknown events retain just their
type. Missing usage remains unknown. Codex usage notifications are not yet
mapped to per-turn usage. Non-Codex cancellation terminates the worker tree.
The version checks and fake drivers never certify provider compatibility.

## Tests

Run `cargo test -p rookery-fake-drivers` in the Nix shell. Tests use actual
pipes, temporary workspaces and loopback HTTP. The single Rust fixture is
copied under each harness name and chooses the matching wire format by name.
The ignored tests in `tests/live/adapters.rs` require explicit opt-in via
`cargo test -p rookery-fake-drivers --test protocols live::NAME -- --ignored`.

* `installed_versions` requires ROOKERY_LIVE_VERSIONS=1 and absolute paths
  in ROOKERY_LIVE_CLAUDE, ROOKERY_LIVE_CODEX, ROOKERY_LIVE_AGY,
  ROOKERY_LIVE_QWEN and ROOKERY_LIVE_OPENCODE.
* `disposable_qwen_turn` requires ROOKERY_LIVE_LOCAL=1 and ROOKERY_LIVE_QWEN.
  It uses a fresh temporary home and a fixed one-line prompt on a private
  Ollama instance serving qwen3.5:4b. Run only on an isolated test machine.

## Error classification

`rookery_adapters::classify_error(harness, payload, now)` returns the
`FailureClass` and, for `RateLimited`, `QuotaExhausted`,
`ApiBudgetExhausted` and `ModelRetired`, an `IncidentReport`. Structured
fields (HTTP `status`, error `type`/`code`, `retry_after` or a `Retry-After`
header, `resets_in_seconds`, `resets_at`) give `Confidence::Typed` and may set
`retry_after` (validated by `parse_retry_after`). Message text gives
`Confidence::Heuristic` and never sets `retry_after`. A bare 429 is
`RateLimited`, never `QuotaExhausted`. Sessions stream only typed incidents,
immediately before the matching `Error`, with the assignment's provider and
account as the bucket (model scope for `ModelRetired`). Heuristic matches
still set the `Error` class but produce no `Incident` event.

Live gate unverified for every harness: the error field names above are
implemented against the fake-driver fixture and the providers' documented
HTTP error conventions, not captured from real Claude Code, Codex,
Antigravity, Qwen Code or OpenCode output. The fixture's `--mode` values
(`ratelimit-seconds`, `ratelimit-date`, `quota-typed`, `context`, `refusal`,
`outage`, `silent-exit`, `usage-threshold:<fraction>`) are set with
`ROOKERY_FIXTURE`. `usage-threshold` only reports `quota_used_fraction` in the
turn usage; no adapter or scheduler consumes it yet.
