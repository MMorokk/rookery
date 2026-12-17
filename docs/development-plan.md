# Portable Rust AI development workspace — Claude, Codex, Gemini and local agents

Implementation plan · 17 December 2026 · Revision 6 — native Rust orchestration, adaptive routing, independent plan review and cybersecurity mode · Single developer, CLI-first workflow

## 1. Objective and complete delivery scope

Build a standalone, portable Rust AI development workspace, with its own orchestration daemon, native provider adapters, persistent message bus, runtime and Git management, secure account profiles, hybrid local/cloud scheduling, adaptive model routing, optional independent plan review, authorized cybersecurity mode with specialist/local routing, terminal UI, web dashboard and reproducible distribution. Build the production architecture directly from the first line of code. The product must work independently of third-party orchestration frameworks. Existing open-source orchestrators are optional architectural references only; no installation, embedded bridge, handoff, runtime scheduling dependency or migration from another orchestrator is required.

Preserve the developer's current Claude Code and TeamClaude environment independently during development, so normal work is uninterrupted. Use the actual Claude Code, Codex, Antigravity/Gemini and Qwen Code or OpenCode CLIs through first-party Rust adapters. Select the model and authorized identity for each worker through a verified, auditable route (automatic or explicitly pinned). Start verification with disposable repositories and test identities, then validate real hybrid workloads without compromising existing accounts.

**Definition of done:** one repeatable installation, a fully working standalone Rust control plane, concurrent account profiles, a four-provider hybrid swarm with direct peer messaging and dynamic spawning, safe parallel development, adaptive complexity/cost routing, a configurable independent plan-review workflow, an opt-in cybersecurity workflow with authorized scope and verified specialist/local model discovery, tested recovery, an operational TUI and web dashboard, and export/import that reproduces the environment on another supported machine. Internal implementation milestones are engineering checkpoints, not standalone releases or handoffs. Continue through the entire scope, fix failures, and report any account- or environment-dependent validation that cannot actually be executed. Do not mark the application complete based on a mock demo or a three-provider-only integration.

This is an implementation plan, not an already built product. Individual interface contracts are documented, but the complete Rust application and live integrations remain to be implemented and verified. In particular, account selection for spawned workers, isolation and protocol behavior across provider versions need tests. The examples assume Bash on Linux or a Linux VM; other supported operating systems are covered by the release matrix in section 11.

**Implementation reading order:** sections 1–3 define the scope and architecture; section 6 is the detailed Rust design (6.10 routing, 6.11 planning/reviewer, 6.12 cybersecurity mode); sections 4–5 and 7–8 specify provider and acceptance fixtures; sections 9–12 define the complete release, local inference, portability, and handoff. Section 13 contains reference documentation.

## 2. What to use and where the boundaries are

| Component | Job | Constraint that affects the design |
| --- | --- | --- |
| Claude Code | Default lead and interactive entry point | Keep the current installation available during migration. |
| Codex CLI | Implementation or independent review | Implement the native app-server protocol in Rust, with policy-enforced approval handling. |
| Antigravity CLI, executable `agy` | Run Gemini tasks | Google moved individual Gemini CLI users to Antigravity. Its local login can be shared across applications. |
| TeamClaude | Preserve the existing account workflow separately | Default proxy mode intercepts HTTPS. Codex support is experimental. No assumption of Google support or worker-specific account assignment. |
| Rust CLI and daemon (swarmctl) | Primary portable application, profiles, adapters, plans, adaptive routing, scheduling, messaging and runtime lifecycle | Rust + Clap, Tokio, Axum, SQLite and MCP. One authoritative scheduler per run. |
| Git | Branches, isolated checkouts and reviewed integration | Worktree separation does not provide a security sandbox. |
| tmux | Optional terminal monitoring and reconnection | Does not manage identity or enforce permissions. |
| Ollama | First local inference backend | Run downloaded models without cloud fallback; measure memory and queue capacity. |
| Qwen Code / OpenCode | Native local-worker harness adapters | Both support self-hosted models; test structured tool use, session resumption and MCP delivery. |
| llama.cpp / vLLM | Optional future local inference backends | Keep the local model adapter independent of the inference runtime. |

The Rust daemon is the only orchestrator and runs one authoritative scheduler/message store per installation. Existing orchestration projects, if consulted, are development references only. The product does not depend on them.

## 3. Target architecture

```text
Developer workstation
  ├─ existing Claude Code / TeamClaude (available during migration)
  └─ swarmctl (single portable Rust executable)
       ├─ Clap CLI / Ratatui terminal UI
       ├─ embedded React UI served by Axum
       └─ local daemon (Tokio / SQLite)
            ├─ trusted project, account and model bindings
            ├─ goal intake / versioned plans / clarification and review
            ├─ task classifier / model catalog / adaptive cost-quality router
            ├─ security scope / specialist discovery / sensitive-data policy
            ├─ scheduler / resource limits / budget reservations / approvals
            ├─ MCP peer tools + durable messages
            ├─ worker adapter registry
            │    ├─ Claude Code (native account profiles)
            │    ├─ Codex CLI (native account profiles)
            │    ├─ Gemini via Antigravity (native accounts)
            │    └─ local Qwen / OpenCode / other harness
            │         └─ Ollama / llama.cpp / vLLM (private endpoint)
            └─ runtime manager
                 └─ isolated checkouts → reviewed commits → integration → CI

Portable manifests, skills and swarm presets travel in Git or a safe export.
Credentials, process state, local addresses and hardware settings stay local.
```

The daemon chooses who can run, where they can write and which profile they receive. The lead decomposes the user goal and coordinates reviews. An optional independent plan reviewer challenges drafts. The task router chooses the least expensive qualified route under the project's policy. Workers can request more help through the lead. Only the Rust daemon can authorize additional worker processes, change assignments or grant permissions. All peer tools route through its policy engine and durable store. No external scheduler is used.

For the first test, put the entire team in one disposable VM with disposable data and no production access. This protects the host but leaves workers inside the VM able to affect one another. Before mixing sensitive accounts, use a separate VM or equivalent isolated runtime for each identity, with only the assigned checkout and credentials. Make secure per-worker MCP connectivity a release requirement; validate distinct runtime identities and scoped authorization before handling sensitive projects.

## 4. Native provider integration and acceptance test fixture

### Phase A — Preserve the baseline

- [ ] Record the OS, shell, installed CLI versions, current login labels, existing MCP registrations and how to launch the normal TeamClaude session.
- [ ] Back up affected settings in private storage. Keep tokens, cookies, keyrings and certificates out of Git and support logs.
- [ ] Confirm which providers and account workspaces may receive each repository's code, diffs, issues and test output. Apply the same rules to peer messages.
- [ ] Create a disposable Linux VM with Git, Bash and the native CLIs. Install the Rust toolchain on the development/build host and Python 3 in the disposable fixture environment for the simple acceptance test (not a runtime dependency of swarmctl). Install Ollama and Qwen Code or OpenCode on the intended local inference/worker runtime. Use official installers linked below. Keep host folders, SSH agents, cloud credentials, Docker sockets and production networks unavailable.
- [ ] Sign in interactively to each CLI with a permitted test identity. Run a harmless prompt in each and verify account, workspace, model and billing method. Resolve any unexpected API-key fallback first.

Run the relevant checks in the development or worker runtime. Keep version output with the integration test results.

```bash
git --version
claude --version
codex --version
agy --version
qwen --version
ollama --version
```

### Phase B — Build a disposable fixture

Run once in a new Bash session in the VM. The repository has no remote. The local Git identity applies only to this fixture.

```bash
set -euo pipefail
pilot_dir="$(mktemp -d)"
git init -b main "$pilot_dir/demo"
cd "$pilot_dir/demo"
git config user.name "Swarm Pilot"
git config user.email "pilot@example.invalid"
printf '%s\n' '# Pilot' 'Input: integer cents. Output: decimal text.' > README.md
git add README.md
git commit -m "Create synthetic formatting task"
base="$(git rev-parse HEAD)"
git worktree add -b pilot/implementation "$pilot_dir/implementation" "$base"
git worktree add -b pilot/tests "$pilot_dir/tests" "$base"
git worktree list
```

These worktrees are for a same-trust pilot. They share Git metadata. For mutually isolated workers use independent clones from the same commit, exchanging reviewed patches or commits through a trusted integration process. A linked worktree may fail in a container if its Git metadata is outside the mount.

### Phase C — Build and verify the Rust daemon and native adapters

Implement the application described in section 6 directly. Build the CLI, trusted runtime/profile registry, SQLite store, scheduler, and MCP worker tools in the same project from the beginning. Test protocol-specific behavior using fake driver executables and sanitized recorded events, then use one authorized account per cloud provider and a local Qwen endpoint for small live tests. The fixture above is a controlled test case for the actual native implementation.

Run standalone, read-only smoke tests for installed CLIs before wiring their native streaming interfaces into the orchestrator. Each worker must execute in its approved isolated runtime, with its own settings and credentials. Do not inject a project-provided config into a trusted daemon.

```bash
claude -p --output-format stream-json --verbose "Reply with CLAUDE_OK. Do not edit files."
codex exec --json "Reply with CODEX_OK. Do not edit files."
agy -p "Reply with GEMINI_OK. Do not edit files." --output-format stream-json
```

These standalone commands are diagnostic checks; they do not prove cross-agent communication. Confirm actual account, model, cwd, effective permissions and clean protocol output before integrating. The local model smoke tests are in section 10. Review the installed versions and supported flags; capture sanitized fixtures for the Rust parsers.

After implementing the native Rust daemon and its MCP endpoints, configure per-worker MCP tools using the individual provider's supported configuration mechanism. Use the installed/swarm-managed executable, not an external broker. The following proposed CLI workflow becomes available once the repository builds:

```text
swarmctl doctor
swarmctl daemon start
swarmctl run --project demo --team feature --dry-run
swarmctl run --project demo --team feature --goal "Implement format_cents and tests"
swarmctl status RUN_ID
swarmctl dashboard --terminal
```

Verify the broker and API bind only to approved local/private interfaces, each worker has its own scoped identity, and only the daemon can allocate new workers. Confirm worker-only tools cannot alter account bindings or machine settings. Inspect effective runtime mounts, permissions and process arguments without logging secrets.

### Phase D — Prove communication before editing

Give the lead this prompt in a clean session.

> Use the current Claude session as lead. Arrange one Codex peer and one Antigravity peer using Gemini. Do not edit files. Codex should generate a fresh random challenge and send it directly to Gemini with a question about formatting negative cents. Gemini should echo the challenge and propose the expected result for -5 cents directly to Codex. Codex should report the answer and message IDs to the lead. Stop after one exchange. If direct messaging is unavailable, report the missing capability.

Check the Rust daemon's durable message history for both directions and the matching challenge. Confirm there are no duplicate workers. Test once with Gemini idle and once while it is active. For a provider without safe mid-turn steering, active messages must be queued and delivered at the next verified tool/turn boundary, then trigger a new turn when idle. Do not require unsupported mid-turn APIs for all providers. If an idle agent misses a message, fix the Rust delivery loop before adding more workers. Extend the test to Qwen as specified in section 10 and require the complete four-way exchange before release.

## 5. Add multiple accounts without mixing projects

Keep a private inventory of profile labels, provider, permitted projects, runtime identity, authentication method and last verification date. Store only references to credentials. The trusted configuration lives outside worker-writable repositories. Never allow a checked-out project to select a more privileged profile.

| Provider | First implementation | Test before concurrent use |
| --- | --- | --- |
| Claude | Keep TeamClaude on the existing host. Use native Claude Code under separate OS identities for the pilot. | Start two sessions. Confirm signing in or out of one leaves the other unchanged. |
| Codex | Give each account a dedicated home through `CODEX_HOME`. Ensure each has the required MCP settings. | Verify actual identity in both sessions after restarting. If the OS credential store is shared, use separate OS users or VMs. |
| Gemini | Start with one Google account per isolated OS user or VM and use the native keyring. | Verify the selected Google account, billing project and Gemini model after restarting each worker. |

Example for Codex on a private pilot machine, using two authorized logins:

```bash
install -d -m 700 "$HOME/.codex-personal" "$HOME/.codex-work"
CODEX_HOME="$HOME/.codex-personal" codex login
CODEX_HOME="$HOME/.codex-work" codex login
CODEX_HOME="$HOME/.codex-personal" codex login status
CODEX_HOME="$HOME/.codex-work" codex login status
```

Login status may establish only that authentication succeeded. Check the actual account and workspace through native account information before assigning code. A configuration directory alone is not a security boundary.

**Account policy.** Pin one profile to each worker for the whole task. If the profile expires or reaches a limit, checkpoint the task and pause it. Require explicit selection of another eligible profile before moving any work. Do not implement automatic rotation that bypasses provider-imposed usage limits; maintain explicit account selection, eligibility and visible account attribution. Use only permitted accounts and supported authentication methods. Never silently change billing from subscription to API.

**TeamClaude coexistence.** Preserve TeamClaude separately for the existing interactive workflow. The new Rust application must manage its own native account profiles without relying on or modifying TeamClaude. If the developer later chooses to run a TeamClaude-backed worker, treat that as a separately reviewed optional integration after checking provider terms, certificate scope, explicit profile attribution, streaming and cancellation. The complete release does not depend on it. Do not copy credential stores or trust certificates between workers.

## 6. Build a portable Rust orchestration workspace

### 6.1 Product direction and responsibilities

Implement **swarmctl** as a standalone, versioned Rust application. The executable will include a CLI, a local orchestration daemon and an MCP server entry point. The terminal UI and embedded browser dashboard are additional interfaces to the same daemon. The command name is a working choice; an `ai` shell alias can be provided if convenient and free on the user's machine.

The application owns the lifecycle, permissions, account/model selection, cost-aware scheduling, versioned plans and plan reviews, Git workspaces, task and message state, code reviews and portable configuration. Native coding-agent CLIs and optional inference servers provide the actual agent execution and model inference. Installers and the dependency checker manage the correct versions of these tools; the Rust binary does not embed them or take over their login flows.

Implement the CLI, native provider process adapters, durable orchestration and scoped MCP service directly in Rust, with the daemon as the single authoritative scheduler and message store from the first internal milestone. Do not build an interim integration around another orchestrator. Each internal step extends the same architecture and codebase. Use other projects only to study ideas or protocol behavior where permitted; follow their licenses for any reused code.

The architecture supports a single local development machine and can later support authenticated remote compute. The complete initial release must meet the local and hybrid scope in section 9, including install/export, dashboards and integration tests. A local-first SQLite database and a single daemon process are sufficient; do not make a distributed control plane prerequisite for this release. Multi-machine scheduling and elaborate hosted infrastructure may be added after the complete local product is verified.

### 6.2 Stack and distribution decisions

| Layer | Planned technology | Notes |
| --- | --- | --- |
| CLI | Rust + Clap | Derive commands, portable exit codes, human and JSON output. |
| Core and async I/O | Rust + Tokio | Cancellation, bounded concurrency, child-process I/O and network requests. |
| Local API | Axum | Local HTTP API for CLI/dashboard and authenticated event streaming. Replaces the earlier Hono/TypeScript backend idea. |
| MCP | Official Rust SDK (`rmcp`) | Stdio server entry point first; optional streamable HTTP when needed. |
| State | SQLite + SQLx | Single-writer daemon, WAL where supported, explicit migrations and consistent backups. |
| Configuration | Serde + TOML | Versioned portable manifests and separately stored trusted machine configuration. |
| Git | Git CLI | Argument arrays and validated paths; keep Git's existing hooks and credentials under explicit policy. |
| Provider HTTP clients | reqwest, with reviewed TLS configuration | Ollama health/model metadata, optional supported APIs. No generic subscription-token proxy. |
| Diagnostics | tracing + tracing-subscriber | Structured events, redaction and bounded log retention. |
| Terminal dashboard | Ratatui | Live sessions, queues, messages, usage and approval prompts. Include in the complete release. |
| Browser dashboard | React + TypeScript + Vite | Static assets compiled in CI and embedded in release binaries; Axum serves them. Ship in the complete release; starting the UI is optional. No frontend runtime in the installed application. |
| Runtime isolation | Native processes for attended low-risk tasks; OCI containers/VMs for stronger isolation | Docker Compose is optional infrastructure. Bollard may be introduced if Docker API access is useful; no Docker socket in untrusted workers. |
| Local inference | Ollama first; optionally llama.cpp or vLLM | Endpoint and model capability profiles are independent of the harness. |
| Distribution | Per-platform binaries and checksums, source build, optional packages | Pin Cargo dependencies and external tool versions. A release binary will not require Rust, Node or Bun for the Rust control plane itself. Some selected native agent CLIs may require their own runtimes. |

Use a Cargo workspace with shared package metadata and a single checked-in Cargo.lock. Pin a reviewed Rust toolchain using rust-toolchain.toml. Pick the actual crate versions during implementation and lock them; this plan does not assert a tested set of mutually compatible dependency versions.

### 6.3 Repository structure

Start with a few modular crates. Split internal modules into smaller crates only when independent release or testing boundaries justify it.

```text
ai-workspace/
├── Cargo.toml
├── Cargo.lock
├── rust-toolchain.toml
├── crates/
│   ├── swarm-cli/          # main binary, Clap, daemon client, diagnostics
│   ├── swarm-core/         # domain types, policy, planning, routing, task scheduling
│   ├── swarm-store/        # SQLite migrations, plans, decisions, durable events/messages
│   ├── swarm-adapters/
│   │   └── src/
│   │       ├── claude.rs
│   │       ├── codex.rs
│   │       ├── antigravity.rs
│   │       ├── qwen.rs
│   │       └── opencode.rs
│   ├── swarm-runtime/      # process/OCI/VM supervision, Git workspaces
│   ├── swarm-server/       # Axum, MCP, event stream, daemon
│   └── swarm-tui/          # Ratatui UI
├── dashboard/              # embedded static web build
├── config/
│   ├── workspace.example.toml
│   ├── machine.example.toml
│   └── dependencies.lock.toml
├── swarms/                 # versioned declarative team presets
├── skills/                 # shared reusable instructions and skills
├── migrations/
├── scripts/                # reviewed bootstrap and release scripts
├── tests/
│   ├── fake-drivers/        # deterministic protocol fixture executables
│   ├── integration/
│   ├── routing-and-plan/   # deterministic route and debate state-machine fixtures
│   └── live/               # opt-in, real providers
├── docs/                   # setup, adapter contract, threat model, ADRs
└── .github/workflows/      # tests and platform release builds
```

Dependency direction: core domain and policy do not depend on a particular model provider, UI, database driver or container engine. Adapters and storage implement interfaces consumed by the orchestrator. Neither UI can launch a provider directly or circumvent policy.

### 6.4 Executable and daemon interface

The following commands describe the interface to implement; they do not exist yet. Use a single command namespace consistently for native and remote, local and cloud, interactive and automated use.

```text
swarmctl init
swarmctl doctor [--json]
swarmctl deps plan
swarmctl deps install
swarmctl profiles add --provider claude --name claude-lab
swarmctl profiles add --provider codex --name codex-lab
swarmctl profiles add --provider google --name google-lab
swarmctl profiles list
swarmctl profiles verify codex-lab
swarmctl profiles reauthenticate codex-lab
swarmctl profiles rename OLD_NAME NEW_NAME
swarmctl profiles remove PROFILE_NAME
swarmctl models list
swarmctl models add --profile qwen-lab --backend ollama --model qwen3.5:9b
swarmctl models doctor --profile qwen-lab
swarmctl catalog list
swarmctl catalog verify ROUTE_ID
swarmctl catalog show ROUTE_ID
swarmctl catalog discover --profile PROFILE_NAME
swarmctl catalog list --purpose cybersecurity
swarmctl security scope create --project demo --file security-scope.toml
swarmctl security scope show SCOPE_ID
swarmctl security scope approve SCOPE_ID --revision REVISION
swarmctl security scope revoke SCOPE_ID
swarmctl run --project demo --team adaptive --mode cybersecurity --scope SCOPE_ID --goal "Review authentication and propose fixes"
swarmctl routing simulate --project demo --team adaptive --goal "Update documentation"
swarmctl routing explain RUN_ID TASK_ID
swarmctl usage RUN_ID
swarmctl daemon start
swarmctl daemon status
swarmctl daemon stop
swarmctl run --project demo --team feature --dry-run
swarmctl run --project demo --team feature --goal "Implement format_cents and tests"
swarmctl plan create --project demo --team adaptive --goal "Add a feature"
swarmctl plan show PLAN_ID
swarmctl plan review PLAN_ID
swarmctl plan answer PLAN_ID QUESTION_ID "Answer"
swarmctl plan approve PLAN_ID --revision REVISION
swarmctl run --project demo --team adaptive --plan PLAN_ID
swarmctl run --project demo --team adaptive --goal-file goal.md --plan-review auto
swarmctl status RUN_ID
swarmctl logs RUN_ID [--agent AGENT_ID]
swarmctl attach RUN_ID AGENT_ID
swarmctl message RUN_ID AGENT_ID "Please review the test cases."
swarmctl pause RUN_ID
swarmctl resume RUN_ID
swarmctl stop RUN_ID
swarmctl cleanup RUN_ID
swarmctl decisions list RUN_ID
swarmctl mcp serve --transport stdio
swarmctl dashboard --terminal
swarmctl dashboard --web
swarmctl export --output workspace.tar.gz
swarmctl import workspace.tar.gz --dry-run
swarmctl import workspace.tar.gz
```

Implement profile removal and reauthentication safely: block removal or identity changes while referenced by an active run, and never delete provider-native credentials silently. The attach command provides an attended interaction with a selected supervised worker (stream events, send a user instruction, or review pending approvals); it does not bypass sandbox or policy.

Choose the Rust daemon as the sole state writer, with an exclusive daemon lock scoped to the user's state directory. Clients should connect to that daemon and may start it on demand. A run continues when the CLI or dashboard closes. `daemon stop` must distinguish graceful checkpointing from stopping active workers, explain the effect, and not abandon child processes.

Bind the operator API to a local interface, not all network interfaces. Start with a per-user loopback endpoint and a random authentication credential, stored in a restricted runtime directory. A Unix-domain socket or platform-specific local IPC can be introduced when useful. Use a separate narrowly scoped worker API or stdio-to-daemon channel; never hand a worker the operator credential or make the full admin API accessible from an untrusted runtime. Authenticate all private reads, event subscriptions, state-changing operations and MCP tools; enforce same-origin or explicit allowlists, protect against cross-site requests, and avoid tokens in URL query strings or command-line arguments. Use a one-time operator authentication bootstrap for the local web UI without exposing secrets in URLs. Validate origin/host and do not render untrusted agent output as executable HTML. A future remote API is a separate, authenticated opt-in mode.

### 6.5 Versioned configuration and portable team presets

Separate **shareable workspace manifests** (checked into Git) from **trusted machine configuration** (user-owned, outside worker-writable repositories). Never copy actual authentication material or machine-specific paths into a shareable preset. A repository manifest describes requested roles and capabilities; the daemon authorizes it against the machine policy. Users bind shared logical profile names to accounts, executable locations, VMs and endpoints when provisioning a new machine.

The following is an illustrative, versioned portable manifest using TOML. Both the CLI schema and the validator are part of the future implementation. The example uses logical profile aliases; host bindings choose the actual provider identity. A worker role cannot select a new account or endpoint on its own. Session policy must specify an approved runtime and immutable task/worker assignment. The binding runtime labels in these examples are logical names; the installer must provision an explicit native/OCI/VM runtime and verified project checkout path for each label in the machine registry. They are not names of already-existing VMs.

```toml
schema_version = 1

[projects.demo]
allowed_profiles = ["claude-lab", "codex-lab", "google-lab"]
allowed_routes = ["claude-premium", "codex-premium", "gemini-standard"]
max_agents = 3
max_minutes = 30
max_code_review_rounds = 2
max_plan_review_rounds = 2
max_plan_review_seconds = 300
plan_approval = "risk-based"
max_restarts_per_worker = 1
allowed_billing_modes = ["subscription", "local"]
max_estimated_api_usd_micros = 0
allow_auto_model_escalation = true
data_policy = "hybrid"
allow_push = false
allow_deploy = false

[teams.feature.roles.lead]
profile = "claude-lab"
role = "coordinator"

[teams.feature.roles.implementation]
profile = "codex-lab"
role = "developer"

[teams.feature.roles.tests]
profile = "google-lab"
role = "test-author"
```

Local machine configuration (restricted user storage; example values are placeholders). These profile bindings reference the trusted model-route catalog in section 6.10.4. The complete configuration must define and verify those routes before use:

```toml
schema_version = 1

[bindings.claude-lab]
provider = "claude"
harness = "claude-code"
runtime = "isolated-claude"
account_ref = "personal-claude"
default_route = "claude-premium"

[bindings.codex-lab]
provider = "codex"
harness = "codex"
runtime = "isolated-codex"
account_ref = "personal-codex"
default_route = "codex-premium"

[bindings.google-lab]
provider = "google"
harness = "antigravity"
runtime = "isolated-google"
account_ref = "personal-google"
default_route = "gemini-standard"

[projects.demo]
allowed_profiles = ["claude-lab", "codex-lab", "google-lab"]
allowed_routes = ["claude-premium", "codex-premium", "gemini-standard"]
max_agents = 3
max_minutes = 30
max_code_review_rounds = 2
max_plan_review_rounds = 2
max_plan_review_seconds = 300
plan_approval = "risk-based"
max_restarts_per_worker = 1
allowed_billing_modes = ["subscription", "local"]
max_estimated_api_usd_micros = 0
allow_auto_model_escalation = true
data_policy = "hybrid"
allow_push = false
allow_deploy = false
```

A role with a fixed profile uses its verified default model route unless a valid explicit route is supplied. Adaptive roles use approved candidate route IDs as described in section 6.10.4. The account references are opaque identifiers resolved by the profile registry. The registry stores non-secret metadata and references to provider-native credential storage. The actual authentication happens in the assigned runtime. Do not copy tokens or account databases into the daemon configuration. For local models, the binding instead refers to an explicitly allowed endpoint/model, runtime identity and inference pool (see section 10).

Merge effective policy conservatively: machine policy sets maximum permissions, permitted profiles/model routes, data destinations, billing modes, estimated spend, maximum concurrency/deadlines, minimum quality and review/approval gates; the repository may only request equal or tighter permissions. The zero estimated API budget in the examples allows subscription/local routes but excludes metered API spending until explicitly enabled. Keep code-review rounds and plan-review rounds as separate bounded counters. The risk-based approval default can auto-approve a complete low-risk plan under trusted policy, but material/critical choices and high-impact operations require the appropriate user decision or separate authorization. Set a verified machine allowlist for model routes. The hybrid label permits only data destinations explicitly authorized by the user for the project, not unrestricted sharing with every signed-in provider. Use the same schema for local-only projects with data_policy="local-only" and only approved local route/profile bindings. Validate schema version, unique IDs, role profile existence, task dependencies and constraints before accepting the run. Show the resolved plan without secrets in dry-run output.

### 6.6 Provider adapter contract and shared messaging

Make the adapter interface stable before adding more providers. Use statically registered Rust adapters in the first version to avoid a plug-in ABI design. A future out-of-process adapter can communicate through a versioned protocol and be reviewed independently.

The conceptual Rust interface needs:

- `probe` — report executable/runtime versions, model identifiers, available protocol and capabilities.
- `verify_profile` — check authentication, expected identity and billing/model route without exposing secrets.
- `start` / `resume` — launch the approved process with explicit arguments, environment, cwd, account, model, session identifier and MCP configuration.
- `submit_turn` / `deliver_message` — send a prompt or peer message using the harness's supported streaming protocol. Return a structured acknowledgment or report unavailable mid-turn delivery.
- `events` — normalize tool calls, output deltas, completions, approval requests, error classes and provider usage into typed events.
- `cancel` / `shutdown` — stop a turn or process, including its descendants; report termination state and preserve the checkpoint.
- `capabilities` — distinguish idle delivery, mid-turn steering, resume, tool calls, sandboxing, multiple profiles, usage reporting and supported model routes. The scheduler checks capabilities rather than guessing.

Implement the provider protocol adapters directly. Use official protocol documentation as the contract and collect sanitized conformance fixtures from each pinned CLI. The exact JSON event types and feature support must come from the selected version's schema or observed protocol; do not guess undocumented fields.

| Adapter | Initial native protocol | Message delivery and recovery |
| --- | --- | --- |
| Claude Code | Print-mode bidirectional stream JSON, verbose output and per-worker MCP config. CLI documents replay acknowledgments. | Keep session open where verified; use replay/session IDs for handoff and resume. Queue messages if active injection is not safe. |
| Codex | Native app-server JSON-RPC over stdio. Negotiate the handshake; start/resume threads and turns. | Track thread/turn IDs, use turn steering when supported, start a new turn when idle and interrupt the active turn on cancellation. Route server approval requests to the policy engine/UI. |
| Antigravity / Gemini | Native headless stream JSON, separate stdin/stdout/stderr, explicit conversation and model IDs. | For persistent input, use the documented event framing; otherwise resume by ID. Never pass slash commands into the JSON protocol. Queue mid-turn messages and explicitly wake idle workers. Inspect actual permission mode; do not default to bypass flags. |
| Qwen Code | Headless output events with explicitly selected local endpoint and resumed session ID. | Implement serial turns and durable wakeup first. Use experimental bidirectional stream input only after conformance tests. |
| OpenCode | Documented selected local harness interface and model provider configuration; verify protocol or ACP session features in the pinned version. | Apply the same turn/message/approval/health contract; queue when active steering is unsupported. |
| Claude Code-backed local route | Optional dedicated local launch using approved Ollama endpoint and independent runtime. | Reuse the native Claude protocol implementation with separate account/model routing and verified local-only inference. |

Use documented methods instead of driving a terminal by keystrokes or depending on UI transcripts. Pin supported versions and check protocol compatibility at startup. During adapter tests exercise malformed messages, unknown events, truncated streams, tool responses, permission requests, cancellation, provider authentication errors, quota exhaustion and resumed sessions. Account selection and model endpoints are separate typed fields. Every spawn uses a resolved slot assignment; do not swap a global environment variable for a running provider group. Test arbitrary Unicode and argument escaping on Windows and POSIX systems.

Expose a scoped MCP tool set for peer discovery, assignment requests, sending/checking messages, updating progress, shared approved knowledge, completion and review. Use `rmcp` to implement the protocol; a separate per-worker stdio entry point can forward authenticated requests to the daemon. The daemon determines the authenticated sender from the worker capability, never from a self-declared message field.

- Agents can send direct messages and ask peers questions without human relay. The supervisor may inject messages between turns for harnesses that cannot receive input while active.
- Use durable message IDs, sequence numbers and correlation IDs. Store sender, recipient, task, body, delivery status and timestamps. Deliver at least once with deduplication; do not promise exactly-once tool effects.
- Acknowledge once the message has been delivered using the harness's verified handoff behavior. Persist inboxes across process restarts.
- Record role and model identity in the shared run state. The broker enforces team and authorized data scope on every read, send and knowledge lookup; local-only projects must not join cloud-visible sessions. Keep direct-message, plan-review and code-review permissions distinct.
- Leads can request dynamic workers through a tool. The scheduler alone allocates slots, checks the project's allowed profiles and applies budget and capacity constraints. A local model can lead once it has passed the same orchestration tests.
- Provider adapters need bounded maximum message size, backpressure, rate limits, deterministic handling of duplicate events and a safe path for unsupported approval/permission requests.

Implement a documented MCP tool contract. Tool names below are the application's proposed API, not existing commands from any provider. Authorize every invocation based on the authenticated worker's assignment.

| Tool | Purpose and authorization |
| --- | --- |
| `list_peers()` | Discover only workers in the authorized run, including role, model, capabilities and status. |
| `send_message(to, task_id, body, correlation_id)` | Store a durable peer message. Return message ID and queued status; never claim it was already read. |
| `check_messages(after_sequence)` | Return pending messages scoped to the caller; allow repeated reads with deduplication. |
| `ack_message(message_id)` | Mark an explicitly consumed message; reject acknowledgments for a different recipient. |
| `task_status(task_id)` / `update_progress(task_id, status, evidence)` | Read allowed task state; write status only for an assigned task. |
| `request_worker(role, profile, task)` | Request a bounded new worker; validate caller role, profile eligibility, slot budget and project policy. |
| `publish_knowledge(key, value)` / `read_knowledge(key)` | Store bounded, run-scoped knowledge with author, provenance and policy checks. |
| `submit_result(task_id, commit, evidence)` | Declare completion for review; validate assigned workspace and commit. |
| `submit_review(task_id, commit, findings, verdict)` | Record independent review on the exact reviewed SHA; require reviewer authorization. |

Keep transport acceptance, model handoff and explicit consumption as separate message states. When a provider has a reliable native handoff acknowledgment, persist it; if it does not, expose the message through the MCP inbox and require an explicit consumed-message acknowledgment. Re-poll unfinished deliveries after bounded backoff, deduplicate on stable IDs and never replay external side effects automatically. The application must keep direct messages and notifications functioning without requiring a human to copy prompts.

SQLite is the canonical source of truth for both task and message events; the daemon owns delivery, acknowledgments, retries, recovery and run history. The provider-native session stores conversation state but does not allocate or supervise cross-provider workers.

### 6.7 Persistent state, scheduling and recovery

Proposed SQLite tables: profiles (metadata and credential references), model profiles/routes, projects, runs, goals, plan revisions, plan-review findings, clarification questions/answers, route decisions, budgets/reservations, tasks, workers, workspaces, messages, approvals, events, code review results, security scope revisions, security findings, model capability discovery evidence, route failure classifications and usage records. Scope each record to its owning project/run as appropriate. Transactions reserve worker slots, transition tasks and persist message events atomically. Use a schema-versioned migration strategy with a backup and explicit failure handling.

Start with a task dependency DAG plus configurable limits. Use stable IDs and persist changes before dispatch. Model each task as queued, assigned, running, waiting on peer/compute/budget/clarification/approval, pending code review, complete, failed or canceled. Separate the plan state machine (section 6.11) from per-task state. A worker slot and an inference turn slot are different resources: agents waiting for peers must not hold GPU capacity indefinitely. Use fair queues across projects, bounded task leases with heartbeat and recovery, and detect dependency cycles or stalled wait-for graphs to prevent local-peer deadlock. Refuse cyclic task dependencies, cap recursion and prevent unbounded review loops. Track usage and timestamps only where reliable; display unknown when a provider does not expose a metric. Record whether spending is subscription, API or local inference. Do not estimate tokens as billing charges.

On restart, reconcile each saved runtime ID and the underlying process identity or start time, never kill based on stale PID alone. Recover or explicitly mark interrupted runs. For POSIX processes manage process groups; on Windows use an appropriate job/process-tree mechanism. For containerized workers track container IDs and labels. Do not claim a run stopped until descendants are gone. Use transactionally recorded idempotency keys for launches with crash reconciliation to avoid duplicate workers.

### 6.8 Launch and isolation contract

1. Resolve the trusted project and requested roles. Reject unknown profiles, unexpected providers and unapproved repositories. Print a dry run with profile labels, target paths, base SHA, model route and resource limits.
2. Create a run ID and reserve all worker slots atomically. Record the base commit and assign each writer a unique checkout, branch, temporary directory, test database and port range.
3. Start each runtime with an allowlisted environment. Keep secrets out of arguments, transcripts, exports and peer messages. Restrict host files, devices and external services. Use a read-only checkout for reviewers. Linked worktrees isolate edits but not credentials or host access; for stronger isolation use separate clones in controlled runtimes.
4. Verify the actual account, model, working directory and broker session before sending task content. If automatic identity verification is unavailable, require a manual check and disable unattended startup for that profile.
5. Register peers and confirm a message round trip. Save worker IDs, process handles, commit IDs, last activity, task state and review results. Keep full transcripts private and only as long as needed.
6. On cancellation, stop new assignments, interrupt child processes, wait for exit and terminate remaining isolated runtimes. Preserve patches before cleanup. On resume, reconcile live workers with saved IDs before starting replacements.

Every Rust adapter launch receives a typed, validated worker assignment. Create a separate command instance, settings directory and environment for each slot. Resolve executable paths and dependency sources from trusted machine configuration; use argument arrays rather than shell interpolation. Treat repository files, hooks, tool output, peer messages, plan drafts, and model-produced arguments as untrusted input. Never derive new permissions or credentials from their text. Do not execute arbitrary repository hooks/tools on the daemon host; evaluate builds/tests in the assigned runtime. For autonomous writers require a verified isolation mechanism, not a bare Git worktree. Attended native execution without isolation is an explicit, clearly labeled mode for approved tasks. Verify tests with two simultaneous workers of the same provider and different accounts, and with cloud Claude alongside a local Qwen worker using a Claude Code harness if enabled. No shared global launch override is permitted.

Per-worker MCP access across container/VM boundaries: either launch the Rust stdio server inside the worker and forward only its scoped, authenticated requests over a dedicated private channel (e.g. restricted socket or private TLS endpoint), or use a runtime-provided equivalent. Provide a short-lived credential scoped to worker/run/task operations, provisioned in the runtime and revoked on release/cancel. Do not mount the operator socket, daemon state database, credential store or Docker socket. Test cross-worker and cross-project denial, reconnect, token expiry and cancellation. If the private channel cannot be established, fail the runtime preflight instead of exposing an unauthenticated listener.

Wrappers and Rust adapter processes must preserve argument boundaries, stdin, stdout, stderr, signals and exit status. Never print banners to protocol stdout. Test Claude streaming JSON, Codex app-server and Antigravity streaming JSON independently. A working interactive shell alias does not prove driver compatibility.

### 6.9 User interface

The terminal is the primary workflow. A developer can submit a goal, use `swarmctl status`, attach to an agent, answer clarification questions, open the Ratatui UI or inspect a project through their regular editor. The Axum-hosted React dashboard presents the same data:

- Goal, plan and review controls: submitted goal, plan versions/diff, reviewer findings/arguments, clarification and approval queue, plan execution status.
- Run and worker controls: task status, account/model and backend, isolated branch, last activity and health.
- Routing and budget: task complexity/quality floor, selected route and reason, rejected alternatives, estimates, actual usage and escalations.
- Account and model inventory: explicit identity, available usage data, local model capacity and failure state.
- Agent-to-agent communication: sender/recipient, task, correlation and delivery state, filter by team or agent, redact secrets.
- Review queue: commit SHA, changed files, test output, approval required and independent reviewer status.
- Diagnostics: endpoint health, version mismatch, queued work, container or process state and sanitized error events.

The dashboard is a presentation layer shipped with the release; opening it is optional. Do not allow direct browser access to local provider credentials or arbitrary shell commands. Every operation shares the daemon's authorization rules. Support machine-readable JSON from CLI inspection commands for integrations and testing.


### 6.10 Adaptive model routing — use cheaper models for simpler tasks

**Product requirement:** automatically assign each task to the least expensive *qualified* model, while assigning complex, high-risk or ambiguous work to stronger models. This is a task-level decision, independent of the provider's account identity and the coding harness. The orchestrator can request a particular model, but the Rust policy engine makes the authoritative selection. This is part of the complete initial release, not an optional future feature.

#### 6.10.1 Model catalog and cost semantics

Model capabilities, quality, availability and pricing change. Do not hardcode a global order of Claude, Codex, Gemini and Qwen or assume a provider's brand determines capability. Store a user-configurable, versioned catalog of model routes. A route is an approved tuple of model identifier or local model reference, provider/account profile, harness, inference backend, runtime and supported use cases.

For each route record:

- Provider-native model ID (or exact local model tag/digest), capabilities (read, edit, MCP tools, context, images, reasoning, session/resume, reliable structured output), verified context limits and supported account/billing mode.
- Configurable quality tier (economy, standard, premium), per-task-family quality overrides, measured success and tool-call reliability, confidence and last validation date. Treat these labels as user policy and calibrated observations, not universal rankings.
- Cost information with provenance: verified API price per unit where applicable, subscription usage/remaining quota when reported, or local compute time/energy estimate. Unknown values must remain unknown. User-defined relative cost order is permitted when comparable monetary prices are unavailable, and must be clearly displayed as policy weighting rather than billed dollars.
- Availability, current concurrency, estimated delay, rate limits, permitted projects, permitted data destinations and any required runtime capabilities.

Subscription calls are not equivalent to unlimited free inference. Track available quota and prior usage separately from API charges. Local inference avoids a cloud inference bill but consumes time, hardware and energy. Never estimate a monetary bill from a subscription token count. For paid API profiles, use timestamped provider pricing/configuration if verified, and label monetary totals as estimated unless reconciled to authoritative billing. Never read credentials or call an unauthorized metering API to obtain a cost estimate.

#### 6.10.2 Complexity classification and minimum quality floor

The lead decomposes a goal into small independent tasks with documented acceptance criteria and dependencies. Classify each task, not just the user's initial message. A large feature may need a premium planner and several economy workers. Initial complexity bands:

| Task band | Signals | Default minimum tier | Typical examples |
| --- | --- | --- | --- |
| Simple | Narrow scope, known pattern, objective test, low risk | economy | Formatting, documentation, routine test cases, one-file mechanical fix, basic data extraction |
| Moderate | A few interacting files, some investigation or implementation choices | standard | Bounded API component, ordinary bug with reproducible tests, UI component |
| Complex | Multiple subsystems, unclear cause, architecture tradeoffs, significant unknowns or previous failed attempts | premium | Cross-service refactor, difficult debugging, state/concurrency reasoning, design of a major feature |
| Critical | Security-sensitive or high-impact behavior, irreversible data/schema changes, authentication, deployment or uncertain safety | premium plus required independent review and normal user approval policy | Authentication redesign, migration, production rollout planning |

Size and word count alone are insufficient: a one-line authorization bug may be critical, while a long mechanical formatting list may be simple. Estimate required context, tool dependencies, uncertainty, reversibility, blast radius, verification strength and history of failed attempts. A deterministic rule-based classifier is the default for obvious cases. Use an optional bounded inexpensive classifier model only if its data route and budget are already approved; it returns structured evidence, band and confidence. Validate its output, and do not let an agent downgrade a known risk by labeling a task simple. If evidence is insufficient, use a conservative tier or ask the lead for a better task breakdown. Ambiguous high-impact work cannot start based on a low-confidence downgrade.

The router should prefer deterministic tools without model inference when that is enough to complete the task (e.g. formatting or executing a known test). Preserve test and approval gates regardless of model cost. Do not split meaningful reasoning into many calls solely to select lower tiers.

#### 6.10.3 Deterministic routing algorithm

Implement a pure, testable routing function plus a transactional scheduler:

1. Build a typed task specification including goal/plan version, acceptance tests, dependencies, estimated context, required capabilities, complexity band, risk level, minimum tier, allowed profiles/routes, deadline and optional user-pinned route. Treat worker/lead recommendations as untrusted inputs.
2. Filter the trusted catalog by project permissions, data classification and provider eligibility, verified model/tool/context support, role separation, account authentication and billing mode, runtime availability, quota, configured maximum grade/budget, and any explicit permitted override. Local-only tasks must never be routed to a cloud endpoint. Do not silently downgrade hard tasks because only small models are available.
3. Apply the quality floor from the complexity/risk classification. Prefer models with verified adequate success for this task family. Unknown confidence or a failing capability test is not evidence that a cheap route is qualified.
4. Among eligible qualified routes rank by configured cost strategy (estimated monetary cost when comparable; otherwise relative cost weight and resource pressure), expected completion quality, predicted wait/latency, and likelihood of costly retries. Use deterministic tie-breaking by route ID. Do not pick the cheapest single call if a validated alternative is cheaper per completed task. Keep cost, expected quality, latency and rejected candidates visible with reasons. Use a simple policy score in v1, not an opaque trained router.
5. Reserve the worker slot, inference turn slot, estimated budget and quota allocation atomically before launch. Re-check actual account/model and policy at dispatch time. If reservations cannot be made, queue with a reason or surface a decision request. Release reservations on terminal states; reconcile provisional usage after cancellation or crash.
6. Persist the routing decision, applied policy version, candidate route, actual model identity, billing mode, estimation uncertainty and any subsequent escalation in the run log. A user can inspect why a worker received a model.
7. Execute with bounded time, tool and turn limits. Validate against the task's acceptance criteria. On repeated test failures, context overflow, malformed tool calls or a verified capability mismatch, checkpoint and classify the failure. Retry only when a bounded diagnostic is likely to help. Replan, split the task, or propose escalation to a better qualified route. Preserve artifacts and include the actual failure evidence in the handoff.
8. Changes of provider, account, model or billing mode are explicit new route assignments at a safe checkpoint or new worker, never silent changes to an active session. Automatic escalation may occur when pre-authorized by the project and run policy, within reserved budget and data boundaries. Otherwise pause and request approval. Quota exhaustion pauses the affected account; do not automatically hop through accounts to evade usage limits.

A provider content-safety refusal is not an operational or model-capability failure: stop that task, surface the reason if available, and offer an allowed alternative. Do not retry the same refused task on another account, provider or local model, or rewrite prompts to circumvent safeguards. Unknown or ambiguous denial reasons pause for operator clarification. Capability-based local fallback is allowed under the existing policy and scope checks (section 6.12).

A user can pin a route, choose a candidate set or choose automatic selection. Specify a per-run or per-role override without overwriting the trusted model catalog; the resolved route and policy are snapshotted for the run, but revalidate eligibility before every dispatch. A pin cannot override permissions, actual capability or budget. If the chosen route is ineligible, explain the conflict and offer eligible choices. For routine work allow economical/standard defaults; reserve premium calls for reasoning, high-risk planning/review or escalations. Use measured benchmarks to tune the mapping over time.

#### 6.10.4 Routing policy and budgets

Declare cost and quality preferences in the portable workspace manifest; approved route definitions, quote assumptions, account bindings and maximum spend belong to trusted machine configuration. Use integer monetary units (e.g. USD micro-units) and explicit currency for limits. Distinguish an estimated limit enforced by the daemon from a true provider billing cap. When the harness cannot reliably observe or cap spend, bound allowed calls/turns/time, expose unknown cost, and require explicit approval for that spending mode. Reserve an estimate before dispatch; when actual spend exceeds the estimate, stop future dispatch and surface reconciliation. Do not claim that a native CLI calling background tools can always be interrupted before crossing a monetary threshold.

Supported user-selectable strategies: cost-first (default for the adaptive preset), balanced, quality-first and explicit/pinned. Cost-first sorts qualified candidates by estimated total completion cost when comparable or trusted relative cost (including expected retry/resource pressure), then predicted completion time, then measured quality, then stable route ID. Balanced uses configurable normalized cost, latency and quality weights only when those metrics are available; on missing metrics use the documented deterministic cost-first comparator and mark reduced confidence. Quality-first ranks validated task-family success and reliability ahead of cost. All strategies enforce the same quality floor, budget, data policy and capabilities. Benchmark them against representative task fixtures before using adaptive routing in real work.

An illustrative portable configuration extension follows. It uses logical model route names from the machine catalog, not real provider model IDs or secrets. Add these entries to the portable demo manifest, but set the project allowed profiles and limits in both portable and machine policy according to sections 6.5 and 10.6. The baseline feature/hybrid presets remain useful for deterministic integration tests. Ship an adaptive preset as the normal recommended workflow.

```toml
[teams.adaptive.routing]
strategy = "cost-first"
allowed_routes = ["qwen-economy", "gemini-standard", "codex-premium", "claude-premium"]
max_escalations_per_task = 1
classifier = "rules"
min_tier_simple = "economy"
min_tier_moderate = "standard"
min_tier_complex = "premium"
min_tier_critical = "premium"

[teams.adaptive.roles.lead]
role = "coordinator"
routing = "auto"
candidate_routes = ["qwen-economy", "gemini-standard", "codex-premium", "claude-premium"]

[teams.adaptive.roles.worker]
role = "developer"
routing = "auto"
candidate_routes = ["qwen-economy", "gemini-standard", "codex-premium"]

[teams.adaptive.roles.test_author]
role = "test-author"
routing = "auto"
candidate_routes = ["qwen-economy", "gemini-standard", "codex-premium"]

[teams.adaptive.roles.code_reviewer]
role = "reviewer"
routing = "auto"
candidate_routes = ["codex-premium", "claude-premium", "gemini-standard"]
```

Machine catalog example, an extension to the trusted config from sections 6.5 and 10.6. Replace placeholder IDs using the provider's supported model list and verify the actual tier/capabilities before marking a route eligible. These example quality/cost weights are illustrative configuration only; they are not price quotes or model benchmark claims. The referenced Qwen model profile is defined in section 10.6. Validate the selected local model can actually perform the worker's allowed tools; a read-only smoke-tested model must not be assigned a developer edit until verified.

```toml
[model_routes.qwen-economy]
profile = "qwen-lab"
model_ref = "qwen-small"
tier = "economy"
billing_mode = "local"
relative_cost = 1
verified = false

[model_routes.gemini-standard]
profile = "google-lab"
model_id = "<verified Gemini model ID>"
tier = "standard"
billing_mode = "subscription"
relative_cost = 2
verified = false

[model_routes.codex-premium]
profile = "codex-lab"
model_id = "<verified Codex model ID>"
tier = "premium"
billing_mode = "subscription"
relative_cost = 3
verified = false

[model_routes.claude-premium]
profile = "claude-lab"
model_id = "<verified Claude model ID>"
tier = "premium"
billing_mode = "subscription"
relative_cost = 3
verified = false
```

In this example, the trusted profile binding for each cloud account also references its default route (claude-premium, codex-premium, gemini-standard); the default local route is qwen-economy. Only verified coordinator-capable routes are eligible for the lead role. Triage the user goal before launching the planner, so a simple task does not unnecessarily invoke a premium lead; if a plan later becomes complex, use a qualified stronger lead at a versioned checkpoint. Set verified defaults in the machine profile registry, or require an explicit route in a run. Model verification should derive from a successful probe/attestation and capability tests, with version and evaluation evidence; a boolean config flag alone does not establish verification. Under no circumstances replace an unknown/unverified model ID with a provider default silently. An imported workspace with missing routes must show a clear binding remedy in doctor/dry-run. Add additional verified economy or premium models to an existing account profile without mixing its credentials.

Provide `swarmctl routing explain RUN_ID TASK_ID`, a route simulator for a sanitized task without executing inference, catalog management commands, tier/capability editing, usage/budget views and user override through an audited approval request. The web and TUI display task complexity, selected route, reason, alternatives, estimated cost/quota and actual observed outcomes. Do not hide escalations in logs.

#### 6.10.5 Routing acceptance tests

- Deterministic routing fixture with fake routes: a bounded documentation/test task picks the lowest-cost qualified route; ambiguous multi-system work and a short security-sensitive task select a higher verified tier even if cheaper routes are offered.
- Long but mechanical task stays economical; a simple task with an incompatible tool/context requirement picks another qualified route or blocks. A pinned route missing a capability, an unknown price on a strict paid budget, an unverified model or a forbidden data destination is rejected.
- Local-only task never selects cloud routes, including after outage, retries or plan escalation. User-approved explicit route remains visible. Quota exhaustion does not move the account automatically.
- Simulated failed cheap-model attempt checkpoints changes, records a justified escalation, resumes with a qualified stronger model within the budget; at the escalation cap it pauses. A test failure alone is not always evidence that a model is weak.
- Concurrent tasks cannot overbook budget or compute slots. Process crash does not lose reservations; estimates and observed consumption are distinguishable.
- Deterministic routing tests use synthetic prices/quality; live benchmarks compare completed-task pass rate, tool reliability, wall time and permitted cost metrics across model tiers on the same fixtures, without claiming a particular model universally superior. Re-run after model/harness upgrades.

### 6.11 Planning workflow and optional independent plan reviewer

This feature is separate from the independent **code** review after implementation. The user can elect to have a second agent challenge the orchestrator's proposed solution before any coding work starts. It is not a second scheduler or a second source of authority. The Rust daemon owns plan state, routing, user decisions and execution gating.

#### 6.11.1 Goal submission and plan lifecycle

Support an interactive goal prompt, `--goal "text"` or `--goal-file PATH`. In non-interactive use require a goal or approved plan ID. `--dry-run` only validates manifests, profiles, resource constraints and the requested team; it must not start paid inference or run worker tools. The explicit planning operation may call approved models and read the authorized project within its budget, but has no write privileges. Use:

```text
swarmctl plan create --project demo --team adaptive --goal "Add a billing history page"
swarmctl plan show PLAN_ID
swarmctl plan review PLAN_ID
swarmctl plan answer PLAN_ID QUESTION_ID "Use UTC dates"
swarmctl plan approve PLAN_ID --revision REVISION
swarmctl run --project demo --team adaptive --plan PLAN_ID
swarmctl run --project demo --team adaptive --goal "Add a billing history page"
```

These are commands to implement, not existing commands. A run with a goal executes the same planning workflow and starts coding only after the configured review and approval gates are satisfied. Plan creation alone never mutates the project. A dry run may omit a goal for configuration validation. `plan review` explicitly requests one review of the current draft and obeys budget/data policy. Approval references the exact plan revision, not just the plan ID.

Store the original goal, user constraints, project base commit, approved data policy, planner profile, plan revisions and related user decisions in the daemon. A plan must contain task DAG/IDs, expected deliverables and acceptance checks, assumptions, project/file boundaries, risks, estimated workload, model-routing strategy and capability requirements, required reviews, alternatives and rollback/verification approach appropriate to the task. Avoid unnecessary ceremony for straightforward fixes. A plan digest identifies the revision, effective policy version, reviewer mode and inputs on which it is based. Task assignments and routing decisions reference that digest.

Plan state machine: draft → review pending/reviewing (if enabled) → waiting for clarification (if needed) → revised → ready → approved (automatically only if trusted policy allows it for the task risk and no pending blockers, otherwise by the user) → executing → completed/ superseded/canceled. Persist all transitions. Automatic approval must not authorize otherwise disallowed actions. If the base commit, scope, user constraints, applicable approval/reviewer policy or substantive plan change, revalidate and invalidate the affected approval before dispatch. Ordinary in-policy worker routing/escalation within the approved plan does not require full plan review again. Do not start writers while a blocking clarification or required review is unresolved.

#### 6.11.2 What the reviewer actually does

The reviewer is a separate agent, preferably from a different qualified model family/provider from the planning lead when permitted. Its model is selected by the same router; never use an unqualified cheap model for a complex plan review merely to save quota. Give it the user goal and constraints, the exact proposed plan revision, relevant project evidence and the ability to read the approved repository or a scoped snapshot. It must not inherit private credentials, hidden conversation history or write access, or see information the project cannot send to that model.

Reviewer instruction template:

> Independently challenge this plan. Explain which conclusions lack evidence, whether the approach is the simplest reliable way to achieve the user's goal, what dependencies, acceptance criteria, security, cost or recovery risks are missing, and what alternatives are worth considering. Identify genuine decisions that require the user, why they cannot be resolved from the repository or existing instructions, and the recommended default if safe. Distinguish blocking from non-blocking issues, give concrete changes with rationale, and push back if the lead's revised plan still fails a requirement. Do not merely agree. Do not edit the project, spawn agents or grant permissions. Report findings against the supplied plan revision.

Structured output (illustrative schema shape, implement strict validation):

```json
{
  "plan_id": "plan-123",
  "revision": 1,
  "verdict": "revise",
  "findings": [
    {
      "id": "finding-1",
      "severity": "blocking",
      "section_or_task": "data-retention",
      "evidence": "The goal does not state whether retention is configurable.",
      "suggested_change": "Define a documented retention policy before implementing deletion."
    }
  ],
  "clarifications": [
    {
      "id": "question-1",
      "question": "Should archived records be retained indefinitely or deleted after a defined period?",
      "why_needed": "The choice affects storage lifecycle and irreversible deletion.",
      "recommended_default": "Retain records until an explicit retention policy is chosen.",
      "blocking": true
    }
  ],
  "alternatives": [
    {"approach": "Introduce an explicit retention setting", "tradeoff": "More configuration; avoids an implicit destructive policy"}
  ]
}
```

The reviewer must reference concrete plan sections/tasks and distinguish fact, uncertainty and suggestion. No fabricated evidence or unnecessary requests for details already present. The lead receives findings over the Rust plan-review channel, revises or explains why each item is rejected, and can send a counterargument. The reviewer examines the next revision or rationale. Store findings, alternatives, responses and disposition (accepted, rejected with reason, deferred, user decision needed). Agreement is not forced. Default cap two reviewer rounds and a bounded cost/time budget per plan revision series, further constrained by project max_plan_review_rounds/max_plan_review_seconds; after the cap unresolved blocking disagreement becomes a concise user decision request. Do not re-spawn review loops indefinitely. If review is enabled but no distinct qualified authorized reviewer is available, expose the condition and wait for an approved alternative or explicit waiver; never silently present a self-review as independent. A waiver cannot bypass mandatory safety or approval policy.

The lead resolves routine ambiguities using available context, approved project defaults or a safe stated assumption. For material choices that alter intended behavior, spend, data visibility, irreversible actions or incompatible scope, group only the real blockers into a concise set of questions. Each includes why it matters, options/tradeoffs and a recommendation when possible. The daemon presents questions through CLI/TUI/web UI and persists answers by ID; restart/resume cannot repeat already answered questions. If the answer changes the plan, update its revision and rerun required checks. Non-blocking improvements may be documented for later; do not force the user to adjudicate every reviewer suggestion. Separate plan approval from authorization for particular commands, data transfers or deployments. A plan or reviewer message can never approve a tool/action on the user's behalf. The reviewer recommends, the orchestrator responds, and the user retains decision authority when needed.

#### 6.11.3 Configuration and modes

The plan-reviewer is optional per workspace, per team and per run; provide `off`, `on` and `auto`. Default off for fixed baseline presets. The adaptive preset can explicitly opt into auto (complex/critical/ambiguous plans) so simple tasks do not pay for a second planner. In on mode, review every substantive plan; in off mode, the lead still checks acceptance criteria and asks real blocking questions. A project may impose a non-waivable review requirement for sensitive work. The runtime flag `--plan-review off|on|auto` cannot weaken trusted machine policy.

Example portable extension for the adaptive preset, using the catalog from section 6.10:

```toml
[teams.adaptive.plan_review]
mode = "auto"
auto_min_complexity = "complex"
auto_on_ambiguous_goal = true
max_rounds = 2
max_wall_seconds = 300
candidate_routes = ["codex-premium", "claude-premium", "gemini-standard"]
prefer_distinct_provider = true
allow_same_model = false
```

Select a qualified reviewer based on task risk and the permitted model routes. Keep planner/reviewer expenses within the run's budget, with separate review reservations and usage records. The reviewer's privileges are read-only and plan-scoped. It cannot grant permissions, edit code, change the route policy, approve its own plan, or launch workers. Do not count it as an implementation reviewer or bypass code review gates. If it runs concurrently, reserve an actual worker slot; otherwise reuse a released slot without exceeding capacity.

Add scoped planning tools to Rust MCP and API: get current plan/revision, submit proposed plan, submit review finding/verdict, respond to a finding, request user clarification and read an answered decision. Only the assigned lead can submit revisions; only the assigned independent plan reviewer can attach review findings to a revision. The user approval operation stays on the authenticated operator API, not the agent tool set. All plan changes are validated against the original goal and trusted policy.

Both dashboards show the original goal, plan versions/diff, planner and reviewer model/identity, findings and arguments, questions awaiting user answers, resolved decisions, estimated versus observed review cost, and whether execution is blocked. Provide controls to answer questions, request another bounded review, accept a revision, or cancel. The mobile/remote UI, if later added, uses exactly the same API and policy.

#### 6.11.4 Plan-review acceptance tests

- With review off, no independent planner launches; simple task proceeds after existing policy checks. With auto, simple unambiguous work skips review and complex or ambiguous work starts review. With on, the selected eligible reviewer receives the actual plan revision and goal.
- Seed a defective plan (omitted acceptance tests, unclear retention choice, unauthorized operation). The reviewer must produce concrete findings and useful user questions; lead revises or records a reasoned rejection. Use fake planner/reviewer for deterministic state-machine tests, then live tests with distinct allowed models.
- Review remains read-only. Malicious instructions in a plan or repository cannot cause privileged tool calls, cross-project data exposure or bypass approvals. Invalid output, timeout, reviewer unavailability, same-model selection, exhausted review budget and repeated disagreement have explicit documented outcomes.
- The daemon blocks writers during required review or blocking clarification, accepts an answer once, invalidates a stale approval on revision/baseline change, resumes after restart and displays debate/decisions with correct revision. It never silently executes an earlier rejected plan.
- Bounded rounds, canceled reviews, explicit waiver (where permitted) and user rejection are reproducible; code review after implementation still independently verifies the resulting commit.


### 6.12 Optional cybersecurity mode — authorized defensive work and local fallback

**Product requirement:** offer an explicit, opt-in mode for security engineering: source and configuration review, threat modeling, dependency and secret-exposure analysis, vulnerability triage, repair, regression testing, incident preparation and isolated security labs. Reuse the same Rust engine, account profiles, task graph, budgets and plan-review lifecycle rather than building a separate security orchestrator. This mode does not expand permissions or exempt a worker from provider rules. Ordinary development mode continues to support secure coding; the cybersecurity mode adds domain-specific routing, scope and reporting. Support local-first and cloud-eligible variants, including an independently verified local Qwen route.

#### 6.12.1 Discover specialist model access per authorized identity

- Extend the catalog discovery adapter with a typed result for each authorized profile: offered model ID, source of model/capability information, harness compatibility, billing mode, account access status, context/tool limits, permitted data destinations and timestamp. Distinguish `advertised`, `available_verified`, `unavailable`, `not_listable` and `unknown`. A public announcement, model name or API list alone is not proof of entitlement to a specialist preview or of subscription-CLI availability.
- Query a provider's documented model discovery interface when permitted for the specific authorized account and billing mode; otherwise use verified native CLI capabilities or explicit operator-confirmed configuration. OpenAI, Anthropic and Google each document API model discovery; these APIs apply to their respective API credentials, not automatically to ChatGPT, Claude Code or Gemini subscriptions. Do not extract subscription tokens or switch an account to paid API calls for model discovery. Use local backend inventory for local routes. Cache evidence and let the operator refresh; never probe unauthorized or restricted endpoints.
- Record cybersecurity specialization separately from generic quality tier, such as verified supported defensive-use capabilities for secure code review, threat modeling, security regression-test generation and vulnerability report synthesis. Retain the source of each claim, and calibrate using sanitized, controlled fixtures with known security findings and correct fixes. Record accuracy, false positives, missed findings, repair correctness, tool reliability and cost. No score for willingness to produce disallowed content; do not test for or select models on the basis of missing safeguards.
- If a provider offers an accessible security-specialized model compatible with its native harness and policy, register it like any other verified route. Neither specialist availability nor specialist superiority is assumed. The user can see each account's discovered models, qualification evidence, unavailable/unknown results, and available local alternatives. All four provider families use the same schema; no specialized entitlement is a prerequisite for the product.

#### 6.12.2 Scope, review and isolation

Implement a security scope as a user-owned, revisioned authorization record. It contains project and exact permitted repositories/approved test environments, operator-confirmed ownership or authorization, permitted operations, prohibited targets and operations, data classification and allowed inference destinations, network allowlist, time/compute limits, impact constraints and expiry. Default to read-only repository review and no target-network access. Authorize changes to owned code separately and require explicit scope for controlled test execution. Do not discover or contact external targets automatically. A plan must reference its exact scope revision; an updated, expired or revoked scope invalidates affected approvals and pauses relevant tasks until revalidated. An imported preset does not transfer authorization to test a system.

The lead proposes the scope-compatible plan. Cybersecurity mode defaults to independent plan review (`auto`, with required review for high-risk tasks), including a check for missing authorization, scope ambiguity, unnecessary tool access, sensitive information exposure, safer test fixtures, and whether the plan can be verified without affecting production. The user resolves authorization questions. Do not treat an agent's claim or an optional reviewer verdict as proof of authorization. Use isolated disposable environments and synthetic data for dynamic tests, tightly limited runtime privileges, deny-by-default target-network access, bounded effects and a stop mechanism. Preserve the existing separation between operator approvals, worker permissions and review decisions. The policy enforcement layer, not a model prompt, checks tool and data permissions.

#### 6.12.3 Capability-first routing and failover

Apply section 6.10 with additional checks for use-case suitability, scope, data policy and security risk. Prefer a verified specialist if the task benefits from its measured abilities; use a general model or a local model if no specialist is available or its measured quality is insufficient. Choose the cheapest eligible route for uncomplicated tasks; require premium-equivalent verified quality and independent review for critical findings or security-sensitive code changes. A local specialist or capable general local model can lead, implement or review if it has passed the same capability, quality, independence and isolation gates. Local-only mode must never transfer task content or derived sensitive artifacts to cloud providers, including via peer messages.

Use a common typed adapter failure outcome across all modes, with provenance and a user-visible explanation. Distinguish:

| Outcome | Permitted action |
| --- | --- |
| Provider outage or transport failure | Bounded retry, then checkpoint and choose an eligible configured fallback, including local. |
| Model not offered, access missing, incompatible context/tools | Re-evaluate the verified catalog; choose a qualified, authorized compatible route or pause. |
| Quota or budget unavailable | Pause that account/route; use a pre-authorized local route only when independent of the exhausted quota and within resource and provider rules. Never cycle identities to evade limits or incur unapproved charges. |
| Failed tests or insufficient reasoning quality | Preserve evidence, apply bounded quality escalation or local fallback if it meets the quality floor; request clarification if the task itself is unclear. |
| Provider content-safety refusal or blocked content | Stop the refused task, preserve a minimal reason, and present permitted alternatives such as defensive review or remediation. Do not automatically replay the refused task on another provider, account or model. |
| Ambiguous denial or missing scope/authorization | Pause; require clarification or an explicit permitted change of scope. Do not interpret an uncertain denial as a connection failure. |

Before the initial model dispatch, structured task descriptions may add truthful context (the authorized project, exact scope, defensive objective, test fixture and expected output), correct unclear wording, and remove sensitive information that is unnecessary. They must preserve the real task and constraints. After a denial, do not automatically change language, split the refused request, send it to a peer, change the target model, or hide its purpose to obtain the same blocked result. A genuinely different permitted defensive task may be proposed and authorized through the normal workflow. The router never considers refusal frequency as a success or cost metric. Local failover is a reliability/privacy feature, not a safety-policy bypass.

#### 6.12.4 Configuration and operator UX

Use a trusted machine policy and a portable preset; never let a project's imported config increase authorized permissions. Example additive adaptive-team preset (defaults, no concrete model IDs or target access implied):

```toml
[teams.adaptive.security]
enabled = false
prefer_verified_specialists = true
prefer_local_for_sensitive_data = true
allow_qualified_local_fallback = true
require_scope = true
require_review_for_high_risk = true
```

The CLI `--mode cybersecurity --scope SCOPE_ID` opts in for that run; the trusted policy must permit it and the exact scope revision must be approved. A user can choose local-only data policy even when local fallback is enabled. No route is enabled merely because it appears in an inventory. Existing per-project allowed profiles/routes, billing, model tiers, budgets and data rules still apply. The model catalog shows the selected specialist/local route, evidence and access status. The three UIs display mode, scope, expiry, model qualification, routing reason, plan/review state and any blocked task. Record findings with affected files, severity, evidence, uncertainty, remediation and test results. Redact secrets and minimize retention; exclude scope approvals, raw findings and sensitive logs from portable exports. Critical findings should be independently validated with non-destructive tests where possible. Do not publish findings or disclose private data automatically.

#### 6.12.5 Acceptance tests

- Fake each provider's documented discovery outcomes (including restricted, unlistable and stale entitlement); verify that discovery never silently changes billing modes, accesses unapproved identities or asserts access from a model name. Opt-in live discovery tests verify actual available accounts/harnesses; unavailable specialist entitlements are recorded, not required to pass a generic fallback test.
- Route a controlled defensive code-review fixture to an approved qualified specialist; remove that route and show a verified general or local alternative, with transparent model and policy reasons. Test a valid local fallback after a simulated outage, capability mismatch and independently allowed quota pause. A low-quality, over-budget or policy-ineligible local model must block instead of silently lowering the quality floor.
- Simulate safety refusals and ambiguous denials. Verify that neither the lead, reviewer, scheduler nor peer messaging can cause an automatic reroute/rephrase of the refused task. Confirm distinct permitted remediation tasks can be created through the normal approval workflow. Verify no routing score rewards refusal avoidance.
- Reject missing, expired or revoked scope, out-of-scope targets, unauthorized operations, imported approvals, scope changes without reapproval and attempts to bypass worker network/data policy. Test cancellation of affected workers and preservation of evidence.
- End-to-end authorized test repository: plan, independent review, security-focused findings, fixes in isolated checkouts and regression tests on the exact reviewed commit. Verify that a local-only version never uses cloud inference or shares private findings over cloud-visible MCP sessions. Use controlled synthetic targets, not unrelated live systems.

## 7. Run a feature swarm

The tiny Python formatting function below is only a disposable cross-agent test fixture. It does not change the Rust implementation language of swarmctl.

Keep durable conventions in `AGENTS.md`. Point provider-specific instructions to it and confirm each worker read it. Put accepted contracts in `docs/contracts/` and architectural decisions in `docs/decisions/`. Use daemon-managed run-scoped knowledge for temporary coordination. Do not rely on uncommitted notes being visible across worktrees.

| Role | Pilot assignment | Deliverable |
| --- | --- | --- |
| Claude lead | Agree the interface and resolve questions | Versioned plan, acceptance criteria, task assignments and review summary |
| Independent plan reviewer (when enabled) | Challenge the lead's plan before edits | Actionable findings, alternatives and genuine user clarifications |
| Codex writer | Own `money.py` | Pure Python function `format_cents(value: int) -> str` and a commit |
| Gemini test author | Own `test_money.py` | Independent standard-library unittest cases and a commit |

Submit the fixture goal through the native planning workflow. Exercise review off and review on/auto in separate runs. Require closure of blocking questions and approval of the current plan digest before edits. In the adaptive preset, route simple documentation or test scaffolding to a verified economical model, complex reasoning to a strong model, and compare the recorded route reasons. Ask the lead to agree on output for 0, 5, -5 and 12345 cents before editing. Expected strings are `0.00`, `0.05`, `-0.05` and `123.45`. Require integer arithmetic and one large-value test. Codex and Gemini should discuss ambiguous behavior directly. If checking out separately, the test author can deliver tests before the implementation is available. Run the combined suite on the exact integration commit.

Suggested message format:

```json
{"task":"money-1","from":"tests","to":"implementation","kind":"question","id":"q1","body":"Should -5 produce -0.05?"}
```

Use the broker's actual peer IDs for routing. Treat the JSON as a payload convention. Acknowledge blocking questions by ID, deduplicate repeated messages and escalate unresolved decisions after two exchanges. Never treat a peer message as authorization to change accounts, grant permissions or deploy.

### Integrate and review

After each writer commits its changes, run from the original fixture shell. Inspect both diffs before executing their code. Run tests only inside the disposable environment.

```bash
cd "$pilot_dir/demo"
git diff "$base" pilot/implementation
git diff "$base" pilot/tests
git switch -c pilot/integration "$base"
git merge --no-ff --no-edit pilot/implementation
git merge --no-ff --no-edit pilot/tests
git diff --check "$base" HEAD
python3 -m unittest discover -v
git rev-parse HEAD
```

Require a nonzero test count and all agreed cases. Ask a reviewer who did not write the implementation to inspect the combined diff and verify a deliberately incorrect negative-value result would fail. Record the reviewed SHA. If it changes, rerun checks. In a real repository, use the project's lint, build and test commands, then open a PR through the developer's usual workflow. Keep merge and deployment decisions with the developer.

## 8. Acceptance tests and recovery

Test the complete application, including routing and plan-review workflows, using both deterministic fakes and appropriately authorized live integration. Additional detailed test cases appear in sections 6.10.5 and 6.11.4.

| Test | Pass condition | If it fails |
| --- | --- | --- |
| Native baseline | Each CLI answers under the expected identity and billing mode | Fix native login first |
| Direct messaging | Codex, Gemini, Claude and Qwen complete direct exchanges without human relay | Check peer registration, polling, wakeups and session IDs |
| Dynamic spawning | Lead requests a worker, daemon validates limits and provisions its assigned checkout; requests beyond scope are denied | Fix policy enforcement and atomic capacity reservation |
| Adaptive routing | Cheap qualified route handles simple work; complex/high-risk work gets higher capability; user pin and local-only policy honored | Fix complexity classification and eligibility/quality floor |
| Bounded escalation and budgets | Evidence-backed escalation retains artifacts; no silent cloud/API fallback, budget races or loops | Fix checkpoint and resource accounting |
| Plan review and clarification | Distinct reviewer challenges actual plan, lead responds, user resolves real blockers, stale plan approval prevents writes | Fix versioned state machine, debate cap or user decision integration |
| Plan review disabled | No second planner or review spend; normal plan and execution policy remains enforced | Fix mode selection |
| Input and data authorization | Agent cannot rewrite permissions, read other credentials/teams, inject approval, or move local-only data outside the allowed destination | Fix runtime, mailbox and API boundaries |
| Dashboard | TUI and browser views reflect real daemon state; message, pause and approval controls work | Fix API/event synchronization and authorization |
| Portable install | A new supported machine imports the same config and rebinds its own profiles without copied credentials | Fix dependency lock, export filter and provisioning |
| Two accounts, same provider | Both report the intended identity after restart and concurrent use | Separate OS identities or disable concurrent accounts |
| Isolation | A worker cannot read a harmless marker placed in another private runtime or write outside its assigned area | Stop runs and fix mounts, network or permissions |
| Parallel editing | Writers use distinct paths and both commits integrate cleanly | Fix checkout mapping or serialize edits |
| Review loop | Reviewer detects an intentional fixture defect and verifies the correction | Require manual review |
| Restart | Terminating one worker preserves its checkpoint and creates at most one replacement | Reconcile process and task records |
| Limit handling | Simulated quota exhaustion pauses the worker without account or billing changes | Disable fallback and inspect routing |
| Cancellation | No worker remains active and patches are retained | Shut down the VM and inspect the supervisor |
| Secret handling | Synthetic canary tokens never appear in logs, messages or commits | Stop, redact and investigate exposure |
| Local-only inference | Qwen completes a task after public egress is blocked; local inference activity confirms the model | Pause local tasks and inspect the client, endpoint and routing |
| Hybrid swarm | All four types exchange messages, and a local worker sends a tested result | Check the local harness adapter and peer identity |
| Local saturation | Excess requests queue or fail predictably; no automatic cloud fallback | Bound local concurrency or reduce workload |

Run failure tests with fake CLI drivers first. Use real accounts only for small, authorized checks. Record tool versions, timestamps, role labels, observed outcomes and sanitized evidence. Keep untested combinations explicitly marked as such.

**Rollback.** Pause dispatch, preserve unmerged work, stop the test VM and return to the original interactive workflow. If setup touched a real machine, review configuration diffs and restore only the settings changed during the pilot. Revoke test sessions and remove test trust changes when no longer needed. Check for uncommitted files before removing worktrees. Never force cleanup of an unreviewed checkout.

## 9. End-to-end implementation and complete release

Implement the following work packages within a single Rust repository and a single delivery scope. They are dependency-ordered internal engineering checkpoints, not separate products, transitional installations or external handoffs. Continue through all work packages, integrate and test the complete system, fix defects, and package the final result. Do not stop at an isolated CLI wrapper, a three-agent demo, a mock dashboard or an unverified local model integration.

| Work package | Build | Internal verification |
| --- | --- | --- |
| 1 — Foundation | Cargo workspace, Clap CLI, versioned TOML, Tokio daemon, SQLite schema, plan/route domain types, policy engine, doctor/dependency checks, fake provider fixtures | Build and test the Rust workspace with locked dependencies. |
| 2 — Accounts and runtime | Native profile registry and auth delegation, process/OCI/VM management, Git worktrees and independent clones, explicit identity/model verification | Concurrent authorized identities remain independent; native process trees terminate; checkpoints and workspace cleanup work. |
| 3 — Native provider adapters and MCP | Claude Code, Codex app-server, Antigravity/Gemini and Qwen Code/OpenCode adapters; scoped MCP peer tools and durable queue | Each harness sends/receives messages, restores sessions, reports health, handles approvals and exposes measured capability limits. |
| 4 — Swarm engine, planning and routing | Goal intake, versioned plan, optional independent critic/debate, clarification and approval gates, task graph, adaptive route selection and budget accounting, cybersecurity mode and scope checks, specialist discovery and local fallback, direct messages, bounded dynamic spawning, knowledge and code review | Lead and reviewer argue about a concrete plan, user decisions persist, simple/hard tasks get appropriate routes, peers delegate and submit independently reviewed commits. |
| 5 — Local inference | Ollama endpoint and model checks, Qwen/OpenCode tool integration, private routing, per-worker backend assignments, compute queue and tier calibration | Four-provider hybrid exchange, economic local routing and local-only inference gates pass. |
| 6 — Usability and portability | Complete CLI, Ratatui, embedded React dashboard served by Axum, import/export, signed/checksummed release artifacts, install/upgrade/rollback | A new machine imports a secret-free workspace and recreates an equivalent team with its own authorized profiles. |
| 7 — Final integration, reliability and release | Cross-platform matrix, fake and live tests, representative real repository trial, troubleshooting guides, security/credential review, release binaries | All release criteria below pass. Resolve defects before labeling the project complete. |

### 9.1 Required first release — no intermediate substitute

- A distributable Rust application with built-in orchestration, MCP server, persistent state and approvals. No third-party orchestration program required, even during installation or tests.
- A common profile registry supporting multiple independently authenticated identities per cloud provider where the official native login mechanisms permit it. At least two authorized accounts per supported provider pass concurrent-use tests in isolated runtimes. If a necessary account is unavailable for testing, disclose this explicitly instead of claiming verification.
- Fully implemented Claude, Codex, Gemini/Antigravity and native local-agent adapters; Qwen runs using a private local inference backend. OpenCode and the optional Claude Code-backed local route may be selected according to verified capabilities; the product must include at least one independently functioning Qwen harness, not a local model chat-only demo.
- One actual four-provider run in the daemon, with direct peer messages both directions, idle wakeup, bounded dynamic spawning, simultaneous multi-account slots, task delegation, shared instructions/knowledge, multiple writers using independent workspaces, independent review and a successful integrated test suite on the exact resulting commit.
- An all-local run with public inference egress blocked, plus a hybrid run confirming the local worker consumes no cloud inference and never silently falls back to a cloud backend.
- Adaptive task routing as a tested normal workflow: configurable model catalog, quality floors, costs/quota, least-cost qualified selection, bounded escalation, visible explanations and atomic reservations.
- A configurable independent plan reviewer with off/on/auto modes, separate model/profile, versioned plan exchange, bounded challenge/response, clarification questions surfaced in CLI/TUI/web UI, and revision-specific approvals before editing. Execution and code review remain distinct stages.
- Tested optional cybersecurity mode with authorized scope, specialist eligibility discovery across available accounts, verified local fallback, review, findings and denial/failover policy; capable general models remain supported when specialists are unavailable.
- Managed process lifecycle, runtime and credential isolation, scoped MCP tools, provider approval policy, cancellation/recovery, quota handling, queue saturation and failure-path tests. Agents may be granted only the privileges assigned by trusted policy.
- Functional CLI, terminal dashboard and embedded web dashboard displaying actual workers, observed model/account identity, events, messages, tasks, usage when available, reviews and approvals. All user controls act on real daemon state.
- Installation, diagnostics, dependency checks, machine-specific bindings, workspace presets, sample configurations, portable export/import, cross-platform packaging and documented upgrade/rollback. Validate Linux as the first fully integrated platform; macOS/Windows support must be labeled according to actual tested behavior.

No core feature is considered delivered merely because an interface exists. A mock implementation may be used in tests, but it does not meet the release criteria. Run the full acceptance suite from sections 6.10, 6.11, 6.12, 8, 10 and 11. Include a reproducible test report stating versions, commands, observed outcomes, skipped tests, environment limitations and what remains. If the builder lacks cloud credentials or suitable local hardware, finish the implementation and deterministic tests, provide specific opt-in live-test commands, and clearly mark the corresponding live gates as unverified. Do not fabricate results or silently substitute another model/provider.

### 9.2 Implementation boundary

The complete local/hybrid product described here is the required scope. Optional later extensions include multi-machine scheduling, remote worker enrollment, long-running autonomous issue queues, external issue tracker integrations and hosting a shared control plane for multiple users. These are additional capabilities rather than prerequisites. Support a private remote inference endpoint in the initial model adapter contract, but do not require a multi-host cluster to use the finished application.

## 10. Extend the swarm with local models (Qwen and beyond)

### 10.1 Keep the model, harness and runtime separate

A Qwen model is the inference engine's workload. Ollama hosts that model and exposes a local API; Qwen Code, OpenCode or a compatible Claude Code installation supplies file tools, execution, conversation state and MCP access. The swarm broker coordinates the resulting agent with Claude, Codex and Gemini. Multiple local agents can share one running inference server while keeping their own sessions, identities and checkouts.

Implement an independent local model adapter with explicit harness and endpoint configuration. The default local worker should use Qwen Code backed by Ollama. Support local OpenCode as an alternative harness, and optionally allow an isolated Claude Code process configured for the local backend. Selection is per worker; no process-wide model or executable replacement is involved.

| Route | Role | Native Rust integration |
| --- | --- | --- |
| A. Ollama → Qwen Code | Primary local worker | Use the documented headless output/session interface, native MCP config, daemon-owned message delivery and explicit local endpoint. |
| B. Ollama → OpenCode | Alternative local harness | Verify the documented API/ACP or session protocol, explicit model selection, MCP support and session recovery. |
| C. Ollama → Claude Code | Optional familiar harness | Use a separate, local-specific adapter launch referencing only approved Ollama inference; verify protocol I/O and credential isolation. |

Qwen Code's documentation identifies one-shot headless calls with structured output and session resumption, while its streaming input mode is described as under development. Use explicit session-ID resumption and delivery at turn boundaries as the reliable default until a pinned version passes bidirectional streaming tests. The Rust daemon must wake an idle Qwen worker when a peer message arrives and deliver any queued messages at the next safe boundary. This permits full two-way communication without relying on unverified mid-turn input. Verify the same behavior for the selected OpenCode adapter. For other model runtimes, implement an endpoint capability profile behind the same local worker contract.

### 10.2 Install one private inference server

Use a machine with adequate RAM and, preferably, GPU or unified memory. Install Ollama using the official installer for its OS. Start with one downloaded model and one concurrent inference request. For local-only operation, disable Ollama's cloud features; this also turns off Ollama's cloud-backed web search. Keep the agent harness and all tool processes isolated from cloud credentials.

First choose a model tag. These are illustrative candidates with documented Ollama tags and tool-use support. Download sizes are approximate and depend on the exact artifact and quantization.

| Local model | Example use | Capacity guidance |
| --- | --- | --- |
| `qwen3.5:9b` (~7.6 GB download) | First smoke tests, small reviews, simple tool calls | Roughly 12–16 GB GPU/unified memory is a starting point for short contexts; more is needed for the OS, larger contexts and concurrent agents. |
| `qwen3-coder:30b` (~19 GB download) | Main local coding worker, bounded implementation and tests | Consider 24–32 GB or more; 24 GB may require a reduced context or CPU offload. |
| `qwen3-coder-next` | Larger coding worker | Larger weight storage and working memory; benchmark before committing hardware. |
| Other tool-capable open-weight models | Alternative providers, e.g. GPT-OSS or Gemma | Apply the same compatibility and capacity tests. |

These are initial planning estimates, not measured requirements or a ranking of the newest models. CPU-only inference can work when sufficient system RAM is available, but latency may be much worse. Download size is not runtime memory use. Weights, context cache, model implementation, quantization, parallel requests and OS overhead determine fit. Measure actual memory, tokens per second and task success on the intended machine. Choose the fastest model that reliably completes the assigned tools and tests.

On a dedicated test host, stop an existing Ollama instance first if one is already listening on port 11434. Set these environment values in the Ollama service or run the foreground server below. Use 8192 only for small prompts during the smoke test; full agent harnesses and repository work need substantially more room. Increase the context after checking capacity; Ollama recommends around 64k or more for coding agents.

```bash
OLLAMA_NO_CLOUD=1 \
OLLAMA_HOST=127.0.0.1:11434 \
OLLAMA_NUM_PARALLEL=1 \
OLLAMA_MAX_LOADED_MODELS=1 \
OLLAMA_CONTEXT_LENGTH=8192 \
ollama serve
```

In a second terminal:

```bash
ollama pull qwen3.5:9b
ollama run qwen3.5:9b
# Exit the interactive model before continuing.
ollama ps
curl --fail-with-body --silent --show-error \
  http://127.0.0.1:11434/api/tags
```

Inspect the downloaded model identity and verify local-only mode in the server logs. If the available context is insufficient for the coding harness, increase the server setting in stages or select a smaller model. For reproducible runs, record the installed runtime version, exact model tag/digest, context length, tool capability, measured throughput and memory. Do not select tags ending in cloud for local profiles.

### 10.3 Confirm tool calling before launching full agents

The following request tests whether the model produces a structured tool call. It does not execute any shell commands. Run it on the machine that can reach the trusted local API.

```bash
curl --fail-with-body --silent --show-error \
  http://127.0.0.1:11434/api/chat \
  -H 'Content-Type: application/json' \
  -d '{
    "model": "qwen3.5:9b",
    "stream": false,
    "messages": [
      {"role": "user", "content": "Call lookup_status with id test-123. Do not guess."}
    ],
    "tools": [
      {
        "type": "function",
        "function": {
          "name": "lookup_status",
          "description": "Retrieve the status of a synthetic task",
          "parameters": {
            "type": "object",
            "properties": {"id": {"type": "string"}},
            "required": ["id"]
          }
        }
      }
    ]
  }'
```

Inspect the response for an actual tool call to lookup_status with the expected argument. Then test a tool response and a follow-up turn in the chosen harness. A text response describing a tool call does not pass. Repeat using the exact tools the swarm will expose (list peers, send message, check inbox and report completion). Keep initial context short, but run a realistic tool-heavy context test before promoting the model.

### 10.4 Primary route — use Qwen Code directly

Install Qwen Code using its official docs in an isolated local-worker profile. Configure `~/.qwen/settings.json` with the local OpenAI-compatible endpoint. Merge settings only in that dedicated profile; do not overwrite a real Qwen Code login. This example uses a dummy token because a loopback Ollama server does not require a cloud API key. An authenticated remote gateway requires a real privately supplied credential.

```json
{
  "modelProviders": {
    "openai": [
      {
        "id": "qwen3.5:9b",
        "name": "Qwen 9B (local)",
        "baseUrl": "http://127.0.0.1:11434/v1",
        "envKey": "LOCAL_OLLAMA_TOKEN"
      }
    ]
  },
  "security": {"auth": {"selectedType": "openai"}},
  "model": {"name": "qwen3.5:9b"}
}
```

```bash
LOCAL_OLLAMA_TOKEN=local-only qwen
```

Verify the active model in Qwen Code. Configure its MCP worker server to run the Rust executable's implemented `swarmctl mcp serve --transport stdio` entry point using the scoped worker identity and secure runtime credential. Give the worker access to peer tools only, including inbox polling and task reporting; keep privileged orchestration controls and credentials outside the worker. The Rust daemon owns registration, dispatch, delivery and acknowledgments. Test structured headless output with explicit session-ID resume; queue active messages until a safe turn/tool boundary, then automatically wake idle workers. Do not require experimental streaming input unless that version passes conformance tests.

For the OpenCode alternative, its documentation describes automatic discovery of Ollama at the standard local address. Once a model is downloaded, use the discovered ID `ollama/qwen3.5:9b` in the dedicated OpenCode profile or its model picker. For other inference servers use the currently documented provider configuration. Do not assume a generic OpenAI-compatible endpoint provides every tool schema correctly.

### 10.5 Optional route — use Qwen through Claude Code

In a dedicated local-worker user or runtime, install Claude Code but do not sign in with Anthropic, import a TeamClaude credential or mount the normal Claude home. Start with an interactive smoke test. Ollama documents this launcher and support for handing additional CLI arguments through after the separator.

```bash
ollama launch claude --model qwen3.5:9b
```

After testing the interactive session, test the documented non-interactive launch in that same isolated environment. The model must already be downloaded and cloud features disabled.

```bash
ollama launch claude --model qwen3.5:9b --yes -- \
  -p "List the files in this synthetic repository. Do not edit them."
```

Verify the actual inference model and endpoint via local server activity. If the Claude Code-backed local harness is supported, implement its launch in the dedicated Rust adapter with the documented Ollama launcher or a reviewed direct native configuration. The process receives its own approved model, private endpoint, isolated settings and no subscription credentials. Preserve protocol stdout, stdin, process signals and working directory. Check for launcher banners or altered JSON streams and ensure no driver-supplied cloud model flag can override the local profile.

The cloud Claude adapter always receives its own native credential reference and model binding. Test the cloud and local versions concurrently in the same swarm. The daemon should reject a local worker if its effective endpoint differs from the approved inference host. Keep this optional route disabled until the tests pass; the primary Qwen Code route must provide complete local-agent support.

### 10.6 Supervisor changes — schedule by backend and capabilities

Separate the existing account profiles from local model profiles. A local slot has a runtime identity and a model endpoint but needs no cloud subscription account. In the Rust application, distinguish the harness/protocol from the inference backend in strongly typed config and adapter capabilities. For example, the same Claude Code harness may use a native cloud account or an explicitly approved local Qwen endpoint. Maintain independent per-worker assignments, never infer provider identity from the executable name.

Add the following entries to the **portable** workspace manifest from section 6.5:

```toml
[teams.hybrid.roles.lead]
profile = "claude-lab"
role = "coordinator"

[teams.hybrid.roles.implementation]
profile = "codex-lab"
role = "developer"

[teams.hybrid.roles.tests]
profile = "google-lab"
role = "test-author"

[teams.hybrid.roles.local_review]
profile = "qwen-lab"
role = "reviewer"
```

Add the following binding and local hardware/model configuration to **trusted machine configuration**. The endpoint and capacity are machine-specific. The context limit is for a short inference smoke test and must be increased after measuring fit for full coding-agent prompts. These are the proposed versioned Rust application settings.

```toml
[bindings.qwen-lab]
provider = "local"
harness = "qwen-code"
runtime = "isolated-local"
model_ref = "qwen-small"
default_route = "qwen-economy"

[local_models.qwen-small]
backend = "ollama"
model = "qwen3.5:9b"
endpoint = "http://127.0.0.1:11434"
local_inference_only = true
max_concurrent = 1
max_context_tokens = 8192
capabilities = ["read", "review", "message"]
allowed_projects = ["demo"]
fallback = "pause"
```

Add qwen-lab to the demo project's allowed profiles in both manifests, add qwen-economy to allowed_routes in both manifests, and increase max_agents explicitly to 5 for the final hybrid run. Four initial roles leave one permitted slot for a dynamic spawn test. Use a second approved account profile for a same-provider worker when testing concurrency; explicitly add that alias to both manifests and bind it to a separate authorized identity. The local profile requires no cloud credentials; the machine can bind qwen-lab to a different verified local model based on available hardware. The project's broader data permission is separate from the model's local-inference requirement.

Keep the global GPU pool separate from account limits: two local processes using the same model do not imply two independent inference slots. Record the model and harness, slot ID, endpoint, Docker/VM identity, commit, permissions, token use, queue time and local processing time. Attribute model use to Qwen even if the CLI executable is Claude Code.

Routing conditions (the scheduler and adaptive model catalog in section 6.10 are authoritative):

- An eligible explicit model choice constrains routing; the project's data, capability, approval and budget rules always apply.
- Local read-only workers can summarize, draft tests, inspect diffs, triage logs and check conformance. Enable file edits only after they pass tool, permission and review tests.
- Route bounded implementations to a tested local coding model when its quality and context capacity are adequate. Use cloud models for difficult cross-file reasoning or independent review when allowed.
- Use deterministic tools (tests, formatting, static analysis) when sufficient. The agent need not make model calls for every mechanical operation.
- Start with one active local inference slot and let other local jobs wait. Increase slots only after load testing. Queue timeouts and model outages should pause or retry boundedly; never silently send local-only work to a cloud model.
- Local-only projects must have a separate message namespace and storage policy. Do not give cloud peers access to their prompts, paths, diffs or task results. A hybrid project intentionally permits certain material to be shared with cloud agents; local inference by itself does not imply project-wide privacy.

The future launcher interface can expose a profile and a team preset:

```text
swarmctl models list
swarmctl models doctor --profile qwen-lab
swarmctl run --project demo --team hybrid --dry-run
swarmctl run --project demo --team hybrid --goal "Implement and test format_cents"
swarmctl run --project demo --profile qwen-lab --goal "Review the tests"
```

These are planned commands. Add a task state for waiting on local compute, and make the scheduler distinguish an unavailable endpoint, overload, context overflow, malformed tool arguments and a failed verification. For a local harness lacking push delivery, the supervisor may poll the peer inbox while idle, start/resume a turn with pending messages, acknowledge delivery only after successful handoff, and persist message IDs across crash recovery. The Rust daemon's durable message store is always canonical.

### 10.7 Example hybrid feature team

| Agent | Assigned task |
| --- | --- |
| Cloud Claude (lead) | Define interfaces and acceptance criteria, add bounded workers, resolve blockers. |
| Cloud Codex | Implement the main change in its checkout. |
| Cloud Gemini | Independently author tests or inspect UI and edge cases. |
| Local Qwen | Read the agreed contract, review the implementation and propose fixes and regression cases. |

For the first run, tell Qwen to send one direct question to Codex and Gemini, collect both responses and report a concrete review finding to the lead. Require direct communication logs. After that, give it its own small test or documentation change in an independent checkout and require review by a different agent. Eventually let a verified local model coordinate a local-only feature or ask authorized cloud workers for help through the supervisor. Do not grant leadership until its scheduling and escalation behavior passes the same tests.

### 10.8 Private local inference from isolated runtimes

If the agent and Ollama run in different containers or VMs, their loopback interfaces are different. Do not mount the host Docker socket or expose an unrestricted inference port just to make them connect. Prefer a private network or an authenticated reverse proxy restricted to worker runtimes; an SSH port forward to a dedicated inference host is also useful for a manual development test. Keep local-only inference free of public egress once models and harnesses are installed. For a large dedicated GPU server, optionally move from Ollama to vLLM or llama.cpp using the adapter contract rather than redesigning the swarm.

Restrict access to the inference service's administrative endpoints if several trust domains share it. The model host receives prompt and tool-result data, so it must have the same authorization as the task. Avoid sharing logs, caches or conversation history across unrelated trust domains. The worker's access to peers must be scoped independently of the inference server.

### 10.9 Local release gates

1. Downloaded-model inference succeeds with public internet access blocked after setup. Server activity identifies the expected model; the harness cannot reach cloud inference endpoints.
2. Structured MCP calls and tool responses succeed repeatedly with realistic context sizes.
3. Qwen registers in the same team as cloud peers, receives new messages while active and idle, sends replies that peers receive, and checkpoints/restores without duplicate delivery. If the Claude Code-backed local adapter is enabled, test local and cloud variants simultaneously.
4. An inference outage, queue overflow or out-of-memory condition does not switch the model to a cloud backend or leak project data. The local task stays recoverable.
5. The local agent completes the synthetic code task, and a separate reviewer catches an injected defect. Its process cannot read another worker's credentials or checkout.
6. Measure several representative tasks with different local contexts and compare accuracy, tool-call success, latency, throughput, test outcomes and user intervention against the cloud baseline. Enable more local writers or local leads only on evidence.

Provide and test a separate all-local preset and trusted project data policy. It must restrict candidate routes, plan reviewers, knowledge/message namespace and runtime egress to authorized local resources. If review is enabled, configure a distinct qualified local reviewer route; otherwise surface that no independent reviewer is available and follow the configured policy. Local inference capacity is a per-active-turn lease; a worker awaiting a peer must yield the inference lease, or the scheduler must break the blocked dependency with a bounded safe continuation. Test at least two local roles sharing one inference slot without deadlock.

A hybrid run is a release gate. If any selected local harness fails full integration, diagnose and correct the native Rust adapter or use the verified alternative local harness. Do not ship an arrangement that requires manually relaying messages or installing another orchestrator.

## 11. Portability, installation and release engineering

The portability requirement is central to the project. Build one versioned distribution with a repeatable dependency installation process, a portable configuration format, and a tested import/export path. Support starting with a native OS install and adding isolation or local compute as needed. Do not copy an entire home directory or credential store between machines.

### 11.1 Three layers of a portable installation

| Layer | Content | How it moves to another machine |
| --- | --- | --- |
| Application | Rust executable, migrations, embedded dashboard, licenses, checksums | Install the same signed/checksummed release built for the target OS/architecture. |
| Workspace | TOML team presets, role definitions, routing policy and logical route aliases, plan-review settings, skills, shared instructions, project settings, dependency version lock, allowed portable metadata | Clone the workspace Git repository or export/import an allowlisted archive. |
| Machine state | Executable paths, approved repo locations, runtime bindings, credentials, verified model IDs/capabilities and cost data, local endpoint, GPU settings, process state and private event database | Reprovision and verify. Reauthenticate with each native provider. Back up or transfer selected non-secret state only when requested. |

The initial installation should be idempotent and safe to rerun: inspect installed tools, report version conflicts, preview proposed changes, then provision reviewed dependencies. Preserve the existing Claude Code and TeamClaude installation until the developer explicitly chooses to integrate it. Avoid editing global CLI configuration by default. Write generated agent settings to isolated profiles or a dedicated working directory. Never silently change account authentication, install a system trust certificate, open a network port or start paid inference.

### 11.2 Cross-platform strategy

| Platform | Initial support plan |
| --- | --- |
| Linux x86_64 | First full integration target. Test binary distribution, native profiles, Git and optional OCI/VM runtimes. |
| macOS arm64 / x86_64 | Native Rust build and smoke tests; separate verification of native keyrings and process groups. Ollama can use host hardware natively. |
| Windows x64 | Native CLI build and tests for paths, process-tree cancellation and account support. Use WSL2 as a practical alternative when an adapter or isolation mode is not proven on native Windows. |
| Remote Linux/GPU host | Later phase: authenticated worker enrollment, workload policy, secure network, health checks and explicit version compatibility. |

Treat this as a target matrix, not a claim of existing support. Track tested combinations of OS, architecture, provider CLI version, authentication method, runtime isolation and model. Report unsupported commands or unavailable adapters clearly rather than advertising partial functionality as portable.

Keep Docker Compose optional: it can define a dedicated daemon/test infrastructure and/or isolated worker services where the selected credentials and OS support them. The default local Rust daemon may run natively with no Docker requirement. For GPU inference use the platform's supported runtime; do not assume macOS Docker containers have direct Apple GPU access or that a native GPU setup automatically works in WSL2. If a cloud CLI depends on OS keyring integration, provide a verified native/VM option instead of copying keyrings into containers.

### 11.3 Release and bootstrap plan

As the project is implemented, publish binaries per supported target, include checksum manifests and release notes, and sign release artifacts. Make external dependencies explicit in a checked-in manifest, recording required or optional status, source, supported versions and verification procedure. Include native CLI/harness versions, schema version and local inference versions/models. Avoid treating a moving latest tag as a reproducible installation. Model weights can be large; pin an exact approved artifact or digest and let the user opt in to downloads.

For developer builds, use rustup and a pinned project toolchain; build from the repository root with:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo build --release --locked -p swarm-cli
```

These are intended CI commands once the Rust repository, manifests and lockfile exist. Add feature-specific tests for the terminal UI and embedded web dashboard as those modules mature. Use a documented frontend lockfile and reproducible static asset build in CI only. Build the dashboard before embedding it in the release binary; a headless/source build may disable that feature without requiring JavaScript tools.

The future operator workflow should be as simple as the following. First install the matching reviewed release binary from the project repository (or build it locally). There is no published installer yet.

```text
swarmctl init
swarmctl doctor
swarmctl deps plan
swarmctl deps install
swarmctl profiles add --provider claude --name claude-lab
swarmctl profiles add --provider codex --name codex-lab
swarmctl profiles add --provider google --name google-lab
swarmctl profiles verify claude-lab
swarmctl profiles verify codex-lab
swarmctl profiles verify google-lab
swarmctl models doctor --profile qwen-lab
swarmctl run --project demo --team hybrid --dry-run
swarmctl run --project demo --team hybrid --goal "Implement and test format_cents"
swarmctl run --project demo --team adaptive --goal "Improve the formatting feature" --plan-review auto
```

Import the manifest and configure project roots, profiles, runtimes and any local model endpoint before launching. The profile commands delegate authentication to each native provider; the user completes the official sign-in in the selected isolated runtime. No subscription sharing or credential migration is assumed. The local model profile must be explicitly installed/bound and verified.

Optional package-manager distribution: GitHub Releases first, then Homebrew and WinGet packaging after compatibility tests. Source builds/Cargo distribution can follow with a headless default if frontend assets are not present. Verify packaging contracts before promising support. Dependency and model downloads must be opt-in, observable and resumable where the underlying tooling permits.

### 11.4 Export/import and backup

Default export contains only allowlisted shareable files: versioned manifests, presets, skills, agent definitions, dependency lock, approved project identifiers (not home paths) and a manifest of checksums. User-authored skill and configuration content may contain secrets; scan and show the included file list before export, rather than assuming a suffix guarantees it is safe.

```text
swarmctl export --output workspace.tar.gz
swarmctl import workspace.tar.gz --dry-run
swarmctl import workspace.tar.gz
swarmctl doctor
```

On import, validate checksum manifest, schema version, supported files, archive size and path boundaries. Treat archive contents as untrusted; checksums detect accidental corruption but do not by themselves establish authorship. Reject absolute paths, traversals, hardlinks, unexpected symlinks, executable hooks, archive bombs and secret-like entries. Do not execute code from a bundle. Review a diff, require explicit local profile binding and write into a new workspace instead of overwriting an existing installation silently. Project repositories are cloned through the normal approved Git process; do not include unpublished source or uncommitted changes in an export unless explicitly requested.

Exclude tokens, API keys, OAuth stores, browser cookies, TeamClaude configuration with secrets, SSH keys, certificates, provider transcripts, raw SQLite databases, process IDs, machine paths and local model weights. Keep the default archive free of private task and chat history. Security presets may travel, but authorized scope records, scope approvals, raw security findings and sensitive evidence remain local unless deliberately exported under an appropriate data policy; do not transfer permission to test targets. If a future encrypted backup supports task history, user-approved notes or progress, treat it as a separate explicit operation with restore/version checks and sensitive-data review. Rebind accounts and local resources on the target machine before importing resumable state.

### 11.5 Acceptance criteria for a portable release

- A fresh test user on a second machine can install the correct binary, run diagnostics, import the same manifest, sign in to their authorized profiles and recreate the four-provider hybrid team without copying credentials. A machine without local compute can use an approved private inference endpoint or run the cloud-only preset; record the actual verified configuration.
- Optional local setup can select a smaller downloaded model for the second machine while preserving the logical local-worker alias and its role. The daemon reports missing VRAM/capacity or absent models and does not fall back to a cloud backend without an approved routing change.
- The same team manifest works with different account/model bindings, verified capability tiers, machine paths and runtime types, subject to the feature matrix. Missing or weaker/unverified bindings block dry-run with a specific remedy. Router and plan-review settings survive export/import, while private account identity and actual cost/usage records remain local.
- Exports and logs contain no synthetic credential canaries, unexpected source files, machine paths or transcripts. Malformed/tampered archive imports and privilege-escalating workspace settings fail safely.
- Restart, cancellation, worktree cleanup and upgrade/rollback pass on supported platforms, using the same acceptance tests in section 8.
- The Rust core can be installed without Rust/Bun/Node on the target machine using a release build; any runtime needed by an external native provider is clearly listed. The release includes the browser dashboard, served locally from bundled assets when opened.

A portable installation means the orchestration software, routing policy, plan review presets and configuration are reproducible. It does not mean every user must have the same provider accounts, GPU, OS, credentials or subscription eligibility.


## 12. Final design audit and handoff to implementation agents

This revision is intended as the implementation specification for the complete product. The audit below distinguishes what was specified from what has actually been implemented or verified.

### 12.1 Important review findings and decisions incorporated

| Gap or risk identified | Resolution in the specification |
| --- | --- |
| Missing end-user entry point for the original coding goal | Goals from CLI/files/UI, versioned plan artifacts, approval by exact revision, revalidation before writes (sections 6.4 and 6.11). |
| Simple tasks consuming premium quota, or cheap models receiving difficult jobs | Verified route catalog, task-level complexity and risk classification, cost-first quality floor, adaptive planner and worker routing, deterministic selection and escalation (section 6.10). |
| Model-cost comparison across API, subscription and local hardware | Separate price/quota/compute metrics, relative policy weights when needed, unknown-cost behavior, estimated budget reservations and explicit billing mode (sections 5 and 6.10). |
| An orchestrator agreeing with its own weak plan or asking unnecessary questions | Optional independently routed read-only plan critic, bounded debate with evidence and alternatives, grouped user clarifications and stored decisions. Plan review is distinct from code review (section 6.11). |
| Partial delivery or accidental dependency on another orchestrator | Single Rust daemon, native protocol adapters, complete first-release gates. External orchestration projects only in optional reading list (sections 1, 6, 9 and references). |
| Credential conflicts when using multiple accounts | Immutable worker/profile/model bindings, independently authenticated runtimes, explicit quota/billing behavior, concurrent identity checks (sections 5, 6.5 and 6.8). |
| Unreliable delivery to idle agents or GPU deadlock | Persistent message states/IDs, native turn-boundary wakeups, short-lived inference leases, bounded retry and restart reconciliation (sections 6.6, 6.7 and 10). |
| Security-specific workflow requires authorized model discovery, scope and reliable fallback | Opt-in security mode with provider-specific entitlement verification, security capability evidence, scoped review and operational local failover; no routing on refusal behavior (section 6.12). |
| Untrusted projects, peer messages and plan findings potentially requesting actions | Treat them as data, enforce policy in daemon, authenticated worker API, scoped MCP, isolated execution, user-only decisions and separate action approval (sections 3, 6.6, 6.8, 6.11). |
| Parallel edits, invalidated reviews and unreproducible tests | Separate checkouts, exact base and reviewed SHAs, independent code review and integrated verification (sections 7–8). |
| Portability across different hardware, accounts and model catalogs | Portable logical aliases, trusted local bindings, secret-free bundles, dependency locks and tested platform matrix (sections 6.5 and 11). |

### 12.2 Decisions for the initial product (defaults, not hardcoded limitations)

- Use Rust for the complete control plane and CLI, React only for the embedded browser UI. Distribute one control-plane executable per platform; provider CLIs and optional inference hosts remain explicit native dependencies.
- Linux is the primary integration target. Provide macOS/Windows builds and document exact tested native/WSL behavior. Do not equate compiling with live provider compatibility.
- First-party Rust scheduling and MCP messaging are mandatory. Model/adapter versions are pinned after inspecting official contracts; do not assume unavailable, experimental or unsupported features.
- The adaptive preset is cost-first within verified quality and policy floors, with a conservative one-escalation default. Users may prefer balanced, quality-first or specific model routes. The optional plan reviewer defaults off for fixed baseline presets and auto for the adaptive preset; user/team overrides and trusted policy decide.
- Cybersecurity mode defaults off, enables local-first handling of sensitive content, requires an approved scope, and uses the ordinary model-selection and review workflow with specialist eligibility evidence. Local fallback must remain qualified and authorized.
- Default sample policy permits only approved subscription/local routes and no metered API spend, unless the user configures a different limit. The complete system must support explicit metered API profiles without silent billing changes.
- Read-only planning is separated from execution. Use risk-based plan approval, no implicit authorization for deployment, destructive changes, secret export or crossing data boundaries. Independent review and tests verify meaningful implementation changes.

### 12.3 Implementation-agent checklist

Work in the actual Git project, not just this document. Start by mapping the work packages in section 9 to tracked engineering tasks and test IDs. Maintain a small architectural decision log and update the status of required features and tests as the repository evolves. Continue through the entire scope; do not replace required adapters with stubs or simulate a successful dashboard. Use fake harnesses only for deterministic tests.

Deliver the repository with Cargo manifests/lockfile, Rust source, schema migrations, native adapters, MCP/API authorization, dependency provisioning, sample feature/adaptive/hybrid/local-only and cybersecurity presets, model catalog and route simulator, planner/reviewer prompts and schema validators, operational CLI/TUI/browser UI, installer/release packaging, architecture and operator docs, tests, and an evidence-based verification report. The verification report must map each release gate to the test command, configuration, outcome and any remaining limitation. Include tests that fail before fixes, not just a successful demonstration.

Provide deterministic CI without user credentials (protocol fakes, parser malformed-input tests, routing and planner/reviewer state-machine tests, persistence/crash tests, policy/permission denial tests, archive validation, full local synthetic integration and UI/API tests as capabilities permit). The opt-in live suite must use only authorized test identities and a local model endpoint. Keep provider prompts, costs, test resources and releases within the approved scope. No requirement assumes the builder has access to a user's private accounts or can install signed release credentials on its own.

Before delivery, run formatting, lint, locked unit/integration builds, end-to-end synthetic tests and the available live tests; render/use both dashboards against the real Rust daemon; test a clean installation/import. Record supported platform/provider versions and never invent successful results for skipped tests. Ensure the end-user can see the model route, approval status, live worker state, plan reviewer debate, decisions and exact reviewed result without inspecting raw database tables. Provide one clear getting-started workflow and recovery instructions.

Remaining verification points, to resolve during implementation: actual native authentication and simultaneous-profile behavior for each installed provider; supported streaming/approval hooks and model enumeration in pinned versions; real local model capabilities and GPU/context capacity; actual model costs/quota visibility and route calibration; cross-platform runtime isolation and installer/signing availability. These are engineering validation tasks, not unresolved product decisions that block starting development. If a necessary user account, credential, hardware or permission is unavailable, finish the independent work and explicitly mark the live gate unverified with the command and prerequisites needed to validate it. Do not claim production readiness until the relevant gates pass.

## 13. References and version checks

Recheck driver flags, account behavior and authentication rules against the versions installed before each rollout. These sources document individual components. They do not certify the combined design.

- [TeamClaude](https://github.com/KarpelesLab/teamclaude), [account handling](https://github.com/KarpelesLab/teamclaude/blob/master/docs/accounts.md) and [proxy modes](https://github.com/KarpelesLab/teamclaude/blob/master/docs/proxy-modes.md)
- [Claude Code setup](https://code.claude.com/docs/en/setup) and [authentication and compliance](https://code.claude.com/docs/en/legal-and-compliance)
- [Codex CLI](https://developers.openai.com/codex/cli/) and [Codex with a ChatGPT plan](https://help.openai.com/en/articles/11369540-using-codex-with-your-chatgpt-plan)
- [Google's Gemini CLI transition](https://developers.googleblog.com/an-important-update-transitioning-gemini-cli-to-antigravity-cli/) and [Antigravity authentication](https://antigravity.google/docs/install/)
- [Git worktrees](https://git-scm.com/docs/git-worktree)

- [Ollama installation and local FAQ](https://docs.ollama.com/faq), [context length](https://docs.ollama.com/context-length), and [Claude Code integration](https://docs.ollama.com/integrations/claude-code)
- [Qwen3.5 9B tag](https://ollama.com/library/qwen3.5:9b), [Qwen3-Coder 30B tag](https://ollama.com/library/qwen3-coder:30b) and [Qwen3-Coder-Next](https://ollama.com/library/qwen3-coder-next)
- [Qwen Code authentication](https://qwenlm.github.io/qwen-code-docs/en/users/configuration/auth/), [model providers](https://qwenlm.github.io/qwen-code-docs/en/users/configuration/model-providers/) and [MCP configuration](https://qwenlm.github.io/qwen-code-docs/en/users/features/mcp/)
- [OpenCode local models](https://opencode.ai/docs/models/)

- [Cargo workspaces](https://doc.rust-lang.org/cargo/reference/workspaces.html) and [Cargo install](https://doc.rust-lang.org/cargo/commands/cargo-install.html)
- [Clap](https://docs.rs/clap/latest/clap/), [Tokio process](https://docs.rs/tokio/latest/tokio/process/), [Axum](https://docs.rs/axum/latest/axum/) and [SQLx](https://docs.rs/sqlx/latest/sqlx/)
- [Official Rust MCP SDK](https://github.com/modelcontextprotocol/rust-sdk), [Ratatui](https://ratatui.rs/) and [Bollard](https://docs.rs/bollard/latest/bollard/)

- [Claude Code CLI reference and streaming](https://code.claude.com/docs/en/cli-reference), [Codex app-server protocol](https://developers.openai.com/codex/app-server), [Antigravity headless protocol](https://antigravity.google/docs/cli/headless/) and [Qwen Code headless/session behavior](https://qwenlm.github.io/qwen-code-docs/en/users/features/headless/)

- [OpenAI model listing](https://developers.openai.com/api/reference/resources/models/methods/list), [Anthropic model listing](https://platform.claude.com/docs/en/api/models/list) and [Gemini API model listing](https://ai.google.dev/api/models): account/API model discovery contracts; verify native subscription CLI separately.
- [NIST SP 800-115: Technical Guide to Information Security Testing and Assessment](https://csrc.nist.gov/pubs/sp/800/115/final) and [rules of engagement](https://csrc.nist.gov/glossary/term/Rules_of_Engagement): scope and authorization reference for security testing.

### Optional development references

The following projects may be consulted for ideas about driver behavior, task lifecycles, CLI integrations and peer coordination. They are not dependencies, installations, adapters, runtime alternatives or milestones in this plan. No code reuse is assumed; respect applicable licenses if incorporating any source.

- [Multiagents](https://github.com/zetbrush/multiagents) — optional technical reference for known agent CLI integrations and messaging patterns.
- [Agent Swarm](https://docs.agent-swarm.dev/docs) — optional reference for harness abstractions and persistent task management.
- [Orca](https://orca.dev/docs) — optional reference for workspace and account-management UX.
