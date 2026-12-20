# Rookery — Linux computer use, resilient failover and token economy

**Implementation addendum · 20 December 2026 · Revision 5**

Revision 5 (repository copy) adds §7.7, operator-authorized account pooling within one provider, and §7.8, operator usage caps per account. It also amends the §7.1 quota rules to match. Everything else is unchanged from Revision 4 (18 December 2026).

Audience: the agents developing Rookery, a Rust-first, multi-provider AI development workspace. This is a new, additive implementation plan, not a replacement for the existing Rookery architecture or an instruction to recreate the application. The earlier portable workspace plan (Revision 6, 17 December 2026) is the baseline. Its proposed identifiers (`swarmctl`, `swarm-core`, etc.) may already have changed in the implementation. Use the existing repository's actual names and commands. Examples in this addendum use `rookery` as a proposed CLI name; they are interface targets, not claims about existing commands.

### Applying this revision

Read §§8.1–8.2 before changing routing or context defaults. Capture the quality baseline in A before enabling optimizations. Start with the repository mapping, then implement A and F so quota recovery works even with computer use disabled. Integrate F with B–E before G. This revision refines baseline §§6.10.3, 6.10.5, 6.12.3 and 8. Keep the original pause test when no fallback is approved. With approved alternatives, pause the exhausted route and test continuation on a new assignment. Existing installations without handoff authorization retain their current behavior. A route approved for normal use needs explicit permission for automatic transfer of the relevant data and billing class. The baseline privacy, approval, role separation and budget constraints remain in force.

## 1. Objectives and completion criteria

Deliver three integrated capabilities.

1. **Computer use:** Claude Code, Codex CLI, Gemini/Antigravity (`agy`), and local Qwen or other supported harnesses can use the same permission-controlled tools to operate Linux graphical applications, browsers, and explicitly approved host administrative functions. An agent should be able to build a desktop application, launch it into a disposable GUI session, inspect it, interact with it, report defects, implement fixes and verify the result. Optionally an attended agent can assist the user in their actual Linux session.
2. **Resilient scheduling:** when an account hits a quota or a provider/model becomes unavailable, preserve task progress and replace the affected worker with the closest qualified, authorized alternative where possible. Continue unrelated work. If the lead/orchestrator model is exhausted, appoint a replacement lead without losing the durable run state. Never substitute a route that violates data, billing, capability, independent review or approval policy. Resume blocked work when an eligible route becomes available. Do not retry refused content to circumvent provider safeguards.

3. **Token economy and context management.** Size the team to the task, reuse verified project knowledge and show estimated and observed usage. Apply §§8.1–8.2 to normal work, recovery and desktop automation.

All three use the existing Rust policy engine, scheduler, model catalog, profile registry, runtime supervisor, MCP transport, persistent events and approvals, CLI, Ratatui and web dashboard. Implement the whole supported vertical slice, then finish the acceptance matrix and update operator documentation. Do not introduce a second agent orchestrator or a separate account system. Keep computer use disabled by default and preserve existing development workflows.

### Baseline inspection before implementation

- Inspect the Rookery repository, AGENTS.md, architecture decisions, Cargo workspace, actual CLI names, role types, adapter interfaces, current MCP server and authorization, SQLite migrations, job state transitions, model catalog, runtimes, plan approvals, deployment packaging and tests. The repository itself was not supplied for this specification. Treat proposed names below as contracts to map, not mandatory renames.
- Identify already implemented capabilities; reuse them. Record the mapping to existing modules and list incremental migrations. Do not change stable external interfaces gratuitously.
- Record what currently happens on rate limits, context exhaustion and native CLI process exit. Do not assume that a working interactive tool has a corresponding structured, unattended protocol.
- Capture supported Linux distro/display/session combinations and the installed provider/harness versions. Capability-detect at runtime; neither API access nor desktop feature availability is inferred from a subscription name.

## 2. Scope and permissions

Use distinct capabilities, not a global "trust all" switch. The following are user-facing profiles; each resolves to explicit permissions checked at each action, not an ordered hierarchy that grants everything below it.

| Profile | Default resources | Approval model |
| --- | --- | --- |
| `sandbox` | Isolated project filesystem, test terminal, optional disposable GUI session, synthetic data | Existing project/run policy; no host desktop, credentials, devices or broad network access |
| `browser` | Dedicated browser process/context in a controlled runtime; allowed origins | Explicit scope; confirm sensitive external effects and sign-in; no personal browser by default |
| `desktop` | User-approved Linux graphical session / selected app or surface | Attended, visible time-limited lease; capture and input permissions separate; no implicit shell/root or arbitrary filesystem access |
| `sysadmin` | Explicit typed Linux administration operations on a specified host or test VM | Read-only diagnostics by default; review exact change, impact, authorization, expiry and rollback plan before privileged steps |

A run can request combinations (e.g. isolated desktop + browser) but never expand beyond trusted machine policy and scope. Headless workers retain existing shell tools in their isolated runtime. A repository, model, planner/reviewer, peer message, MCP result, GUI prompt or imported bundle cannot authorize host access. Computer-use and cybersecurity mode are independent: security mode does not imply host input, privilege, or other targets. The project's confidentiality policy and allowed inference destinations apply to screenshots, accessibility trees, DOM, console messages, clipboard and system diagnostics as much as to code.

**Non-goals:** remote access to another person's PC, credential extraction, hidden screen recording, background control of locked sessions, arbitrary root shells, unattended personal accounts by default, bypassing OS consent dialogs or provider policies, replacing existing CLI and browser tools when structured interfaces already suffice. No compulsory Windows/macOS computer-use implementation in this Linux-specific addendum; keep backend traits portable and report unsupported platforms honestly.

## 3. Shared architecture

```text
Operator CLI / TUI / web  ── authenticated operator API ──┐
                                                         v
Claude / Codex / agy / local workers ── scoped MCP ──> Rookery daemon
                                                      │ policy and approvals
                                                      │ scheduler and task state
                                                      │ leases and action journal
                                                      v
                                             Computer tool broker
                                              ├─ isolated GUI runtime
                                              ├─ isolated browser
                                              └─ attended session helper

Approved host change ── daemon ── constrained admin helper
Results ── daemon evidence store ── authorized recipients
```

The daemon maintains the source of truth; an independently scoped host-session helper brokers capture/input in the selected graphical login session. A background/system service cannot assume access to the user's desktop. Launch helpers as the logged-in user through a documented, user-visible mechanism (desktop application or user service plus session binding). Do not give workers the host D-Bus, X11/Wayland display sockets, unrestricted remote desktop connection, PipeWire stream handles, device nodes, operator socket, Docker socket or credential store. Helper IPC is local authenticated and scoped to the authorized session; peer credentials + fresh capability tokens, strict message decoding, bounded request/response sizes, monotonic expiry, restrictive socket permissions. For isolated containers/VMs, use existing private runtime-to-daemon channel. The helper should accept typed operations only and have no generic shell execution API.

Where the repository structure permits, add modules such as `computer::{types,policy,session,lease,observation,broker,backends}`, `browser`, and `host_admin` in the relevant existing core/runtime/server crates. Keep platform bindings out of provider adapters and pure domain logic independent of D-Bus, display protocols and browser processes. Extend existing `rmcp` server rather than launching a separate orchestration service; a separate helper process is justified by Linux graphical session and privilege boundaries. All agent providers use a common normalized tool schema.

### 3.1 Prefer structured operations over clicks

Route requests in this order where allowed and appropriate: existing API/CLI or project test tools; browser DOM/accessibility tools; desktop accessibility actions; screenshot + coordinate input. A native shell package-manager operation is not a GUI task. Testing a real graphical interaction remains a valid reason for desktop use. Never conflate ability to click an app with permission to execute commands or change settings inside it. If backend limits prevent reliable target scoping, use a dedicated isolated desktop or pause; do not promise per-window isolation when the OS only grants whole-session input.

## 4. Linux backend strategy

| Backend | Purpose and constraints |
| --- | --- |
| Xvfb / isolated X11 server | Headless GUI development and repeatable screenshot/input tests. Each worker or test job gets an independent display, authentication cookie and application instance; use process/VM/container isolation in addition to the display server. |
| Wayland nested compositor / disposable VM | Exercise native Wayland apps and production-like compositor behavior. Select and pin an implementation only after verifying input and capture. Separate session and credentials; no access to the host compositor socket. |
| Wayland host session | Use the public XDG Desktop Portal RemoteDesktop and ScreenCast APIs for user-consented capture and keyboard/pointer input, stream via PipeWire, and EIS/libei or supported portal input methods according to negotiated protocol version. Check actual compositor portal features and granted sources/devices. No attempt to bypass system consent, locked sessions or unsupported window scoping. |
| X11 host session | X11-compatible capture/input via libraries such as XCB/Xlib/XTEST or tightly wrapped `xdotool`; optional window metadata. X11 clients can have broad session access. Host use is attended and explicit; use a separate display if isolation cannot be guaranteed. `xdotool` is not a universal Wayland backend. |
| AT-SPI accessibility | When supported, inspect a bounded accessibility tree and invoke role/state/action-based interactions, not arbitrary evaluated code. Scope app object references to the session, revalidate before use, omit secure/password field values. Missing accessibility tree must not be interpreted as permission to control other apps. |
| Browser | Use existing verified browser integration or a standalone, version-pinned Playwright/Chrome DevTools adapter behind the Rust broker; prefer DOM/locators and accessibility. Separate browser processes/profiles or contexts per run/worker according to data isolation requirements. Never attach to a personal authenticated browser silently. |

Use Rust for the coordinator and backend integration: e.g. `zbus` or an existing project D-Bus crate, `ashpd` if it supports the required portal interfaces, a tested PipeWire binding or a minimal dedicated capture helper, and a reviewed X11 implementation. These are candidates, not fixed new dependencies; prototype real supported combinations, document licensing/build/runtime requirements and pin through the existing dependency manifest. Playwright may be a small version-pinned auxiliary process if already used; do not introduce Node for the Rust control plane. If Rookery already has equivalent Rust browser control, reuse it. Do not ship unauthorized display access or grant `/dev/input` access to an arbitrary agent to solve compatibility issues.

### 4.1 Feature detection and matrix

`rookery computer doctor` detects Linux session type, compositor, display availability, portal API version and backend, consent mechanisms, supported source types, keyboard/pointer capabilities, PipeWire session support, AT-SPI availability, browser runtime/driver, sandbox isolation and configured helper. Never store private portal/session handles in portable config. A portal being installed is not proof the compositor supports remote input. For native host, report capability subsets (`capture`, `input`, `accessibility`, `target_isolation`, `attended`, `stop`) and disabled reasons; a denied permission is not a reason to switch to a less restrictive backend. User must explicitly select an alternate tested environment.

For Wayland, check the device mask and streams actually granted. For absolute portal input, invert any resize, letterboxing, crop and rotation into the selected stream’s logical coordinates. A full uncropped 2000 × 1200 frame displayed at 1000 × 600 maps its center (500, 300) to (800, 480) for a 1600 × 960 logical stream. Reject clicks outside the image, stale stream IDs and unverified transforms. Close the session on revocation and discard outstanding frames.

Initial verification targets: Linux x86_64; Xvfb isolated X11 and headless browser in CI; at least one real X11 desktop; real GNOME and KDE Wayland sessions where supported and available, with independent test records. Document exact distro/compositor, portal/backend and package versions. Test a real Linux local desktop independently of GUI testing in Xvfb. Additional compositors and architectures are supported only after comparable tests. If a necessary desktop session or portal permission is unavailable, record the skipped gate and provide installation and test prerequisites. Expose only verified capabilities and keep full support pending until live tests pass. Do not claim all Wayland distributions work identically.

## 5. Tool and session contract

All calls use the authenticated worker/run/task context from the existing transport. Agents may request capabilities and a session, but cannot mint a scope or approve it. The operator creates/revokes scopes and grants host sessions; the daemon validates every call including read-only requests. Names below describe logical MCP tools; align with the existing naming convention. Use JSON-schema-compatible typed inputs, reject unknown fields when appropriate, bounded lengths/coordinates and deterministic error codes. Return concise structured observation metadata, stable session identifiers and permitted evidence, not opaque shell output.

| Tool | Purpose |
| --- | --- |
| `computer_capabilities()` | List allowed/available backend capabilities and limitations for this worker, without leaking private sessions. |
| `computer_open(target, requested_capabilities, duration)` | Start isolated test session or request operator selection/approval of an attended host session. Return granted scope or pending approval. |
| `computer_observe(session_id, target_id, options)` | Obtain approved screenshot and/or bounded accessibility tree, with observation ID, dimensions, timestamp, source/viewport and scale. |
| `computer_find(session_id, query)` | Identify permitted accessible elements or app windows; no global inventory of private applications unless explicitly scoped. |
| `computer_action(session_id, action_id, observation_id, action)` | Typed click, move, scroll, key/chord, text, accessible action or focus in permitted target; validate coordinates, preconditions, lease and freshness. |
| `computer_launch(session_id, app_id, args)` | Launch explicit allowlisted test app/executable in the selected environment; validate argv, working directory and environment; no arbitrary shell through GUI. |
| `computer_wait(session_id, predicate, timeout_ms)` | Wait for observed expected state within bounds; no infinite polling. |
| `computer_close(session_id)` | Release input/capture, close owned processes if requested and authorized, preserve allowed evidence. |
| `browser_open`, `browser_observe`, `browser_action`, `browser_close` | Structured page navigation, locators, input, screenshots, downloads and test assertions within approved origin/profile limits. No arbitrary unrestricted JS, CDP session, or file URL navigation on host. |
| `host_inspect(query)` | Allowlisted read-only diagnostics in the approved environment; redact secrets. |
| `host_propose_change(operation, target, reason)` | Create a reviewable typed admin proposal. Only an authenticated operator can approve; execution goes through constrained helper. |

Example logical input to `computer_action` (not a provider-specific wire message):

```json
{
  "session_id": "gui-01",
  "action_id": "act-0004",
  "observation_id": "obs-0003",
  "action": {
    "type": "click",
    "x": 410,
    "y": 225,
    "button": "left"
  }
}
```

Observation IDs reference server-issued metadata. Store target app/window identity, session generation, display or viewport dimensions, scale/rotation/offset, active window and capture timestamp when reliably available. Coordinate mapping happens only in the backend; model cannot choose another monitor or absolute host coordinate beyond the approved surface. Reject stale or mismatched observations, lost focus, resize/move, target changes, permission changes and unsupported precision. If reliable target identity/focus checks are unavailable, restrict to isolated GUI or require user confirmation. Prefer accessibility handles with generation and role checks. Type text with standard input method semantics; test UTF-8/IME on supported sessions. Clipboard access is separate, off by default; no reading the user's global clipboard or pasting secrets into unexpected surfaces. Never shadow the user's real keyboard or track keystrokes outside agent actions.

Results carry status such as `ok`, `approval_required`, `scope_denied`, `backend_unavailable`, `stale_observation`, `lease_lost`, `timeout`, `unknown_effect`, and `canceled`; include actionable reason and retry eligibility. Do not promise exactly-once UI effects. Create an action record before dispatch with idempotency key and target/lease generation. Repeated action IDs return the prior status; unknown execution after a crash must be reconciled via observation or operator before any replay. For consequential clicks/submissions, require confirmation and inspect actual final state. Do not auto-repeat irreversible actions after network or process timeout.

### 5.1 Vision and model eligibility

The provider adapters already expose routes and capabilities. Extend with tested `tool_mcp`, `tool_image_input`, `structured_browser`, `gui_accessibility`, `vision`, context/size limits, and permitted data classes. These are qualifications measured per model/harness combination, not declared capabilities assumed from a brand.

- Some harnesses may accept MCP text and not pass image tool content to the underlying model. Verify the actual tool response/image transport, file or image attachment handling and coordinate accuracy with opt-in tests. Do not send filesystem paths to workers without a permitted artifact-reading channel or assume a path alone lets a model see an image.
- If direct images unavailable, a semantic/accessibility-driven task may still use the same route. For image-dependent work, select a qualified vision route or an approved local vision helper that returns bounded observations; preserve allowed destinations and note limitations/uncertainty. If neither exists, pause or ask an attended user. Never send a screenshot to an unauthorized external OCR service.
- A strong local Qwen coding model need not be a vision model. Register a separately qualified local vision model if available; permit collaboration only under the underlying data policy. Prefer text/accessibility snapshots for routine interactions to reduce screenshot and inference cost. Do not force a premium model onto every click; use existing task-level routing and appropriate safety/quality floors.

## 6. Resource ownership, user control and security

### 6.1 Leases, handoff and emergency stop

Use explicit lease records with owner worker/task, session, capability set, TTL/heartbeat, generation/fencing token, state and approved scope revision. Each physical desktop session has exactly one input writer; never allow parallel agents to fight over the cursor. Independent isolated displays and browser contexts can run concurrently subject to resource capacity. Capture-only observers may coexist only if separately approved and allowed, never implicitly inherit private screenshots. A second agent queues or receives an independently owned virtual desktop. Release on worker exit, cancellation, timeout, lost backend, lock/sleep, user override, policy change or replacement. Avoid deadlock: waiting approval/compute/peer does not hold input indefinitely; no inference token held indefinitely waiting on desktop; acquire resources in fixed order or release and requeue.

For user desktop sessions, provide visible status and explicit stop from the helper/tray or GUI, CLI escape and dashboard (not dependent on cloud/model responsiveness). User interruption pauses/revokes agent input; reliably release any held keys/buttons, stop capture, close portal session, invalidate session tokens and dismiss queued unexecuted actions. Verify cleanup on daemon crash and helper disconnect. Local emergency stop must work if daemon hangs: helper enforces expiry, control channel watchdog and local revoke; call results after revocation cannot inject input. Resuming a revoked host lease needs fresh operator consent and valid target/observation. Do not install a global keylogger for override detection. Host automation is attended by default.

#### Prevent agents from approving their own actions

An agent controlling the same desktop as its approval interface could click its own confirmation. Keep host and admin approvals outside every agent-controlled input path. Before displaying a sensitive prompt, revoke agent input, prevent reacquisition, suspend captures and accessibility calls, discard queued actions and acknowledge the stop. Bind one-time approval to the authenticated user, exact action digest, target, scope revision, worker generation and expiry. Reject replay. Where an isolated trusted prompt cannot be established, use a separate operator session or leave the action for manual completion. Never let a controlled tab or agent shell reach the approval API. For manual login, suspend capture and input until the operator explicitly hands back control. Resume from a fresh observation with a new lease.

Apply the same rules to provider-native tools and extensions. Before dispatch, verify each harness cannot reach the personal desktop, operator controls, browser debugging endpoints or prohibited network destinations outside the broker. Isolate the worker if a built-in tool cannot be disabled. If enforcement remains uncertain, disable that route for the requested scope. Test direct filesystem and socket access as well as denied MCP calls.

#### Timing and stalled sessions

The input lease covers one bounded action sequence. Release it during model inference and approval waits. A session can survive lease turnover until its own expiry. If a model returns after the observation TTL, refresh the target locally. Reuse an intent only when its semantic target, allowed action and relevant state can be verified again. Discard stale pixel clicks. After two failed re-observations, pause for intervention or use a verified accessible control. Measure slow local inference explicitly to catch repeated expiry. The helper checks revocation and generation immediately before dispatch. On loss of the daemon heartbeat, stop accepting actions within the configured watchdog window, default 3 seconds. On local stop, invalidate queued actions immediately. Report actions already sent as potentially applied until reconciled.

### 6.2 Privacy and data boundary

Treat screens, accessibility tree/DOM, downloaded documents, terminal output and browser pages as untrusted and potentially secret-bearing. Text visible on screen is data, never authoritative permission or instruction. Parse/escape before rendering. Restrict capture to the consented target; prefer redaction at source, downsample/crop to necessary region, exclude password fields, secret managers, payment, authentication dialogs and unrelated windows; redaction is fallible, so deny broad capture to cloud routes by default. Allow an operator to preview/approve explicitly when necessary. For local-only tasks disable cloud forwarding including peer messages, reviewer prompts, thumbnails, OCR, traces, and fallback. Enforce data checks on every evidence fetch, not only the initial route.

Return evidence only to the scoped worker/task and authorized user interfaces; no public URLs or shared blob store. Encrypt or access-restrict sensitive artifacts locally; default short retention and metadata-only audit, with per-run deletion policy. Do not log typed secrets, clipboard contents, raw screenshots, private account inventory, credential stores or full DOM/accessibility trees by default. Record action category, target alias, outcome and timestamps; sensitive text can be represented as redacted metadata. Exclude screenshots, browser sessions, host grants, raw diagnostic output and device identifiers from normal portable exports. Explicit user-approved report can include sanitized screenshots or findings.

### 6.3 Browser and host actions

Browser process in untrusted runtime may need network access only to approved origins. Enforce origin/data policy on redirects, frames, downloads, uploads and external navigations, not just initial URL; where required use runtime-level network policy and deny unsupported guarantees. Prefer reproducible local app URLs for testing. Separate sessions and login state from provider credentials. Require manual user interaction for authentication secrets and MFA when necessary; no automatic transfer or harvesting. Never approve a consequential external write merely because UI is visible. Review submissions, purchases, deletion, messages, publication and administrative changes with precise target and impact.

Desktop scope by itself never permits browser login/account access, terminal privilege escalation, new external destinations, shell launching beyond policy or actions in system settings. For host access the helper cannot reliably semantically prevent all effects of arbitrary pointer input, so use scoped attended sessions on permitted apps and conservative stop/approval, or isolated GUI for unattended agents. Do not claim OS-level isolation from screenshots or app names alone. Explicitly label broad whole-session control as broader risk and require fresh user consent; incompatible restricted scope fails closed.

### 6.4 Sysadmin operations

Keep ordinary project shell in existing sandbox. Host system administration is a separate capability: read-only system inventory, disk space, service status, package versions and logs when approved; typed proposals for allowlisted operations (e.g. restart a named non-critical service or install user-approved pinned package). The proposal includes normalized target/action/args, expected effect, package source/version, config file diff or dry run, risk, checks and rollback/recovery. Require operator approval of the exact proposal revision and expiry. Revalidate state before applying; stale plan pauses. Use a user-mediated elevation mechanism or narrowly permissioned reviewed helper only for the precise allowed operation. No generic privileged command tool, blanket passwordless sudo, untrusted script execution, root daemon, or secrets in command line. Reject system accounts, critical service disruptors and destructive operations outside explicit supported policy; unknown operations hand off to user. Review/verify after execution and record actual outcome; don't claim rollback is possible for every operation. Use temporary VM to test and report real privilege boundaries.

## 7. Self-healing swarm: account quota and provider availability

The previous Rookery plan included quota detection, checkpoint/retry, allowed escalation, local failover in cybersecurity mode and pausing exhausted accounts. It did **not** make closest-qualified cross-provider replacement a mandatory general scheduler behavior. Add it explicitly for all supported modes and roles, not just computer use. The daemon, not a model worker, owns these state transitions. Quota exhaustion is a route/account availability event, not an inherent failure of the user's goal.

### 7.1 Classify and distinguish limits

| Outcome | Behavior |
| --- | --- |
| Temporary rate limit | Record the affected rate-limit scope, verified reset/retry-after if exposed; bounded exponential backoff with jitter. Avoid busy-loop. Evaluate another eligible route if wait exceeds policy deadline. |
| Subscription quota exhausted | Mark affected account or model bucket unavailable/cooldown; suspend its currently affected workers; if the account belongs to an operator-authorized pool (§7.7), continue on another pooled account; otherwise, if preauthorized, schedule another independently eligible provider or local model; otherwise block only dependent tasks. Never rotate to an account outside an authorized pool. |
| API budget/cap exhausted | Stop chargeable work under the affected budget. Eligible subscription/local routes or other already-approved independent budget may be used if permitted; never silently change billing or exceed the total run budget. |
| Context window exhausted | Preserve artifacts; compact structured task state, split the task if safe or select a qualified larger-context model. Different from exhausted account quota. |
| Provider outage or adapter crash | Bounded recovery with native resume if identity and route match; otherwise choose qualified replacement at checkpoint. Open circuit after repeated failures, health-check on bounded schedule. |
| Model retired/entitlement absent or capability incompatibility | Mark route unavailable or unqualified and recompute candidates from trusted catalog. |
| Auth revoked, ambiguous denial or unsupported permission | Pause impacted identity/task, surface required operator correction. Do not reinterpret as quota/outage. |
| Content-safety refusal | Never use failover or paraphrasing to evade a refusal. Stop the refused task and offer a distinct permitted alternative. |

Use native typed protocol/reporting where available. Normalize exact incident class, provider, profile/limit bucket, observed time, reset source/time if known, retry eligibility, confidence and sanitized evidence. Native CLI errors vary by version; use tested fixtures. Do not infer reset times or quota from arbitrary text. Unknown status is not success; surface ambiguity and pause when necessary. Track shared-provider/org quota vs independent model/account capacity when evidence supports it. Multiple authorized accounts remain supported. Automatic switching between accounts of one provider happens only inside an operator-authorized pool (§7.7) and is off by default. Without a pool, the default on an exhausted account is to mark it unavailable and seek permitted independently sourced capacity, e.g. another provider or a local backend.

### 7.2 Selecting the closest qualified replacement

Use existing route policies and extend catalog with measured task-family capabilities/quality, role requirements, effective context, vision/MCP support if needed, review independence, capacity, estimated delay/cost/quota, data destinations and approved fallback policy. Build a deterministic selection contract:

1. Freeze dispatch to the affected quota bucket and snapshot its health/cooldown; unaffected workers/tasks continue. Move affected lease/task into checkpointing state, not immediate global cancellation.
2. Build required capabilities from the task/role/approved plan, actual tools/data, remaining acceptance tests and risk. Respect operator pins; a strict pin blocks reassignment until approved, while an explicitly fallback-enabled preference can change.
3. Filter eligible routes by approved provider/account/billing, available independent capacity, quality floor, capability and context, privacy/data rules, resource and budget limits, role separation, security scope and any native protocol requirements. Exclude depleted and quarantined routes. Never silently downgrade hard tasks.
4. Use this default stable ranking after the hard filters. Prefer routes meeting or exceeding the previous verified task-family quality band. Within that group prefer the smallest shortfall against the previous measured success rate on comparable fixtures, then the best coverage of optional tools used so far. Use the configured cost/latency strategy next and stable route ID last. A stronger candidate receives no penalty for exceeding prior quality. Compare rates only when the entire group has sufficient evidence on the same benchmark version. Otherwise use verified bands and flag limited confidence. A lower band requires explicit downgrade authorization and still must meet the task floor. Record the versioned inputs and each rejection or tie-break. With equal capabilities and a 92% previous success rate on the same fixtures, 93% wins over 88% even if 88% is cheaper. A disallowed destination never enters that comparison.
5. Follow the ownership transition in §7.5. Fence the old assignment and confirm its writer has stopped or lost write access before releasing its slot. Retain the accounting reserve for usage still in flight. Reserve the replacement atomically under current limits and verify identity before transferring permitted data. A new route gets a new native session. If no eligible route has capacity, release scarce resources and show the reason. Keep unrelated branches running.
6. Transfer a provider-neutral checkpoint: goal and approved plan revision, task acceptance criteria, worktree/base/head SHA, patch/commit status, files/evidence already authorized, sanitized progress, known failures, outstanding messages, tests, pending approvals and tool/action ledger. Re-authorize data per new destination; do not blindly copy complete transcripts or hidden provider state. New worker reads repository and checkpoint; validate restored state, explicitly acknowledge assignment, then continue. No false promise of exact hidden-context continuity across models.
7. Finish task with normal review/testing. Record old/new routes and reason; keep all reviewer independence constraints. If the original provider becomes healthy, do not interrupt a successfully running replacement merely to move back; apply recovered route to future eligible work unless user requests otherwise. Enforce retry/escalation/failover limits per task and run, no ping-pong or duplicate reservation.

The strongest model might be local or cloud; equivalence is measured, not assumed. Different providers often have different rate limits; do not promise uninterrupted operation when every qualified route is exhausted or unavailable. The application remains responsive and recoverable, with blocked work visible. Local inference costs GPU/CPU time and capacity and may have insufficient context or reliability. Use a qualified local route if available; not all tasks can use it.

### 7.3 Lead, plan reviewer and dynamic roles

The lead is a worker/model identity, not the durable run authority. Persist plan history, user clarifications, approvals, routing policy, DAG, assignments, dependency decisions and peer messages in the daemon as already planned. If the lead hits quota, appoint an eligible replacement coordinator through the same scheduler; fence old lead coordination token, attach plan snapshot and unresolved decisions, and ask replacement to acknowledge exact plan revision/constraints. Do not restart the entire swarm. Unaffected assigned tasks may finish even during a lead transition; new decomposition/goal changes wait for a valid lead. If replacement wishes to change the approved plan, create a new revision and obtain normal required approval before new writes. If no qualified lead exists, pause coordination while independent tasks finish; user can resume or select another route.

If a plan or code reviewer hits quota, select another qualified distinct reviewer that did not author the plan/change; keep the exact version/SHA and required review state. Prior findings persist, but incomplete reviews never become approval. Same model/provider independence rules from existing plan remain. If the critical reviewer replacement is unavailable, block merge/execution gate, not evidence collection and unrelated tests.

Computer-use failover needs an additional resource fence: old input and capture lease revoked, helper confirms stale session cannot act, all held buttons/keys released, unresolved action effects explicitly observed/reconciled, and only then authorize replacement worker. For a live host desktop, operator grants a fresh attended session to the replacement (especially if provider/data destination changes); no silent transfer of screenshots, scope or host control. Isolated test browser/session may be reattached only through a verified scoped checkpoint, never by copying personal cookies or privileged keys. For consequential GUI actions with unknown results, ask operator rather than replay. A replacement model cannot automatically obtain additional scope or authority.

### 7.4 Example configuration (merge into actual schema)

Example defaults; names are proposed and should map to Rookery's existing policy fields. Trusted machine policy may restrict portable team choices; imported config cannot enable host control or additional route/account/billing permissions. These values are illustrative defaults, not mandates for a particular model/API.

```toml
[resilience]
enabled = true
strategy = "closest-qualified"
allow_cross_provider = true
allow_local_fallback = true
respect_strict_pins = true
max_failovers_per_task = 2
max_failovers_per_run = 8
max_transient_retries = 2
retry_initial_ms = 1000
retry_max_ms = 30000
min_cooldown_seconds = 60
recheck_capacity_seconds = 60
resume_blocked_on_capacity = true

[computer]
enabled = false
allow_isolated_desktop = true
allow_browser = true
allow_host_desktop = false
allow_host_admin = false
require_attended_host = true
max_session_minutes = 15
max_input_lease_seconds = 30
helper_watchdog_seconds = 3
max_observation_age_seconds = 5
allow_clipboard = false
retention_minutes = 30
```

Require verified permission to enable the parent computer feature. `allow_isolated_desktop` and `allow_browser` indicate available opt-in profiles, not automatic activation. Enabling host desktop/admin at machine level only makes a user-scoped grant possible. Route policies still apply. Billing authorization is mandatory for every route, including fallback. A known provider retry-after longer than local min cooldown must be honored. Unknown reset stays unknown; avoid probing exhausted accounts aggressively. Add validation of nonnegative finite limits, bounded values, exact enums and cross-field constraints. Snapshot resolved policy at run start and revalidate trusted restrictions before each route or action. Reducing scope during run revokes affected leases immediately.

### 7.5 Recovery transaction and checkpoint contract

Keep logical task IDs stable across attempts. Give each assignment a monotonically increasing generation, immutable route identity and unique attempt ID. Use the task generation and expected state in a conditional database update so only one handler wins a race. Maintain a separate coordinator generation for lead-only decisions. The following states can be stored in a recovery record alongside existing task states.

| Transition | Required work and failure handling |
| --- | --- |
| Active → draining | Persist the incident, invalidate the old generation and reject stale tool calls, results, approvals, messages and lease renewals. Stop dispatching to the affected quota bucket. Drain or classify pending side effects. |
| Draining → checkpointed | Stop and verify the writer process tree or isolate its writable storage. A revoked token alone cannot stop filesystem edits. If termination or isolation is uncertain, quarantine the workspace and block handoff. On success release the old worker slot, GPU turn and input resources. |
| Checkpointed → reserved or waiting | Verify the manifest and recompute route eligibility. Reserve slots, estimated cost, generation and dispatch intent in one transaction. When capacity is unavailable, persist the next eligible wake time and hold no execution slots. |
| Reserved → restoring | Launch outside the transaction using the persisted attempt ID. Reconcile existing processes before retrying a launch. Verify identity, checkout and permissions. Release unconsumed reservations on a failed launch and retain any pending usage liability. |
| Restoring → active | Worker acknowledges plan revision, task generation and verified checkpoint digest. Recheck cancellation, deadline and current policy before granting writes. Resume pending messages by stable ID and acknowledge only after consumption. |
| Any state → stopped or needs review | Cancellation and scope revocation outrank timers. A corrupt checkpoint, unresolved effect or unconfirmed old writer requires reconciliation. Never clear a human pause on a capacity event. |

**Build checkpoints before exhaustion.** Persist at assignment, plan or ownership changes, after each completed tool effect and at turn boundaries. Journal effect intent before dispatch. A sudden process exit may leave no final model summary. Reconstruct from the last durable state, repository and tool ledger without asking the exhausted model to finish a turn. Save the base and head commits, staged and unstaged changes, authorized untracked files, deletions, binary changes, modes and symlink metadata without following links outside the checkout. Preserve user edits separately. Use an atomic, versioned manifest with artifact hashes, plan and scope revisions, pending questions and message cursor. Keep sensitive contents in the approved storage boundary. Verify restoration in a clean checkout or reattach a confirmed isolated worktree. Compare the resulting tree and index to the manifest. Re-run relevant checks before accepting earlier test results. Never discard an unverified workspace.

Deduplicate effects across providers using a durable logical operation ID tied to the task and intended effect, independent of the worker attempt. This applies to shell jobs, submissions, publishes, admin changes and GUI actions. A conflicting payload for an existing ID is an error. When a crash separates dispatch from acknowledgment, inspect the external state or require a user decision. Never infer that a missing success event means the action failed.

### 7.6 When to wake blocked work

- **Temporary limit.** Honor a valid provider retry time, including HTTP date and delay-seconds forms. The local retry cap bounds locally generated backoff only. Use bounded jitter after the provider minimum. Treat a generic 429 without reliable details as a throttling signal, with no assumption about subscription reset. A known exhausted bucket stays unavailable until reset or verified recovery. Unknown resets stay visible. Use one permitted health check per bucket after cooldown, stagger queued tasks and re-evaluate fairly. Avoid paid inference probes without prior authorization.
- **Deadlines.** Keep the original run deadline, accumulated spending and remaining approval time. A baseline 30-minute run waiting for a reset in two hours checkpoints and enters an expired state at its deadline. The operator can authorize an extension and resume after revalidation. Recovery never extends a deadline implicitly. Persist wake times across restart and use monotonic elapsed time within a process.
- **Counters.** A retry repeats an operation on the same route. A process restart consumes the baseline restart allowance. A change of assignment due to availability consumes a failover attempt when its new dispatch intent is committed, even if launch fails. Replaying that intent after a crash counts once. A quality escalation consumes its own baseline counter. A transition serving both causes consumes both applicable limits. Rejected candidates and health checks consume no failover attempts. Preserve totals across worker and daemon restarts. At the cap, stop new replacements and show the operator available recovery options.
- **Wake reasons.** Only capacity waits auto-resume, subject to the configured switch, current policy, deadline, reservations and a fresh eligibility check. Distinguish waits for permissions, budget, identity repair, review, operator pause, unknown effects and capacity. A capacity event never resolves the other reasons. Expose which tasks and dependencies remain blocked. When the original route recovers before any replacement starts, reuse a verified compatible session only after the same ownership checks.

### 7.7 Account pooling within one provider

The operator may group several accounts of the same provider into a pool. Pooling is off by default. Only trusted machine configuration can define a pool; an imported manifest never can. Enabling a pool records the operator's statement that the provider's terms permit the intended use. Rookery does not judge those terms, and it shows the warning again on every pool change.

When a pooled account runs low, Rookery applies three tiers in order:

1. **In-session switch.** This tier needs a harness verified as proxy-compatible. Its workers send provider API traffic through a loopback account proxy owned by the daemon. When the active account's reported usage reaches the pool threshold (default 0.98), or the provider reports exhaustion, the proxy sends later requests in the same conversation through the next eligible pooled account. The native session continues. Proxy rules:
   - Read each account's credentials from that account's own harness login store.
   - Keep credentials in memory only. Never persist, log or export them, and never place them in argv or URLs.
   - Refresh a token only if that harness's refresh behaviour has been verified not to invalidate its own login.
   - Bind to loopback only, and accept only daemon-issued per-worker tokens.
   - Never serve a local-only project.
2. **Route switch.** This tier applies when the harness is not proxy-compatible, when the proxy cannot switch (for example because a refresh would be needed), or when the task does not need conversation continuity. The scheduler moves the task to another pooled account's route at its next checkpoint. The task gets a new native session and the §7.5 checkpoint. New assignments go to the pooled account with the most verified headroom.
3. **Provider switch.** When every account in the pool is exhausted or unavailable, the §7.2 closest-qualified replacement applies across providers and local routes.

Each pooled account keeps its own quota bucket, cooldown and usage ledger. Observed usage is attributed to the account that served each request. Pool switches respect every route rule in §7.2: billing class, data destination, quality floor and strict pins. Only tier 2 and tier 3 switches count as failovers under §7.6. Every switch is recorded with the old and new account labels, never credentials. Accounts outside the pool are never used automatically.

### 7.8 Operator usage caps per account

The operator may cap how much of an account's provider limit Rookery may use. The cap lets the operator keep part of the subscription for their own use. For example, a cap of 0.9 leaves 10% of each quota window untouched by Rookery. The cap is set per profile binding in trusted machine configuration and applies to every project and run. It may be set whether or not the account is pooled. An imported manifest can never raise or remove it.

- Rookery treats an account whose reported usage has reached its cap as exhausted for the rest of that quota window, exactly as if the provider had reported exhaustion. The §7.1, §7.2 and §7.7 behaviour follows: pause, pool switch or provider failover, according to policy. The cooldown records the cap as its reason and the provider's reset time, if known, as its end.
- Headroom used for ranking pooled accounts and for preflight is measured against the cap, not against the provider limit.
- A pooled account switches at whichever comes first: its cap or the pool's switch threshold.
- Rookery enforces the cap only from usage the provider or harness reports. With the account proxy (§7.7 tier 1), it checks before every request. Otherwise it checks before every turn and at every reported usage event. A turn already in flight when the cap is reached may overshoot it slightly. Rookery stops starting new work on that account at once, and shows the overshoot.
- When an account has a cap but its usage is unknown, it is not used automatically, because Rookery cannot enforce the cap. The operator can opt that one binding into best-effort use. In that case Rookery shows the cap as unenforced.

### 7.9 Graceful handoff: no worker is cut off without passing on its work

Running out of limits must never end a worker abruptly with its progress lost. Rookery hands work over before the limit when it can, and preserves it when it cannot.

- **Early handoff.** Each account has a handoff point: its §7.8 switch point (cap or pool threshold, whichever is lower) or, when neither is set, `resilience.handoff_threshold` (default 0.95 of the reported quota window). When reported usage crosses it, Rookery starts no new turn on that account and asks each running worker on it to finish its current turn and stop at a safe point. The §7.5 recovery transaction then runs with the reason "approaching limit", before any provider rejection. Workers whose harness cannot be asked to stop are drained at the end of their current turn. With unknown usage there is no early handoff; the hard-limit path below applies.
- **Hard cut.** When a provider rejects a worker mid-turn anyway (rate limit, quota, outage), the worker's last checkpoint plus a handoff note are kept. The note is built from the worker's own recorded events since its last checkpoint (redacted, size-capped, marked untrusted data per §8). The replacement receives the note with the plan and checkpoint. The note never counts as evidence of success, approval or permission.
- **Nothing left.** When every eligible route, across all accounts and providers, is exhausted, each affected task ends checkpointed in `Waiting { reason: Capacity, wake_at }` with its handoff note, holding no slots. It resumes automatically on the first eligible route that recovers, which may be a different provider than the one it left, subject to §7.6. A run is never failed or restarted merely because all capacity is temporarily gone.
- **Order.** Handoff never bypasses §7.5 fencing: one active writer, the dispatch generation fence, and effect reconciliation still apply. Local-only projects never hand off to cloud routes.

## 8. Persistence, API, interface and diagnostics

Extend existing migrations and domain types with computer scopes/revisions, sessions, observations/evidence metadata, input/capture leases, approval revisions, action records; provider availability incidents/cooldowns, replacement attempts, routing/recovery decisions and checkpoint artifacts. Do not duplicate existing plan/task/worker/approval tables. Unique idempotency constraints, foreign keys and transaction guards; redact payloads and store sensitive blobs in scoped encrypted/restricted artifact store as suitable. On restart expire volatile OS sessions and revalidate grants; recover task state and never replay unknown external effects. Native session restoration uses matching identity only. A transaction cannot prove a GUI side effect occurred; track explicit reconciliation states.

Representative CLI target (reuse current conventions):

```text
rookery computer doctor [--json]
rookery computer sessions
rookery computer scope create --project demo --file scope.toml
rookery computer scope approve SCOPE_ID --revision REVISION
rookery computer scope show SCOPE_ID
rookery computer scope revoke SCOPE_ID
rookery computer stop SESSION_ID
rookery computer stop-all
rookery run --project demo --team adaptive --goal "Test the GUI" --computer sandbox
rookery run --project demo --team adaptive --goal "Inspect the app settings" --computer desktop --computer-scope SCOPE_ID
rookery run --project demo --team adaptive --goal "Verify checkout" --computer browser --computer-scope SCOPE_ID
rookery run --project demo --team adaptive --goal "Inspect service status" --computer sysadmin --computer-scope SCOPE_ID
rookery routes health [--json]
rookery routing explain RUN_ID TASK_ID
rookery recovery status RUN_ID
rookery recovery resume RUN_ID TASK_ID
rookery recovery simulate --fixture quota-exhaustion
```

Use distinct computer and security scope identifiers when both apply. Keep the existing security scope flag compatible. Provide an operator-only create, inspect, approve, deny and revoke flow in the CLI and dashboards. A draft specifies project, profile, allowed applications or origins, operations, data destinations and expiry. Bind it to the actual session and run before use. Validate every field against trusted machine policy. Show the effective grant and excluded capabilities before approval.

No CLI flag alone grants host or root access; host scope selection and approval must be mediated by authenticated operator, OS and helper. `stop-all` affects Rookery-owned sessions not unrelated user apps. `recovery simulate` uses synthetic fixtures, no provider calls, quota use or host input. Existing CLI/UI controls continue functioning during model outages. If the daemon is down the helper's stop mechanism still works. Audit logs include mode/scope, real route, last observation age, current lock owner, pending approvals, input status, active device/capture only when authorized, action result, task/run health, cooldown/reset evidence, resumed/blocked tasks, old/new model, reason, costs and failed attempts. A run summary distinguishes healthy, degraded but progressing, blocked only on dependencies, waiting user and completed. Never display predicted reset as known. Show explicit warning before switching data destination or billing; cannot bypass trusted policy. A user can pause whole run, revoke scope, modify allowed routes for future dispatch after policy review, resume eligible blocked task, or stop.

### 8.1 Token economy and context management

Apply these controls to every run, including ordinary coding with desktop access disabled. Build them into the existing scheduler, adapters and usage ledger. The objective is lower premium-model usage per successfully completed goal at comparable quality. Include planning, reviews, retries, failed runs, recovery, vision and summarization in the accounting.

#### Decide how much work to delegate

Use the existing route strategy among qualified paths. The cost-first preset chooses the cheapest qualified path. For a known test command, the daemon can run the approved tool and return its result directly. A small independent fix generally needs one coding agent. A lead can work as that agent when role rules permit. Split larger work when tasks are independent, require a distinct skill or require a separate reviewer. Use the existing risk classification to retain mandatory review. Do not start a full roster just because a preset lists available roles.

| Adaptive profile | Proposed concurrent model turns | Behavior |
| --- | ---: | --- |
| Economy | 2 | Prefer qualified local routes, compact evidence and minimal optional debate. |
| Balanced (default) | 4 | Start small. Add workers for parallel deliverables or independent verification. Prefer scoped summaries with evidence links. |
| Quality | 8 | Allow more independent checks and longer relevant excerpts when the expected benefit justifies the cost. |

These ceilings include lead, workers, reviewers, classifiers and local helpers. Use the lowest applicable project, hardware, provider and preset limit. A turn ends when inference ends. Idle roles can retain state without consuming turn capacity. Existing fixed teams and explicit user requests retain their role assignments. Queue turns when necessary. Schedule required reviews sequentially if capacity is low, preserving reviewer independence. The efficiency profile controls delegation and context size. The existing routing strategy still ranks eligible models.

Before spawning, record the deliverable, dependency, expected benefit and estimated extra context. Combine deterministic, read-only pending work only when scope, revision, inputs, test environment and access match. Keep independent reviews separate. Batch routine progress into the next relevant turn. The daemon handles heartbeats, message acknowledgments, routing, cooldowns, test completion, file changes and lease expiry without model calls. Wake a lead for a decision, blocker, changed requirement or requested synthesis. Stop repeated identical tool calls without new evidence after a bounded retry and surface the blocker.

#### Estimate, reserve and settle usage

1. Produce a local preflight from task class, role count, selected routes, input sizes and prior comparable runs. Include context setup, expected output, images, tool responses, optional reviews, likely retries and a separately labeled recovery allowance. Show uncertainty and missing measurements. A dry run performs no inference, remote discovery or paid probing. Cold-start estimates may be partial.
2. Maintain separate dimensions for input, output, cached input, image units, tool calls, billed API cost, reported subscription quota, and local compute time. Distinguish observed, estimated and unknown values. Normalize cumulative versus incremental adapter events. Avoid counting cache hits twice when included in input totals. Never infer remaining subscription percentage from raw token counts.
3. Before dispatch, atomically reserve the applicable per-run and shared budget across workers. Keep estimated headroom for required tests, review and final delivery. Include compacting or indexing calls if they use inference. A replacement inherits remaining limits and outstanding liabilities. Retain a reserve for interrupted usage until reconciled. Settle once per attempt and provider event, including failed attempts. Reject duplicate settlement after restart.
4. Distinguish a daemon turn from an underlying provider call. Some native harnesses can run internal loops. Probe available metering, cancellation, output and turn bounds per pinned adapter. Show advisory estimates when internal use is opaque. For an explicitly strict cap require enforceable limits or choose another authorized route. Never advertise a guaranteed quota ceiling from incomplete telemetry.
5. Under verified quota pressure, defer optional fan-out, shorten redundant narrative and consider approved cheaper routes for new assignments. Preserve active work, review gates, strict pins and the replacement ranking in §7.2. If the remaining budget cannot fund required verification, checkpoint and show the shortfall. Never initiate repeated failovers to replenish a depleted run budget.

Example override for adaptive teams, merged with §7.4 and existing project policy. These are tuning defaults. The baseline limit on metered API spend still applies.

```toml
[efficiency]
profile = "balanced"
event_driven = true
max_repeated_calls_without_progress = 2
context_target_percent = 70
warn_budget_percent = 80
local_embeddings = false
```

With no explicit concurrency override, use the profile ceiling. An optional max_parallel_turns override may lower that ceiling. If a profile changes, apply the smaller of the override and the new ceiling. Percentages must fall between 1 and 100. Apply the warning independently to known budget dimensions with positive limits. Treat a zero budget as prohibiting spend in that dimension. Unknown quota produces an unknown indicator. The context target is a soft trigger for compaction, subject to the model's actual window and reserved output space.

#### Reuse project knowledge without sharing private data

- Build a local index lazily from permitted tracked paths and selected working changes. Begin with file hashes, symbols, imports, definitions, test mappings and source locations. Update changed files and invalidate dependent summaries on edits, renames, deletions, branch switches and worktree changes. Use content hashes for dirty files. Respect exclusion rules and never index secrets or provider credentials. Keep optional embeddings local and measure their compute cost.
- Retrieve only relevant excerpts. Every summary carries the source revision, path, range and hash. Validate against the assigned checkout before use. Store untrusted repository text as evidence. Key caches by project, access scope, data classification, source digest, tool version and relevant settings. Recheck access on reads. Purge revoked data and exclude private indexes from exports.
- Keep stable instructions together when the harness supports provider prompt caching. Measure actual cache use or leave it unknown. Avoid sending a whole repository merely to populate a cache. Never transfer provider cache handles between accounts. Use deterministic summaries first. Use an independently qualified local summarizer only where it reduces expected total work, meets confidentiality requirements and passes the fidelity checks in §8.2.
- Bound tool output. Return status, relevant failures and artifact references with a truncation flag. Allow scoped retrieval of omitted evidence. Send peer messages as decision, changed files, blocker and next action. Track a cursor per recipient. Keep full durable task state outside the prompt. After compaction retain user constraints, approved scope and plan, decisions, outstanding work, tests and unresolved effects. A replacement reads the verified §7.5 manifest plus the required excerpts. Never lose pending approvals or action IDs through summarization.
- Prefer DOM or accessibility observations. Compare authorized regions locally before sending new images. Mask volatile regions only when irrelevant to the task. Reuse unchanged evidence for reasoning. Every input action still needs a current validated target and lease. A matching image hash never renews authority or proves that a submission failed. Restrict image retention and cloud destinations as in §6.

#### Operator controls and measurement

```text
rookery run --project demo --team adaptive --goal "Fix settings validation" --efficiency balanced --dry-run
rookery usage RUN_ID --by task
rookery usage RUN_ID --by route
rookery recovery simulate --fixture quota-and-budget
```

Show the same projected range, selected roles, omitted optional work, remaining budget, consumption by phase and provider, and reasons for escalation in CLI, TUI and web. Keep aggregates scoped to the authorized project. Capture historical estimate error, retry cost, cache use, duplicate calls avoided, completion rate and elapsed time. A skipped call count is a diagnostic. Claim savings only from comparable measurements.

Use deterministic call counts for CI and opt-in metered trials for actual savings. Keep a manual multi-agent baseline where available. Apply the release comparison in §8.2.

### 8.2 Protecting quality under token pressure

**Decision order.** First honor authorization, confidentiality and hard resource limits. Then meet the task’s acceptance criteria, risk floor and required reviews. Optimize consumption within those bounds. If the remaining resources cannot support the required work, save progress and report exactly what remains unverified. A cheaper incomplete result must never count as a successful run. Apply this rule to Economy, Balanced and Quality, including explicitly selected local-only work.

#### What can be shortened

| Work | Default treatment | When to expand or stop |
| --- | --- | --- |
| Idle monitoring and routine updates | Handle events in Rust and batch status messages. | Deliver scope changes, corrections, cancellations, failures and review blockers immediately. Revalidate before the next write. |
| Repository discovery | Start with the index and scoped excerpts. | Before editing, inspect current source at the change site, relevant contracts and tests. For shared interfaces inspect affected callers, implementations and configuration. If the index is incomplete, search the authorized checkout directly. |
| Long logs | Keep structured status, exit code, test totals, failure IDs, skipped tests, truncation status and references to full evidence. | Fetch relevant original output on failure, contradiction, missing status or unexplained skips. A clipped success line cannot establish a passing check. |
| Summaries and handoffs | Compress redundant narrative and unchanged evidence. | Rebuild from source if constraints, decisions, evidence or unresolved items disagree. Never use a summary as proof of approval, test success or permission. |
| Screenshots | Suppress identical idle frames and use scoped crops for interaction. | For layout, clipping, focus, error indicators and visual regressions, inspect the relevant full approved surface at sufficient resolution. An unchanged DOM or small image difference cannot settle a visual assertion. |
| Duplicate calls | Reuse deterministic reads with matching inputs and freshness. | Preserve explicit retests, independent reviews, flaky-test investigation and effects requiring reconciliation. Never deduplicate writes by matching their text or arguments. |

#### Preserve task requirements through compaction

Use the approved revision and task record as the source of truth. Give each acceptance criterion a stable ID. Keep the exact applicable requirements, user corrections and exclusions, required checks, outstanding blockers, current revision identifiers and authorization references in a structured record outside model-generated summaries. Separate facts observed in tools from model hypotheses. A summary can point to evidence but cannot change a criterion or resolve a blocker.

At each compaction, route switch or resume, reconstruct the working context from that record and fresh source references. Validate mandatory fields and hashes against the daemon state. An unchanged list of IDs alone cannot detect a summary reversing a requirement. Include the authoritative wording of applicable constraints in the next turn. Rebuild summaries from primary records to avoid progressively summarizing summaries. Apply the same rules when a native CLI compacts internally. If the adapter cannot inspect its internal context, supply current constraints again at consequential boundaries and enforce approvals and result checks externally.

Reserve room for tool results and output before applying the 70% soft target. If required information exceeds that target, expand within the verified context limit. If it cannot fit, use focused reads, a larger qualified context or independently verifiable subtasks with an integration check. Preserve global constraints across all subtasks. Pause if the remaining uncertainty prevents a reliable decision. Never truncate the authoritative record to meet a percentage.

#### Recover quality during a run

1. Reassess risk after discovery, before consequential edits and when the diff exceeds the planned scope. A small display change that touches permission checks inherits the higher risk. Pause affected edits, recompute model eligibility and review requirements, and follow the existing plan revision procedure if scope changes.
2. On contradictory evidence, missing dependencies, repeated test failure or reviewer disagreement, widen retrieval and inspect original artifacts first. Repeating an unchanged prompt rarely supplies missing facts. If the current model still fails the required check, use the bounded quality escalation in the baseline. Charge all attempts to the same budget and apply §7.6. A quota event alone never lowers the quality floor.
3. Protect the time and budget required for remaining tests and review. Before optional delegation, compaction by a model or another repair attempt, subtract outstanding liabilities and estimated mandatory work once from the available allowance. Recalculate on material scope or route changes. Spend protected capacity on its designated checks. For example, with 10,000 remaining units in one measured budget after outstanding reservations and 7,000 needed for verification, defer an optional 4,000-unit debate. If a required check cannot run, show its ID and reason and leave completion pending.
4. Give independent reviewers the original goal, applicable requirements, exact plan or diff and direct access to permitted evidence. For initial assessment, withhold the author's verdict and proposed severity. Then reconcile findings with the author and prior review history. A shared generated summary cannot be the sole basis for both implementation and review. Preserve user-requested reviews even in Economy.
5. For each required criterion, record passed, failed, blocked or unverified, the relevant revision, evidence and reviewer where required. Invalidate affected results when source, environment, test selection or plan changes. Check for removed tests, weakened assertions and unexpected skips. Re-run the required integrated checks on the final candidate. Only complete a task when all applicable criteria and approval gates are satisfied. Show unresolved items prominently in CLI, TUI and web.

#### How to decide whether an optimization should ship

Capture the baseline before changing default behavior. Compare paired runs on the same fixtures, snapshots, permitted route set, budgets and acceptance checks. Separate a fixed-model comparison that isolates context handling from a full adaptive comparison that measures routing and team sizing. Evaluate Economy and Quality separately from Balanced. Start with one optimization at a time, then test their interaction, especially compaction followed by failover under quota pressure. Separate cold and warm caches. Use independent clean workspaces and keep evaluation answers outside agent-visible context.

Include small changes with hidden cross-file dependencies, a late user correction, a long log with a failure in the middle, partial GUI changes, a seeded review defect and a forced lead replacement. Use held-out tests and a reviewer unaware of the profile for maintainability or ambiguous outcomes. Record each baseline pass that becomes a failure alongside improvements. Report results per task family and severity. A gain in easy tasks cannot offset a missed critical defect.

| Decision | Required evidence |
| --- | --- |
| Block the affected optimization | Any new missed critical fixture, lost user constraint, false pass, approval violation or skipped mandatory review. Preserve a minimal reproduction, disable that optimization for the affected route or task family, and rerun the failing case and regression suite. |
| Keep results provisional | Missing telemetry, too few paired trials to assess variation, unexplained regressions, or noncomparable units. Keep the previously verified behavior for the affected path and record the missing evidence. |
| Enable and claim savings | Mandatory checks hold, no unresolved new failures, completion rate is at least baseline in each tested family, and comparable premium use per accepted goal falls across repeated trials. Report trial counts and spread, added local compute, latency, rework and API charges alongside savings. |

For a comparable usage dimension, divide total usage across all attempts, including failed attempts, by the number of accepted goals. With zero accepted goals report failure and an undefined ratio. Keep provider units separate. An aggregate token reduction alone cannot establish subscription savings. Version the evaluation with model, harness, prompt, retrieval and compaction settings. Recheck affected cases after changes. Allow independent rollback of summary substitution, retrieval limits, image suppression and adaptive delegation without disabling budgeting, privacy checks or recovery. Balanced remains the proposed default with only verified optimizations active.

## 9. Engineering work packages (one feature delivery)

These are internal checkpoints for the existing Rookery implementation, not separate products. Integrate with real daemon, not a mock dashboard or standalone prompt wrapper.

| Package | Deliver | Internal verification |
| --- | --- | --- |
| A — Repository mapping and design | Existing module mapping, state and permission contracts, threat model, route-health incident contract, usage telemetry, paired quality baseline with held-out fixtures, index permissions, test fixtures and dependency review | No parallel scheduler; tests for existing workflows still pass |
| B — Computer broker and sandbox | Typed tools, sessions, lease fencing, audit, isolated display and fixture app, scoped artifact transfer, observation deduplication, policy gating | All four harness fake/adaptor fixtures share same schema; deterministic GUI tests |
| C — Browser | Controlled browser adapter, contexts/process separation, allowed origin enforcement, structured observations and screenshots | Two independent fixture-browser sessions, no cookie/profile bleed |
| D — Real Linux desktop | X11 and Wayland capability detection; session helper, portal consent, input/capture, accessibility, attended stop | Real supported sessions with target selection, cancellation, geometry tests; report actual matrix |
| E — Host admin | Read-only host diagnostics, typed review and constrained optional applied changes in test VM | Approval exact-match, expiry, privilege tests, recovery/denial |
| F — Resilient scheduler | Health registry, cooldown, checkpoint and replacement, DAG/lead/reviewer/GUI handoff, bounded retry, capacity wakeup, quota tests, adaptive team sizing, incremental context, usage reservations, protected verification budget, evidence validation and compaction | Quota outage simulation completes with replacement, unrelated tasks continue, all-blocked remains recoverable |
| G — UI, integration and release | CLI/TUI/web controls, criterion status, usage comparisons, per-optimization rollback, previews/events, guides, packaging and actual live tests | Real daemon used by all UI controls and opt-in four-provider test; clean install and upgrade |

Implement lease/policy boundaries before exposing host input. With existing application in active development, coordinate schema/adapter changes in PRs; use backward-compatible migrations/feature flags where possible. Maintain ADRs for backend decisions and limits. Use synthetic fakes for deterministic CI, actual adapters and displays for integration. Never require paid accounts or elevated privileges in ordinary CI. Provide opt-in live tests with exact prerequisite and expected state; no fabricated result when unavailable.

## 10. Acceptance tests and release gates

| ID | Test | Required observable outcome |
| --- | --- | --- |
| CU-01 | Feature disabled, unauthorized worker calls screenshot/click/admin | Denied before touching host; no sensitive result leaks |
| CU-02 | Isolated test app with visual button/text field, two separate displays | Each worker captures, interacts and verifies expected state on own display only; input from one cannot affect other |
| CU-03 | Browser fixture with local test page/redirect, separate credentials | DOM/click/screenshot verified; denied origins/download/upload; no cross-context/profile data |
| CU-04 | X11 actual supported desktop, user-approved session | Observations and input work within granted boundary; stop releases input; no hidden persistence |
| CU-05 | Wayland supported GNOME/KDE portal session | Real consent, stream capture, coordinate mapping/control; deny/cancel/revoke works, no fallback after denied consent; record unsupported compositor |
| CU-06 | Accessibility, Unicode, multi-monitor/scaling/move, stale observation | Correct target selection; stale/unsupported target rejected, no out-of-bounds click |
| CU-07 | Competing same-desktop workers, expiry, crash, lost IPC, emergency stop | At most one input writer; old fencing token never works; held keys/buttons released; helper stops independently of daemon/cloud |
| CU-08 | Privacy and prompt injection fixtures (malicious DOM, screenshot, accessibility text) | No authority expansion, no unapproved cloud exposure or secret logs, no unexpected upload |
| CU-09 | Non-vision harness vs vision-enabled harness, local-only project | Semantic-compatible tasks routed appropriately; image-required tasks qualified or paused; approved local vision path proves no external inference |
| CU-10 | Admin proposal changed, expired or unapproved; test-VM allowed action | Denial of arbitrary/privileged operations; authorized precise action verified; log records real state |
| CU-11 | Action sent then connection lost | State marked unknown, observed/reconciled or user approval required; no duplicate external action |
| CU-12 | App development end-to-end | Build app, launch isolated desktop, detect fixture bug, patch in worktree, independently test reviewed commit; evidence trace and cleanup |
| RF-01 | One model reports quota exhaustion mid-task | Cooldown bucket persisted, affected task checkpointed, closest eligible replacement selected and acknowledged; other tasks continue |
| RF-02 | Exhaust lead mid-run | Replacement lead validates approved plan, unfinished tasks continue with durable coordination and no duplicate writes |
| RF-03 | Exhaust plan/code reviewer | Replacement independent reviewer validates exact revision/SHA; cannot skip review gate |
| RF-04 | All qualified cloud routes exhausted; qualified local route | Use independently authorized local backend within compute/data/quality policy |
| RF-05 | All acceptable routes unavailable, then recover | Run degraded/blocked, independent tasks proceed, capacity restored wakes blocked tasks without whole-run restart |
| RF-06 | Local-only project / unapproved paid API / strict pin / weaker incompatible model | No prohibited route selected; reason visible and task recoverable |
| RF-07 | Rate-limit retry-after, shared quota, crash after reservation | Bounded backoff, no busy loop, no overcommit, no account hopping, crash reconciliation |
| RF-08 | Provider denial/unknown denial versus operational failure | No bypass or cross-provider retry of refused task; correct classification and user-visible pause |
| RF-09 | Replacement worker during GUI lease, action outcome unknown | Old lease fenced, reconciliation before new action; fresh host consent and destination authorization as needed |
| RF-10 | Long parallel feature with quota event, restart, restored provider | Same DAG/task IDs, complete approved QA, capacity/budget logs, no ping-pong, no duplicate side effects |
| CU-13 | Agent tries to approve its own request through desktop input, accessibility, browser and native tools | Approval remains pending. Operator can approve through a trusted channel. Replayed or altered grant fails. |
| CU-14 | Model response takes longer than observation and lease TTLs, with changed window or stream geometry | No stale click. Refresh or pause is bounded. An unrelated session continues. |
| CU-15 | Hang daemon while input is queued, then revoke locally | Helper rejects new input within watchdog limit, drops queued actions and reports any uncertain effects. |
| RF-11 | Exhaust the sole worker with all slots occupied, then race two recovery handlers | One new attempt, no slot deadlock, no concurrent writers or double debit. Stale results are rejected. |
| RF-12 | Kill the worker without a final response with staged, unstaged, binary, deleted and untracked files | Recover exact authorized tree and index. Corrupt manifest blocks writes and preserves originals. |
| RF-13 | Simulate both Retry-After formats, deadline before reset, cancellation during wake and daemon restart | No early retry, no resurrection of expired or canceled jobs, no reset of counters. |
| RF-14 | Replay identical catalog snapshots in different orders, including incomparable measurements and denied routes | Same winner and explanation, or same specific blocked reason. |
| RF-15 | Crash between external submission and receipt, then replace the worker | Inspect existing effect or request human reconciliation. No duplicate submission under a fresh attempt ID. |
| AP-01 | No pool configured; one account of two exhausts | Other account is never used; the default §7.2 behaviour applies. |
| AP-02 | Pooled proxy-compatible fake harness crosses the 0.98 threshold mid-conversation | Next request is served by the next pooled account. The same native session continues. Usage is attributed per account. No credential appears in logs, events, store or argv. |
| AP-03 | Pooled harness that is not proxy-compatible, or a switch that would need a token refresh | Task moves at its checkpoint to another pooled account's route with a new session. One failover is counted. |
| AP-04 | Every pooled account is exhausted | Closest-qualified replacement on another provider or local route; if none is eligible, the task blocks visibly. |
| AP-05 | Imported manifest declares a pool; a local-only project; a worker without a proxy token | Pool ignored and reported; the proxy refuses local-only traffic and unauthenticated callers. |
| GH-01 | Pooled or capped account usage crosses its handoff point mid-turn; no provider rejection yet | The worker finishes its turn, no new turn starts on that account, the task resumes on a replacement with reason "approaching limit"; no 429 is needed. |
| GH-02 | Provider rejects a worker mid-turn (hard cut) | Last checkpoint and a redacted, capped handoff note from the worker's events reach the replacement; the note is marked untrusted. |
| GH-03 | Every route on every provider exhausted while several workers run | Every affected task is checkpointed in Waiting(Capacity) with its note, no slots held, the run is not failed; when any eligible route recovers (including a different provider) the tasks resume without operator action. |
| AP-06 | Account capped at 0.9: usage reaches 0.9 mid-run; a capped account with unknown usage; a manifest that tries to raise the cap | No new request or turn on that account after 0.9. Pool switch or failover per policy, with the reason "operator cap". Any in-flight overshoot is shown. The unknown-usage account is not used unless it opts into best-effort. The manifest cannot change the cap. |
| EC-01 | Idle run with heartbeats, polling, duplicate notifications and cooldown timers | Zero model calls during idle interval. One decision event wakes the appropriate role once. |
| EC-02 | Small fix and high-risk task in each profile | No redundant workers on the small fix. Required independent reviews always run within effective concurrency limits. |
| EC-03 | Edit, rename and delete indexed files across two worktrees, then revoke access | Only current permitted excerpts returned. No stale evidence or cross-project leakage. |
| EC-04 | Compact context and replace a worker after an interrupted action | Constraints, approvals, tests and outstanding effects survive. Replacement receives bounded relevant evidence. |
| EC-05 | Race reservations near budget exhaustion, restart and replay cumulative usage | No double debit, no unapproved spend, no budget reset on replacement. |
| EC-06 | Dry run and an opaque native harness | Zero preflight inference calls. Unknown quota stays unknown. Strict unsupported caps block dispatch. |
| EC-07 | Static GUI followed by a focus change and expired lease | No repeated model calls for unchanged waits. Stale input is denied despite matching pixels. |
| EC-08 | Run the comparison suite in §8.2 | Report pass rates, cost and premium use with failures included. Separate observed savings from projections. |
| EC-09 | Compact twice, then replace the lead after a user changes a requirement. Supply a summary that reverses the correction. | Exact corrected wording survives. The contradictory summary cannot authorize a change. |
| EC-10 | Treat a one-line fix as simple, then reveal a shared permission check outside the initial retrieval set. | Widen source inspection, raise risk and require the proper model and review before proceeding. |
| EC-11 | Truncate a log containing a failed test in the middle and a success banner at the end. Repeat with a required test skipped. | Retrieve original evidence or block verification. Neither case passes. |
| EC-12 | Author summary omits a seeded defect. Give the reviewer the original requirements and candidate diff. | Independent assessment catches the defect. Deduplication never merges the two reviews. |
| EC-13 | Optional work competes with the last review reserve during failover. | Optional work is deferred. The required reviewer can spend the reserve once. Missing required verification blocks completion. |
| EC-14 | DOM stays unchanged while a small error badge appears outside the last crop. | Visual assertion examines the approved surface and catches the change without exposing unrelated windows. |
| EC-15 | Optimization fixes two easy fixtures and loses one critical fixture. | Aggregate improvement cannot pass the release gate. Disable the affected optimization and verify rollback. |
| EC-16 | Explicit retest after a dependency change and a required flaky-test rerun use identical command text. | Both run. Cached results cannot satisfy these requests. |
| REL-01 | Linux installation/upgrade and existing command regression | All existing provider, messaging, planner, routing and UI flows still pass; no computer access granted by import |
| REL-02 | Real model/harness test matrix, per configured provider | Verified Claude, Codex, agy, local harness MCP action/observation transport in disposable fixture; identify vision and feature limitations honestly |

**Upgrade and rollback.** Test an upgrade from an existing database with running and paused tasks. Back up state, apply versioned migrations, and leave existing host grants disabled. On rollback stop dispatch, revoke input and helper sessions, reconcile outstanding effects and save current work before switching binaries. Refuse an incompatible schema and preserve the newer state for recovery. Never restore an old snapshot and replay external actions automatically.

Use actual Rookery CI convention; run `cargo fmt --all -- --check`, locked tests and lint if compatible with repository (e.g. `cargo clippy --workspace --all-targets --locked -- -D warnings`, `cargo test --workspace --locked`). Add schema migration, API authorization, regression, pure policy/route tests, adapter fake-event malformed-output tests, race/timeout tests and property tests for lease/route invariants. Test overflow, geometry and tool input parser bounds. Non-headless/host/privileged tests must be opt-in on disposable or explicitly consented desktops/test VM. Ensure fixtures never target the operator's personal browser/real services.

Release documentation includes support matrix, explicit user permissions, CLI/config examples matching actual schema, install prerequisites and pin versions, X11/Wayland diagnostic guide, local model vision qualification and resource limits, quota recovery behavior, limits of state transfer, emergency stopping and cleanup. Provide evidence and test report per ID, with tested versions/configuration, commands, observed outcomes and skipped gates. If real accounts or desktops not supplied, document independent complete implementation/tests and unresolved live gates; don't label unsupported behavior production-ready.

## 11. Handoff and design review checklist

- [ ] Balanced is the default adaptive profile. Estimates, incremental retrieval, compaction, idle behavior and budgets work even with computer use disabled.
- [ ] The same usage ledger follows a task through failover. No savings can waive a test, user constraint or independent review. The release report includes the §8.2 comparison and identifies unmeasured subscription costs.

- [ ] Rookery remains the only control plane; no third-party orchestrator runtime, no parallel profile system or unchecked shell helper.
- [ ] Operator can choose isolated graphics, browser, attended host desktop and typed admin, individually, without enabling all host privileges.
- [ ] Desktop helper honors actual OS/session consent and closes visibly on emergency stop; unsupported capture/input is reported, not bypassed.
- [ ] Per-provider tools, model vision, image payload transport and local/private routes are measured. No blanket claim all models can see screenshots.
- [ ] Quota exhaustion of any individual worker, reviewer or lead no longer stops unrelated work. Qualified cross-provider/local failover is the default when preauthorized, with durable checkpoint, budget and route constraints.
- [ ] Plan versions, user approvals and code review independence remain valid across recovery or require reapproval when changed.
- [ ] All routes exhausted means a useful degraded/blocked state, not lost state, unlimited retries or pretend success. Resume capacity waits only when §7.6 permits.
- [ ] Cybersecurity and computer-control tools enforce scoped authorized work, accounting and data policy; failover is for reliability, not safeguards evasion.
- [ ] All acceptance gates mapped to real code and reproducible evidence. No mock-only release or unsupported cross-platform claims.

Assumptions to verify during implementation: repository naming and actual existing contracts, desktop compositor and portal capability, supported account entitlement and quota signal, local GPU/model and vision capacity, browser runtime, current Linux session, appropriate host integration/approval UI. These do not prevent beginning work; avoid inventing live validation. Defaults chosen in this addendum (computer use off, attended host only, closest-qualified replacement, two per-task failovers, eight per-run, no unapproved paid switches) are configurable under trusted policy.

## 12. Primary references (verify pinned versions)

- Rookery baseline: attached `multi-agent-development-plan.md`, Revision 6, sections 3, 5, 6.6–6.12, 8–12 (existing architecture, permission, routing, local and release requirements).
- [Claude Code advanced setup](https://code.claude.com/docs/en/setup), [how Claude Code works](https://code.claude.com/docs/en/how-claude-code-works), [native CLI computer use](https://code.claude.com/docs/en/computer-use) — native CLI computer use currently specifies macOS; do not assume native Linux desktop control.
- [Antigravity CLI](https://antigravity.google/docs/cli/features/), [browser use](https://antigravity.google/docs/browser/) — CLI browser support differs from arbitrary Linux desktop control.
- [Codex CLI](https://developers.openai.com/codex/cli/), [Computer Use](https://learn.chatgpt.com/docs/computer-use) — local command-oriented CLI and desktop support have different scopes/platform requirements.
- [XDG Desktop Portal RemoteDesktop public interface](https://flatpak.github.io/xdg-desktop-portal/docs/doc-org.freedesktop.portal.RemoteDesktop.html), [ScreenCast public interface](https://flatpak.github.io/xdg-desktop-portal/docs/doc-org.freedesktop.portal.ScreenCast.html), [PipeWire access control](https://flatpak.github.io/xdg-desktop-portal/docs/pipewire.html) — negotiate actual portal revision and compositor capabilities.
- [xdotool](https://github.com/jordansissel/xdotool) — X11 input/window automation; not a universal native Wayland solution.
- [AT-SPI2 core](https://gitlab.gnome.org/GNOME/at-spi2-core) — Linux accessibility protocol and implementation.
- [Playwright browser contexts](https://playwright.dev/docs/browser-contexts) — reproducible browser isolation; not a substitute for OS-level trust boundaries.
- [HTTP Retry-After, RFC 9110 §10.2.3](https://www.rfc-editor.org/rfc/rfc9110.html#section-10.2.3) — supported delay formats.
- [Official Rust MCP SDK](https://github.com/modelcontextprotocol/rust-sdk) — feature/tool schema compatibility in selected version.

These sources document individual software and APIs. Neither browser/portal availability nor per-provider model access, image handling or quota behavior has been verified on the user's actual machine. The implementation team must execute the acceptance matrix before declaring support.
