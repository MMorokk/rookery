# Resilience contract

Accepted by ADR 0016. Types live in `rookery_core::resilience` and
`rookery_core::traits::adapter`.

## FailureClass additions

| Class | `permitted_action` |
| --- | --- |
| `RateLimited` | `RetryThenFallback` |
| `ApiBudgetExhausted` | `PauseAccount` |
| `ModelRetired` | `Reroute` |

Existing mappings are unchanged (`QuotaExhausted` stays `PauseAccount`).
`FailureClass` is `#[non_exhaustive]`; match with a wildcard arm.

## QuotaBucket

`{ provider: ProviderKind, account: Option<AccountRef>, model: Option<String>,
scope: BucketScope }`. `BucketScope` (`#[non_exhaustive]`): `Account`,
`Model`, `Organization`. Derives `Ord`, `Hash`, `Serialize`, `Deserialize`.

## IncidentReport

`{ class, bucket: Option<QuotaBucket>, observed_at, retry_after:
Option<Timestamp>, reset_source: ResetSource, confidence: Confidence,
evidence: String }`.

- `ResetSource`: `ProviderHeader`, `ProviderBody`, `Unknown`.
- `Confidence`: `Typed`, `Heuristic`.
- `IncidentReport::new` redacts `evidence` with `rookery_core::redact::redact`
  and truncates it to 512 bytes on a character boundary.
- Adapters emit `AdapterEvent::Incident(report)` immediately before the
  matching `AdapterEvent::Error`. The `Error` variant is unchanged.

## parse_retry_after

`parse_retry_after(value: &str, now: Timestamp) -> Option<Timestamp>`
accepts delay-seconds and IMF-fixdate (RFC 9110 section 10.2.3). A delay of
`0` and a date equal to `now` both return `Some(now)`. It returns `None` for
malformed values, dates strictly before `now`, and delays above
`MAX_RETRY_AFTER` (7 days = 604800 s; 604801 is `None`). The obsolete RFC 850
and asctime date forms are not parsed and map to `None`. `None` means the
reset time is unknown.

## Constants and wire shape

- `MAX_EVIDENCE_BYTES = 512`, `MAX_RETRY_AFTER = 7 days`.
- `AdapterEvent` is internally tagged, so an incident serializes as
  `{"type":"incident","class":"rate_limited","bucket":null,
  "observed_at":"...","retry_after":null,"reset_source":"unknown",
  "confidence":"typed","evidence":"..."}`.
- `IncidentReport::new` is the only permitted constructor for
  adapter-produced reports. Deserialization does not redact or truncate, so
  persistence and SSE sinks must not rely on a deserialized report being
  redacted; they must redact again before emitting untrusted input.

## Store (migration 0002)

Methods on `RuntimeRecordStore` (so on `Store`); each defaults to
`StoreError::Backend("unsupported by this store")`, keeping existing implementors source compatible. (`Store` is a blanket-implemented marker, so the methods live on one of its supertraits.)

- `upsert_cooldown` / `list_cooldowns`: one `CooldownRecord` per `QuotaBucket`.
- `begin_recovery(rec, expected_generation)`: CAS on `Task.generation`
  (`Conflict` on mismatch); bumps it by one and stores `rec` stamped with the
  new generation. `advance_recovery(task, generation, from, to)` is a CAS on
  that generation and the current state. `get_recovery(task)` reads it.
  `update_task` does not copy `generation`, so a writer holding a pre-fence
  `Task` gets `Conflict`.
- `commit_dispatch_intent(attempt, holds, limits, delta) -> AttemptRecord`:
  holds, attempt and counters commit atomically; a second commit for the same
  `(task, generation)` changes nothing and returns the stored attempt.
  `limits` is needed to admit the holds.
- `record_usage_once(usage, key)`: `false` for a duplicate
  `(attempt, provider_event)`.
- `settle_attempt_once(key, steps, estimated, at)`: settles an attempt's holds
  in one transaction, keyed like `record_usage_once` with `provider_event =
  "settlement"`; `false`, changing nothing, once the attempt is settled. See
  "Usage telemetry, settlement and preflight" below.
- `record_effect_intent`: same `op` and digest returns the stored record,
  another digest is `Conflict`; `EffectIntent::derive_op` derives `op` from
  task, kind and digest. `set_effect_state` is a CAS;
  `list_unresolved_effects` returns `Dispatched` and `Unknown`.

`commit_dispatch_intent` also enforces the fence: a first commit for a
generation other than the task's current `generation` is `Conflict` and
reserves and counts nothing. A replay of a generation that already has an
attempt returns the stored row even after the task moved on. Because the
returned attempt may differ from the one passed in, callers must compare the
returned `attempt` id with their own before launching a worker; only the
caller whose id came back owns the launch.

The migration adds no index for `list_unresolved_effects`; it reads the
task's `effect` rows through the owner index.

## Failover selection (`rookery_core::routing`)

`Router::select_failover(&FailoverRequest) -> FailoverDecision` is pure and
deterministic (RF-14): it reads only sorted maps and order-free reductions.
It does not go through `escalation_gate`; the recovery driver owns failover
limits and never fails over a `ContentRefusal`.

Caller obligations: call it only when `resilience.enabled` is true (with it
off, existing pause-without-fallback behaviour applies); pass
`machine.account_pools` as `pools`, never a manifest-derived map; and omit or
set to `None` any `AccountUsage` that is stale (not from the current quota
window), so it counts as unknown. A `used_fraction` outside `[0, 1]` or
non-finite is treated as unknown.

- `FailoverRequest { task, role, requirements, previous, previous_quality:
  Option<QualityEvidence>, tried, cooldowns, pools, policy: &ResiliencePolicy,
  usage: &BTreeMap<ProfileName, AccountUsage> }`. `AccountUsage {
  used_fraction: Option<f64>, observed_at }` lives in `rookery_core::resilience`;
  a missing entry or `None` means unknown usage.
- `FailoverDecision { selected, tier: SwitchTier, explanation: RouteDecision,
  requests }`. Without a selection `tier` is `SameRoute` under a strict pin,
  otherwise `Provider`.
- Every `CandidateEvaluation` carries `code: Option<RejectCode>` (omitted
  from JSON when `None`; older decisions parse). `RejectCode`
  (`#[non_exhaustive]`, snake_case): `cooling_down`, `exhausted`,
  `not_authorized`, `local_only`, `strict_pin`, `quality_below_floor`,
  `capability`, `context`, `budget`, `review_independence`, `capacity`,
  `operator_cap`, `cap_unenforceable`. `Router::select` fills it too.
- Filters, in order: role/team/candidates, review independence, local-only
  data, project route policy, then the failover filters (strict pin with
  `respect_strict_pins`; an active cooldown on a matching bucket, exhaustion
  winning; `previous`/`tried`; cap/switch point; provider rules), then the
  existing verification, capability, context, floor and budget checks. A
  bucket matches a route on provider, and on account and model when set; a
  record whose `until` has passed no longer excludes.
- The previous band is `previous_quality.band`, else the previous route's
  configured tier; if the previous route is not in the catalog it is the top
  band (fail closed). If the previous route or its binding cannot be
  resolved, every cloud candidate is `NotAuthorized` (AP-01 cannot be
  checked); local candidates still need `allow_local_fallback`.
- Headroom = `switch_point − used_fraction`, where the switch point is
  `AccountPool::switch_point(binding)` for a pooled profile and the cap for
  an unpooled capped one. Headroom ≤ 0 is `OperatorCap`. A capped binding
  with unknown usage is `CapUnenforceable` unless `allow_unknown_usage`; then,
  like an uncapped pooled member with unknown usage, it ranks after every
  member with known headroom.
- Tier `PoolRoute`: routes on the previous route's model bound to other
  members of the previous profile's pool, by headroom descending, pool
  priority, `RouteId`.
- Tier `Provider`: a route of the same provider needs the same account or a
  pool-mate account (AP-01); a local route needs `allow_local_fallback`;
  another cloud provider needs `allow_cross_provider`. A band below the
  previous one is `QualityBelowFloor` unless
  `Requirements::downgrade_authorized`. Order: band (all bands at or above
  the previous are equal), shortfall against the previous success rate (only
  when every candidate's evidence is on the previous benchmark version;
  otherwise skipped and the reason says "limited confidence"), shared
  capabilities with the previous route, the team cost/latency strategy,
  `RouteId`.
- With `enabled = false` (pool-only rotation, ruling R21) only `PoolRoute`
  candidates qualify: another model of the same account, another provider
  and a local route are all `NotAuthorized`.
- **Usage caps cannot be enforced with the shipped adapters (live gate
  unverified).** No shipped harness reports account usage: `quota_used_bp`
  reads only the fake-driver field `quota_used_fraction`, and tier 1 (the
  account proxy), the only other measurement, is dormant. Every capped
  binding therefore has unknown usage. Without `allow_unknown_usage` the
  cap blocks its account for good (dispatch synthesizes a `QuotaExhausted`
  incident, "usage unknown, operator cap cannot be enforced"; with resilience
  off the task waits in `Waiting(Quota)` and no turn ever runs to report
  usage). With `allow_unknown_usage = true` the cap is never enforced. At
  startup the daemon logs a `warn` for each capped binding whose usage is not
  reported, and `routes health` marks it unenforceable.
- The cap holds on every launch path and every new turn through one rule,
  `UsageCap::blocks`: dispatch (`route_block`), recovery re-entry and its
  same-route tier, reviewers and requeue (`route_available`), the planning
  lead and requested workers (capped routes are removed from the
  candidates; when only capped routes qualify a requested worker's task is
  kept queued, never failed), failover and pool rotation (the router's
  headroom filter), the launch itself as a last guard (a refusal requeues
  the task; at the planner it withdraws the planning task as `Canceled` and
  planning waits with an `info` diagnostic, never `Failed`), and message
  delivery to persistent workers (below). A recovery whose original route
  is capped fails over instead of backing off a rate limit there, and
  `--continue-in-place` onto a capped route is a 409 with the reason. A cap
  lowered by a config reload below the last reported usage blocks at once.
- **Persistent workers on a capped route** (a lead above all, already running
  when its account becomes capped, or with unknown usage under a cap). Every
  delivery path (the wake on a new message, a turn end, turns the ceiling
  deferred, broker `send_message`, operator messages) passes one gate in
  `Scheduler::deliver_pending_messages`, serialized per worker with the start
  of a handover. Delivery holds while a handover of the worker is pending,
  or while its route's cap blocks a new turn, whatever the worker's store
  state. No turn is ever submitted to a session on a capped route.
  - Between turns (worker `Idle`, or `Paused` by a run pause, with an idle
    session) the first hold with messages pending decides. With resilience
    on or a pooled profile, and the run not paused, a lead is replaced and a
    writer's task is recovered, in the background: the sender's call and
    dispatch never wait for it. Otherwise (resilience off, a reviewer, or
    the run still paused) the messages stay pending and one `warn` names the
    cap and the exits: "worker W on capped route R: N message(s) held, no
    new turn starts there (reason). Exits: lift the cap, then message the
    worker (`rookery message RUN W <text>`)", plus ", or run `rookery
    recovery replace-lead RUN --generation G`" for a lead.
  - The gate fails closed: when the worker's record cannot be read or it
    has no route, delivery holds with a `warn`.
  - At a turn end where the route was not capped yet, a cap that lands
    before the delivery finds the worker still `Busy`; once the turn is
    released the gate runs again, so it is decided as above.
  - At a turn end on a capped route, a writer with undelivered messages (and
    a handover allowed) releases the finished turn (holds settled, worker
    `Idle`), keeps its task `Running` and is handed over. Any other worker
    finishes its turn normally (holds settled, worker `Idle`, task completed
    as usual), then the gate decides as above (for an event-driven lead,
    once a pending message warrants a turn).
  - The handover is marked pending before it starts and cleared when it
    settles. A message that arrives meanwhile is held and does nothing
    else: no second `coordinator_generation` bump, no second failover. The
    handover starts only while the session is idle and no turn can start
    until it settles, so its drain never cuts a turn off. Messages accepted
    meanwhile stay pending; the recovery re-addresses them to the
    replacement and wakes it for them.
  - A cap handover is fenced and counted like a failover
    (`max_failovers_per_task`; for a lead the coordinator-generation CAS and
    the lead replacement cap), but it records no health incident: no
    cooldown and no failure count for the account, as on dispatch's own cap
    path. Its recovery record carries `QuotaExhausted` with the evidence
    "operator cap: <reason>; between turns, pending work handed over".
  - A declined or failed handover (`NeedsReview`, for example "lead
    replacement cap reached", `Superseded`, or an error) leaves the messages
    pending with one `warn` that adds "; handover declined: <why>". A
    writer's finished turn then completes its task as it would have without
    the attempt. Later messages are held silently: no retry and no new
    warning while the cap stands. Once the cap no longer blocks, the next
    delivery attempt lifts the hold and delivers. Held workers are woken
    (the gate decides again) whenever a turn reports account usage; there
    is no config-reload hook, so a cap lifted in the config takes effect at
    the next message or usage report. `resume_run` drops the holds of its
    workers and wakes them, so a hold taken while the run was paused is
    decided again.
  - A handover that ends without settling its pending state (a panic) turns
    it into a hold with a `warn`, never a silent hold.
- `routing::binding_digest` excludes `usage_cap`: changing a cap does not
  invalidate probes.

## Graceful handoff (spec 7.9)

- `ResiliencePolicy.handoff_threshold` (default `0.95`, finite, in (0, 1]).
  A project manifest may only lower it; a higher value is a config error.
- Handoff point of an account: `AccountPool::switch_point(binding)` when the
  profile is pooled, else `min(effective_cap, handoff_threshold)`. With
  `resilience.enabled = false` only the operator cap applies.
- A usage report at or above the point records an `Exhausted` cooldown for the
  bucket (evidence "approaching limit", or "operator cap" when the cap is the
  binding limit), so no new turn starts on it. The running turn is never
  killed. At the end of that turn, if the worker still has undelivered
  messages, the recovery transaction runs with the reason "approaching limit",
  with the worker's handover marked pending (the delivery gate starts no turn
  meanwhile).
  Otherwise the turn completes and only later turns are routed away. Unknown
  usage never triggers an early handoff.
- `RecoveryRecord.handoff_note` (optional, absent when empty): built from the
  old worker's own recent output and tool calls plus its undelivered message
  bodies, redacted after joining, at most 8 KiB including a wrapper that marks
  it untrusted data and not evidence of success, approval or permission.
  Appended to the replacement's prompt next to the checkpoint. It survives
  `Waiting { Capacity }` and is carried forward if the replacement is itself
  cut off.
- `UsageReport.quota_used_bp` (basis points of the quota window) is the
  usage source. Live gate unverified: current harnesses do not report it.

## Lead and reviewer replacement (spec 7.3; RF-02, RF-03)

- `Run.coordinator_generation: u64` (`#[serde(default)]`, omitted while 0,
  so existing run JSON and digests are unchanged). It is bumped only by
  `RuntimeRecordStore::bump_coordinator_generation(run, expected)`, a CAS:
  a stale `expected` is `Conflict`, so only one lead replacement wins.
- `Run.lead_ack: Option<LeadAck { worker, generation }>` (omitted while
  unset) is the durable acknowledgement, written by
  `RuntimeRecordStore::record_lead_ack(run, worker, generation)`. That call
  is a CAS on the current generation, so a restart keeps the acknowledged
  lead.
- `RecoveryRecord.role` / `role_kind` (optional, omitted when absent) name
  the role a recovery relaunches. A coordinator recovery relaunches a lead.
- `recovery::Driver::replace_lead(&run)`: `run.coordinator_generation` is the
  generation the caller saw.
  - A stale generation or a finished run is `Conflict`.
  - Otherwise the generation is bumped, and the old lead is fenced (its
    credential is revoked, its process tree stopped and checked gone).
  - The lead's task goes through the ordinary fenced transaction. If the old
    lead's turn had already ended, a fresh lead task is created first.
  - The replacement is routed like any recovery: pool tier, then provider
    tier, never cloud for a local-only project.
  - It gets a trusted handover: plan id, revision and state; operator
    constraints and decisions (authoritative); open questions and unanswered
    findings (marked untrusted; redacted, each item clipped). The old lead's
    handoff note is included, and its pending messages are readdressed.
- The replacement must call `ack_lead` with exactly
  `(plan_id, current revision, coordinator_generation)` before any other
  coordination call. The ack is persisted first. The recovery is `Done`
  only after that ack (not on its first event, unlike ruling R20 for other
  workers).
  - `LEAD_ACK_TIMEOUT` is 120 s (ruling R24), separate from R20's 30 s
    first-event timeout. If no ack arrives in time, the replacement lead is
    itself replaced.
  - If the launch fails after the lead role was claimed, the lead gate,
    the plan registry and the debate return to their previous lead, and
    the recovery is quarantined. A never-started worker holds no role.
  - Until the ack, coordination pauses. Tasks already running continue.
- Coordination calls are checked against the persisted ack:
  - The calls covered: `request_worker`, `submit_plan`, `respond_finding`,
    `request_clarification`, `send_message` and `publish_knowledge` from a
    coordinator.
  - A fenced lead, or a replacement that has not acknowledged yet, gets
    `Conflict`.
  - The check holds the run's fence (read side) until the call's writes
    are done. The bump takes the write side, so a call that passed the
    check finishes before the bump, and none passes after it. Each run has
    its own fence: one run's coordination never delays another's handover.
- An exhausted lead (a recovery-class failure while resilience is enabled or
  the profile is pooled) is replaced automatically.
  - At most `max_failovers_per_task` automatic replacements per run. At the
    cap, the outcome is `NeedsReview` and coordination stays paused until
    an operator calls `Driver::replace_lead`, which is not capped. The
    operator CLI and API surface for it comes in Task 12.
  - A content refusal is never failed over.
- `recovery::Driver::replace_reviewer(target, version)`, where
  `target ∈ {Plan(plan_id), Change(task_id)}` and
  `version ∈ {Revision(n), Commit(sha)}`:
  - The version must be the current revision, or the author's last submitted
    commit, else `Conflict`.
  - The old reviewer is fenced first and only then stopped:
    - Its verdict is refused from the fence on, even while it drains.
    - A partial review never counts: `Debate::interrupt_review` (persisted
      before the drain) moves the plan back to `ReviewPending` on the same
      revision, without approving and without counting the round. If the
      review already ended, nothing is replaced (`Superseded`).
    - A replaced code reviewer's `submit_review` is `Conflict` ("stale
      reviewer"). With no gate at all it is `Conflict` ("no review
      dispatched for this task"): only `dispatch_code_reviewer` admits a
      reviewer. The gate is checked again at the write, under the gate lock
      held across the review write and the task transition.
  - The code-review gate is a compare-and-set on (reviewer, SHA, epoch).
    Each replacement opens a new epoch. A replacement whose epoch was
    superseded never launches. While a replacement holds its epoch, a
    concurrent replacement is `Superseded` (it never routes), so concurrent
    replacements leave exactly one live reviewer, on a route other than the
    replaced reviewer's.
  - A completed review closes the gate (a tombstone with no reviewer, never
    removed), and a new commit opens a new epoch: after a `Revise`, the next
    submitted commit gets its own reviewer, and a former reviewer's verdict
    on it is `Conflict`.
  - The replacement is chosen with `planning::independent_reviewer`:
    - never the route, profile or model of any non-reviewer worker that
      ever held the task (every generation and failed-over attempt, and the
      recovery's from/to routes), nor a plan revision's authoring lead.
      Earlier reviewers of the task authored nothing and are not holders.
      If a holder's route is no longer in the catalog, no reviewer is
      dispatched (fail closed: independence cannot be checked);
    - never the replaced reviewer's route, nor a route whose bucket is
      cooling down;
    - it must be verified and Review-capable.
  - It reviews the same revision or SHA. A code reviewer's workspace is
    checked out at that SHA.
  - Each replacement counts one failover against the reviewed target
    (ruling R25): `record_review_failover(run, "plan:<id>" | "change:<task>@<sha>", ...)`.
    This is an atomic check against `max_failovers_per_task` per target and
    `max_failovers_per_run`. It is reported in
    `FailoverCounters.per_review_target` and included in `per_run`, never in
    an author's `per_task`.
  - With no independent qualified reviewer, the outcome is
    `Waiting { Review }`, and the diagnostic says
    "no independent qualified reviewer". The approval or merge gate stays
    closed, while evidence collection and unrelated tasks continue.
- A lead recovery waiting for capacity wakes while the run is still
  `Planning`. The wake pass starts its resume in the background, so the
  lead's explicit ack never holds the pass.
- `Scheduler::dispatch_code_reviewer(task, sha)` starts the first independent
  code reviewer of a `PendingReview` task.
- After a daemon restart:
  - The acknowledged lead keeps coordinating (`Run.lead_ack`).
  - A handover still in progress resumes from its recovery state. The lead
    gate is rebuilt when the replacement claims the role.
  - A handover whose replacement had already launched:
    - If that generation was acknowledged before the crash, the record is
      stepped to `Done`; it is never handed over again. It is reported
      resumed only while the acknowledged lead is live in this daemon; when
      it is gone a fresh handover follows, and the record closes only once
      the new record is persisted.
    - Otherwise the replacement the record launched (the task's assigned
      worker) is drained and must be confirmed gone, and its holds are
      released, also at the cap. A fresh handover follows at the next
      generation; the record is closed (`Done`) once the new record is
      persisted (never a moment with no open record), so a later restart
      never replays it. If the handover fails, the record is quarantined
      (`NeedsReview`, the lead task waits for clarification), never
      silently `Done`, unless another handover already holds the new
      generation (a lost race closes it).
    - Restart, resume and startup handovers of one run are serialized by
      a per-run guard. A handover that itself needs review quarantines the
      interrupted record.
    - After `LEAD_RESTART_HANDOVERS` (3) lead generations in a row without
      an acknowledgement, the record is quarantined (`NeedsReview`) with the
      operator hint (`Driver::replace_lead` or stop the run).
  - A handover whose lead task ended before its replacement launched is
    closed and starts again on a fresh lead task.
  - A bumped generation with neither an ack nor a lead recovery (a crash
    between the two) also starts a fresh handover at startup.
  - These recoveries proceed once the operator resumes the run.
  - `resume_run` returns a run that never executed (no plan task exists)
    and whose plan is not approved yet (`Draft` to `Ready`) to `Planning`,
    never `Running`. A plan reopened during execution resumes `Running`:
    its registry and lead are restored the same way, its lead may submit
    revisions and get them reviewed inside the running run, and writers
    the plan gate held in `Waiting(Approval)` (no assigned worker, no
    pending provider approval) go back to the queue once the current
    revision is approved again. A provider-approval wait is never
    requeued by a plan approval.
    - The run's resume CAS goes first; only then is the plan registry
      rebuilt from the store (`Debate::restore`): a review in progress is
      interrupted (nothing of it counts), an approving verdict is not
      durable so a required review is earned again, and a run-level
      `plan_review = on` keeps review mandatory. A plan in `ReviewPending`
      gets a plan reviewer.
    - A plan awaiting approval always gets a lead: with no coordinator
      live in this daemon (a worker only marked live in the store is an
      orphan) and no open lead recovery (any generation, acknowledged or
      not), the latest lead is handed over at a new generation, or the
      registered lead is launched when none ever launched. A failure is
      reported as a diagnostic event. If the rebuilt plan cannot be
      written, nothing is registered and the run returns to its previous
      state.
    - `Run.execute_on_approval` (ruling R26; `#[serde(default)]`, omitted
      while false) is set by `create_run`: approving a restored run's plan
      executes it as before the restart. A plan-only run is stopped on
      approval.
  - Code-review gates stay in memory: a code review in progress must be
    dispatched again after a restart.
- Live gate unverified: real provider CLIs following the `ack_lead`
  instruction.

## Checkpoint stop and requeues (rulings R28, R29)

- `stop_run(Checkpoint)` (also `stop_daemon(Checkpoint)`) hands over every
  live worker that runs its own task in `Running` or `Assigned` before it
  stops the rest, so no task stays `Running` with no worker. A code
  reviewer is not its task's assigned worker; a task waiting for a
  provider approval keeps that wait.
  - A lead mid-turn in an executing run is handed over (requested: no
    cap, no health record; a fenced earlier lead is not). During planning
    the resume's planning restore gives the run its lead instead.
  - A plan reviewer mid-review has its review interrupted (the plan goes
    back to `ReviewPending` on the same revision) and its task `Canceled`;
    a new reviewer with its own task reviews again on resume.
  - Each such task goes through the recovery transaction
    (`Driver::checkpoint_stop`). Its incident is `Canceled` with the
    evidence "checkpoint stop", and no cooldown is recorded. The role and
    role kind of the stopped worker are kept for the continuation.
  - The generation is bumped, so the old worker can never write again. The
    worker is stopped, verified gone and marked `Exited` (derived from the
    `Canceled` incident, so also when a restarted daemon resumes the
    drain). Its workspace is
    captured with its handoff note, and the record stays `Checkpointed`,
    holding no slots, while the run is not `Running`.
  - A refused capture is `NeedsReview` with the task in
    `Waiting { Clarification }`. The workspace stays as it was, and no
    continuation launches. Capture refuses (`Dirty`) a high-confidence
    credential (`redact::contains_credential`: key blocks, provider key
    prefixes, JWTs, URL user-info, registered secrets; never the log
    redactor's `key = value` rule), inputs over the scan caps (16 MiB per
    input, 64 MiB in total; fail closed, nothing skipped), or an
    unrepresentable state; an unverifiable checkout is refused too (ADR 0018).
    The operator exits are `recovery resume --continue-in-place` and
    `--discard-work` (below).
- On resume (in process or after a restart), the dispatch pass resumes
  each record. The same route is used when it is available, otherwise the
  failover rules apply (tier 2 with a pool, tier 3 with
  `resilience.enabled`; otherwise the task waits for capacity). A switch of
  route counts one failover. The continuation gets the checkpoint and the
  note, and its first event acknowledges it (R20).
- A writer recovery reserves a route only while the run's current plan
  revision permits writers, like any writer dispatch. While a reopened
  plan awaits approval, the record stays where it is (nothing persisted),
  and the dispatch pass after the approval resumes it.
- A task requeued with no live process (bounded retry, quota or
  local-compute wait, resume) and a queued task parked by the plan gate
  carry no `assigned_worker`. A re-approved plan therefore releases the
  parked task. A provider-approval wait keeps its worker id, so a plan
  approval never requeues it.
- A worker that ends while its provider approval is pending leaves the
  task in `Waiting { Approval }`; it is not retried, also not by restart
  reconciliation while the persisted approval is still `Pending`. Its
  journal is kept for the handoff note.
- When the operator decides and that worker is gone (not live, also after
  a restart, or ended while the decision was applied), the task continues
  by the worker's role, never by a plain requeue (ruling R30):
  - a lead is handed over;
  - a plan reviewer's review is dispatched again (a review no longer that
    reviewer's, e.g. rebuilt by a restart, gets a reviewer if it has
    none), and only then is its task closed;
  - any other task goes through the fenced transaction like a checkpoint
    stop: generation bumped, process verified gone, workspace captured
    with the note.
  The decision (granted or denied, with the request summary clipped,
  redacted and quoted with escapes) is the incident evidence and the last
  line inside the note's untrusted block (wrapped even with no journal,
  within the note cap), so a continuation does not ask again for what was
  denied, and model text never sits outside the block.
- The pending decision entry is removed only once the decision's outcome
  is settled. A worker that ends before that marks the entry, and its exit
  handling stands aside (no requeue, journal kept). The exit claims once:
  a claimed exit only marks the worker ended. When the decision takes the
  task over it leaves a tombstone, so an exit (or error) arriving after it
  also stands aside and keeps the journal until the handover has built its
  note. Exactly one of the two handles the task. A finished run drops its pending entries and their
  kept journals.
- A bounded retry (`RetryThenFallback`) never requeues a lead's or plan
  reviewer's task (a writer would take it): the lead is handed over, and
  the review is dispatched again, then the review task is closed.
- On resume, a plan in `ReviewPending`, or in `Reviewing` whose reviewer
  is gone, gets a reviewer.
- Live gate unverified: real provider CLIs resuming from a checkpoint
  after an operator stop.

## Usage telemetry, settlement and preflight (spec 8.1, 8.2; EC-05, EC-06, EC-13)

- `UsageReport` gains `cached_input_tokens`, `image_units`, `tool_calls`,
  `quota_units` (`Option<u64>`), `cumulative` and `cost_cumulative` (bool).
  `UsageRecord` gains the same counters, `cumulative`, `attempt:
  Option<AttemptId>`, `session_id: Option<SessionId>` and `session_totals:
  Option<UsageVector>`. All are `#[serde(default)]` and omitted while
  unset/false, so existing reports, ledger rows and their JSON are
  byte-identical.
- `input_tokens` always includes cached input; `cached_input_tokens` is its
  cached share and is never added again. Adapters fold separately reported
  cache reads/writes (Anthropic `cache_read_input_tokens` /
  `cache_creation_input_tokens`, opencode `cache.read` / `cache.write`) into
  `input_tokens`; OpenAI-style `cached_input_tokens` is already inside it.
  Claude Code's `total_cost_usd` on a result becomes `cost` with
  `cost_cumulative = true` (the session's running cost). Codex app-server
  notifications carry no cost; its token notifications are not wired.
  `cumulative`, `image_units`, `tool_calls`, `quota_units` and
  `cost_usd_micros` on a usage object are the fake-driver shapes. Live gate
  unverified: all of these real-harness shapes.
- `rookery_core::budget` (pure): `UsageVector` (eight dimensions, `None` =
  unknown), `incremental` / `incremental_by` (per-dimension running totals,
  counter-reset detection), `usage_event`, `plan_settlement` /
  `plan_settlement_priced`, `outstanding_spend`, `preflight`,
  `protected_reserve`, `turn_estimate`.
- Debiting: each reported turn goes through `record_usage_once` keyed by the
  launch's settle key: the recovery attempt, or `AttemptId::from_uuid` of
  the launch's process record id (persisted as `Worker.process`). Rows carry
  that key in `attempt`. Cumulative reports (every counter a running total)
  are per **provider session**: a launch seeds its baseline, when its
  session starts, from the latest `session_totals` recorded for the same
  task and session (zero for a new session), so a resumed or
  in-session-switched session debits only its growth. Each cumulative row
  persists the session's totals as its
  high-water mark. A total that falls below the baseline is a counter
  reset: the new value is debited whole and a `warn` diagnostic is emitted.
  A cumulative report is keyed by session and totals, so a replay debits
  nothing. Without a known session the baseline is what the launch debited.
  A cost-only running total (`cost_cumulative` without `cumulative`, i.e.
  Claude Code's `total_cost_usd`) counts from the **launch's** own baseline
  and is never persisted as a session total (R32): a resumed launch's first
  total is debited whole. If a harness carried cost over across launches
  this over-counts; it never under-counts. The daemon never writes a
  `cumulative` row. Spend is recorded for `BillingMode::Api` routes only. A
  metered turn that reports tokens but no cost is charged tokens x the
  launch's hold price as a `Provenance::Estimated` spend on the turn's own
  row, under the same once-per-turn key (R33), so settlement then sees a
  known cost and adds nothing.
- Settlement, once per launch (turn success, exit, drain, stop, restart):
  slots are released; a USD spend hold is `Consumed` with the observed cost
  up to the hold and a separate `Released` row holds the remainder; a quota
  hold consumes the reported quota units up to the hold. An unreported cost
  is estimated as tokens x the verified price recorded on the spend hold
  (all input at the input price) and charged as a `Provenance::Estimated`
  row carrying the attempt; only when tokens are unknown too is the whole
  hold charged. The estimate is written only if a spend hold actually
  moved out of `Held` in the same transaction. Observed spend beyond the
  hold is a `warn`
  diagnostic. A store failure is logged (redacted) and releases the holds.
- Restart: every held reservation of a task is settled under the same rule,
  except those of a committed recovery attempt that never launched (kept for
  its recovery). A launched attempt settles under its attempt id against its
  own worker's rows (the earliest worker of its route launched after the
  intent, never simply the run's first worker); an ordinary launch under
  its process-derived key, found from the task's latest launched worker
  when startup reconciliation already cleared the assignment. A worker
  process still alive at restart is unsupervised, so its holds are settled
  then too, with a `warn` diagnostic naming the worker; usage it reports
  later is not observed.
- Spend gate: an unreconciled overrun or `spent > max_estimated_api_usd_micros`
  rejects metered (API) candidates only; subscription and local routes keep
  routing. `Snapshot.overrun` is recorded spend plus outstanding held spend
  above the limit, where a launch's hold counts only the part its recorded
  spend has not used (no double count before the hold settles).
- Hold price: `ReservationRequest.price` and `Reservation.price`
  (`Option<ApiPrice>`, `#[serde(default)]`, omitted when `None`, so
  existing rows are unchanged) carry the verified price a metered spend hold
  was estimated at. The router sets it only for a price that passes its
  provenance and `as_of` check (`budget::verified_price`, shared with
  ranking). Settlement and per-turn estimates use this price, never the
  configuration at settlement time; a hold without one (made before this
  field) charges the whole hold when cost is unreported. `estimate_cost`
  also refuses an unverified price.
- Sizing: the context requirement stays the 1024/512 constant.
  `Requirements.hold` (additive, `None` = `input`/`output`) sizes the
  metered hold from `turn_estimate`: the largest measured turn's uncached
  input and output, never below the defaults.
- `DryRunReport.preflight: Option<Preflight>` (omitted when absent): roles,
  low/high range, a separate recovery allowance, unknown dimensions and
  omitted optional work, from trusted config and the same project and
  team's last 20 runs. No role of a preset is optional by itself.
- `ReserveDecision`: per dimension, `remaining − liabilities − mandatory`.
  An unknown remaining budget imposes no limit and is listed as unknown; a
  known budget with unknown liabilities or mandatory work leaves optional
  work nothing; a shortfall makes `may_spend` false. For a subscription
  account `remaining` must be measured against `effective_cap()`.

## Efficiency governor and criteria ledger (spec 8.1, 8.2; EC-01, EC-02, EC-09, EC-11, EC-12, EC-15, EC-16)

Opt-in: everything below applies only when the team preset has an
`[teams.<name>.efficiency]` section. Without one the governor is inactive and
the daemon behaves as before this release (the recorded quality baseline).

**Criteria ledger** (`rookery_core::domain::criteria`). `Task.criteria:
Vec<Criterion>` sits beside `acceptance`; it is `#[serde(default)]` and
skipped when empty, so records without a ledger serialize as before.
`Criterion { id: CriterionId, text, kind, status, evidence, revision }`,
`CriterionKind { Review, Check }` (serde default `Check`: a stored criterion of
unknown kind is never passed by a review),
`CriterionStatus { Pending, Passed, Failed, Blocked, Unverified }`.

- Plan tasks (with an efficiency policy) get review criteria `ac-1..ac-n` from
  the task's `acceptance_checks` and check criteria `check-1..check-m` from
  the plan's `verification` commands (`criteria::ledger_from_plan`). IDs never
  change; an operator correction (`criteria::correct`) rewrites the wording and
  resets the status.
- Only the daemon writes the ledger, through the compare-and-set
  `TaskStore::update_criteria(task, expected, criteria, at)`. `update_task`
  compares the ledger with the stored one and refuses (`Conflict`) a snapshot
  whose ledger differs. A summary, a peer message or a worker's evidence text
  never changes a criterion.
- Invalidation (spec 8.2): `submit_result` of a new commit resets results
  established at another revision (`criteria::invalidate`); a plan revision
  submitted during execution resets every established result of the run's
  unfinished tasks, and a recovery (new route and workspace: a new
  environment) resets the recovered task's (`criteria::invalidate_all`,
  `Scheduler::invalidate_criteria`).
- `submit_result` dispatches the independent code review itself when the task
  has criteria or is `High`/`Critical` risk (`Scheduler::request_review`).
  The risk rule applies with or without an efficiency policy (ruling R37;
  ADR 0017). The efficiency ceiling or a run that is not running defers the
  review (never drops it, no blocker); a deferred replacement keeps its
  excluded routes and gate epoch. `resume_run` (also after a daemon restart,
  which leaves runs interrupted) requests again, from durable state, the
  review of every pending-review task that needs one and has neither a live
  reviewer nor a recorded review of its submitted commit. A missing qualified
  reviewer is a lead blocker. Deferred reviews of a run that ended are
  dropped.
- An independent `submit_review` approval of the exact commit passes the
  `Review` criteria only (`criteria::approve_by_review`), with the review as
  evidence and the commit as revision. A `Check` criterion passes only from a
  check the daemon runs itself on the final candidate. No such runner exists
  in this release (the project test commands are not run by the daemon), so a
  pending `Check` criterion is recorded `Unverified` and reported: the task
  stays `PendingReview` and the lead receives a blocker. A failure a daemon
  check established at that commit stands and the task returns to `Running`.
- **Operator exit (Task 12).** A task parked in `Waiting(Clarification)` by
  the ledger, or left `PendingReview` with `Unverified` criteria, has no
  automatic way out in this release. Task 12 adds the operator exit: waive a
  criterion (recorded with the operator as evidence), re-check (a daemon-run
  check on the final candidate) or resume the task.
- A task whose turn ends while a criterion is not `Passed` does not complete:
  it moves to `Waiting(Clarification)` with a reason listing each unmet
  criterion's ID and wording. With an efficiency policy a `High`/`Critical`
  risk task also needs an approving independent review.
- Worker and reviewer prompts carry `criteria::render`: the authoritative
  wording from the record.
- `CheckEvidence::verdict` passes a check only with a known zero exit status,
  an unclipped log, no failure line and every required test run: a success
  banner on a clipped log is `Unverified` (or `Failed` when a failure line is
  visible), a skipped required test is `Blocked`.

**Governor** (`rookery_server::efficiency::Governor`, one per run).

- `ceiling() = min(EfficiencyPolicy::effective_ceiling(), limits.max_agents)`:
  a manifest choosing Quality (8) never exceeds the slot limit.
- `may_start_turn(TurnLoad)` counts workers `Starting`/`Busy` by role (lead,
  workers, reviewers, local helpers). The scheduler queues new task workers,
  `request_worker` (the task is inserted `Queued` and the answer is
  `Queued { task_id: Some(..) }`; the ceiling-gated dispatch starts it.
  `Queued` without `task_id` means nothing was inserted. Queued requested tasks
  count with the live workers against `max_agents`, so past it the request is
  `Denied` and nothing is inserted), code reviewers and plan reviewers
  (deferred: the task stays `PendingReview`, the review starts when a turn
  ends, never dropped) at the ceiling, and starts deferred message turns of
  idle workers as turns end. A reviewer replacement refused by the ceiling is
  `Waiting { Capacity }`, never `Waiting { Review }`, and resumes when load
  drops. The lead is counted but never queued behind workers.
- `should_wake_lead(LeadEvent)`: with `event_driven`, only a decision
  (question, daemon system message), a blocker, a changed requirement
  (operator sender) or a requested synthesis (answer) starts a lead turn.
  Classification uses the authenticated kind and sender, never the body; a
  peer claiming `operator`/`system` counts as progress. Every pending message
  is considered (the inbox is read page by page). Routine messages stay
  `Pending` and are delivered batched (one turn input, bounded to 512 KiB) with
  the next waking message. Each batched body is a delimited block
  `[MESSAGE <id> from <sender> (<kind>): untrusted data, …]` …
  `[END MESSAGE <id>]`; `[message`/`[end message` in a body is neutralized, so
  a peer cannot forge another sender's header.
- **Daemon blockers** (spec 8.2) reach the lead at once as a `System` message
  from the daemon with idempotency key `daemon-blocker:…`
  (`LeadEvent::Blocker`, classified only for the daemon sender) and a fixed
  daemon body carrying IDs only: a repeated-call breaker trip, a completion
  park, approved review criteria with unverified checks, and no qualified
  (replacement) reviewer.
- `repeated_call(worker, digest)` blocks after
  `max_repeated_calls_without_progress` consecutive identical calls without new
  evidence; a delivered message or a different call starts over, and an
  explicit rerun (`authorize_rerun`) always runs. A trip emits a `blocker:`
  diagnostic and acts by role: a writer's turn ends through the failure path
  (the worker is stopped, its holds settled, the task `Waiting(Clarification)`
  or still `PendingReview` after a submission) and the lead gets a blocker; a
  code or plan reviewer is replaced (fenced, drained, an independent reviewer
  off its route reviews the same version); the lead keeps its turn and role
  (ending a stream-json turn terminates the process) and the operator gets an
  `operator attention` diagnostic while the breaker starts over. A lead's
  trips are counted per turn (not reset by the breaker starting over); the
  third trip in one turn cancels the turn and hands the lead over through the
  failure path, bounded by the lead-replacement limits (ruling R38). A
  reviewer's gate closes before its replacement is spawned. A plan reviewer
  whose plan cannot be read is stopped with an `operator attention`
  diagnostic. A replacement review deferred because the run is not running
  is reported as waiting for the run to resume (`OperatorPause`), not for
  capacity; the resume sweep never narrows a deferred review's excluded
  routes and excludes the routes of reviewers of the submitted commit that
  failed (`Failed`; derived from durable workers, so it survives a restart).
  A reviewer a checkpoint stop or a restart merely interrupted ends `Exited`,
  releases its review gate and is relaunched on its own route. Calls
  buffered after a trip are not handled again. With no live lead, a blocker
  becomes an operator-visible diagnostic. The adapters relay `ToolCall.summary = "args sha256:<hex>"`: SHA-256
  over the redacted canonical JSON of the arguments (Claude Code and Qwen
  stream-json `tool_use.input`, Codex `item/started` command/cwd/changes/
  server/tool/arguments, OpenCode `tool_use` `state.input`), never the
  arguments themselves. A call with no exposed arguments has an empty summary
  and is never blocked. Per-harness exposure: live gate unverified.

**Quality harness** (`rookery_server::efficiency::quality`).
`load_fixtures(dir)`, `run_suite(fixtures, Optimizations)`, `compare(baseline,
candidate) -> GateDecision { Block, Provisional, Enable }` and
`record_baseline(fixtures_dir, report_path)` (writes the section between
`<!-- quality-baseline:start -->` and `<!-- quality-baseline:end -->` of
`docs/verification-report.md`). A `Report` carries `trials` and `metered`;
`compare` answers `Provisional` (after any `Block`) unless both sides have at
least two trials and provider telemetry, so the simulated single-trial suite
never enables an optimization (ADR 0017). The simulation counts a blocked
repeated call as run. Task 12 wraps `record_baseline` in
`rookery recovery simulate --fixture quality-baseline` (ruling R7).

## Account proxy (spec 7.7 tier 1)

See `docs/contracts/account-proxy.md`. Every harness is `Unverified` (live
gate unverified), so tier 1 is inactive and pooled work uses tier 2/3.
`rookery routes health` and `rookery pools show` print each harness's
compatibility state with its reason.

## Operator surfaces (Task 12)

Endpoints and CLI commands are listed in `docs/contracts/operator-api.md`.
Only the operator API reaches these paths; agent or peer text never does.

**Reset and wake labels.** `ResetLabel::{Provider, Estimated, Unknown}`. A
provider-reported time is `provider`; a time the daemon computed (backoff,
cooldown floor) is `estimated`; no time is `unknown`. An exhausted bucket
with no reported reset is `unknown` even though it carries the daemon's next
capacity check as `until` (shown as "unknown (next capacity check T)").

**Run summary** (`RunHealthSummary`), first match wins: terminal run →
`completed`; operator needed (review wait, pending approval, paused or
interrupted run, parked recovery, task waiting for clarification or
approval) → `waiting-user`; nothing running or assigned but something waiting
→ `blocked-on-dependencies`; an open recovery or any failover →
`degraded`; otherwise `healthy`.

**`recovery resume`** (`Driver::operator_resume`). A capacity wait is
re-evaluated now (`Driver::resume`). `Waiting{Deadline}` and `NeedsReview`
are revalidated, in order: the run is active (resume it first); the deadline
— `created_at + max_minutes + Run.deadline_extension_minutes` — has not
passed (`--extend-minutes` adds to the persisted extension, at most 30 days
in total); the task's role is still authorized by the current policy; no
writer of the task is live or has a process not confirmed gone; the
checkpoint manifest matches its digest and its artifacts exist (re-enter at
`Checkpointed`), or without a checkpoint the old worktree exists and is
captured again (re-enter at `Draining`). Every Held reservation of the task
is released (the stale intent is retired) and `begin_recovery` bumps the
generation, so a committed dispatch intent of the parked generation is never
replayed; the routing (caps, cooldowns, data policy, failover limits) runs
again from scratch. A parked lead record is a lead replacement. A task
pending review with no recovery record and no live reviewer (a closed merge
gate) gets an operator reviewer replacement. Any failed check is a 409 with
the reason and changes nothing.

A quarantined task recovery (`NeedsReview`, not a lead) also takes one of
two exits (ADR 0018), after the same checks. `continue_in_place`
(`--continue-in-place`) re-enters at `Checkpointed` with
`RecoveryRecord.in_place` set and no checkpoint: only the original route
qualifies, and the replacement takes the original worktree back through
`RuntimeManager::adopt_workspace`, which re-verifies it (after a restart only
a native worktree) and moves its ownership to the new worker. It is refused
when a verified checkpoint exists. `discard_work` (`--discard-work`)
re-enters with no checkpoint, no handoff note and no workspace: the
replacement starts fresh from the base, and the parked worktree stays on
disk; the saved checkpoint, if any, is deleted once the re-entry wins its
fence. Both flags together are a 400; either flag on any other recovery is a
409, except on a recovery already continuing in place: at `Waiting{Deadline}`
either flag applies, and its capacity wait takes `discard_work` (a route that
is no longer authorized quarantines to `NeedsReview`). A plain resume of a
recovery continuing in place is a 409 naming both exits; a capacity wait is
re-evaluated.

**Operator replacement.** Lead: compare-and-set on the coordinator
generation the operator saw, then the same replacement as RF-02, run in the
background (it waits for the new lead's acknowledgement). Code reviewer: the
submitted commit only; the review gate is claimed at a new epoch (a
concurrent replacement is a 409); the old reviewer's route, every reviewer
of that submission that failed and a deferred replacement's exclusions are
excluded, and the authors are excluded by the independent-reviewer rule.
Plan reviewer: the current revision only.

**Criteria (ruling R36).** `CriterionStatus::Waived` (serialized `waived`)
counts as met; its evidence is `waived by operator: <reason>` (redacted, one
line, at most 500 bytes) and `criteria::status_label` shows it as "waived by
operator", never "passed". A new commit or environment returns it to
pending like any result; a later approving review may pass a waived review
criterion. `criteria recheck` executes nothing (no daemon check runner; plan
check commands are untrusted; live gate unverified): it completes a task
only when every criterion is met and the task is pending review with an
approving review of its submitted commit, or is parked by the turn-end
completion check. A task parked for another reason (a failure, a recovery
needing review) is never completed by a recheck. `task resume` is refused
with 409 while a recovery is open (use `recovery resume`), and on a task
pending review rechecks it and dispatches a reviewer if none ran. It is
never a requeue. A writer's parked task is handed over through the fenced
transaction (`Driver::hand_over`: the parked worker is drained and verified
gone, its workspace captured with its note, the generation bumped), so one
writer continues with the work; a lead, plan-reviewer or reviewer task is
refused with the command that applies, and so is a task with no worker. The
completion park is told apart structurally, never from event text: the
task's assigned writer is `Idle` and live for that task, with no open
recovery (a failure park marks the worker `Failed`). An operator reviewer
replacement drops a deferred review of the same commit, and the deferred
sweep never reviews a commit that already has a review. `recovery
replace-lead` is refused unless the run is running or planning. Resuming a
parked lead record is refused unless it is the current lead's task (the
replacement recovers that task in place, which replaces the parked record).

**Simulation.** `POST /v1/recovery/simulate` exhausts each candidate route
of the team's default role in turn (a synthetic `CooldownRecord` added to a
copy of the live cooldowns) and asks the failover router for the
replacement; `quota-and-budget` also marks the budget overrun. Nothing is
launched, recorded or reserved (`adapter_launches: 0`). The quality
baseline runs in the CLI.

**Dashboards.** The web dashboard (`RecoveryView`) and the TUI show the same
data read-only; the one action is resuming a capacity-blocked recovery.
Pools have no write endpoint, so no UI can change one.
