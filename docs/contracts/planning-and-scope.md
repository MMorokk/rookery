# Planning and defensive authorization

## Planning

Create a `planning::Debate` with the authorized lead, non-waivable review
requirement, and separate review allowance. Supply the trusted basis from the
operator request, repository baseline, scope and effective policy. The planner
only provides a strict `SubmitPlanRequest`. Validate its output with
`planner_output`. Reassess risk independently with `classify_risk` on every
new revision. A model-supplied low risk label cannot enable auto-approval.

Use the common router to qualify and rank review routes under the current
budget and data policy. `independent_reviewer` narrows that list to a distinct
model and profile. If none is eligible, wait for the operator. Reserve worker
and spending capacity before calling `begin`. Provide the returned review input
only to the assigned read-only reviewer. Its MCP surface is limited to
`ReviewerAction` with authenticated worker, plan and revision checks. Parse
reviewer JSON with the worker DTO. Bind the plan ID via the assignment.
Never launch a project command based on the contents of either prompt.

Persist the debate checkpoint and its associated records together. Reload it
only from trusted local state. Even a failed `finish` can consume a round and
return the plan to pending review. Persist that state on timeout, cancellation,
overrun and malformed responses. Supply observed spend separately from reserved
estimates. Round and wall-time caps span the revision series. At the cap return
unresolved blocking disagreements to the operator. Only optional review may be
waived and only without pending blockers. Cancel the series on rejection.

Recheck the current basis and stored approval using `check_writer` before
each dispatch. This grants no tool, network or deployment authorization.
Independent code review remains a separate gate against the resulting commit.

## Defensive scope

Only the authenticated operator can create, revise, approve or revoke scope.
Import as a fresh draft. Reload the latest local revision using `Scope::restore`.
A saved approval is valid only for the exact ID, revision and digest. On any
change pause affected work, stop affected runtimes, preserve redacted evidence
and invalidate stale plan approvals. Recheck the latest state for each action
including peer transfers. Resolve exact canonical names before `Scope::allows`.
Require actual runtime isolation and network enforcement independently.

Specialist evidence is account, harness, model, billing and time specific.
Apply `choose` only to already-qualified routes. On an outage, require a
checkpoint, exhaustion of bounded retry and a separately permitted independent
local route. A refusal stops the task across every channel, including peers.
An unclear denial pauses for clarification. Never transform or replay denied
requests. New permitted work requires a separate normal authorization.
