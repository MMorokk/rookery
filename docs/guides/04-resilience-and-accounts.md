# Resilience, account pools and usage caps

What happens when an account runs out of quota, a provider fails, or you want to keep part of your limits for yourself. The full rules are in [the resilience contract](../contracts/resilience.md).

> **Live status.** These features are tested against fake providers. Behaviour against a real provider quota, two real accounts of one provider, or the account proxy against a real API has **not** been verified yet. See [the verification report](../verification-report.md).

## Resilience: off by default

With `resilience.enabled = false` (the default), a quota or provider failure **pauses** the task, and nothing falls back to another account or model.

To turn it on for a project, edit the **machine** config:

```toml
[projects.demo.resilience]
enabled = true
max_failovers_per_task = 2      # defaults shown
max_failovers_per_run = 8
max_transient_retries = 2
```

With resilience on, a failed route is handled in this order:

1. **Transient errors**, such as a network blip or a failed launch, are retried a few times with backoff.
2. The task is **checkpointed**, then continued on the next account in the same **pool**, on the same model.
3. Otherwise it moves to the **closest qualified route**: another model or provider the project allows.
4. Otherwise it **waits**, visibly, for capacity to return, up to a deadline.

Some things never fail over:

- A **content refusal** is never retried or moved to another model.
- A **local-only** project never leaves its local routes.
- A **strictly pinned** role never switches.

Agents are never cut off mid-turn. A handover happens at the end of a turn or at a checkpoint, and the new agent gets the checkpoint plus a handoff note.

**Watch out:** if a project's workspace manifest has its own `[projects.NAME.resilience]` section, that section does **not** inherit the machine values. Every field it leaves out takes its default, including `enabled = false`. Either leave the section out of the manifest, or restate `enabled = true` and any values you changed.

### Some things apply even with resilience off

- **Stops are graceful.** A stop with `--mode checkpoint` checkpoints and hands work over (see [Running work](03-running-work.md#6-pause-resume-stop)).
- **High and Critical tasks** get an automatic independent review.
- **Metered spend** without a reported cost is charged an estimate. Spend over the project's API limit blocks API routes.
- **Usage caps and configured pools** behave as described below.

## Account pools

A pool groups two or more accounts of **one** provider, so work can continue on the next account when one runs out. Pools exist only if you define them in the machine config:

```toml
[account_pools.claude-main]
provider = "claude"
members = ["claude-lab", "claude-lab-2"]   # priority order; each profile is in at most one pool
switch_threshold = 0.98
in_session = true
terms_acknowledged = true                  # only after checking the provider's terms allow it
```

Only set `terms_acknowledged = true` after checking that the provider's terms allow pooling these accounts.

There are two ways work moves between pooled accounts:

| Tier | How it works | Status |
|---|---|---|
| **Route switch** (tier 2) | At a checkpoint, the task continues on the next member's route with a new session. | **Active.** |
| **In-session switch** (tier 1) | A local proxy swaps the account under a running session, with no restart. | **Dormant.** No harness is verified as proxy-compatible, so this does nothing yet. |

```sh
rookery pools show       # members, order, thresholds, per-member state (never credentials)
rookery routes health    # each route's cooldown, reset time, cap and proxy compatibility
```

## Usage caps: keep some quota for yourself

A cap stops rookery from using more than a fraction of an account:

```toml
[bindings.claude-lab]
# …
usage_cap = { max_fraction = 0.9 }   # leave 10% of this account for yourself
```

A capped account is never used for a new automatic turn. That covers new tasks, recoveries, reviewers, the planner, and agents already running on it:

- **With resilience on, or a pool configured:** an agent whose account becomes capped finishes its current turn, then hands its work to an uncapped account.
- **With resilience off:** the agent holds its incoming messages, and rookery logs one warning that names the cap and how to get out.

> **Important limitation:** none of the provider CLIs rookery supports (Claude Code, Codex, Qwen Code, opencode) report account usage. So, today:
> - **Without** `allow_unknown_usage`, a capped account is treated as at its cap, so it is **not used at all**.
> - **With** `allow_unknown_usage = true`, the account is used, but the cap is **never enforced**.
>
> The daemon warns about this at startup, and `rookery routes health` marks the cap as unenforceable. A workspace manifest can never raise a cap.

Caps are read from the machine config when the daemon starts, so restart the daemon after changing one.

## Seeing and steering recovery

```sh
rookery recovery status RUN_ID    # recovery state, waits, coordinator generation, run summary
rookery usage RUN_ID --by account
```

A run's summary is one of: `healthy`, `degraded`, `blocked-on-dependencies`, `waiting-user` or `completed`.

When recovery parks a task, because of a deadline, a review it is waiting for, or something that needs your review, resume it:

```sh
rookery recovery resume RUN_ID TASK_ID
rookery recovery resume RUN_ID TASK_ID --extend-minutes 30    # also extend the run deadline
```

Resume checks everything again before relaunching: no other agent is still writing, and the checkpoint is intact.

**Replacing agents by hand:**

```sh
rookery recovery replace-lead RUN_ID --generation N            # N from `recovery status`
rookery recovery replace-reviewer RUN_ID TASK_ID
rookery recovery replace-plan-reviewer PLAN_ID --revision N
```

`--generation` guards against a race: if the lead has already changed since you looked, the command is refused instead of replacing the wrong one.

**Rehearsing failures without spending anything:**

```sh
rookery recovery simulate --fixture quota-exhaustion --project demo --team adaptive
rookery recovery simulate --fixture quota-and-budget --project demo --team adaptive
```
