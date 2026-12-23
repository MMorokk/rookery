# Troubleshooting

Start with these three commands. They answer most questions:

```sh
rookery doctor                  # environment, tools, config files, daemon health
rookery status RUN_ID           # what each task and agent is doing, and what is waiting on you
rookery recovery status RUN_ID  # anything parked, and why
```

Then `rookery logs RUN_ID` for the event history, and `rookery routes health` for account and route problems.

## The daemon won't start, or the CLI can't reach it

- **Is it running?** Run `rookery daemon status`. Make sure the CLI and the daemon use the same state directory: `--state-dir` or `ROOKERY_STATE_DIR` must match the session that started it.
- **Is something misconfigured?** `rookery doctor` checks the config files and tools. A workspace manifest that asks for more than the machine config allows is rejected, and the error names what it asked for.
- **Is the address wrong?** The daemon binds loopback only. `--endpoint` and `ROOKERY_DAEMON_BIND` must be a `127.0.0.1:port` style address, and never contain a token.

## A run is stuck in planning

- **The planner is asking you something.** Run `rookery plan show PLAN_ID` and answer any open question with `rookery plan answer`.
- **The plan is waiting for approval.** Approve an exact revision with `rookery plan approve PLAN_ID --revision N`.
- **No route qualifies for the planner,** for example because every allowed account is capped or cooling down. The log says "planning worker queued: … no qualified assignment" and names the reason. Free up a route: wait for its reset, or lift a cap and restart the daemon. Then pause and resume the run.

## A task is waiting on quota

Run `rookery routes health`. Each route shows its cooldown and reset time, where known.

- **Resilience is off:** the task waits until the account recovers. Turn resilience on, or add another allowed route, to let it move.
- **Resilience is on:** see whether `rookery recovery status RUN_ID` shows it waiting for capacity, and until when. When the deadline passes, the task parks. Resume it with `rookery recovery resume RUN_ID TASK_ID --extend-minutes N`.

## An account with a usage cap is never used

That is expected today. No supported CLI reports usage, so a cap without `allow_unknown_usage = true` blocks the account completely. See [usage caps](04-resilience-and-accounts.md#usage-caps-keep-some-quota-for-yourself).

An agent on a capped account holds its messages and logs a warning naming the cap. To get it moving, do either of these:

- lift or remove the cap, restart the daemon, and then send the agent a message or resume the run;
- replace it: `rookery recovery replace-lead RUN_ID --generation N`, or let resilience or a pool hand it over.

## A task is quarantined after a stop

A graceful stop checkpoints each agent's work. Before saving, rookery scans that work for credential shapes: private keys, provider API keys, JWTs, and passwords embedded in URLs. If it finds one, or the work is too large to scan safely, the task is quarantined instead of saved. `rookery recovery status` shows it as needing review.

1. **Look at the agent's worktree** and decide whether it really contains a secret. Common test values such as `postgres://postgres:postgres@localhost` can trigger it.
2. Then pick one:

   ```sh
   rookery recovery resume RUN_ID TASK_ID --continue-in-place   # relaunch on the same worktree; nothing is saved as a checkpoint
   rookery recovery resume RUN_ID TASK_ID --discard-work        # start fresh from the run's base
   ```

   `--discard-work` permanently deletes the task's saved checkpoint, if there is one. The parked worktree itself stays on disk.

If a real secret got into an agent's worktree, remove it there, and rotate the credential with its provider.

## A task waits for review or clarification

- `rookery status RUN_ID` shows what it is waiting for.
- **A reviewer died or is stuck:** run `rookery recovery replace-reviewer RUN_ID TASK_ID`.
- **A check can't pass for reasons outside the task:** run `rookery criteria waive TASK_ID CRITERION --reason "…"`, then `rookery criteria recheck TASK_ID`.
- **The task is parked waiting for clarification:** answer the agent with `rookery message`, then `rookery task resume TASK_ID`. A resume hands the work to a fresh agent, which carries the existing work over.

## "Refused" or 409 answers from recovery commands

Recovery commands check the current state before they act, so a 409 usually means something changed since you looked. Common cases:

- **The coordinator generation moved.** Run `rookery recovery status` again and use the new `--generation`.
- **Another recovery is already running for that task.** Wait a moment and retry.
- **The task continues in place.** A plain resume then refuses and tells you to choose `--continue-in-place` or `--discard-work`.

The message always says which.

## Spend looks higher than expected

```sh
rookery usage RUN_ID --by task
rookery usage RUN_ID --by route
```

A turn that reports no cost is charged an **estimate**: tokens times the route's verified price, or the amount reserved for it. Estimates are marked as such. When spend, recorded plus still reserved, passes the project's API limit, metered routes are blocked; subscription and local routes keep working.

## Reporting a problem

Include `rookery --json status RUN_ID` and the relevant part of `rookery logs RUN_ID`. Both are redacted, but read them once before you share them.
