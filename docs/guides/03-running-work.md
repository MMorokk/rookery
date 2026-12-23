# Running work

This guide follows a piece of work from goal to merged result: dry run, planning, running, watching, steering, stopping and cleaning up. Start the daemon first with `rookery daemon start`.

## 1. Dry run

Before spending anything, see what rookery would do:

```sh
rookery run --project demo --team adaptive --goal "Add rate limiting to the API" --dry-run
```

The dry run shows each role's profile and route, the policy that applies, any warnings, and a preflight estimate of usage. It never calls a model.

## 2. Plan first (recommended for anything non-trivial)

A plan is a versioned document that a planner agent writes from your goal. You review it, answer its questions and approve one exact revision. Only then does any agent write code.

```sh
rookery plan create --project demo --team adaptive \
  --goal-file goal.md \
  --constraint "Do not change the public API" \
  --plan-review auto            # off | on | auto
rookery plan show PLAN_ID     # revisions, reviewer findings, open questions, decisions
```

- **Questions.** When the planner needs something from you, it asks. Answer with:

  ```sh
  rookery plan answer PLAN_ID QUESTION_ID "Use the existing Redis instance"
  ```

- **Independent review.** With `--plan-review on`, or `auto` for complex goals, a second agent on a different model reviews the plan before you approve it. You can also ask for one at any time with `rookery plan review PLAN_ID`.
- **Approval.** Approval names an exact revision, so nobody can change the plan under you:

  ```sh
  rookery plan approve PLAN_ID --revision 3
  rookery run --project demo --team adaptive --plan PLAN_ID
  ```

The project's `plan_approval` setting decides how much needs your sign-off. `manual` means every plan; `risk-based` means only plans above a risk threshold.

## 3. Run directly

For small, clear goals you can skip planning:

```sh
rookery run --project demo --team adaptive --goal "Fix the typo in README.md"
rookery run --project demo --profile codex-lab --goal "…"     # one profile, no team
```

`run` prints a run ID. Every command below takes it.

## 4. Watch

```sh
rookery status RUN_ID            # tasks, agents, approvals, questions, overall health
rookery logs RUN_ID --limit 50   # redacted event log; --agent ID to filter, --after N to page
rookery attach RUN_ID AGENT_ID   # follow one agent's live event stream (read-only)
rookery usage RUN_ID --by task   # spend and token use; also --by route | phase | account
rookery decisions list RUN_ID    # recorded decisions, such as routing and escalations
rookery routing explain RUN_ID TASK_ID   # why a task went to the model it did
rookery dashboard --web          # all of the above in a browser
```

Logs and event streams pass through redaction, so credentials and tokens are scrubbed before they reach you.

## 5. Steer

**Talk to an agent.** The lead (coordinator) receives your message on its next turn:

```sh
rookery message RUN_ID AGENT_ID "Prioritise the database migration; skip the UI polish"
```

Your message is delivered as data, not as a command the agent must obey. The daemon's policy still decides what the agent may do.

**Approvals and questions** appear in `rookery status` and the dashboard. Agents stop and wait for you when they need a decision.

**How work gets checked.** Every task has acceptance criteria:

- **Review** criteria are met by an independent reviewer agent.
- **Check** criteria are met by evidence, such as tests passing.
- High and Critical tasks always get an independent code review.

When a criterion can't be met automatically:

```sh
rookery criteria waive TASK_ID check-1 --reason "Flaky upstream test, tracked in #42"
rookery criteria recheck TASK_ID        # re-evaluate against the daemon's evidence
rookery task resume TASK_ID             # restart a task that is waiting for clarification or a review
```

A waiver is recorded and shown as "waived by operator".

## 6. Pause, resume, stop

```sh
rookery pause RUN_ID       # running turns are cancelled; agents wait
rookery resume RUN_ID
rookery stop RUN_ID        # default --mode checkpoint
rookery stop RUN_ID --mode stop-workers
```

- **`checkpoint`** (the default) is the graceful stop. Each writing agent's work is saved as a checkpoint with a handoff note, and `rookery resume` later continues from there. `rookery daemon stop` does the same for every run.
- **`stop-workers`** terminates the agents and cancels the run. Their uncommitted changes are kept as patches.

A checkpoint is scanned for credentials before it is saved. If it contains something that looks like a real key, or is too large to scan, the task is quarantined rather than saved. See [Troubleshooting](05-troubleshooting.md#a-task-is-quarantined-after-a-stop) for the two ways out.

## 7. Results and cleanup

Each agent works on its own Git branch in its own checkout. Review the results there, then merge them yourself. Rookery does not push unless the project explicitly allows it.

When you're done with a run:

```sh
rookery cleanup RUN_ID
```

Cleanup removes finished worker checkouts but keeps any checkout with uncommitted changes, as a patch. Check the retained patches before you delete anything by hand.
