# 0018. Checkpoint capture uses a high-confidence credential detector, with operator exits

Status: Accepted (final-review ruling on C1; amends rulings R17 and R18)

## Context

Rulings R17 and R18 made checkpoint capture fail closed on any content that
`rookery_core::redact::redact` would change: staged and unstaged diffs,
untracked files, symlink targets and every commit since base (content,
message, author and committer). `redact` is the log redactor (ADR 0007). It
over-matches on purpose: masking a harmless `max_tokens: 1024` in a log line
costs nothing. As a blocking gate the same over-matching is a defect. Its
generic `key[:=]value` rule matches `max_tokens: 1024,`,
`let token = parse(x);` and `password_hash: String,`, which is most
LLM-related code.

Since ruling R28, every checkpoint stop (the default `rookery daemon stop`)
hands each live writer over through this gate, with resilience on or off. A
routine graceful stop therefore quarantined ordinary work. The only way out
was to cancel the task: `recovery resume` captured again and quarantined
again. The scan also ran on a tokio worker, with no bound on the bytes it
read (Task 6 deferred items).

## Decision

1. **A dedicated detector.** Capture refuses content for which
   `rookery_core::redact::contains_credential` is true. It is an additive
   rookery-core item and matches only high-confidence shapes:
   - a PEM `PRIVATE KEY` header followed by a key body;
   - known provider key prefixes (`sk-…`, `ghp_`/`gho_`/`ghu_`/`ghs_`/`ghr_`,
     `github_pat_`, `AKIA…`, `xox?-`, `AIza…`, `ya29.`); prefixes with an
     open alphabet must contain a digit;
   - JWTs (`eyJ….….…`);
   - URL user-info with a literal password (`scheme://user:pass@`, but not
     a templated `${VAR}`, `{}` or `<…>`);
   - every value registered with `register_secret` (operator token, worker
     and pool credentials).

   The generic `key = value` heuristic is gone from the gate. `redact` is
   unchanged and remains the rule for logs, events, the database and
   exports. Invalid UTF-8 is still scanned lossily, and `--text` renders are
   still used so repository attributes cannot hide content (R18).
2. **Bounded, off the async workers, fail closed.** The scan runs in
   `spawn_blocking`. Each scanned input (a file, a rendered diff, the
   committed history) is capped at 16 MiB and all inputs together at 64 MiB
   (`CheckpointScanLimits`; Git output is read through a capped pipe and the
   command is killed past the cap). Over a cap, the capture fails closed:
   `Dirty`, "checkpoint scan limit exceeded", and the task is quarantined
   with that reason. Nothing is ever skipped unscanned. The history scan uses
   `--irreversible-delete`: deleted content is either in base, which is never
   bundled, or was added in the range, where it is scanned.
3. **Operator exits for a true positive.** A quarantined task recovery
   (`NeedsReview`) accepts:
   - `rookery recovery resume RUN TASK --continue-in-place`: relaunch on the
     task's original worktree without capturing a checkpoint. The recovery
     re-enters at a new fence generation, behind every `recovery resume`
     check. Only the original route qualifies; if it is unavailable, the
     recovery waits for it. The runtime re-verifies the worktree before it
     transfers ownership to the new worker (`RuntimeManager::adopt_workspace`,
     an additive default method). After a daemon restart this works only for
     native worktrees: the slot is re-registered from disk only if its
     directories are the ones `provision` lays out, its git common directory
     is the project repository's, it is on its recorded branch and it
     descends from base. Nothing of the work is persisted.
   - `--discard-work`: relaunch fresh from the run's base. **The task's
     saved checkpoint, if any, is deleted irreversibly** once the fenced
     re-entry succeeds (never before: a resume that loses the race deletes
     nothing). The parked worktree stays on disk, untouched, and the old
     handoff note is dropped.

   The flags are mutually exclusive. They are refused for a lead handover
   and for any recovery that is not quarantined, except one already
   continuing in place: parked at its deadline (its only route stayed
   blocked) it takes either flag (with `--extend-minutes`), and its capacity
   wait takes `--discard-work`. (A route that is no longer authorized
   quarantines to needs review, where both flags apply anyway.) A
   plain `recovery resume` of a recovery continuing in place is refused
   (409 naming both exits): it would capture a checkpoint next to the
   adopted worktree. A capacity wait is simply re-evaluated. The scheduler
   also fails closed if a launch ever carries both a worktree to adopt and a
   checkpoint to restore, and never runs a destructive cleanup on an adopted
   worktree.

## Consequences

- A credential shape the narrow detector misses can now enter a checkpoint
  artifact. Artifacts are local, 0600, under the daemon state directory, and
  are never sent upstream by themselves. This is the accepted cost.
- Untracked files between 16 and 64 MiB, which were captured before, now
  quarantine with the scan-limit reason. Use `--continue-in-place` for them.
- `--continue-in-place` hands the operator-reviewed content to a worker of
  the same route. That is an operator decision, never an agent's: only the
  operator API reaches it.
