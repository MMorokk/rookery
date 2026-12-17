# 0003 — Identifiers and timestamps

Status: Accepted (Task 1)

## Decision
- Generated IDs wrap UUIDv7 (time-ordered, index-friendly) and render as
  `<prefix>-<uuid>`: `run-`, `task-`, `agent-` (WorkerId; `AGENT_ID` in the
  CLI), `plan-`, `msg-`, `corr-`, `scope-`, `rsv-`, `finding-`, `question-`,
  `decision-`, `approval-`, `ws-`, `proc-`, `preq-`. Parsing requires the
  prefix, so IDs of different kinds cannot be confused, including over JSON.
- Operator-chosen names (`ProfileName`, `RouteId`, `ProjectId`, `TeamName`,
  `RoleName`, `RuntimeLabel`, `AccountRef`, `LocalModelRef`, `TaskKey`) are
  validated `[A-Za-z0-9][A-Za-z0-9._-]{0,63}` — no path separators or spaces.
- Plan and scope revisions are `RevisionNumber(u32)` starting at 1; an exact
  revision is always addressed as `(id, revision)` and bound by digest.
- `Timestamp` is UTC with millisecond precision, serialized as RFC 3339 and
  stored as Unix milliseconds (`unix_millis`) so it round-trips exactly.
  Orchestration code reads time from an injected `Clock`.
