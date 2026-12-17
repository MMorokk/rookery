# 0004 — Provider vs harness

Status: Accepted (Task 1)

## Context
The task list names "claude, codex, google/antigravity, qwen, opencode, other
local" as provider kinds, but spec 10.6 requires separating the identity /
inference provider from the agent harness (the same Claude Code harness may
drive a cloud account or an approved local endpoint).

## Decision
- `ProviderKind` = who serves inference and owns the identity:
  `claude`, `codex`, `google` (aliases `antigravity`, `gemini`), `local`.
  `local` covers every self-hosted backend ("other local").
- `HarnessKind` = the native CLI protocol an adapter drives:
  `claude-code`, `codex`, `antigravity`, `qwen-code`, `opencode`.
- Allowed pairs: claude-code ↔ {claude, local}; codex ↔ {codex};
  antigravity ↔ {google}; qwen-code, opencode ↔ {local}. Machine config
  validation enforces this; adding a pair later is additive.
- Cloud bindings require an opaque `account_ref`; local bindings require a
  `model_ref` and must not have an account. Identity is never inferred from
  an executable name.
