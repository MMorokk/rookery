# SDD ledger — plan: docs/swarm-tasks.md
Spec: docs/development-plan.md
Branch: rookery (renamed from swarmctl) (base 28bc244 on main)
Ruling: tasks 2-6 and 7-10 run in parallel worktrees (.worktrees/taskN) — user explicitly asked to "swarm it"; crate ownership in Global Constraints prevents overlap — cost if wrong: merge conflicts resolved at integration.
Ruling: env via shell.nix + nix-shell --run — user instruction.
Ruling: reviews use code-reviewer agent; opus for tasks touching auth/security/concurrency (2,5,6,7,8), sonnet otherwise — user CLAUDE.md routing.

## Pre-flight scan
| Tasks | Shared surface | Finding / ruling |
|---|---|---|
| 1 → all | swarm-core traits, DTOs, config | Producer is T1; later tasks additive-only (Global Constraints). OK |
| 3 & 4 | both edit swarm-core (routing/ vs planning/, security/) + lib.rs mod lines | Ruling: each adds only its own `pub mod` line; trivial merge conflict resolved by controller |
| 4 → 3 | security capability-first routing hooks consume router | Ruling: T4 defines hook trait / eligibility filter in security/, T3 router exposes a candidate-filter input; wiring in T7 |
| 2 & 3 | reservations: T2 persistence, T3 pure logic | OK — T3 emits reservation requests, T2 stores atomically |
| 6 & 5 | adapters spawn processes; runtime supervises | Ruling: adapters take a spawned process handle / command spec from RuntimeManager; T6 must not reimplement supervision |
| 6 | adds tests/fake-drivers crate to workspace Cargo.toml | Cargo.toml members edit, merge by controller |
| 7 ← 2-6 | consumes all | Wave 3 starts after wave 2 merged |
| 8,9,10 ← 7 | operator API | They code against T1 DTOs + docs/contracts; parallel with T7 |
| 11 | everything | last |
Per-task self-consistency: each task text consistent; T1 says "skim" 6.10–6.12 — fine.
Ruling: native CLIs (codex 0.174.0, agy 1.5.21, gemini 0.47.0, qwen 0.28.7, opencode 2.5.0, ollama 0.40.21) come from shell.nix; local live gates use ollama model qwen3.5:4b (already pulled; user asked for a smaller model) — cost if wrong: 4b may fail tool-calling gates, then try qwen3.5:9b.
Note: cloud live gates need the user to log in codex/agy/claude test profiles — not doable by agents; ask the user at Task 11.
Ruling: product renamed to rookery (binary rookery, crates rookery-*) — user instruction.
2026-12-17: user logged in codex (ChatGPT login) and agy (Antigravity 1.5.21: supports -p, --output-format stream-json, --input-format stream-json, --conversation resume, --model, --mode, --sandbox). Claude Code also present on host. Live gates: small authorized checks only (spec 8: "Use real accounts only for small, authorized checks"); one account per provider → two-accounts-same-provider gate remains unverified.
Task 1: BASE 39c34e9 HEAD 2d9d15f implementer=task1-foundation; DONE_WITH_CONCERNS (ADR0004 ProviderKind claude/codex/google/local w/ harnesses — Ruling: accepted, matches spec §2 'Qwen Code / OpenCode: native local-worker harness adapters'; codex/agy/qwen pins missing → include in fix round)
Task 1: extra commit b400c0c (APP_NAME/ENV_PREFIX, dirs ADR) after review package; include in fix-round re-review range.
Task 1: review 1 — Needs fixes: 0C/4I/11M (task-1-review.md). Important: local-only policy gap; msg dedup not sender-scoped + reused key w/ different content accepted; workers can spoof operator/daemon message kind; local inference reservations per-run not machine-wide.
Task 1: minor (deferred): M4 redaction over/under-masks; M6 single-profile runs unauthorizable; M7 two sources of truth for profiles; M10 Ack::default doc; M11 build-jobs mismatch; M3 omitted manifest fields default instead of machine values.
Ruling: Minors M1 (pin codex/agy/qwen), M2 (digest stable when optional fields added), M5 (inbox cursor vs redelivery), M8 (web bootstrap endpoint), M9 (Stopping→Interrupted) ride along in fix round 1 — they are core contracts that parallel tasks will build on; fixing after fan-out = breaking change — cost if wrong: slightly bigger fix diff.
Task 1: fix round 1/5 dispatched — commit 85fd6af (4I + M1,M2,M5,M8,M9); 102 tests. Contract changes for Task 2: dedup on (run,sender,key) w/ Conflict on content mismatch; fresh seq on requeue; inference slots machine-wide; check_data_destination(&RouteId); inference_pools map; SendMessageRequest.kind: PeerMessageKind.
Task 1: fix round 1/5 (9 addressed, 0 open; commits 2d9d15f..85fd6af) — re-review Approved, 4 new minors N1-N4 (task-1-rereview-1.md).
Ruling: N1 (route_is_local vs policy), N2 (admits ignores currency), N3 (worker-api error code), N4 fixed in a quick round 2 before fan-out — N1/N2 are copied by Tasks 3/2 — cost if wrong: ~10 min delay.
Task 1: fix round 2/5 (N1-N4 addressed by implementer; commit 7f431f3; 104 tests) — scoped re-review running in parallel with wave 2.
Ruling: wave 2 branches from 7f431f3 while round-2 re-review runs — fix diff is tiny; any follow-up fix gets merged into task branches — cost if wrong: one merge per branch.
Task 1: minor (deferred): binding allowed_projects never checked; check_provider still public (rereview out-of-scope) → carry to Task 7 dispatch.
Wave 2 worktrees: .worktrees/task{2..6} on branches task-{2..6} from 7f431f3.
Wave 2 dispatched (all opus, CARGO_BUILD_JOBS=2): task2-store, task3-routing, task4-planning, task5-runtime, task6-adapters; BASE 7f431f3 for each. Ruling: opus for all wave-2 implementers — each is design-heavy multi-file work — cost: higher spend.
Task 1: fix round 2/5 (4 addressed, 0 open; commits 85fd6af..7f431f3) — Approved.
Task 1: complete (commits 39c34e9..7f431f3, review clean)
