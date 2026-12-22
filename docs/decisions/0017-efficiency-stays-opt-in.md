# 0017. Efficiency profiles stay opt-in until a live gate proves the saving

Status: Accepted (ruling R35)

## Context

Spec section 8.1 adds efficiency profiles: a ceiling on concurrent model
turns, event-driven lead wakes and a repeated-call breaker. Section 8.2 says
an optimization ships only if quality holds and premium use per accepted goal
falls. The decision must rest on repeated trials with telemetry.

Task 11 measured the profiles with a deterministic harness. The harness plays
scripted fixtures through the daemon's governor, criteria ledger and check
verdicts, with no model behind them. Its counts are decision counts from one
simulated trial. They show that the daemon makes fewer wake and dispatch
decisions. They cannot show that a real model, woken less often or stopped
earlier, finishes the same goals in fewer provider calls. Per-harness
exposure of tool-call arguments is also unverified live, and the breaker
depends on it.

## Decision

1. **Opt-in only.** The governor is active only for a team whose preset has
   an `[teams.<name>.efficiency]` section. Without one, the daemon behaves as
   it did before this release, which is the recorded quality baseline. No
   default profile is applied. One exception (ruling R37): a submitted result
   of a `High` or `Critical` risk task always gets the daemon's independent
   review, with or without an efficiency policy. That rule adds verification,
   so it needs no measured saving first. Ruling R38: a lead that keeps
   tripping the repeated-call breaker (three trips in one turn) has its turn
   cancelled and is handed over; the lead-replacement limits bound it.
2. **The release gate needs live evidence.** `quality::compare` returns
   `Provisional` unless both reports have at least two trials and metered
   provider telemetry. A `Block` for a regression still wins over everything.
   The simulated suite therefore never returns `Enable`.
   `docs/verification-report.md` records it as simulated, single trial and
   provisional.
3. **Safety rules apply whenever a profile is on, whatever the gate says.**
   The criteria ledger, the independent review for tasks that have criteria
   or are high-risk, daemon blockers to the lead and the ceiling
   (`max_agents` clamp) all hold. These rules add checks. They never remove
   verification, so they do not need the saving to be proven first.
4. **Enabling a profile by default** needs a later decision. It must be
   backed by metered, repeated live trials on the held-out fixtures (live
   gate). Those trials run behind explicit environment variables in
   `tests/live/`.

## Consequences

- Operators who opt in accept unproven savings. They get the safety rules
  either way.
- Task 12's `rookery recovery simulate --fixture quality-baseline` reuses
  `record_baseline`. Adding metered trials changes only the `trials` and
  `metered` fields of a `Report`.
- Simulated numbers in the verification report are never presented as
  measured savings.
