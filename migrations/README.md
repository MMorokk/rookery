# migrations

SQLite schema migrations embedded with `sqlx::migrate!` by `rookery-store`
(Task 2). Forward-only, numbered; back up before applying (the store writes
`before-migration-<version>.sqlite3` next to the database when it upgrades an
existing file).

| File | Adds |
| --- | --- |
| `0001_store.sql` | `records`, `events`, launch/message uniqueness indexes |
| `0002_resilience.sql` | Unique `(task, generation)` dispatch intents, unique `(attempt, provider_event)` usage keys, effect-state lookup. New record kinds: `cooldown`, `recovery`, `attempt`, `failover`, `usage_key`, `effect`. `Task.generation` is a `#[serde(default)]` JSON field, so no row rewrite is needed. |

`0003` is reserved by the computer-use plan.
