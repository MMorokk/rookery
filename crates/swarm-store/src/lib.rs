//! SQLite persistence for swarmctl.
//!
//! Implements the repository traits declared in [`swarm_core::traits::store`]
//! on SQLx + SQLite (WAL). Owned by Task 2; see `docs/swarm-tasks.md`.
