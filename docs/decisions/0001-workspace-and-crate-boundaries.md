# 0001 — Workspace and crate boundaries

Status: Accepted (Task 1)

Naming: the product is **rookery** (binary `rookery`, crates `rookery-*`).
The spec still says `swarmctl` / `swarm-*`; those are the old names.
User config lives in `~/.config/rookery`, state in `~/.local/state/rookery`
(platform equivalents elsewhere); environment variables use the `ROOKERY_`
prefix (`rookery_core::{APP_NAME, ENV_PREFIX}`).

## Context
Nine follow-up tasks are built in parallel worktrees. They need a stable
contract and clear ownership to avoid merge conflicts and layering drift.

## Decision
- One Cargo workspace (`resolver = "2"`, edition 2021, shared
  `[workspace.package]`, one checked-in `Cargo.lock`, toolchain pinned to
  1.99 in `rust-toolchain.toml`; the nix shell provides the same rustc).
- Crates: `rookery-core` (domain, config, policy, traits, API DTOs, redaction),
  `rookery-store`, `rookery-adapters`, `rookery-runtime`, `rookery-server`,
  `rookery-tui`, `rookery-cli` (binary `rookery`).
- `rookery-core` depends on no provider SDK, UI framework, database driver or
  container engine. It may depend on `tokio` only for the `AsyncRead`/
  `AsyncWrite` traits used in process I/O handles (no runtime features).
- Other crates implement `rookery-core` traits; UIs (TUI, web) talk to the
  daemon only through `rookery_core::api::operator` DTOs.
- `[workspace.dependencies]` pre-declares versions for crates later tasks
  need (axum, sqlx, rmcp, reqwest, ratatui, clap, ...) with no features, so
  tasks add features in their own `Cargo.toml` instead of editing the root.
- After Task 1, changes to `rookery-core` contracts must be additive (new types,
  optional fields, trait methods with default impls). Enums expected to grow
  (`EventKind`, `AdapterEvent`, `FailureClass`, `RoleKind`, `MessageKind`,
  `DenyCode`, `ErrorCode`, `RuntimeErrorKind`, `StoreError`) are
  `#[non_exhaustive]`.

## Consequences
Downstream crates need wildcard arms when matching non-exhaustive enums. Any
non-additive contract change needs a new ADR and coordination.
