# 0002 — `async-trait` for object-safe contracts

Status: Accepted (Task 1)

## Context
The daemon holds adapters (one per harness, chosen at runtime), the runtime
manager and the store as trait objects (`Arc<dyn ProviderAdapter>`,
`Arc<dyn RuntimeManager>`, `Arc<dyn Store>`) and swaps fakes in tests. Native
`async fn` in traits is not dyn-compatible without boxing helpers, and the
returned futures must be `Send` to run on the multi-threaded Tokio runtime.

## Decision
Use `#[async_trait]` (boxed `Send` futures) for every async contract trait:
`ProviderAdapter`, `SessionControl`, `ProcessLauncher`, `RuntimeManager` and
all store repository traits. `Clock` is synchronous. Event streams are
`Pin<Box<dyn Stream<Item = AdapterEvent> + Send>>` (`futures-core`).

## Consequences
One heap allocation per call — negligible next to process I/O and SQLite.
Default trait methods (e.g. `ProviderAdapter::discover_models`) work, which
keeps future contract additions non-breaking.
