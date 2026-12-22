//! The `rookery` daemon: loopback Axum Operator API, narrowly scoped Worker API,
//! embedded React dashboard serving, `rmcp` stdio MCP server, and the single
//! authoritative scheduler.
//!
//! Contracts implemented:
//! - `docs/contracts/operator-api.md`
//! - `docs/contracts/worker-api.md`
//! - `docs/contracts/dashboard-embedding.md`
//! - `docs/contracts/adapters.md`
//! - `docs/contracts/runtime.md`
//! - `docs/contracts/routing.md`
//! - `docs/contracts/planning-and-scope.md`

pub mod account_proxy;
pub mod auth;
pub mod broker;
pub mod dashboard;
pub mod efficiency;
pub mod error;
pub mod events;
pub mod health;
pub mod mcp;
pub mod operator_api;
pub(crate) mod operator_ops;
pub mod recovery;
pub mod scheduler;
pub mod state;
pub mod worker_api;

use std::net::SocketAddr;

use axum::Router;
use tokio::net::TcpListener;

pub use auth::{AuthManager, WorkerScope};
pub use broker::WorkerBroker;
pub use error::ServerError;
pub use events::EventBus;
pub use mcp::{McpBackend, RookeryMcpServer};
pub use scheduler::{ReconcileReport, Scheduler};
pub use state::{AdapterRegistry, DaemonConfigState, DaemonOptions, DaemonState};

/// Handle to a running daemon bound to loopback HTTP listeners (operator API
/// and a separate worker API listener).
pub struct RunningDaemon {
    pub state: DaemonState,
    pub operator_addr: SocketAddr,
    pub worker_addr: SocketAddr,
    operator_task: tokio::task::JoinHandle<()>,
    worker_task: tokio::task::JoinHandle<()>,
}

impl RunningDaemon {
    /// Operator API base URL (`http://127.0.0.1:<port>`).
    pub fn operator_url(&self) -> String {
        format!("http://{}", self.operator_addr)
    }

    /// Worker API base URL (`http://127.0.0.1:<port>`).
    pub fn worker_url(&self) -> String {
        format!("http://{}", self.worker_addr)
    }

    /// Trigger graceful shutdown and wait for both HTTP servers to exit.
    pub async fn shutdown(self) {
        self.state.trigger_shutdown();
        let _ = self.operator_task.await;
        let _ = self.worker_task.await;
    }
}

impl DaemonState {
    /// Build the Operator API + embedded dashboard Axum [`Router`].
    pub fn operator_router(&self) -> Router {
        operator_api::router(self.clone())
    }

    /// Build the separate narrowly scoped Worker API Axum [`Router`].
    pub fn worker_router(&self) -> Router {
        worker_api::router(self.clone())
    }

    /// Bind both the Operator API and a separate Worker API strictly on
    /// loopback addresses, reconcile any interrupted state from a previous
    /// run, and spawn both listeners until shutdown.
    pub async fn start_servers(
        self,
        operator_bind: SocketAddr,
        worker_bind: SocketAddr,
    ) -> std::io::Result<RunningDaemon> {
        if !operator_bind.ip().is_loopback() || !worker_bind.ip().is_loopback() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "operator and worker APIs must bind strictly to loopback addresses",
            ));
        }
        let op_listener = TcpListener::bind(operator_bind).await?;
        let wk_listener = TcpListener::bind(worker_bind).await?;
        let operator_addr = op_listener.local_addr()?;
        let worker_addr = wk_listener.local_addr()?;

        *self.bind_addr.write().await = operator_addr.to_string();
        *self.worker_bind_addr.write().await = Some(format!("http://{worker_addr}"));

        self.reconcile_on_startup()
            .await
            .map_err(std::io::Error::other)?;

        // Persist loopback bind address metadata (non-secret) in state_dir.
        tokio::fs::write(
            self.state_dir.join("daemon.addr"),
            operator_addr.to_string().as_bytes(),
        )
        .await?;

        let op_router = self.operator_router();
        let wk_router = self.worker_router();
        let mut op_shutdown = self.shutdown_tx.subscribe();
        let mut wk_shutdown = self.shutdown_tx.subscribe();

        let operator_task = tokio::spawn(async move {
            let _ = axum::serve(op_listener, op_router)
                .with_graceful_shutdown(async move {
                    let _ = op_shutdown.recv().await;
                })
                .await;
        });

        let worker_task = tokio::spawn(async move {
            let _ = axum::serve(wk_listener, wk_router)
                .with_graceful_shutdown(async move {
                    let _ = wk_shutdown.recv().await;
                })
                .await;
        });

        Ok(RunningDaemon {
            state: self,
            operator_addr,
            worker_addr,
            operator_task,
            worker_task,
        })
    }

    /// Bind the Operator API strictly to loopback and serve until shutdown.
    pub async fn serve(self, addr: SocketAddr) -> std::io::Result<()> {
        if !addr.ip().is_loopback() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                "operator API must bind strictly to loopback",
            ));
        }
        let listener = TcpListener::bind(addr).await?;
        let bound = listener.local_addr()?;
        *self.bind_addr.write().await = bound.to_string();
        let mut rx = self.shutdown_tx.subscribe();
        axum::serve(listener, self.operator_router())
            .with_graceful_shutdown(async move {
                let _ = rx.recv().await;
            })
            .await
    }
}
