//! `rookery-cli` — complete `rookery` command-line interface, authenticated
//! loopback operator client, diagnostics (`doctor`/`deps`), initialization, and
//! safe secret-free workspace export/import.

pub mod archive;
pub mod cli;
pub mod client;
pub mod commands;
pub mod daemon;
pub mod doctor;
pub mod error;
pub mod init;
pub mod output;
pub mod paths;
