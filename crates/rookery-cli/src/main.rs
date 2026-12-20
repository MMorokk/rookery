//! `rookery` — portable Rust AI-agent orchestration CLI.

use std::io;
use std::process::ExitCode;

use clap::Parser;
use rookery_cli::cli::Cli;
use rookery_cli::commands::execute;
use rookery_core::redact::RedactingMakeWriter;

#[tokio::main]
async fn main() -> ExitCode {
    // Initialize redacting tracing subscriber (ADR 0007).
    let _ = tracing_subscriber::fmt()
        .with_writer(RedactingMakeWriter::new(io::stderr))
        .with_target(false)
        .without_time()
        .try_init();

    let cli = Cli::parse();
    let mut stdout = io::stdout();
    let mut stderr = io::stderr();
    let code = execute(cli, &mut stdout, &mut stderr).await;
    ExitCode::from(code.code())
}
