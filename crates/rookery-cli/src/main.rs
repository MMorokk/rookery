//! `rookery` — portable AI-agent orchestration CLI.
//!
//! This is the foundation entry point: it parses global flags and prints help
//! or the version. The full command surface (spec 6.4) is implemented by
//! Task 8 using the DTOs in `rookery_core::api`.

use std::process::ExitCode;

use clap::{CommandFactory, Parser};

/// Portable Rust orchestration daemon and CLI for AI coding agents.
#[derive(Debug, Parser)]
#[command(name = "rookery", version, about, long_about = None)]
struct Cli {
    /// Emit machine-readable JSON instead of human output.
    #[arg(long, global = true)]
    json: bool,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if cli.json {
        println!(
            "{{\"name\":\"rookery\",\"version\":\"{}\",\"api_version\":\"{}\"}}",
            env!("CARGO_PKG_VERSION"),
            rookery_core::api::API_VERSION
        );
        return ExitCode::from(rookery_core::error::ExitCode::Success.code());
    }
    // No subcommands exist yet: show help and exit successfully.
    Cli::command().print_help().ok();
    println!();
    ExitCode::from(rookery_core::error::ExitCode::Success.code())
}

#[cfg(test)]
mod tests {
    use super::Cli;
    use clap::CommandFactory;

    #[test]
    fn clap_definition_is_consistent() {
        Cli::command().debug_assert();
    }
}
