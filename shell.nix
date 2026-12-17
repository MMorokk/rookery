{ pkgs ? import <nixpkgs> { config.allowUnfree = true; } }:

pkgs.mkShell {
  name = "rookery-dev";

  packages = with pkgs; [
    # Rust control plane
    cargo
    rustc
    clippy
    rustfmt
    rust-analyzer
    gcc
    pkg-config
    sqlite

    # Embedded React dashboard (build-time only)
    nodejs

    # Fixtures, fake drivers and acceptance tests
    python3
    git
    tmux

    # Native agent CLIs driven by the provider adapters (antigravity-cli is unfree)
    codex
    antigravity-cli # provides `agy`
    gemini-cli
    qwen-code
    opencode
    ollama
  ];

  # Keep parallel builds within this machine's memory budget.
  CARGO_BUILD_JOBS = "6";
  RUST_BACKTRACE = "1";
}
