//! Helpers to load the repository's example configuration.
#![allow(dead_code)]

use std::path::PathBuf;

use rookery_core::config::{MachineConfig, WorkspaceManifest};

pub fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

pub fn read(rel: &str) -> String {
    std::fs::read_to_string(repo_root().join(rel)).unwrap_or_else(|e| panic!("read {rel}: {e}"))
}

pub fn machine() -> MachineConfig {
    MachineConfig::from_toml_str(&read("config/machine.example.toml"), "machine.example.toml")
        .unwrap_or_else(|e| panic!("{e}"))
}

pub fn workspace() -> WorkspaceManifest {
    WorkspaceManifest::from_toml_str(
        &read("config/workspace.example.toml"),
        "workspace.example.toml",
    )
    .unwrap_or_else(|e| panic!("{e}"))
}

/// Workspace example with every preset in `swarms/` merged in.
pub fn workspace_with_presets() -> WorkspaceManifest {
    let mut ws = workspace();
    for name in PRESETS {
        let rel = format!("swarms/{name}.toml");
        let preset =
            WorkspaceManifest::from_toml_str(&read(&rel), &rel).unwrap_or_else(|e| panic!("{e}"));
        ws.merge_preset(preset, &rel)
            .unwrap_or_else(|e| panic!("{e}"));
    }
    ws
}

pub const PRESETS: [&str; 5] = [
    "feature",
    "adaptive",
    "hybrid",
    "local-only",
    "cybersecurity",
];

pub fn id<T: std::str::FromStr>(s: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    s.parse().expect("valid id")
}
