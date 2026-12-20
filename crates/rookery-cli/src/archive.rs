//! Safe, secret-free portable workspace export and import (spec 11.4).
//!
//! # Security properties
//! - **Strict allowlist:** only `config/workspace.toml`, `config/dependencies.lock.toml`,
//!   `swarms/*.toml`, and non-executable text files under `skills/` and `agents/`
//!   (plus the generated `export-manifest.json`) may enter or leave an archive.
//! - **Untrusted import:** archives are decompressed with strict size caps
//!   (archive-bomb defense), parsed with a pure-Rust USTAR validator that
//!   rejects symlinks, hardlinks, special files, executable mode bits, absolute
//!   paths, traversals, duplicate paths, secret-like filenames/contents,
//!   unlisted files, tampered checksums, and unsupported schema versions.
//! - **No silent overwrites:** real imports write into a fresh workspace
//!   directory and refuse to overwrite existing workspace files.
//! - **Explicit profile rebinding:** logical profile aliases can be remapped
//!   structurally on import (`--rebind old=new`) and checked against local
//!   machine bindings.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::LazyLock;

use regex::Regex;
use rookery_core::config::{DependencyLock, MachineConfig, WorkspaceManifest, SCHEMA_VERSION};
use rookery_core::digest::ContentDigest;
use rookery_core::ids::ProfileName;
use rookery_core::redact::redact;
use serde::{Deserialize, Serialize};

use crate::error::{CliError, CliResult};
use crate::paths::RookeryPaths;

/// Format tag inside `export-manifest.json`.
pub const EXPORT_FORMAT: &str = "rookery-workspace-export";

/// Archive manifest filename (root of the archive).
pub const EXPORT_MANIFEST_PATH: &str = "export-manifest.json";

/// Maximum compressed `.tar.gz` archive size accepted on import (16 MiB).
pub const MAX_COMPRESSED_BYTES: u64 = 16 * 1024 * 1024;

/// Maximum uncompressed tar stream size accepted on import (32 MiB).
pub const MAX_UNCOMPRESSED_BYTES: usize = 32 * 1024 * 1024;

/// Maximum number of entries in an archive.
pub const MAX_ARCHIVE_ENTRIES: usize = 512;

/// Maximum size of any single regular file inside an archive (4 MiB).
pub const MAX_SINGLE_FILE_BYTES: usize = 4 * 1024 * 1024;

const TAR_BLOCK: usize = 512;

const SAFE_TEXT_EXTENSIONS: &[&str] = &["md", "txt", "toml", "json", "yaml", "yml"];

static MACHINE_HOME_PATH_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"(?i)(/home/[A-Za-z0-9._-]+/|/Users/[A-Za-z0-9._-]+/|[A-Z]:\\Users\\[A-Za-z0-9._-]+\\)"#,
    )
    .expect("home path regex compiles")
});

/// Checksum and metadata manifest embedded at `export-manifest.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportManifest {
    /// Format identifier (`rookery-workspace-export`).
    pub format: String,
    /// Schema version (must equal `rookery_core::config::SCHEMA_VERSION`).
    pub schema_version: u32,
    /// `rookery` version that created the archive.
    pub rookery_version: String,
    /// Logical profiles referenced by the exported workspace and swarm presets.
    pub required_profiles: Vec<ProfileName>,
    /// Canonical map of archive-relative file path → SHA-256 content digest.
    pub files: BTreeMap<String, ContentDigest>,
}

/// Summary returned by `rookery export`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportReport {
    /// Output archive path.
    pub output: String,
    /// Schema version written.
    pub schema_version: u32,
    /// Included relative file paths (excluding `export-manifest.json`).
    pub files: Vec<String>,
    /// Logical profiles referenced in the exported workspace.
    pub required_profiles: Vec<ProfileName>,
    /// Compressed archive size in bytes.
    pub compressed_bytes: u64,
}

/// Per-file diff status shown by `rookery import --dry-run` and `import`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ImportFileAction {
    /// File will be newly created.
    Add,
    /// Target already has byte-identical content.
    Unchanged,
    /// Target already has a file with different content (blocks import).
    Conflict,
}

/// Per-file entry in an import report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportFileDiff {
    /// Relative path inside the workspace.
    pub path: String,
    /// Verified SHA-256 digest (after any `--rebind` transformation).
    pub digest: ContentDigest,
    /// File size in bytes.
    pub bytes: usize,
    /// Diff action against the target directory.
    pub action: ImportFileAction,
}

/// Summary returned by `rookery import [--dry-run]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ImportReport {
    /// Input archive path.
    pub archive: String,
    /// Target directory checked or written.
    pub target_dir: String,
    /// True if `--dry-run` was set (no files written).
    pub dry_run: bool,
    /// Archive schema version.
    pub schema_version: u32,
    /// Applied profile rebindings (`old -> new`).
    pub rebindings: BTreeMap<ProfileName, ProfileName>,
    /// All logical profiles referenced by the imported workspace (post-rebind).
    pub required_profiles: Vec<ProfileName>,
    /// Profiles already present in local `machine.toml`.
    pub bound_profiles: Vec<ProfileName>,
    /// Profiles that still require explicit local binding on this machine.
    pub unbound_profiles: Vec<ProfileName>,
    /// Per-file validation and diff report.
    pub files: Vec<ImportFileDiff>,
}

/// Export allowlisted, secret-free workspace files into a `.tar.gz` archive.
pub fn export_workspace(workspace_dir: &Path, output_path: &Path) -> CliResult<ExportReport> {
    if !workspace_dir.is_dir() {
        return Err(CliError::NotFound(format!(
            "workspace directory `{}` does not exist",
            workspace_dir.display()
        )));
    }

    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    // 1. Required workspace manifest.
    let ws_manifest_path = workspace_dir.join("config/workspace.toml");
    if !ws_manifest_path.exists() {
        return Err(CliError::Config(format!(
            "cannot export: missing `{}` (run `rookery init` first)",
            ws_manifest_path.display()
        )));
    }
    collect_single_file(workspace_dir, "config/workspace.toml", &mut files)?;

    // 2. Optional dependency lock.
    let deps_lock_path = workspace_dir.join("config/dependencies.lock.toml");
    if deps_lock_path.exists() {
        collect_single_file(workspace_dir, "config/dependencies.lock.toml", &mut files)?;
    }

    // 3. Portable team presets (`swarms/*.toml`).
    let swarms_dir = workspace_dir.join("swarms");
    if swarms_dir.exists() {
        collect_swarms_dir(workspace_dir, &swarms_dir, &mut files)?;
    }

    // 4. Skills and agent definitions (`skills/**`, `agents/**`).
    for subdir in ["skills", "agents"] {
        let dir = workspace_dir.join(subdir);
        if dir.exists() {
            collect_text_tree(workspace_dir, subdir, &dir, &mut files)?;
        }
    }

    // 5. Validate contents, scan for secrets & machine paths, and extract required profiles.
    let required_profiles = validate_workspace_bundle(&files, "export")?;

    // 6. Build checksum manifest.
    let mut digests = BTreeMap::new();
    for (rel, bytes) in &files {
        digests.insert(rel.clone(), ContentDigest::of_bytes(bytes));
    }
    let manifest = ExportManifest {
        format: EXPORT_FORMAT.to_owned(),
        schema_version: SCHEMA_VERSION,
        rookery_version: env!("CARGO_PKG_VERSION").to_owned(),
        required_profiles: required_profiles.clone(),
        files: digests,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|e| CliError::Failure(format!("failed to serialize export manifest: {e}")))?;

    // 7. Build deterministic USTAR archive and gzip-compress it.
    let mut tar_entries: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    tar_entries.insert(EXPORT_MANIFEST_PATH.to_owned(), manifest_bytes);
    for (rel, bytes) in &files {
        tar_entries.insert(rel.clone(), bytes.clone());
    }
    let tar_bytes = build_ustar(&tar_entries)?;
    let gz_bytes = gzip_compress(&tar_bytes)?;

    if let Some(parent) = output_path.parent() {
        if !parent.as_os_str().is_empty() {
            std::fs::create_dir_all(parent)?;
        }
    }
    std::fs::write(output_path, &gz_bytes)?;

    Ok(ExportReport {
        output: output_path.display().to_string(),
        schema_version: SCHEMA_VERSION,
        files: files.keys().cloned().collect(),
        required_profiles,
        compressed_bytes: gz_bytes.len() as u64,
    })
}

/// Validate and (unless `dry_run`) extract a portable workspace `.tar.gz`
/// archive into `target_dir`.
pub fn import_workspace(
    paths: &RookeryPaths,
    archive_path: &Path,
    target_dir: &Path,
    dry_run: bool,
    rebind_pairs: &[(ProfileName, ProfileName)],
) -> CliResult<ImportReport> {
    // 1. Validate rebind map.
    let mut rebindings = BTreeMap::new();
    for (old, new) in rebind_pairs {
        if rebindings.insert(old.clone(), new.clone()).is_some() {
            return Err(CliError::Usage(format!(
                "duplicate --rebind source profile `{old}`"
            )));
        }
    }

    // 2. Bounded read + bounded gzip decompression (archive bomb defense).
    let meta = std::fs::metadata(archive_path).map_err(|e| {
        CliError::NotFound(format!(
            "cannot open archive `{}`: {e}",
            archive_path.display()
        ))
    })?;
    if !meta.is_file() {
        return Err(CliError::Archive(format!(
            "`{}` is not a regular file",
            archive_path.display()
        )));
    }
    if meta.len() > MAX_COMPRESSED_BYTES {
        return Err(CliError::Archive(format!(
            "archive size ({} bytes) exceeds maximum allowed ({MAX_COMPRESSED_BYTES} bytes)",
            meta.len()
        )));
    }
    let compressed = std::fs::read(archive_path)?;
    if compressed.len() < 2 || compressed[0] != 0x1f || compressed[1] != 0x8b {
        return Err(CliError::Archive(
            "archive is not a valid gzip (.tar.gz) stream".to_owned(),
        ));
    }
    let tar_bytes = gzip_decompress_bounded(&compressed, MAX_UNCOMPRESSED_BYTES)?;

    // 3. Strict USTAR parse + path/type/permission/allowlist checks.
    let mut raw_entries = parse_ustar_strict(&tar_bytes)?;

    // 4. Validate `export-manifest.json`.
    let manifest_bytes = raw_entries.remove(EXPORT_MANIFEST_PATH).ok_or_else(|| {
        CliError::Archive(format!(
            "archive is missing required `{EXPORT_MANIFEST_PATH}` checksum manifest"
        ))
    })?;
    let manifest: ExportManifest = serde_json::from_slice(&manifest_bytes)
        .map_err(|e| CliError::Archive(format!("invalid `{EXPORT_MANIFEST_PATH}`: {e}")))?;
    if manifest.format != EXPORT_FORMAT {
        return Err(CliError::Archive(format!(
            "unsupported archive format `{}` (expected `{EXPORT_FORMAT}`)",
            manifest.format
        )));
    }
    if manifest.schema_version != SCHEMA_VERSION {
        return Err(CliError::Archive(format!(
            "unsupported archive schema_version {} (this build supports {SCHEMA_VERSION})",
            manifest.schema_version
        )));
    }
    if !manifest.files.contains_key("config/workspace.toml") {
        return Err(CliError::Archive(
            "archive manifest is missing required `config/workspace.toml`".to_owned(),
        ));
    }

    // Exact file set match + checksum verification.
    let archive_keys: BTreeSet<&String> = raw_entries.keys().collect();
    let manifest_keys: BTreeSet<&String> = manifest.files.keys().collect();
    if archive_keys != manifest_keys {
        let extra: Vec<&str> = archive_keys
            .difference(&manifest_keys)
            .map(|s| s.as_str())
            .collect();
        let missing: Vec<&str> = manifest_keys
            .difference(&archive_keys)
            .map(|s| s.as_str())
            .collect();
        return Err(CliError::Archive(format!(
            "archive contents do not match `{EXPORT_MANIFEST_PATH}` (unlisted: {extra:?}, missing: {missing:?})"
        )));
    }
    for (rel, expected_digest) in &manifest.files {
        let bytes = &raw_entries[rel];
        let actual = ContentDigest::of_bytes(bytes);
        if &actual != expected_digest {
            return Err(CliError::Archive(format!(
                "checksum mismatch for `{rel}`: expected `{expected_digest}`, got `{actual}`"
            )));
        }
    }

    // 5. Validate all content (secrets, machine paths, TOML schemas).
    let _pre_rebind_profiles = validate_workspace_bundle(&raw_entries, "import")?;

    // 6. Apply explicit profile rebinding structurally and re-validate.
    let final_entries = if rebindings.is_empty() {
        raw_entries
    } else {
        apply_profile_rebindings(raw_entries, &rebindings)?
    };
    let required_profiles = validate_workspace_bundle(&final_entries, "import (post-rebind)")?;

    // 7. Inspect local machine config to report which profiles are bound vs unbound.
    let (bound_profiles, unbound_profiles) =
        classify_local_profile_bindings(paths, &required_profiles);

    // 8. Compute diff against target directory.
    let mut diffs = Vec::with_capacity(final_entries.len());
    let mut has_conflicts = false;
    for (rel, bytes) in &final_entries {
        let dest = target_dir.join(rel);
        let action = if dest.exists() {
            let existing = std::fs::read(&dest).ok();
            if existing.as_deref() == Some(bytes.as_slice()) {
                ImportFileAction::Unchanged
            } else {
                has_conflicts = true;
                ImportFileAction::Conflict
            }
        } else {
            ImportFileAction::Add
        };
        diffs.push(ImportFileDiff {
            path: rel.clone(),
            digest: ContentDigest::of_bytes(bytes),
            bytes: bytes.len(),
            action,
        });
    }

    // 9. Refuse silent overwrite on real import.
    if !dry_run {
        if target_dir.join("config/workspace.toml").exists() || has_conflicts {
            return Err(CliError::Conflict(format!(
                "refusing to overwrite existing workspace at `{}`; pass `--target-dir <NEW_DIR>` \
                 or inspect differences with `--dry-run`",
                target_dir.display()
            )));
        }
        std::fs::create_dir_all(target_dir)?;
        for (rel, bytes) in &final_entries {
            let dest = target_dir.join(rel);
            if let Some(parent) = dest.parent() {
                std::fs::create_dir_all(parent)?;
            }
            write_non_executable(&dest, bytes)?;
        }
    }

    Ok(ImportReport {
        archive: archive_path.display().to_string(),
        target_dir: target_dir.display().to_string(),
        dry_run,
        schema_version: manifest.schema_version,
        rebindings,
        required_profiles,
        bound_profiles,
        unbound_profiles,
        files: diffs,
    })
}

// ---- allowlist, scanning, validation ---------------------------------------

fn collect_single_file(
    root: &Path,
    rel: &str,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> CliResult<()> {
    let full = root.join(rel);
    check_exportable_file(&full, rel)?;
    let bytes = read_bounded_file(&full, rel)?;
    out.insert(rel.to_owned(), bytes);
    Ok(())
}

fn collect_swarms_dir(
    root: &Path,
    swarms_dir: &Path,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> CliResult<()> {
    let meta = std::fs::symlink_metadata(swarms_dir)?;
    if meta.file_type().is_symlink() {
        return Err(CliError::PolicyDenied(
            "refusing to follow symlink at `swarms/` during export".to_owned(),
        ));
    }
    let mut entries: Vec<PathBuf> = std::fs::read_dir(swarms_dir)?
        .filter_map(|e| e.ok().map(|d| d.path()))
        .collect();
    entries.sort();
    for entry in entries {
        let file_name = entry
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or_else(|| CliError::Archive("non-UTF-8 filename in `swarms/`".to_owned()))?;
        let rel = format!("swarms/{file_name}");
        let meta = std::fs::symlink_metadata(&entry)?;
        if meta.file_type().is_symlink() {
            return Err(CliError::PolicyDenied(format!(
                "refusing to export symlink `{rel}`"
            )));
        }
        if meta.is_file() && entry.extension().and_then(|e| e.to_str()) == Some("toml") {
            check_exportable_file(&entry, &rel)?;
            let bytes = read_bounded_file(&entry, &rel)?;
            out.insert(rel, bytes);
        }
    }
    let _ = root;
    Ok(())
}

fn collect_text_tree(
    root: &Path,
    prefix: &str,
    dir: &Path,
    out: &mut BTreeMap<String, Vec<u8>>,
) -> CliResult<()> {
    let dir_meta = std::fs::symlink_metadata(dir)?;
    if dir_meta.file_type().is_symlink() {
        return Err(CliError::PolicyDenied(format!(
            "refusing to follow symlink at `{prefix}/` during export"
        )));
    }
    let mut stack = vec![dir.to_path_buf()];
    while let Some(current) = stack.pop() {
        let mut children: Vec<PathBuf> = std::fs::read_dir(&current)?
            .filter_map(|e| e.ok().map(|d| d.path()))
            .collect();
        children.sort();
        for child in children {
            let rel_path = child
                .strip_prefix(root)
                .map_err(|_| CliError::Archive("failed to relativize export path".into()))?;
            let rel = path_to_unix_rel(rel_path)?;
            let meta = std::fs::symlink_metadata(&child)?;
            if meta.file_type().is_symlink() {
                return Err(CliError::PolicyDenied(format!(
                    "refusing to export symlink `{rel}`"
                )));
            }
            if meta.is_dir() {
                stack.push(child);
            } else if meta.is_file() {
                validate_archive_file_path(&rel)?;
                check_exportable_file(&child, &rel)?;
                let bytes = read_bounded_file(&child, &rel)?;
                out.insert(rel, bytes);
            } else {
                return Err(CliError::PolicyDenied(format!(
                    "refusing to export special file `{rel}`"
                )));
            }
        }
    }
    Ok(())
}

fn check_exportable_file(full: &Path, rel: &str) -> CliResult<()> {
    let meta = std::fs::symlink_metadata(full)?;
    if meta.file_type().is_symlink() {
        return Err(CliError::PolicyDenied(format!(
            "refusing to export symlink `{rel}`"
        )));
    }
    if !meta.is_file() {
        return Err(CliError::PolicyDenied(format!(
            "refusing to export non-regular file `{rel}`"
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o111 != 0 {
            return Err(CliError::PolicyDenied(format!(
                "refusing to export executable file `{rel}` (mode {:04o})",
                meta.permissions().mode() & 0o777
            )));
        }
    }
    Ok(())
}

fn read_bounded_file(full: &Path, rel: &str) -> CliResult<Vec<u8>> {
    let meta = std::fs::metadata(full)?;
    if meta.len() as usize > MAX_SINGLE_FILE_BYTES {
        return Err(CliError::Archive(format!(
            "file `{rel}` ({} bytes) exceeds maximum allowed single-file size ({MAX_SINGLE_FILE_BYTES} bytes)",
            meta.len()
        )));
    }
    Ok(std::fs::read(full)?)
}

fn path_to_unix_rel(rel: &Path) -> CliResult<String> {
    let mut parts = Vec::new();
    for comp in rel.components() {
        match comp {
            std::path::Component::Normal(s) => {
                let text = s.to_str().ok_or_else(|| {
                    CliError::Archive("non-UTF-8 path component in workspace".to_owned())
                })?;
                parts.push(text);
            }
            _ => {
                return Err(CliError::Archive(format!(
                    "unsafe path component in `{}`",
                    rel.display()
                )))
            }
        }
    }
    Ok(parts.join("/"))
}

/// Validate that a relative archive path is safe, normalized, non-secret, and
/// inside the strict portable allowlist.
pub fn validate_archive_file_path(rel: &str) -> CliResult<()> {
    validate_safe_rel_path(rel)?;
    if rel == EXPORT_MANIFEST_PATH
        || rel == "config/workspace.toml"
        || rel == "config/dependencies.lock.toml"
    {
        return Ok(());
    }
    if is_forbidden_secret_or_state_path(rel) {
        return Err(CliError::PolicyDenied(format!(
            "forbidden sensitive or machine-local file in archive: `{rel}`"
        )));
    }
    if let Some(rest) = rel.strip_prefix("swarms/") {
        if rest.contains('/') || !rest.ends_with(".toml") || rest == ".toml" {
            return Err(CliError::Archive(format!(
                "disallowed file under `swarms/`: `{rel}` (only `swarms/<name>.toml` is allowed)"
            )));
        }
        return Ok(());
    }
    if rel.starts_with("skills/") || rel.starts_with("agents/") {
        let ext = Path::new(rel)
            .extension()
            .and_then(|e| e.to_str())
            .map(|s| s.to_ascii_lowercase());
        if let Some(ext) = ext {
            if SAFE_TEXT_EXTENSIONS.contains(&ext.as_str()) {
                return Ok(());
            }
        }
        return Err(CliError::PolicyDenied(format!(
            "disallowed file extension in archive: `{rel}` (allowed text extensions: {:?})",
            SAFE_TEXT_EXTENSIONS
        )));
    }
    Err(CliError::PolicyDenied(format!(
        "path `{rel}` is outside the portable archive allowlist"
    )))
}

fn validate_safe_rel_path(rel: &str) -> CliResult<()> {
    if rel.is_empty() {
        return Err(CliError::Archive("empty path in archive".to_owned()));
    }
    if rel.starts_with('/') || rel.contains('\\') || rel.contains('\0') {
        return Err(CliError::PolicyDenied(format!(
            "unsafe absolute or malformed path in archive: `{rel}`"
        )));
    }
    if rel.chars().any(|c| c.is_control()) {
        return Err(CliError::PolicyDenied(
            "control characters are forbidden in archive paths".to_owned(),
        ));
    }
    // Reject Windows drive-letter prefixes like `C:...`.
    if rel.len() >= 2 && rel.as_bytes()[0].is_ascii_alphabetic() && rel.as_bytes()[1] == b':' {
        return Err(CliError::PolicyDenied(format!(
            "drive-letter path is forbidden in archive: `{rel}`"
        )));
    }
    for segment in rel.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(CliError::PolicyDenied(format!(
                "path traversal or unnormalized segment in archive: `{rel}`"
            )));
        }
    }
    Ok(())
}

fn is_forbidden_secret_or_state_path(rel: &str) -> bool {
    let lower = rel.to_ascii_lowercase();
    let file_name = lower.rsplit('/').next().unwrap_or(&lower);
    let forbidden_names = [
        ".env",
        "machine.toml",
        "operator.token",
        "daemon.addr",
        "daemon.lock",
        "id_rsa",
        "id_ed25519",
        "authorized_keys",
        "cookies.txt",
        "credentials.json",
    ];
    if forbidden_names.contains(&file_name)
        || file_name.starts_with(".env.")
        || file_name.starts_with("id_rsa")
        || file_name.starts_with("id_ed25519")
    {
        return true;
    }
    let forbidden_exts = [
        ".pem",
        ".key",
        ".p12",
        ".pfx",
        ".sqlite",
        ".sqlite3",
        ".db",
        ".db-wal",
        ".db-shm",
        ".gguf",
        ".safetensors",
        ".bin",
        ".sh",
        ".bash",
        ".zsh",
        ".ps1",
        ".bat",
        ".cmd",
        ".exe",
        ".so",
        ".dylib",
        ".dll",
    ];
    if forbidden_exts.iter().any(|ext| file_name.ends_with(ext)) {
        return true;
    }
    let forbidden_substrings = [
        "secret",
        "credential",
        "cookie",
        "private_key",
        "security-scope",
        "security_scope",
        "transcript",
    ];
    forbidden_substrings.iter().any(|sub| lower.contains(sub))
}

/// Validate every file's UTF-8 encoding, secret-free content, machine-path
/// hygiene, and TOML schemas; returns sorted unique referenced `ProfileName`s.
fn validate_workspace_bundle(
    files: &BTreeMap<String, Vec<u8>>,
    context: &str,
) -> CliResult<Vec<ProfileName>> {
    // Scan every file for UTF-8 and secret patterns first.
    for (rel, bytes) in files {
        let text = std::str::from_utf8(bytes).map_err(|_| {
            CliError::Archive(format!("{context}: file `{rel}` is not valid UTF-8 text"))
        })?;
        scan_for_secrets(rel, text)?;
        if (rel == "config/workspace.toml" || rel.starts_with("swarms/"))
            && MACHINE_HOME_PATH_RE.is_match(text)
        {
            return Err(CliError::PolicyDenied(format!(
                "{context}: `{rel}` contains a machine-specific home directory path; \
                     portable manifests must never include local host paths"
            )));
        }
    }

    // Parse and validate `config/workspace.toml`.
    let ws_bytes = files
        .get("config/workspace.toml")
        .ok_or_else(|| CliError::Config(format!("{context}: missing `config/workspace.toml`")))?;
    let ws_text = std::str::from_utf8(ws_bytes).expect("validated UTF-8 above");
    let mut combined = WorkspaceManifest::from_toml_str(ws_text, "config/workspace.toml")?;

    // Parse and merge every `swarms/*.toml` preset.
    for (rel, bytes) in files {
        if rel.starts_with("swarms/") {
            let text = std::str::from_utf8(bytes).expect("validated UTF-8 above");
            let preset = WorkspaceManifest::from_toml_str(text, rel)?;
            combined.merge_preset(preset, rel)?;
        }
    }

    // Validate `config/dependencies.lock.toml` if included.
    if let Some(lock_bytes) = files.get("config/dependencies.lock.toml") {
        let lock_text = std::str::from_utf8(lock_bytes).expect("validated UTF-8 above");
        DependencyLock::from_toml_str(lock_text, "config/dependencies.lock.toml")?;
    }

    // Collect referenced logical profile aliases.
    let mut profiles = BTreeSet::new();
    for policy in combined.projects.values() {
        for p in &policy.allowed_profiles {
            profiles.insert(p.clone());
        }
    }
    for team in combined.teams.values() {
        for role in team.roles.values() {
            if let Some(p) = &role.profile {
                profiles.insert(p.clone());
            }
        }
    }

    Ok(profiles.into_iter().collect())
}

fn scan_for_secrets(rel: &str, text: &str) -> CliResult<()> {
    if redact(text) != text {
        return Err(CliError::PolicyDenied(format!(
            "secret-like credential or token detected in `{rel}`; \
             archives must be completely secret-free (value redacted)"
        )));
    }
    if text.contains("-----BEGIN ") && text.contains("PRIVATE KEY-----") {
        return Err(CliError::PolicyDenied(format!(
            "private key material detected in `{rel}`; archives must be secret-free"
        )));
    }
    Ok(())
}

fn apply_profile_rebindings(
    mut files: BTreeMap<String, Vec<u8>>,
    rebindings: &BTreeMap<ProfileName, ProfileName>,
) -> CliResult<BTreeMap<String, Vec<u8>>> {
    let keys: Vec<String> = files
        .keys()
        .filter(|k| k.as_str() == "config/workspace.toml" || k.starts_with("swarms/"))
        .cloned()
        .collect();

    for key in keys {
        let text = std::str::from_utf8(&files[&key]).expect("validated UTF-8");
        let mut manifest = WorkspaceManifest::from_toml_str(text, &key)?;
        for policy in manifest.projects.values_mut() {
            for p in &mut policy.allowed_profiles {
                if let Some(new_name) = rebindings.get(p) {
                    *p = new_name.clone();
                }
            }
            // Deduplicate preserving order if two old names mapped to one new name.
            let mut seen = BTreeSet::new();
            policy.allowed_profiles.retain(|p| seen.insert(p.clone()));
        }
        for team in manifest.teams.values_mut() {
            for role in team.roles.values_mut() {
                if let Some(p) = &mut role.profile {
                    if let Some(new_name) = rebindings.get(p) {
                        *p = new_name.clone();
                    }
                }
            }
        }
        let rendered = toml::to_string_pretty(&manifest).map_err(|e| {
            CliError::Failure(format!("failed to serialize rebound manifest `{key}`: {e}"))
        })?;
        files.insert(key, rendered.into_bytes());
    }

    Ok(files)
}

fn classify_local_profile_bindings(
    paths: &RookeryPaths,
    required: &[ProfileName],
) -> (Vec<ProfileName>, Vec<ProfileName>) {
    let machine_path = paths.machine_config();
    let machine_bindings: BTreeSet<ProfileName> = std::fs::read_to_string(&machine_path)
        .ok()
        .and_then(|text| MachineConfig::from_toml_str(&text, "machine.toml").ok())
        .map(|cfg| cfg.bindings.into_keys().collect())
        .unwrap_or_default();

    let mut bound = Vec::new();
    let mut unbound = Vec::new();
    for p in required {
        if machine_bindings.contains(p) {
            bound.push(p.clone());
        } else {
            unbound.push(p.clone());
        }
    }
    (bound, unbound)
}

fn write_non_executable(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o644)
            .open(path)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        std::fs::write(path, bytes)
    }
}

// ---- pure-Rust USTAR builder & strict parser -------------------------------

/// Build a deterministic POSIX USTAR tar byte buffer from `entries`.
pub fn build_ustar(entries: &BTreeMap<String, Vec<u8>>) -> CliResult<Vec<u8>> {
    let mut out = Vec::new();
    for (path, data) in entries {
        let header = encode_ustar_header(path, data.len(), 0o644, b'0', "")?;
        out.extend_from_slice(&header);
        out.extend_from_slice(data);
        let rem = data.len() % TAR_BLOCK;
        if rem != 0 {
            out.resize(out.len() + (TAR_BLOCK - rem), 0);
        }
    }
    // Standard two 512-byte zero trailer blocks.
    out.resize(out.len() + 2 * TAR_BLOCK, 0);
    Ok(out)
}

/// Encode a single 512-byte POSIX USTAR header (also useful in tests for
/// crafting synthetic adversarial archives).
pub fn encode_ustar_header(
    path: &str,
    size: usize,
    mode: u32,
    typeflag: u8,
    linkname: &str,
) -> CliResult<[u8; TAR_BLOCK]> {
    let (prefix, name) = split_ustar_path(path)?;
    if linkname.len() > 100 {
        return Err(CliError::Archive("USTAR linkname exceeds 100 bytes".into()));
    }
    let mut hdr = [0u8; TAR_BLOCK];
    hdr[..name.len()].copy_from_slice(name.as_bytes());
    write_octal(&mut hdr[100..108], u64::from(mode))?;
    write_octal(&mut hdr[108..116], 0)?; // uid
    write_octal(&mut hdr[116..124], 0)?; // gid
    write_octal(&mut hdr[124..136], size as u64)?;
    write_octal(&mut hdr[136..148], 0)?; // deterministic mtime
    hdr[148..156].fill(b' '); // checksum field filled with spaces for calculation
    hdr[156] = typeflag;
    hdr[157..157 + linkname.len()].copy_from_slice(linkname.as_bytes());
    hdr[257..263].copy_from_slice(b"ustar\0");
    hdr[263..265].copy_from_slice(b"00");
    write_octal(&mut hdr[329..337], 0)?; // devmajor
    write_octal(&mut hdr[337..345], 0)?; // devminor
    hdr[345..345 + prefix.len()].copy_from_slice(prefix.as_bytes());

    let sum: u32 = hdr.iter().map(|&b| u32::from(b)).sum();
    let chk = format!("{sum:06o}\0 ");
    hdr[148..156].copy_from_slice(chk.as_bytes());
    Ok(hdr)
}

fn split_ustar_path(path: &str) -> CliResult<(&str, &str)> {
    if path.len() <= 100 {
        return Ok(("", path));
    }
    for (idx, ch) in path.char_indices() {
        if ch == '/' {
            let prefix = &path[..idx];
            let name = &path[idx + 1..];
            if prefix.len() <= 155 && !name.is_empty() && name.len() <= 100 {
                return Ok((prefix, name));
            }
        }
    }
    Err(CliError::Archive(format!(
        "archive path `{path}` is too long for POSIX USTAR headers"
    )))
}

fn write_octal(slot: &mut [u8], val: u64) -> CliResult<()> {
    let width = slot.len() - 1;
    let formatted = format!("{val:0width$o}");
    if formatted.len() > width {
        return Err(CliError::Archive(
            "value overflows USTAR octal header field".to_owned(),
        ));
    }
    slot[..width].copy_from_slice(formatted.as_bytes());
    slot[width] = 0;
    Ok(())
}

/// Strictly parse an untrusted USTAR tar buffer, rejecting dangerous entry
/// types, executable mode bits, unsafe paths, duplicates, and size violations.
pub fn parse_ustar_strict(tar_bytes: &[u8]) -> CliResult<BTreeMap<String, Vec<u8>>> {
    if tar_bytes.len() > MAX_UNCOMPRESSED_BYTES {
        return Err(CliError::Archive(format!(
            "uncompressed archive ({} bytes) exceeds limit ({MAX_UNCOMPRESSED_BYTES} bytes)",
            tar_bytes.len()
        )));
    }
    if !tar_bytes.len().is_multiple_of(TAR_BLOCK) {
        return Err(CliError::Archive(
            "truncated tar stream (not a multiple of 512-byte blocks)".to_owned(),
        ));
    }

    let mut offset = 0usize;
    let mut entry_count = 0usize;
    let mut total_payload = 0usize;
    let mut files: BTreeMap<String, Vec<u8>> = BTreeMap::new();

    while offset + TAR_BLOCK <= tar_bytes.len() {
        let hdr = &tar_bytes[offset..offset + TAR_BLOCK];
        offset += TAR_BLOCK;

        if hdr.iter().all(|&b| b == 0) {
            // End-of-archive zero block; ensure remaining trailer blocks are zero too.
            if tar_bytes[offset..].iter().any(|&b| b != 0) {
                return Err(CliError::Archive(
                    "unexpected trailing non-zero data after tar end-of-archive marker".to_owned(),
                ));
            }
            break;
        }

        entry_count += 1;
        if entry_count > MAX_ARCHIVE_ENTRIES {
            return Err(CliError::Archive(format!(
                "archive exceeds maximum entry count ({MAX_ARCHIVE_ENTRIES})"
            )));
        }

        verify_tar_checksum(hdr)?;

        let name = read_cstr(&hdr[0..100])?;
        let prefix = read_cstr(&hdr[345..500])?;
        let full_path = if prefix.is_empty() {
            name.to_owned()
        } else {
            format!("{prefix}/{name}")
        };

        let mode = parse_octal(&hdr[100..108], "mode")? as u32;
        let size = parse_octal(&hdr[124..136], "size")? as usize;
        let typeflag = hdr[156];

        if size > MAX_SINGLE_FILE_BYTES {
            return Err(CliError::Archive(format!(
                "entry `{full_path}` declares size {size} bytes exceeding limit ({MAX_SINGLE_FILE_BYTES} bytes)"
            )));
        }
        total_payload = total_payload.saturating_add(size);
        if total_payload > MAX_UNCOMPRESSED_BYTES {
            return Err(CliError::Archive(format!(
                "archive total payload exceeds limit ({MAX_UNCOMPRESSED_BYTES} bytes)"
            )));
        }

        match typeflag {
            b'0' | 0 => {
                // Regular file.
                if mode & 0o111 != 0 {
                    return Err(CliError::PolicyDenied(format!(
                        "rejecting executable file `{full_path}` in archive (mode {:04o})",
                        mode & 0o777
                    )));
                }
                validate_archive_file_path(&full_path)?;
                if files.contains_key(&full_path) {
                    return Err(CliError::Archive(format!(
                        "duplicate archive entry `{full_path}`"
                    )));
                }
                let padded = size.div_ceil(TAR_BLOCK) * TAR_BLOCK;
                if offset + padded > tar_bytes.len() {
                    return Err(CliError::Archive(format!(
                        "truncated payload for archive entry `{full_path}`"
                    )));
                }
                let data = tar_bytes[offset..offset + size].to_vec();
                offset += padded;
                files.insert(full_path, data);
            }
            b'5' => {
                // Directory entry: validate normalized path (strip single trailing `/`).
                let trimmed = full_path.trim_end_matches('/');
                if !trimmed.is_empty() {
                    validate_safe_rel_path(trimmed)?;
                    let top = trimmed.split('/').next().unwrap_or("");
                    if !matches!(top, "config" | "swarms" | "skills" | "agents") {
                        return Err(CliError::PolicyDenied(format!(
                            "disallowed directory `{full_path}` in archive"
                        )));
                    }
                }
                if size != 0 {
                    return Err(CliError::Archive(format!(
                        "directory entry `{full_path}` has non-zero payload size"
                    )));
                }
            }
            b'1' => {
                return Err(CliError::PolicyDenied(format!(
                    "rejecting hardlink entry `{full_path}` in archive"
                )));
            }
            b'2' => {
                return Err(CliError::PolicyDenied(format!(
                    "rejecting symlink entry `{full_path}` in archive"
                )));
            }
            b'3' | b'4' | b'6' => {
                return Err(CliError::PolicyDenied(format!(
                    "rejecting device/FIFO special entry `{full_path}` in archive"
                )));
            }
            other => {
                return Err(CliError::PolicyDenied(format!(
                    "rejecting unsupported tar entry type `{}` for `{full_path}`",
                    other as char
                )));
            }
        }
    }

    Ok(files)
}

fn verify_tar_checksum(hdr: &[u8]) -> CliResult<()> {
    let expected = parse_octal(&hdr[148..156], "checksum")? as u32;
    let mut actual: u32 = 0;
    for (i, &b) in hdr.iter().enumerate() {
        let byte = if (148..156).contains(&i) { b' ' } else { b };
        actual += u32::from(byte);
    }
    if actual != expected {
        return Err(CliError::Archive(format!(
            "tar header checksum mismatch (expected {expected:#o}, computed {actual:#o})"
        )));
    }
    Ok(())
}

fn read_cstr(field: &[u8]) -> CliResult<&str> {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    std::str::from_utf8(&field[..end])
        .map_err(|_| CliError::Archive("non-UTF-8 string in tar header".to_owned()))
}

fn parse_octal(field: &[u8], name: &str) -> CliResult<u64> {
    let end = field.iter().position(|&b| b == 0).unwrap_or(field.len());
    let text = std::str::from_utf8(&field[..end])
        .map_err(|_| CliError::Archive(format!("non-UTF-8 octal field `{name}` in tar header")))?
        .trim();
    if text.is_empty() {
        return Ok(0);
    }
    u64::from_str_radix(text, 8).map_err(|_| {
        CliError::Archive(format!(
            "invalid octal value `{text}` for `{name}` in tar header"
        ))
    })
}

// ---- bounded gzip compression/decompression via `gzip` CLI (argument array) -

/// Compress raw bytes using `gzip -c` (no shell interpolation).
pub fn gzip_compress(raw: &[u8]) -> CliResult<Vec<u8>> {
    let mut child = Command::new("gzip")
        .args(["-c", "-n"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| CliError::Dependency(format!("failed to spawn `gzip` for export: {e}")))?;

    let mut stdin = child.stdin.take().expect("piped stdin");
    let raw_copy = raw.to_vec();
    let writer = std::thread::spawn(move || {
        let _ = stdin.write_all(&raw_copy);
    });

    let output = child
        .wait_with_output()
        .map_err(|e| CliError::Failure(format!("failed waiting on `gzip`: {e}")))?;
    let _ = writer.join();

    if !output.status.success() {
        return Err(CliError::Archive(format!(
            "`gzip -c` failed: {}",
            redact(&String::from_utf8_lossy(&output.stderr)).trim()
        )));
    }
    Ok(output.stdout)
}

/// Decompress gzip bytes using `gzip -dc`, capping uncompressed output at
/// `max_bytes` to defeat archive bombs before allocating unbounded memory.
pub fn gzip_decompress_bounded(compressed: &[u8], max_bytes: usize) -> CliResult<Vec<u8>> {
    let mut child = Command::new("gzip")
        .args(["-d", "-c"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| CliError::Dependency(format!("failed to spawn `gzip` for import: {e}")))?;

    let mut stdin = child.stdin.take().expect("piped stdin");
    let compressed_copy = compressed.to_vec();
    let writer = std::thread::spawn(move || {
        let _ = stdin.write_all(&compressed_copy);
    });

    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut out = Vec::new();
    let mut buf = [0u8; 16 * 1024];
    loop {
        let n = stdout.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if out.len().saturating_add(n) > max_bytes {
            let _ = child.kill();
            let _ = child.wait();
            let _ = writer.join();
            return Err(CliError::Archive(format!(
                "decompressed archive exceeds maximum allowed size ({max_bytes} bytes; possible archive bomb)"
            )));
        }
        out.extend_from_slice(&buf[..n]);
    }

    let status = child.wait()?;
    let _ = writer.join();
    if !status.success() {
        let mut err_text = String::new();
        if let Some(mut stderr) = child.stderr.take() {
            let _ = stderr.read_to_string(&mut err_text);
        }
        return Err(CliError::Archive(format!(
            "corrupt or invalid gzip stream: {}",
            redact(err_text.trim())
        )));
    }

    Ok(out)
}
