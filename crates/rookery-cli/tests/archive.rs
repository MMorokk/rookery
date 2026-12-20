//! Export/import round-trip, profile rebinding, and adversarial archive validation tests.

use std::collections::BTreeMap;
use std::path::Path;

use rookery_cli::archive::{
    build_ustar, encode_ustar_header, export_workspace, gzip_compress, import_workspace,
    ExportManifest, ImportFileAction, EXPORT_FORMAT, EXPORT_MANIFEST_PATH,
};
use rookery_cli::init::run_init;
use rookery_cli::paths::RookeryPaths;
use rookery_core::config::{WorkspaceManifest, SCHEMA_VERSION};
use rookery_core::digest::ContentDigest;
use rookery_core::error::ExitCode;
use rookery_core::ids::ProfileName;
use tempfile::TempDir;

fn init_sample_workspace(tmp: &TempDir) -> RookeryPaths {
    let paths = RookeryPaths {
        config_dir: tmp.path().join("config"),
        state_dir: tmp.path().join("state"),
        workspace_dir: tmp.path().join("workspace"),
    };
    run_init(&paths, false).unwrap();
    std::fs::write(
        paths.workspace_dir.join("skills/rust-guide.md"),
        "# Rust style\nUse cargo fmt and clippy.\n",
    )
    .unwrap();
    paths
}

fn write_custom_tar_gz(path: &Path, entries: &BTreeMap<String, Vec<u8>>) {
    let tar = build_ustar(entries).unwrap();
    let gz = gzip_compress(&tar).unwrap();
    std::fs::write(path, gz).unwrap();
}

fn make_valid_bundle_entries() -> BTreeMap<String, Vec<u8>> {
    let ws = include_str!("../../../config/workspace.example.toml")
        .as_bytes()
        .to_vec();
    let skill = b"# Skill\nSafe content.\n".to_vec();
    let mut files = BTreeMap::new();
    files.insert("config/workspace.toml".to_owned(), ws);
    files.insert("skills/guide.md".to_owned(), skill);

    let mut digests = BTreeMap::new();
    for (k, v) in &files {
        digests.insert(k.clone(), ContentDigest::of_bytes(v));
    }
    let manifest = ExportManifest {
        format: EXPORT_FORMAT.to_owned(),
        schema_version: SCHEMA_VERSION,
        rookery_version: "0.1.0".to_owned(),
        required_profiles: vec![ProfileName::new("claude-lab").unwrap()],
        files: digests,
    };
    let manifest_bytes = serde_json::to_vec_pretty(&manifest).unwrap();
    let mut all = files;
    all.insert(EXPORT_MANIFEST_PATH.to_owned(), manifest_bytes);
    all
}

#[test]
fn export_and_import_round_trip_with_rebind_and_overwrite_protection() {
    let tmp = TempDir::new().unwrap();
    let paths = init_sample_workspace(&tmp);

    // Drop a machine-local file and secret outside the allowlist; export must NOT include them.
    std::fs::write(
        paths.workspace_dir.join("config/machine.toml"),
        "secret_key = 'sk-ant-api03-SHOULDNEVERBEEXPORTED123456'",
    )
    .unwrap();
    std::fs::write(paths.workspace_dir.join("state.sqlite"), b"sqlite-bytes").unwrap();

    let archive = tmp.path().join("workspace.tar.gz");
    let exported = export_workspace(&paths.workspace_dir, &archive).unwrap();
    assert!(exported.files.contains(&"config/workspace.toml".to_owned()));
    assert!(exported
        .files
        .contains(&"config/dependencies.lock.toml".to_owned()));
    assert!(exported.files.contains(&"swarms/feature.toml".to_owned()));
    assert!(exported.files.contains(&"skills/rust-guide.md".to_owned()));
    assert!(!exported.files.iter().any(|f| f.contains("machine.toml")));
    assert!(!exported.files.iter().any(|f| f.contains("sqlite")));

    let target = tmp.path().join("imported-workspace");
    let rebind = vec![(
        ProfileName::new("claude-lab").unwrap(),
        ProfileName::new("work-claude").unwrap(),
    )];

    // 1. Dry-run validates and reports diff without creating target dir.
    let dry = import_workspace(&paths, &archive, &target, true, &rebind).unwrap();
    assert!(dry.dry_run);
    assert!(!target.exists(), "--dry-run must not write files");
    assert!(dry
        .required_profiles
        .contains(&ProfileName::new("work-claude").unwrap()));
    assert!(!dry
        .required_profiles
        .contains(&ProfileName::new("claude-lab").unwrap()));
    // `work-claude` is not in starter machine.toml, so it must be listed as unbound.
    assert!(dry
        .unbound_profiles
        .contains(&ProfileName::new("work-claude").unwrap()));
    // `codex-lab` IS in starter machine.toml, so it is reported as bound.
    assert!(dry
        .bound_profiles
        .contains(&ProfileName::new("codex-lab").unwrap()));
    assert!(dry.files.iter().all(|f| f.action == ImportFileAction::Add));

    // 2. Real import writes into fresh directory and structurally rewrites profiles.
    let imported = import_workspace(&paths, &archive, &target, false, &rebind).unwrap();
    assert!(!imported.dry_run);
    let imported_ws_text = std::fs::read_to_string(target.join("config/workspace.toml")).unwrap();
    let imported_ws =
        WorkspaceManifest::from_toml_str(&imported_ws_text, "workspace.toml").unwrap();
    let demo = &imported_ws.projects[&rookery_core::ids::ProjectId::new("demo").unwrap()];
    assert!(demo
        .allowed_profiles
        .contains(&ProfileName::new("work-claude").unwrap()));
    assert!(!demo
        .allowed_profiles
        .contains(&ProfileName::new("claude-lab").unwrap()));

    let feature_text = std::fs::read_to_string(target.join("swarms/feature.toml")).unwrap();
    let feature = WorkspaceManifest::from_toml_str(&feature_text, "feature.toml").unwrap();
    let lead = &feature.teams[&rookery_core::ids::TeamName::new("feature").unwrap()].roles
        [&rookery_core::ids::RoleName::new("lead").unwrap()];
    assert_eq!(lead.profile, Some(ProfileName::new("work-claude").unwrap()));

    // 3. Re-importing into the same non-empty directory refuses silent overwrite (Conflict = 6).
    let err = import_workspace(&paths, &archive, &target, false, &rebind).unwrap_err();
    assert_eq!(err.exit_code(), ExitCode::Conflict);

    // 4. Dry-run against the already-imported directory shows unchanged entries.
    let dry2 = import_workspace(&paths, &archive, &target, true, &rebind).unwrap();
    assert!(dry2
        .files
        .iter()
        .all(|f| f.action == ImportFileAction::Unchanged));
}

#[test]
fn export_rejects_secret_canary_in_skill_and_home_path_in_manifest() {
    let tmp = TempDir::new().unwrap();
    let paths = init_sample_workspace(&tmp);
    let archive = tmp.path().join("bad.tar.gz");

    // Secret canary inside a user-authored skill.
    let canary = "sk-ant-api03-CANARYSECRETVALUE1234567890";
    std::fs::write(
        paths.workspace_dir.join("skills/leak.md"),
        format!("Do not copy {canary} into git.\n"),
    )
    .unwrap();
    let err = export_workspace(&paths.workspace_dir, &archive).unwrap_err();
    assert_eq!(err.exit_code(), ExitCode::PolicyDenied);
    assert!(
        !err.redacted_message().contains(canary),
        "error message leaked canary secret"
    );
    std::fs::remove_file(paths.workspace_dir.join("skills/leak.md")).unwrap();

    // Machine-specific home path inside a swarm comment.
    let feature_path = paths.workspace_dir.join("swarms/feature.toml");
    let orig = std::fs::read_to_string(&feature_path).unwrap();
    std::fs::write(
        &feature_path,
        format!("# repo at /home/alice/secret-repo\n{orig}"),
    )
    .unwrap();
    let err = export_workspace(&paths.workspace_dir, &archive).unwrap_err();
    assert_eq!(err.exit_code(), ExitCode::PolicyDenied);
}

#[test]
fn import_rejects_path_traversal_and_absolute_paths() {
    let tmp = TempDir::new().unwrap();
    let paths = init_sample_workspace(&tmp);
    let target = tmp.path().join("out");

    for malicious_path in ["../escape.toml", "swarms/../../escape.toml", "/etc/passwd"] {
        let mut tar = Vec::new();
        let hdr = encode_ustar_header(malicious_path, 4, 0o644, b'0', "").unwrap();
        tar.extend_from_slice(&hdr);
        tar.extend_from_slice(b"evil");
        tar.resize(tar.len() + (512 - 4), 0);
        tar.resize(tar.len() + 1024, 0);
        let archive = tmp.path().join("traversal.tar.gz");
        std::fs::write(&archive, gzip_compress(&tar).unwrap()).unwrap();

        let err = import_workspace(&paths, &archive, &target, true, &[]).unwrap_err();
        assert_eq!(
            err.exit_code(),
            ExitCode::PolicyDenied,
            "path `{malicious_path}` should be denied, got: {err}"
        );
    }
}

#[test]
fn import_rejects_symlinks_hardlinks_devices_and_executables() {
    let tmp = TempDir::new().unwrap();
    let paths = init_sample_workspace(&tmp);
    let target = tmp.path().join("out");

    let cases: &[(&str, u32, u8, &str, &str)] = &[
        ("skills/link.md", 0o644, b'2', "/etc/passwd", "symlink"),
        (
            "skills/hard.md",
            0o644,
            b'1',
            "config/workspace.toml",
            "hardlink",
        ),
        ("skills/dev.md", 0o644, b'3', "", "device"),
        ("skills/fifo.md", 0o644, b'6', "", "fifo"),
        ("skills/exec.md", 0o755, b'0', "", "executable mode bit"),
        (
            "skills/hook.sh",
            0o644,
            b'0',
            "",
            "disallowed script extension",
        ),
    ];

    for (name, mode, typeflag, linkname, label) in cases {
        let mut tar = Vec::new();
        let size = if *typeflag == b'0' { 4 } else { 0 };
        let hdr = encode_ustar_header(name, size, *mode, *typeflag, linkname).unwrap();
        tar.extend_from_slice(&hdr);
        if size > 0 {
            tar.extend_from_slice(b"echo");
            tar.resize(tar.len() + (512 - size), 0);
        }
        tar.resize(tar.len() + 1024, 0);
        let archive = tmp
            .path()
            .join(format!("{}.tar.gz", label.replace(' ', "_")));
        std::fs::write(&archive, gzip_compress(&tar).unwrap()).unwrap();

        let err = import_workspace(&paths, &archive, &target, true, &[]).unwrap_err();
        assert_eq!(
            err.exit_code(),
            ExitCode::PolicyDenied,
            "case `{label}` must be denied, got {err}"
        );
    }
}

#[test]
fn import_rejects_secret_canary_tampered_checksum_unlisted_file_and_bad_schema() {
    let tmp = TempDir::new().unwrap();
    let paths = init_sample_workspace(&tmp);
    let target = tmp.path().join("out");

    // 1. Secret canary inside a valid-checksummed archive.
    let mut with_secret = make_valid_bundle_entries();
    let bad_skill = b"OPENAI_API_KEY=sk-proj-0123456789abcdefghij\n".to_vec();
    with_secret.insert("skills/guide.md".to_owned(), bad_skill.clone());
    // Update manifest checksum so it reaches secret scanning.
    let mut m: ExportManifest = serde_json::from_slice(&with_secret[EXPORT_MANIFEST_PATH]).unwrap();
    m.files.insert(
        "skills/guide.md".to_owned(),
        ContentDigest::of_bytes(&bad_skill),
    );
    with_secret.insert(
        EXPORT_MANIFEST_PATH.to_owned(),
        serde_json::to_vec(&m).unwrap(),
    );
    let p1 = tmp.path().join("secret.tar.gz");
    write_custom_tar_gz(&p1, &with_secret);
    let err = import_workspace(&paths, &p1, &target, true, &[]).unwrap_err();
    assert_eq!(err.exit_code(), ExitCode::PolicyDenied);

    // 2. Tampered file content (checksum mismatch).
    let mut tampered = make_valid_bundle_entries();
    tampered.insert("skills/guide.md".to_owned(), b"tampered!".to_vec());
    let p2 = tmp.path().join("tampered.tar.gz");
    write_custom_tar_gz(&p2, &tampered);
    let err = import_workspace(&paths, &p2, &target, true, &[]).unwrap_err();
    assert!(err.to_string().contains("checksum mismatch"), "{err}");

    // 3. Unlisted smuggled file.
    let mut smuggled = make_valid_bundle_entries();
    smuggled.insert("skills/extra.md".to_owned(), b"smuggled".to_vec());
    let p3 = tmp.path().join("smuggled.tar.gz");
    write_custom_tar_gz(&p3, &smuggled);
    let err = import_workspace(&paths, &p3, &target, true, &[]).unwrap_err();
    assert!(err.to_string().contains("unlisted"), "{err}");

    // 4. Unsupported schema_version.
    let mut bad_schema = make_valid_bundle_entries();
    let mut m2: ExportManifest = serde_json::from_slice(&bad_schema[EXPORT_MANIFEST_PATH]).unwrap();
    m2.schema_version = 99;
    bad_schema.insert(
        EXPORT_MANIFEST_PATH.to_owned(),
        serde_json::to_vec(&m2).unwrap(),
    );
    let p4 = tmp.path().join("bad_schema.tar.gz");
    write_custom_tar_gz(&p4, &bad_schema);
    let err = import_workspace(&paths, &p4, &target, true, &[]).unwrap_err();
    assert!(
        err.to_string()
            .contains("unsupported archive schema_version"),
        "{err}"
    );

    // 5. Disallowed sensitive file (security-scope.toml / machine.toml).
    let mut bad_file = make_valid_bundle_entries();
    bad_file.insert(
        "config/machine.toml".to_owned(),
        b"schema_version = 1\n".to_vec(),
    );
    let p5 = tmp.path().join("machine_in_archive.tar.gz");
    write_custom_tar_gz(&p5, &bad_file);
    let err = import_workspace(&paths, &p5, &target, true, &[]).unwrap_err();
    assert_eq!(err.exit_code(), ExitCode::PolicyDenied);
}

#[test]
fn import_defeats_gzip_archive_bomb() {
    let tmp = TempDir::new().unwrap();
    let paths = init_sample_workspace(&tmp);
    let target = tmp.path().join("out");

    // 34 MiB of zeros compresses to ~34 KiB (well under MAX_COMPRESSED_BYTES,
    // but exceeds MAX_UNCOMPRESSED_BYTES = 32 MiB).
    let bomb_raw = vec![0u8; 34 * 1024 * 1024];
    let bomb_gz = gzip_compress(&bomb_raw).unwrap();
    assert!(bomb_gz.len() < 128 * 1024, "zeros should compress tightly");

    let archive = tmp.path().join("bomb.tar.gz");
    std::fs::write(&archive, bomb_gz).unwrap();

    let err = import_workspace(&paths, &archive, &target, true, &[]).unwrap_err();
    assert!(err.to_string().contains("archive bomb"), "{err}");
}
