# Local packaging scripts

- `release.sh VERSION [OUTPUT_DIR]` runs the Rust quality gates, creates a locked release build for the current host and writes a SHA-256 manifest. It never publishes or downloads dependencies beyond normal Cargo resolution.
- `install.sh --binary PATH [--prefix DIR] [--yes]` installs one already-reviewed executable under `PREFIX/bin`. Replacements are interactive by default, with the old binary saved as `rookery.previous`.
- `upgrade.sh` delegates to the same install operation so backup and validation behavior stays consistent.
- `rollback.sh [--prefix DIR]` restores `rookery.previous` and preserves the failed current binary as `rookery.failed`.

The scripts never authenticate to providers, copy configuration, migrate daemon data, use sudo, edit shell startup files, or publish release artifacts. See `docs/installation.md` before using them on a live installation.
