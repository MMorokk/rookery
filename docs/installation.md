# Installation and upgrades

## Build locally

From the repository root, enter the checked-in Nix development environment and run `scripts/release.sh v0.1.0`. The script runs formatting, Clippy, workspace tests, builds the dashboard with its npm lockfile, and performs a locked release build. It writes the binary, standalone dashboard assets, version output, and SHA-256 manifest to `dist/`. It builds only the current host target and never publishes artifacts. The server currently does not embed or serve the generated dashboard assets, so they are shipped separately and require a future server integration before the browser UI is available from the release binary.

## Install a reviewed binary

Verify the downloaded release against its published SHA-256 manifest first. Then run:

```sh
scripts/install.sh --binary ./rookery-v0.1.0-x86_64-unknown-linux-gnu --prefix "$HOME/.local"
```

The installer places the executable at `~/.local/bin/rookery`. It asks before replacing an existing binary and keeps the previous executable as `rookery.previous`. Use `--yes` for automation only after independently verifying the artifact. The installer does not use sudo, edit shell startup files, change provider login state, start inference, or modify daemon state.

## Upgrade and rollback

Upgrade uses the same verified installer path:

```sh
scripts/upgrade.sh --binary ./rookery-v0.1.1-x86_64-unknown-linux-gnu --prefix "$HOME/.local"
```

Run `scripts/rollback.sh --prefix "$HOME/.local"` to restore the previous executable. Application state and SQLite data remain in place. Before upgrading a live daemon, stop it through its operator interface and preserve a private database backup. Confirm status and run diagnostics after restart.

## Platform support

The manual release workflow currently builds Linux x86_64 artifacts and standalone dashboard assets. Cross-platform builds are disabled until runtime behavior and packaging are verified on those systems. Consult the verification report for tested runtime and adapter combinations. No credentials or model weights are part of an artifact.

The Rust binary can be installed without Rust on the target machine. Provider CLI tools and optional local inference services are separate user-managed dependencies. The release workflow is manually triggered and uploads CI artifacts only. Signing and public release publishing are not configured.
