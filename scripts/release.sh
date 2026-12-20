#!/usr/bin/env bash
set -euo pipefail
root="$(cd -- "$(dirname -- "$0")/.." && pwd)"
version="${1:-}"
[[ "$version" =~ ^v?[0-9]+\.[0-9]+\.[0-9]+([.-][A-Za-z0-9.-]+)?$ ]] || { echo "Usage: release.sh VERSION [OUTPUT_DIR]" >&2; exit 2; }
out="${2:-$root/dist}"
mkdir -p "$out"
cd "$root"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-3}"
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
./dashboard/build.sh
npm --prefix dashboard test
cargo test --locked -p rookery-server --features embed-dashboard --test api_and_broker
cargo build --release --locked -p rookery-cli --features rookery-server/embed-dashboard
artifact="$out/rookery-${version}-$(rustc -vV | sed -n 's/^host: //p')"
install -m 0755 target/release/rookery "$artifact"
cp -a dashboard/dist "$out/dashboard"
"$artifact" --version > "$artifact.version.txt"
if command -v sha256sum >/dev/null 2>&1; then (cd "$out" && sha256sum "$(basename "$artifact")" "$(basename "$artifact").version.txt" > SHA256SUMS && find dashboard -type f -print0 | sort -z | xargs -0 sha256sum >> SHA256SUMS)
elif command -v shasum >/dev/null 2>&1; then (cd "$out" && shasum -a 256 "$(basename "$artifact")" "$(basename "$artifact").version.txt" > SHA256SUMS && find dashboard -type f -print0 | sort -z | xargs -0 shasum -a 256 >> SHA256SUMS)
else echo "Need sha256sum or shasum" >&2; exit 1; fi
echo "Built checksummed artifact in $out. This script does not publish releases."
