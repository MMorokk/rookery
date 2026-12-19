#!/usr/bin/env bash
set -euo pipefail
prefix="${HOME}/.local"
while (($#)); do case "$1" in --prefix) (($#>=2)) || exit 2; prefix=$2; shift 2;; *) echo "Usage: rollback.sh [--prefix DIR]" >&2; exit 2;; esac; done
bin_dir="$prefix/bin"
[[ -x "$bin_dir/rookery.previous" ]] || { echo "No saved previous binary" >&2; exit 1; }
"$bin_dir/rookery.previous" --version >/dev/null
tmp="$bin_dir/.rookery.rollback.$$"
trap 'rm -f "$tmp"' EXIT
install -m 0755 "$bin_dir/rookery.previous" "$tmp"
if [[ -f "$bin_dir/rookery" ]]; then install -m 0755 "$bin_dir/rookery" "$bin_dir/rookery.failed"; fi
mv -f "$tmp" "$bin_dir/rookery"
trap - EXIT
echo "Rolled back $bin_dir/rookery. State data was left unchanged."
