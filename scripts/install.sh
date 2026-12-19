#!/usr/bin/env bash
set -euo pipefail

usage() { echo "Usage: install.sh --binary PATH [--prefix DIR] [--yes]" >&2; exit 2; }
binary=""; prefix="${HOME}/.local"; yes=0
while (($#)); do
  case "$1" in
    --binary) (($# >= 2)) || usage; binary=$2; shift 2 ;;
    --prefix) (($# >= 2)) || usage; prefix=$2; shift 2 ;;
    --yes) yes=1; shift ;;
    *) usage ;;
  esac
done
[[ -n "$binary" && -f "$binary" && -x "$binary" ]] || usage
bin_dir="$prefix/bin"
target="$bin_dir/rookery"
mkdir -p "$bin_dir"
if [[ -e "$target" ]]; then
  echo "Existing installation: $target"
  if ((yes == 0)); then read -r -p "Replace it and preserve the previous binary as rookery.previous? [y/N] " answer; [[ "$answer" == [yY] ]] || exit 1; fi
  install -m 0755 "$target" "$bin_dir/rookery.previous"
fi
tmp="$bin_dir/.rookery.$$"
trap 'rm -f "$tmp"' EXIT
install -m 0755 "$binary" "$tmp"
"$tmp" --version >/dev/null
mv -f "$tmp" "$target"
trap - EXIT
echo "Installed $target"
