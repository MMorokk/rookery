#!/usr/bin/env bash
set -euo pipefail

# Deterministic build script for the embedded rookery web dashboard (Task 10).
# Run inside the repository nix dev shell:
#   nix-shell --run './dashboard/build.sh'

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

npm ci --no-audit --no-fund
npm run build
