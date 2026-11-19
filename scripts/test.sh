#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_DIR="${BUILD_DIR:-/tmp/build}"

if [[ ! -f "$BUILD_DIR/CTestTestfile.cmake" ]]; then
    echo "no build found in $BUILD_DIR; run ./scripts/build.sh first" >&2
    exit 2
fi

cd "$BUILD_DIR"
exec env -i \
    PATH="$PATH" \
    HOME="${HOME:-/tmp}" \
    TMPDIR="${TMPDIR:-/tmp}" \
    LANG=C \
    LC_ALL=C \
    ctest --output-on-failure "$@"