#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TEST_ROOT="${1:-${DISPATCHPIPE_TEST_ROOT:-}}"

if [ -n "$TEST_ROOT" ]; then
  export DISPATCHPIPE_TEST_ROOT="$TEST_ROOT"
fi

python3 -B -m unittest discover -s "$SCRIPT_DIR" -v
