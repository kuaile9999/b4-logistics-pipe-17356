#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
TARGET_APP="${1:-${DISPATCHPIPE_APP_DIR:-}}"

if [ -z "$TARGET_APP" ]; then
  if [ -d "/workspace/app" ]; then
    TARGET_APP="/workspace/app"
  else
    TARGET_APP="$(cd "$SCRIPT_DIR/../environment/app" && pwd)"
  fi
fi

echo "[solve.sh] Applying DispatchPipe reference solution to: $TARGET_APP"
for fn in db.py event_reader.py validator.py dedup_store.py dlq_box.py hub_agg.py; do
  cp "$SCRIPT_DIR/files/$fn" "$TARGET_APP/$fn"
done
echo "[solve.sh] Applied 6 upgraded modules cleanly (seed_data.py untouched)."
