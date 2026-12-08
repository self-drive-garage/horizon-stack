#!/usr/bin/env bash
# The shipped graph has no command consumer or ARM/ACTUATE path.
set -euo pipefail
cd "$(dirname "$0")/.."
verify_binary="${CARGO_TARGET_DIR:-target}/release/xiaobots"
verify_output="${1:?Usage: verify-no-motion.sh NEW_OUTPUT_DIRECTORY}"
mkdir -- "$verify_output"
verify_output="$(cd -- "$verify_output" && pwd)"
"$verify_binary" inspect --deployment deployments/jetcar-probe-camera-live.json > "$verify_output/graph.json"
"$verify_binary" run --deployment deployments/jetcar-probe-camera-live.json \
    --duration 4 --record "$verify_output/session" | tee "$verify_output/run.json"
"$verify_binary" session --session "$verify_output/session" --require-no-loss > "$verify_output/session.json"
echo "No-motion run and recording verification saved in $verify_output"
