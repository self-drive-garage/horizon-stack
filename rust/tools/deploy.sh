#!/usr/bin/env bash
# Install source and build into a dedicated directory; never starts actuators/services.
set -euo pipefail
cd "$(dirname "$0")/.."
robot_host="${1:-jetsoncar}"
if [[ ! "$robot_host" =~ ^[a-zA-Z0-9_][a-zA-Z0-9_.@-]*$ ]]; then
    echo 'Invalid SSH host alias.' >&2; exit 2
fi
ssh -o BatchMode=yes "$robot_host" 'mkdir -p "$HOME/xiaobots-rust/src" "$HOME/xiaobots-rust/results"'
rsync -a --delete --exclude target/ --exclude sessions/ --exclude exports/ ./ "$robot_host:xiaobots-rust/src/"
ssh -o BatchMode=yes "$robot_host" 'bash -s' <<'REMOTE'
set -euo pipefail
export CARGO_HOME="$HOME/xiaobots-rust-tools/cargo"
export RUSTUP_HOME="$HOME/xiaobots-rust-tools/rustup"
export PATH="$CARGO_HOME/bin:$PATH"
export CARGO_TARGET_DIR="$HOME/xiaobots-rust/target"
export CARGO_BUILD_JOBS=2
cd "$HOME/xiaobots-rust/src"
command -v cargo >/dev/null || { echo 'Install the pinned rust-toolchain.toml toolchain first.' >&2; exit 1; }
cargo build --release --workspace --locked
cargo test --workspace --locked
bash tools/audit-dependencies.sh --require-binary
echo 'Built and tested. No service was started and no hardware was actuated.'
REMOTE
