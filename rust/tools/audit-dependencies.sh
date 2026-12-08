#!/usr/bin/env bash
# Dependency policy checks and explicit dynamic-link evidence. This does not
# prove the absence of statically linked native code in arbitrary dependencies.
set -euo pipefail
cd "$(dirname "$0")/.."
audit_target=''
audit_require_binary=false
for audit_arg in "$@"; do
    case "$audit_arg" in
        --require-binary) audit_require_binary=true ;;
        --*) echo "Unknown audit option: $audit_arg" >&2; exit 2 ;;
        *)
            if [[ -n "$audit_target" || ! "$audit_arg" =~ ^[a-zA-Z0-9_][a-zA-Z0-9_.-]*$ ]]; then
                echo 'Usage: audit-dependencies.sh [--require-binary] [TARGET]' >&2; exit 2
            fi
            audit_target="$audit_arg"
            ;;
    esac
done
audit_target_dir="${CARGO_TARGET_DIR:-target}"
if [[ -n "$audit_target" ]]; then
    # An explicit target describes `cargo build --target TARGET` artifacts.
    audit_binary="$audit_target_dir/$audit_target/release/xiaobots"
else
    audit_target="$(rustc -vV | sed -n 's/^host: //p')"
    audit_binary="$audit_target_dir/release/xiaobots"
fi
if [[ -z "$audit_target" ]]; then echo 'Could not determine Rust target.' >&2; exit 2; fi
audit_tmp="$(mktemp -d)"
trap 'rm -rf "$audit_tmp"' EXIT
cargo tree --locked --target "$audit_target" --edges normal,build > "$audit_tmp/tree.txt"
if grep -E '(^|[[:space:]─])((cxx|cxx-build|autocxx|bindgen|cmake|cc|libwebrtc|webrtc-sys|zstd-sys|lz4-sys|openssl-sys|libudev-sys|aws-lc-sys|ring) v)' "$audit_tmp/tree.txt"; then
    echo 'Rejected known native implementation/build dependency in Rust host graph.' >&2
    exit 1
fi
cargo metadata --locked --format-version 1 --filter-platform "$audit_target" > "$audit_tmp/metadata.json"
# Cargo emits compact JSON with a typed links field. Any non-null links value
# declares a native link contract, which this workspace does not allow. Checking
# every package description is deliberately conservative: Cargo may return
# descriptions not present in the selected platform's resolved dependency graph.
if grep -Eo '"links"[[:space:]]*:[[:space:]]*"[^"[:cntrl:]]*"' "$audit_tmp/metadata.json" > "$audit_tmp/links.txt"; then
    cat "$audit_tmp/links.txt" >&2
    echo 'Rejected native links metadata; investigate the package before changing policy.' >&2
    exit 1
fi
cat "$audit_tmp/tree.txt"
echo "Dependency denylist and native-links metadata checks passed for $audit_target."
if [[ ! -f "$audit_binary" ]]; then
    echo "Native binary NOT AUDITED: release artifact missing at $audit_binary." >&2
    if "$audit_require_binary"; then exit 1; fi
    exit 0
fi
case "$(uname -s)" in
    Linux) readelf -d "$audit_binary" > "$audit_tmp/dynamic.txt" ;;
    Darwin) otool -L "$audit_binary" > "$audit_tmp/dynamic.txt" ;;
    *)
        echo 'Native binary NOT AUDITED: unsupported host inspection tools.' >&2
        if "$audit_require_binary"; then exit 1; fi
        exit 0
        ;;
esac
cat "$audit_tmp/dynamic.txt"
if grep -E 'libstdc\+\+|libc\+\+' "$audit_tmp/dynamic.txt"; then
    echo 'Rejected dynamically linked C++ runtime.' >&2
    exit 1
fi
echo "Dynamic-link inspection passed for $audit_binary; no C++ runtime import found."
