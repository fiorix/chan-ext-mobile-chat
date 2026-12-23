#!/usr/bin/env bash
set -euo pipefail

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_root"

cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

case "$(uname -s)" in
    Linux | Darwin)
        node --test adapters/tests/*.test.mjs scripts/tests/keyboard-relay.test.mjs scripts/tests/telegram-panel.test.mjs scripts/tests/whatsapp-panel.test.mjs
        ;;
esac
