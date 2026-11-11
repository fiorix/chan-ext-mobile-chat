#!/usr/bin/env bash
set -euo pipefail

: "${HOME:?HOME must be set}"

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
install_root=${MOBILE_CHAT_INSTALL_ROOT:-"${HOME}/.local/lib/mobile-chat"}
chan_home=${CHAN_HOME:-"${HOME}/.chan"}
binary_path="$install_root/mobile-chat-extension"
licenses_dir="$install_root/licenses"
config_dir="$chan_home/extensions"
config_path="$config_dir/mobile-chat.toml"

cd "$repo_root"
cargo build --locked --release -p mobile-chat-extension

install -d "$install_root" "$licenses_dir" "$config_dir"
install -m 0755 target/release/mobile-chat-extension "$binary_path"
install -m 0644 LICENSE-APACHE "$licenses_dir/LICENSE-APACHE"
install -d "$install_root/adapters"
install -m 0644 adapters/*.mjs adapters/package.json adapters/package-lock.json "$install_root/adapters/"
if command -v npm >/dev/null 2>&1; then
    npm ci --prefix "$install_root/adapters" --omit=dev --ignore-scripts --no-audit --no-fund
else
    printf 'Claude requires Node 22+ and npm ci --prefix %s/adapters --omit=dev --ignore-scripts\n' "$install_root" >&2
fi

# Chan launches extensions with its own environment; a desktop app started
# from Finder has no ~/.local/bin on PATH, so `cs` must also resolve as a
# sibling of this binary (locate_binary's fallback).
cs_path=$(command -v cs || true)
if [[ -n "$cs_path" ]]; then
    ln -sfn "$cs_path" "$install_root/cs"
else
    printf 'warning: cs not found on PATH; set MOBILE_CHAT_CS or place cs next to %s\n' "$binary_path" >&2
fi

toml_command=${binary_path//\\/\\\\}
toml_command=${toml_command//\"/\\\"}
config_tmp=$(mktemp "$config_path.tmp.XXXXXX")
trap 'rm -f -- "$config_tmp"' EXIT
printf 'name = "Mobile Chat"\ncommand = "%s"\nargs = []\ncapabilities = ["session-context"]\n' \
    "$toml_command" >"$config_tmp"
chmod 0644 "$config_tmp"
mv -f -- "$config_tmp" "$config_path"
trap - EXIT

printf 'Installed Mobile Chat at %s\nWrote the Chan declaration at %s\nRestart Chan to discover it.\n' \
    "$install_root" "$config_path"
