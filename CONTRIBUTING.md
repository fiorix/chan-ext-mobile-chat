# Contributing

Keep changes narrow, use conventional commit messages, stage explicit pathspecs, review the staged diff, and run the repository checks before committing.

## Documentation

- Describe the repository as it works now. Do not organize reference documentation around staged delivery labels, task or review language, or development-process framing.
- Keep development history only in `CHANGELOG.md`.
- Do not use em dashes. Prefer a colon, period, comma, or parentheses.
- Keep each prose paragraph and list item on one logical line. Tables, code fences, and license text retain their native formatting.

## Checks

```sh
./scripts/gate.sh
```

That runs `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, and `cargo test`, plus the adapter protocol, keyboard relay, and WhatsApp and Telegram panel tests on Unix. Use Node 22 or later for the structured adapters. Run the checks after the last implementation edit.

A change to Chan's keyboard relay in `assets/app.js` also runs its focused test, which executes the relay block as shipped against keydowns from published keyboard layouts:

```sh
node --test scripts/tests/keyboard-relay.test.mjs
```

## WhatsApp bridge

Delivery, bindings, chat logs, and the `/agent` grammar are the transport-neutral `bridge-core` crate, which must not depend on `whatsapp-rust`; `whatsapp-bridge` holds what is WhatsApp's own.

The bridge is exercisable without a WhatsApp account. Everything except the live socket runs against seams:

- `Sink`, the send trait, and `WaSink`, which adds downloads and identity lookups, have recording stubs in the routing and forwarder tests that capture what would have been sent and downloaded instead of touching the network.
- The `Host` trait has an in-memory fake: a mutable conversation view plus its notification broadcast, driving binding resolution, envelope delivery, question round trips, and lagged-broadcast recovery by full diff.
- `whatsapp-rust` events are synthetic, built with the crate's `bon` builders and converted at the edge, so pairing and conversion logic tests never connect.
- The activity record takes injected events, so `crates/whatsapp-bridge/tests/watch.rs` runs the real socket server and the real client over a Unix socket, including a client that stops reading and a stale socket file.

Run the bridge suite with:

```sh
cargo test -p bridge-core -p whatsapp-bridge
```

To check the Activity view by eye, serve `assets/` through a browser automation tool with a fake `/control` WebSocket that answers `whatsapp_watch` and `whatsapp_watch_backfill`, and include hostile text in the fixtures. Check it at phone width in light and dark.

For a manual pairing test, install the extension into a throwaway Chan home as in the integration checks below, add `[whatsapp] enabled = true` to its `mobile-chat.toml` (the keys are documented in `README.md`), restart Chan, and drive `whatsapp_pair` over the control socket. The status payload carries the QR as inline SVG and a `wa.me` deep link. Pair a secondary number; the terms-of-service risk of an unofficial client is documented in `README.md`.

## Telegram bridge

`telegram-bridge` holds what is Telegram's own, over `bridge-core`. Its tests, and the extension's in `src/telegram_tests.rs`, run the real bot against a fake Bot API on loopback. No test may contact Telegram, and none needs a real token.

```sh
cargo test -p bridge-core -p telegram-bridge
cargo test -p mobile-chat-extension
node --test scripts/tests/telegram-panel.test.mjs
```

The `telegram` and `whatsapp` features are independent. After changing code behind either, check the combinations the gate does not build:

```sh
cargo clippy -p mobile-chat-extension --all-targets --no-default-features -- -D warnings
cargo clippy -p mobile-chat-extension --all-targets --no-default-features --features telegram -- -D warnings
cargo clippy -p mobile-chat-extension --all-targets --no-default-features --features whatsapp -- -D warnings
```

Start processes with `child::command`, which keeps the bot token out of them. Clippy refuses `Command::new` elsewhere in the extension.

To check the panel by eye, serve `assets/` with a fake `/control` WebSocket as for the Activity view. Push a `telegram_status` frame, answer `telegram_users`, `telegram_chats`, and `telegram_enroll`, and include hostile names.

## Integration checks

Rust tests cover atomic persistence, helper authentication over a real loopback WebSocket, scope retirement, duplicate requests, drafts, direct launch, explicit connection, terminal-write failures, and stopping. A fake `cs` executable checks observable command arguments and delivery counts. The gate therefore needs permission to bind loopback sockets.

The browser regression uses real Chan terminals with a deterministic interactive agent. Start with a throwaway Chan home and workspace, using a Chan build with the [companion bridge](host/README.md):

```sh
mc_test=$(mktemp -d)
mkdir -p "$mc_test/home" "$mc_test/workspace"
CHAN_HOME="$mc_test/home" MOBILE_CHAT_INSTALL_ROOT="$mc_test/install" ./scripts/install-chan-extension.sh
```

Write `$mc_test/home/mobile-chat.toml` with the following content, replacing both absolute paths. The Node fixture accepts the initial prompt used by Claude/Codex and all three submit chords. Kimi exercises explicit **Connect chat**.

```toml
agents = ["claude", "codex", "kimi"]
[health]
poll_interval_secs = 1
[agent.claude]
transport = "terminal"
command = "node /absolute/checkout/scripts/tests/agent-fixture.mjs /absolute/test/agent-events.jsonl"
[agent.codex]
transport = "terminal"
command = "node /absolute/checkout/scripts/tests/agent-fixture.mjs /absolute/test/agent-events.jsonl"
[agent.kimi]
command = "node /absolute/checkout/scripts/tests/agent-fixture.mjs /absolute/test/agent-events.jsonl"
```

Start Chan in a separate terminal and use its printed authenticated URL:

```sh
CHAN_HOME="$mc_test/home" CHAN_UPDATE_CHECK=0 chan serve "$mc_test/workspace" --standalone --port 0 --no-browser
```

Install the browser test dependency outside the repository and run the flow:

```sh
npm install --prefix "$mc_test/tools" playwright
PLAYWRIGHT_BROWSERS_PATH="$mc_test/browsers" "$mc_test/tools/node_modules/.bin/playwright" install chromium
MOBILE_CHAT_PLAYWRIGHT="$mc_test/tools/node_modules/playwright/index.mjs" \
PLAYWRIGHT_BROWSERS_PATH="$mc_test/browsers" \
MOBILE_CHAT_TEST_URL='http://127.0.0.1:PORT/?t=TOKEN' \
MOBILE_CHAT_TEST_EVENTS="$mc_test/agent-events.jsonl" \
MOBILE_CHAT_TEST_OUTPUT="$mc_test/screenshots" \
node scripts/tests/browser-flow.mjs
```

The browser checks reload, drafts, pending answers, reconnect, lost acknowledgments, independent conversations, long history, reading position, messages above 4096 bytes, Peek, stopping one agent, and closing/reopening a chat. It saves a mobile screenshot and captures the page on failure. Shut down the disposable Chan process afterward; closing the test browser intentionally leaves agents running.

For a current devserver without the companion bridge, use `scripts/tests/browser-devserver.mjs` with the same environment variables and fixture configuration. It verifies launch, inline questions, manual reopening after reload, saved drafts, messages above 4096 bytes, conversation isolation, stopping, and browser exceptions. Automatic tab restoration and exact Peek selection remain dependent on the host bridge. To exercise private control-socket discovery, start the disposable devserver with `XDG_RUNTIME_DIR` unset. Run the devserver and browser inside an sdme container when testing alongside a live Chan instance; keep the container's Chan home and workspace separate from the user's.

For structured sessions, run `node --test adapters/tests/*.test.mjs`, then test authenticated Claude and Codex in an isolated sdme devserver. Use the normal structured defaults (remove the fixture commands and `transport = "terminal"`), optionally set `[agent.claude] model = "sonnet"`, and run:

```sh
MOBILE_CHAT_PLAYWRIGHT="$mc_test/tools/node_modules/playwright/index.mjs" \
MOBILE_CHAT_TEST_URL='http://127.0.0.1:PORT/?t=TOKEN' \
MOBILE_CHAT_TEST_WORK="$mc_test" \
MOBILE_CHAT_TEST_OUTPUT="$mc_test/screenshots" \
node scripts/tests/browser-structured.mjs claude
# Repeat with codex.
```

This Linux test sends real model requests and creates uniquely named files only under `MOBILE_CHAT_TEST_WORK`. It checks streaming completion, a native question, denial without execution, approval after reconnect, interruption, explicit resume in a new process with retained context, and stopping a running shell command. A failing test intentionally leaves the conversation visible for diagnosis; stop its agent or the disposable devserver afterward. The test directory should be outside the workspace so permission requests exercise the provider boundary.

With the same environment, run `node scripts/tests/browser-models.mjs claude` and `node scripts/tests/browser-models.mjs codex` for model selection and Chan control access. These tests discover models, select two different models in one conversation, verify reload and resume, and inspect the provider's local session log to confirm the model actually changed. They also run `cs pane list --json` and `chan shell pane list --json` through each agent and verify the returned window identity. They expect the disposable Chan home at `$MOBILE_CHAT_TEST_WORK/home` and workspace at `$MOBILE_CHAT_TEST_WORK/workspace`. They send real model requests and save screenshots at mobile width.

Also smoke-test Kimi and explicitly configured terminal agents with their existing settings. Native trust, login, or permission prompts belong in Peek. For Kimi, wait for the normal prompt before choosing **Connect chat**. Verify a completed reply, a question, and a response to the answer. Do not automatically submit bootstrap text into a native startup dialog.

Finally, verify through `https://gw.chan.app` on a phone. A local browser check does not establish gateway authentication, forwarding, or soft-keyboard behavior on the user's device.

Reinstall the extension before every integration run involving asset or Rust changes. The embedded assets come from the built executable.
