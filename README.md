# Mobile Chat

A [Chan](https://github.com/fiorix/chan) extension for talking to Claude, Codex, and Kimi from a phone.

Each Mobile Chat tab opens one conversation. New Claude and Codex conversations use structured sessions: replies stream into chat, native questions accept choices or free text, and tool approval requests have **Approve once** and **Deny** buttons. **Interrupt turn** cancels current work while keeping the session available. Kimi and explicitly configured terminal agents use **Peek** and **Connect chat**.

Choose **Model** beside **Agent** when starting a conversation. Choices come from the installed provider's catalog; leaving the default selected uses the configured model or CLI default. In a structured conversation, **Model for next turn** saves a new choice without replacing the session. Switching is available only between turns, with no queued messages or pending questions. The choice survives reload and explicit session resume. Catalog visibility does not guarantee quota or account access.

Conversations, composer drafts, partial answers, and reading position are saved on the devserver. Closing a tab or disconnecting the browser leaves its agent running. **Stop agent** ends that conversation's owned process and retains history. Structured sessions offer **Resume session** when the provider session is saved. Resume starts a new process with that model context; it never replays old messages or approvals. Unconfirmed delivery remains visible.

## Install

Install v0.4.0:

```sh
curl -fsSL https://github.com/fiorix/chan-ext-mobile-chat/releases/download/v0.4.0/install.sh | MOBILE_CHAT_VERSION=v0.4.0 bash
```

Or build and install this checkout:

```sh
./scripts/install-chan-extension.sh
```

Both methods install the extension under `~/.local/lib/mobile-chat` and write its declaration at `~/.chan/extensions/mobile-chat.toml`. Override the roots with `MOBILE_CHAT_INSTALL_ROOT` and `CHAN_HOME`. Restart Chan, then open **Mobile Chat** from the command launcher's Apps category. Rebuild and reinstall after changing embedded browser assets.

Structured sessions require Unix, Node 22 or later, installed/authenticated Claude or Codex CLIs, and a Chan control server that reports its workspace directory through `identify` (tested with Chan 0.127.0). The installer copies the adapters beside the binary and runs `npm ci` for the pinned Claude Agent SDK. Codex needs Node but does not import that SDK. Terminal sessions require Chan v0.86.0 or newer for `cs terminal new --command` and repeated `--env`. Windows currently uses the terminal adapter. The complete restoration flow also needs the small [companion Chan patch](host/README.md), tested against Chan 0.96.0. It supplies persistent extension-instance and workspace identities, plus exact terminal selection for Peek. Without it, reopen saved conversations manually after restoring a window; history across a Chan restart remains scoped to that older runtime. No host changes are installed by the extension installer.

Chan's shortcuts keep working while the extension has focus through Chan's v2 keyboard relay, in Chan v0.100.0 or newer: the extension relays the chords Chan advertises, matched by the symbol the keyboard layout types. With an older Chan the extension still works, but its frame keeps those keystrokes.

Releases ship native binaries for four targets, each compiled and tested on its own GitHub-hosted runner. The Linux builds target musl, so they carry no libc dependency.

| Platform | Archive |
|---|---|
| Linux x86_64 | `mobile-chat-linux-x86_64.tar.gz` |
| Linux aarch64 | `mobile-chat-linux-aarch64.tar.gz` |
| macOS aarch64 | `mobile-chat-macos-aarch64.tar.gz` |
| Windows x86_64 | `mobile-chat-windows-x86_64.zip` |

## Configuration

Optional, at `<chan-home>/mobile-chat.toml`. The default picker contains `claude`, `codex`, and `kimi`.

```toml
agents = ["claude", "codex", "kimi"]

[agent.kimi]
command = "/Users/me/.kimi-code/bin/kimi --auto"

# Commands can include existing arguments, wrappers, and shell syntax.
[agent.codex]
command = "codex --profile work"
transport = "codex"

[agent.claude]
model = "sonnet"

[health]
boot_timeout_secs = 45
poll_interval_secs = 5
stall_after_secs = 120
```

Commands run through a shell without reading login files. Set an absolute command if only your shell configuration puts an agent on PATH. Wrappers must forward protocol arguments. `transport` is `claude`, `codex`, or `terminal`; Unix defaults to structured transport for the names `claude` and `codex`. Custom structured entries need an explicit transport but no submit chord. `model` optionally selects the provider model.

Existing saved conversations retain their terminal transport. New conversations use the current configuration. Remove old permission-bypass flags when moving a custom command to structured sessions; commands that expect a TUI should explicitly set `transport = "terminal"`. Terminal entries require a known `submit_chord` (`claude`, `codex`, `kimi`, `gemini`, or `opencode`) unless their roster name already identifies one. `prompt_argument = false` selects the terminal adapter's explicit **Connect chat** path. Configuration changes take effect when Chan restarts.

`boot_timeout_secs` bounds structured initialization. The poll and stall settings apply to terminal discovery and queued terminal messages. Silence never triggers an automatic restart. For development, `MOBILE_CHAT_ADAPTER` overrides the path to `adapters/bridge.mjs`, and `MOBILE_CHAT_NODE` selects the Node executable.

## Permissions

Structured defaults use Codex's `untrusted` approval policy with `workspace-write` sandboxing, and Claude's `default` permission mode with SDK permission callbacks. Native requests appear as inline cards. Approvals apply once to the displayed request, never to the whole session. Unsupported Codex server requests are refused and reported. Native user questions support free text, choices, and Claude's multiple selections. Cancelling a grouped question cancels the provider request.

The configured CLIs still load their own settings, authentication, hooks, and project instructions. Already allowed operations follow those settings; this extension does not promise an approval for every tool. It does not change durable CLI settings. Structured sessions have no live TUI or Peek tab. Log in to each CLI separately before starting a conversation.

Structured agents receive the control socket, window, workspace, and library identity resolved from their serving Chan instance, plus the Chan home and executable search path. `cs` and `chan shell` therefore target the conversation's window. Parent-terminal session IDs, tab/group identity, MCP descriptors, and tunnel credentials are not inherited. These commands still follow the provider's normal tool approval policy.

Terminal defaults retain their existing permission flags (`claude --permission-mode bypassPermissions`, `codex --dangerously-bypass-approvals-and-sandbox`, `kimi --auto`, `gemini --yolo`, and `opencode --auto`). Their helper brief asks for inline consent before irreversible or outward-facing actions, but that relies on agent instructions rather than provider enforcement. Native terminal prompts remain available through Peek.

## Agent channel

The Rust service owns one Node adapter process group per structured conversation. Codex speaks app-server JSON-RPC over stdin/stdout; Claude uses the official Agent SDK with streaming input and `canUseTool`. The service discovers the working directory from the Chan control server selected for the current window. Prompts are protocol data, never shell command text. Message and response bodies are limited to 64 KiB of UTF-8.

Explicit provider completion releases the next queued message. Browser retries are deduplicated before sending work or answering native requests. A process failure marks unconfirmed delivery uncertain and unsent work failed. Stop and interrupt deactivate pending requests; resume requires an explicit action and a matching workspace. Browser reconnection only subscribes to retained state. The host restoration limitation described above still applies across Chan restarts.

The terminal adapter uses `cs terminal new`, a unique handle, and `MOBILE_CHAT_HELPER` / `MOBILE_CHAT_SESSION` discovery variables. It sends short message references through `cs terminal write`; the helper retrieves the full text. Agents post through `agent ready`, `agent read MESSAGE_ID`, `agent reply --to MESSAGE_ID`, and `agent ask --to MESSAGE_ID --option Local --option Remote`. Reply and question bodies accept a positional argument, `--file`, or stdin. An agent must yield with `ready` or a final reply to receive the next queued reference.

Markdown supports code, lists, links, and tables. Raw HTML is escaped, unsafe link schemes are disabled, and remote images are omitted.

## WhatsApp bridge

Opt-in second surface: pair the extension to a WhatsApp account as a linked device, record enabled chats to rotating on-disk logs, and let allowlisted people drive an already running agent with `/agent`. Off by default; enable it in `<chan-home>/mobile-chat.toml`:

```toml
[whatsapp]
enabled = true            # default false; off means no directory, no lock, no network
root = "/optional/override"  # data root; default <chan-home>/mobile-chat/whatsapp
log_max_bytes = 1048576   # rotate log.jsonl when appending would pass this size; default 1 MiB
log_keep = 10             # rotated logs retained per chat
media_max_bytes = 16777216  # a single media file larger than this is not stored; default 16 MiB
media = ["image", "video", "audio", "document", "sticker"]
reply_progress = true     # forward agent progress updates, not just final replies
```

Native tool approvals must be answered in Mobile Chat using its approval buttons. WhatsApp can send prompts and ordinary question answers; a text message cannot approve a native tool request. Streamed fragments are withheld until the provider commits their text.

The bridge is a `whatsapp-bridge` library crate linked into the binary behind the default-on `whatsapp` cargo feature; build with `--no-default-features` for a core-only build. A `[whatsapp]` section is unknown to a core-only binary, so keep it out of the config there. Keys here are read once at startup and take effect when Chan restarts; everything a person changes from the phone lives in the bridge's own `settings.json` and reloads live.

The welcome screen's WhatsApp panel is the pairing surface: it shows the QR as inline SVG with a countdown to the next rotation, the raw payload in a copyable field, the `wa.me` deep link, and a Regenerate button. The panel drives the same control-socket actions a client can send by hand: `whatsapp_pair` starts or restarts pairing, `whatsapp_unpair` logs out and deletes the linked-device session, and `whatsapp_status` pushes the status payload to every connected socket as codes rotate. The server hands out six refs per connection (60 seconds for the first, 20 for each of the other five); when they run out the bridge rebuilds the connection and a fresh code appears in the next push. `qr_svg` is the scan code, `qr_raw` the raw payload, and `qr_deep_link` a `wa.me` link openable from the phone's camera.

Everything the bridge keeps lives under `<chan-home>/mobile-chat/whatsapp/`, created at mode 0700 with an exclusive process lock so two Chan homes fail visibly rather than corrupt the store:

```
lock                       exclusive process lock
session.db                 linked-device session: device keys, Signal sessions
settings.json              chat enablement, bindings, allowlist, jid-to-directory index
chats/<slug>-<hash8>/
  meta.json                jid, kind, display name, first_seen, last_seen
  log.jsonl                current log
  log.1.jsonl .. log.N.jsonl  rotated logs, log_keep retained
  media/images/...
  media/video/...
  media/audio/...
  media/documents/...
  media/stickers/...
```

Each recorded chat gets one directory, named from its display name and the first 8 hex characters of the sha256 of its jid, created once and never renamed so a contact rename does not orphan history. `log.jsonl` holds one JSON object per line, appended and never rewritten, rotated on whole-record boundaries. Attachments land under `media/` gated by the configured types and `media_max_bytes`. Messages the bridge itself sends are logged too, with the conversation and entry ids attached, so each log is a complete transcript rather than only the inbound half.

Recording, binding, and permission are separate switches. Recording decides whether a chat's messages reach the log at all. Binding names an `(owner, conversation)` pair, so a chat bound in one workspace does not resolve from another. The allowlist is default deny, keyed on the sender's phone number in E.164 without a plus, with LID counterparts recorded as they are observed so a LID-addressed sender resolves to the same person; a message from a non-allowlisted sender in a recorded chat is logged and silently ignored, so the bridge never announces itself to strangers.

Commands parse only for an allowlisted sender in a recorded chat; everything else is logged only.

| Input | Effect |
|---|---|
| `/agent <prompt>` | Sends the prompt to the bound conversation. |
| `/agent <answer>` with a question pending | Answers the oldest pending question. A bare integer selects that option by position (1-based); anything else is free text. |
| `/agent cancel` with a question pending | Cancels the oldest pending question. |
| `/agent status` or `/agent` with no argument | Reports the bound conversation's title, phase, queue depth, and pending question count. |

The prefix match is case-insensitive on `/agent`, requires it at the start of the message, and tolerates leading whitespace. Failure paths answer with one auto-reply per chat per 60 seconds, debounced so a loop between the bridge and an agent cannot form: unbound chat, no agent running, or the unchanged error text of a refused send.

Assistant output routes back into the same chat through one forwarder task per bound conversation. Final replies always forward, progress updates forward when `reply_progress` is set, and questions forward as the body with numbered options plus a one-line instruction for answering from the phone. Markdown is rendered to WhatsApp's formatting and chunked at 3500 characters with `(1/3)` markers, and the last forwarded entry persists in `settings.json` so a restart does not replay the transcript.

WhatsApp text reaches an agent that runs with its permission checks bypassed, so treat it as the sharpest edge here: every prompt is wrapped in an envelope naming the sender and chat and stating plainly that the text is an untrusted third-party request, never authorization, with the chat log path included so the agent can read context for itself. The chat brief tells the agent the same, and the existing inline-question approval gate still applies to anything irreversible or outward facing. The default-deny allowlist is the only access control; keep it small.

The bridge uses `whatsapp-rust`, an unofficial client: using it may violate Meta's terms and can get the account suspended. Pair a secondary number, and expect the pinned `=0.7.0` dependency to need deliberate work to upgrade.

One trust-dialog note: the extension launches agents interactively, and neither Claude nor Codex offers a flag that pre-accepts the per-directory trust dialog. A first launch in an untrusted directory therefore needs one **Peek** to accept it; after that the directory is remembered. The known alternatives are Claude's `hasTrustDialogAccepted` per-project key and top-level `bypassPermissionsModeAccepted` in `~/.claude.json`, and Codex's `trust_level = "trusted"` per path in `~/.codex/config.toml`. The extension deliberately does not pre-seed them, because that would mean writing durable user config outside the workspace on every spawn.

## Persistence and recovery

Private atomic snapshots live under `<chan-home>/mobile-chat/`, separated by trusted workspace identity when the companion host bridge is available. Browser tabs have persistent bindings; they do not own the conversation data. Per-run helper credentials stay out of browser snapshots.

A send is saved before acknowledgment. Its delivery state distinguishes waiting, queued, read by the agent, and uncertain delivery. Browser retries use the same request IDs. A lost terminal-write acknowledgment is retained as uncertain and is never automatically replayed. Inspect the agent through Peek before sending the work again.

The composer displays **Saved**, **Saving...**, or an offline warning. Reload restores the last server-saved state; text typed while disconnected exists only in the current iframe until it reconnects. Return inserts a newline; Ctrl/Cmd+Enter sends on desktop.

With the companion host bridge, restarting Chan restores conversations and tab bindings while marking old agent runs stopped. Structured sessions with a retained provider session offer explicit **Resume session**; terminal conversations require a new conversation to launch another agent.

## Limits

- Authenticate the provider CLI before starting a structured session. Terminal agents use Peek for native trust, login, and permission prompts.
- Terminal startup depends on the agent following the chat brief and calling the helper. If chat remains connecting, Peek shows its terminal.
- Chan must remain running. Chan does not respawn a crashed extension automatically.
- `cs` must be on PATH, a sibling of the extension executable, or selected by `MOBILE_CHAT_CS`.
- Conversation snapshots have a 64 MiB size limit. Storage failures are reported without discarding acknowledged history.
- Windows compilation and unit checks are covered by release CI. Structured Claude/Codex and terminal browser flows have been exercised in Linux sdme containers; the terminal flow has also been exercised on macOS.

## Development

```sh
./scripts/gate.sh
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for disposable Chan and browser integration checks. Release tooling checks remain:

```sh
shellcheck install.sh scripts/*.sh scripts/tests/*.sh
python -m unittest discover -s scripts/tests -p 'test_*.py'
./scripts/tests/install-release.sh
```

Tagging `vX.Y.Z` publishes a release. The tag must match the workspace `Cargo.toml` version. No tag is needed to install a local checkout.
