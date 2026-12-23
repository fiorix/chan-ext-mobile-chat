# Mobile Chat

A [Chan](https://github.com/fiorix/chan) extension for talking to Claude, Codex, and Kimi from a phone.

Each Mobile Chat tab opens one conversation. New Claude and Codex conversations use structured sessions: replies stream into chat, native questions accept choices or free text, and tool approval requests have **Approve once** and **Deny** buttons. **Interrupt turn** cancels current work while keeping the session available. Kimi and explicitly configured terminal agents use **Peek** and **Connect chat**.

Choose **Model** beside **Agent** when starting a conversation. Choices come from the installed provider's catalog; leaving the default selected uses the configured model or CLI default. In a structured conversation, **Model for next turn** saves a new choice without replacing the session. Switching is available only between turns, with no queued messages or pending questions. The choice survives reload and explicit session resume. Catalog visibility does not guarantee quota or account access.

Conversations, composer drafts, partial answers, and reading position are saved on the devserver. Closing a tab or disconnecting the browser leaves its agent running. **Stop agent** ends that conversation's owned process and retains history. Structured sessions offer **Resume session** when the provider session is saved. Resume starts a new process with that model context; it never replays old messages or approvals. Unconfirmed delivery remains visible.

## Install

Install v0.6.0:

```sh
curl -fsSL https://github.com/fiorix/chan-ext-mobile-chat/releases/download/v0.6.0/install.sh | MOBILE_CHAT_VERSION=v0.6.0 bash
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
command_max_age_secs = 300  # refuse /agent commands older than this; at least 1
watch_events_per_chat = 200  # recent events the Activity view keeps per chat, in memory; 1 to 2000
```

Native tool approvals must be answered in Mobile Chat using its approval buttons. WhatsApp can send prompts and ordinary question answers; a text message cannot approve a native tool request. Streamed fragments are withheld until the provider commits their text.

The bridge is a `whatsapp-bridge` library crate linked into the binary behind the default-on `whatsapp` cargo feature; build with `--no-default-features` for a core-only build, or add `--features telegram` to that for one with only the [Telegram bridge](#telegram-bridge). A `[whatsapp]` section is unknown to a core-only binary, so keep it out of the config there. Keys here are read once at startup and take effect when Chan restarts; everything a person changes from the phone lives in the bridge's own `settings.json` and reloads live.

The welcome screen's WhatsApp panel is the pairing surface: it shows the QR as inline SVG with a countdown to the next rotation, the raw payload in a copyable field, the `wa.me` deep link, and a Regenerate button. The panel drives the same control-socket actions a client can send by hand (`whatsapp_allowlist` reads the allowlist, `whatsapp_allow` changes it, and `whatsapp_trust_sender` pins a LID to a number): `whatsapp_pair` starts or restarts pairing, `whatsapp_unpair` stops the connection and deletes the local linked-device session (remove the device from the phone's Linked Devices list as well), and `whatsapp_status` pushes the status payload to every connected socket as codes rotate. The server hands out six refs per connection (60 seconds for the first, 20 for each of the other five); when they run out the bridge rebuilds the connection and a fresh code appears in the next push. `qr_svg` is the scan code, `qr_raw` the raw payload, and `qr_deep_link` a `wa.me` link openable from the phone's camera.

The status `state` is one of `disabled`, `locked`, `unpaired`, `unlinked`, `pairing`, `connected`, `reconnecting`, or `error`. `unlinked` follows `whatsapp_unpair`: there is no session and nothing runs until Regenerate. `reconnecting` means a linked session exists and its stream is down, at startup or after a drop; `jid` and `push_name` stay populated and no new pairing is needed. When the server ends the session the state is `unpaired` with the reason in `error`, and Regenerate deletes the dead session and starts a new pairing. After another client takes over the session, a ban, or a refused connection the bridge stops with `error` set rather than retrying against the server; Regenerate reconnects.

Everything the bridge keeps lives under `<chan-home>/mobile-chat/whatsapp/`, created at mode 0700 with an exclusive process lock so two Chan homes fail visibly rather than corrupt the store:

```
lock                       exclusive process lock
session.db                 linked-device session: device keys, Signal sessions (plus SQLite -wal and -shm)
settings.json              chat enablement, bindings, allowlist, linked account, jid-to-directory index
watch.sock                 read-only socket for `whatsapp watch`, mode 0600, while the extension runs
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

Each recorded chat gets one directory, named from its display name and the first 8 hex characters of the sha256 of its jid, created once and never renamed so a contact rename does not orphan history. `log.jsonl` holds one JSON object per line, appended and never rewritten, rotated on whole-record boundaries. Attachments land under `media/` gated by the configured types and `media_max_bytes`. Messages the bridge itself sends are logged too, with the conversation and entry ids attached, so each log is a complete transcript rather than only the inbound half. The last 1000 message ids per chat are remembered so a redelivered message neither logs nor runs twice; that window is rebuilt from the chat's logs when the chat first opens after a restart, skipping a line torn by a crash.

Chats appear in the panel as soon as the linked account sees a message in them, so a chat can be enabled before anything about it is stored. That list is held in memory, capped at the 256 most recently seen chats, and lost on restart; until a chat is recorded the bridge adds nothing about it to `settings.json` or `chats/`. `session.db` is the WhatsApp protocol store and does hold protocol state for peers that message the account, such as Signal sessions and LID mappings. Status updates, broadcast lists, and newsletters are not listed.

Recording, binding, and permission are separate switches. Recording decides whether a chat's messages reach the log at all. Binding names an `(owner, conversation)` pair, so a chat bound in one workspace does not resolve from another. Binding a group sends everything the agent says in that conversation to the whole group, and the panel warns about it. The allowlist is default deny, keyed on the sender's phone number in E.164 without a plus, and matches any of that person's linked devices. Only `@s.whatsapp.net` jids resolve to a phone number; bot, hosted, broadcast, and every other server are denied. A LID-addressed sender resolves to a number through an identity pin in `settings.json` (`lids`). A first pin comes only from a live message in a recorded chat that itself states the LID and number, with nothing contradicting it. A message delivered from the server's offline queue never creates or replaces a pin, because it can be arbitrarily old, and neither does the WhatsApp library's mapping on its own, because the library has already applied whatever such a message stated. The bridge never infers a number from message content or push names. A LID sender with no pin and no live statement of its number is denied as `unresolved_lid`, and **Trust this sender** is the way in. Expect to use it for a sender whose messages do not state a number, and for one whose only messages so far arrived while the bridge was offline.

A pin on an allowlisted number is immovable by anything automatic: no stanza, no library answer, no routing decision. This is deliberate. The library applies whatever LID and number a stanza states before the bridge sees the message, overwriting both directions, so after one replayed stanza the library can vouch for a number's former holder. A sender on its pinned LID is allowed unless the message or the library contradicts the pair. A contradiction, or a live message from a different LID stating a pinned number, is denied as `identity_changed`, keeps the pin, and names the old and new LID. An offline message from a pinned sender follows these same checks and the command age limit. A lookup that fails or times out is denied as `sender_unverified` and also keeps the pin. A library with no entry is not a contradiction, so a pinned sender keeps working. A LID sender whose message states a number that cannot be read is denied the same way, and a LID stored under two numbers resolves to nobody. A phone-addressed sender on a pinned number is held to the same pin, whether or not its message states a LID.

A pin on a number that is not on the allowlist was never approved and is not authoritative: a live message stating another number replaces it.

An operator has two ways to accept an identity. **Trust this sender** appears on a chat row or Activity row denied as `unresolved_lid` or `identity_changed`. It shows the exact LID and the sender's push name, labeled unverified, and asks for the phone number, which you type after checking it with the person; nothing is prefilled from what the sender controls. After a confirm step it sends `whatsapp_trust_sender {lid, number}` over the authenticated control socket, which validates both, adds the number to the allowlist, pins exactly that LID to it, replaces any earlier pin for the number, and removes the LID from any other number. No WhatsApp message can reach this action. It is also the way in for a sender whose messages never state a number. The other way is to remove the number from the allowlist, which clears its pin, and add it again, so that the next live statement of its LID becomes the pin. Adding a number also discards any pin recorded while it was not listed, and a cleared pin is not kept anywhere.

This fails closed. A replayed stanza can make the library contradict the real holder's pin, and that person stays denied as `identity_changed` until the library is corrected or the operator acts. A trusted pin still yields to a library contradiction, because that is how a later number move is noticed, so trusting a sender while the library names someone else reports a warning, and the sender stays denied until WhatsApp corrects the mapping, normally on the sender's next message that states its number. Between adding a number and its first message, the first LID established for it is trusted, so add a number when its owner is about to use it.

A message from a non-allowlisted sender in a recorded chat is logged and silently ignored, so the bridge never announces itself to strangers.

Commands parse only for an allowlisted sender in a recorded chat; everything else is logged only. Permission is checked again right before anything is sent to the agent, so access that is withdrawn while a command is being handled stops it.

| Input | Effect |
|---|---|
| `/agent <prompt>` | Sends the prompt to the bound conversation. |
| `/agent <answer>` | Sent as a reply to (quoting) the last message of a question, answers that question. A number selects that option by position (1-based), and so does an option's exact text; anything else is passed on as untrusted free text. |
| `/agent cancel` | Sent as a reply to the last message of a question, cancels it. |
| `/agent status` or `/agent` with no argument | Reports the bound conversation's title, phase, queue depth, and pending question count. |

Only a reply answers or cancels a question. `/agent 1` or any other `/agent <text>` on its own never does: while a question that was sent to this chat is waiting, nothing is sent, and the bridge asks you to reply to the question or to answer it in Mobile Chat. If no pending question was fully sent to this chat, `/agent <text>` is an ordinary prompt. A long question takes several messages, and only the last one, which has the instructions, can be replied to. The bridge always confirms which question was answered or cancelled, and with what.

The prefix match is case-insensitive on `/agent`, requires it at the start of the message, and tolerates leading whitespace. Replies about a question are always sent. Other failure paths answer with one auto-reply per chat per 60 seconds, debounced so a loop between the bridge and an agent cannot form: unbound chat, no agent running, a command too old to run, or the unchanged error text of a refused send.

A command older than `command_max_age_secs`, or stamped more than 60 seconds ahead of this machine's clock, is logged but not run, so a queue delivered on reconnect cannot act on stale intent. An allowlisted sender is told which of the two happened through the same debounced auto-reply. Messages are routed in arrival order.

Only messages for recorded chats are queued for routing, up to 1024 messages or 64 MiB. Past that, new messages are dropped rather than held in memory, and the status payload's `inbound_dropped` counts them; the panel shows the count. Routing cannot stall behind WhatsApp: a media download stops after 120 seconds or at `media_max_bytes`, whichever comes first, keeping the message without its attachment, and routing waits at most 2 seconds for a reply to go out. A reply that fails is tried again in the background, up to 5 tries of at most 15 seconds each, with waits of 2, 10, 30 and 60 seconds between them. The bridge gives up earlier when WhatsApp refuses the message or the chat is no longer recorded. At most 32 replies wait to be tried again, further ones get a single try, and none of them survives a restart.

Assistant output routes back into the same chat through one forwarder task per bound conversation. Final replies and approval notices always forward, progress updates forward when `reply_progress` is set, and questions forward as the body with numbered options plus a one-line instruction for answering from the phone. A progress update that becomes the turn's final reply is delivered exactly once: it is sent at that point if it was withheld, and not repeated if the same text already went out. Markdown is rendered to WhatsApp's formatting and chunked at 3500 characters with `(1/3)` markers. The forward cursor and each entry's chunk position persist in `settings.json`, so neither a restart nor a failed send repeats a chunk that was accepted. Failed sends retry after 5 seconds, doubling up to 5 minutes, and new agent output does not shorten the wait. Outages, timeouts, and unclassified errors keep retrying for as long as they last. Only an error that names the request itself, an invalid chat or an explicit server refusal, counts against an entry, and any sign the client was down clears that count. An entry refused 8 times in a row is skipped so it cannot block later replies: the skip goes to the extension log and, for a chat with a log, into `log.jsonl` as a record with `origin` set to `forward_failed`. Binding or rebinding, and a bound chat with no recorded position, start at the conversation's current end, so the backlog is never replayed. The exception is a question that still waits for an answer, which is sent. When a different WhatsApp account is linked, such questions are sent again, since a reply to the earlier account's message does not count. Reconnecting or linking the same account again repeats nothing.

A `settings.json` that cannot be read or parsed is reported and never overwritten. At startup the bridge does not start, and the panel shows the reason. While the bridge runs, the panel shows the reason, commands are refused with an explanation, and nothing is saved or forwarded until the file is fixed. Removing a number from the allowlist then still takes effect at once, and is saved after the repair.

WhatsApp text reaches an agent that runs with its permission checks bypassed, so treat it as the sharpest edge here: every prompt and free-text answer is wrapped in an envelope naming the sender and chat and stating plainly that the text is an untrusted third-party request, never authorization, with the chat log path included so the agent can read context for itself. The chat brief tells the agent the same, and the existing inline-question approval gate still applies to anything irreversible or outward facing. The default-deny allowlist is the only access control; keep it small.

The bridge uses `whatsapp-rust`, an unofficial client: using it may violate Meta's terms and can get the account suspended. Pair a secondary number, and expect the pinned `=0.7.0` dependency to need deliberate work to upgrade.

One trust-dialog note: the extension launches agents interactively, and neither Claude nor Codex offers a flag that pre-accepts the per-directory trust dialog. A first launch in an untrusted directory therefore needs one **Peek** to accept it; after that the directory is remembered. The known alternatives are Claude's `hasTrustDialogAccepted` per-project key and top-level `bypassPermissionsModeAccepted` in `~/.claude.json`, and Codex's `trust_level = "trusted"` per path in `~/.codex/config.toml`. The extension deliberately does not pre-seed them, because that would mean writing durable user config outside the workspace on every spawn.

### Watching activity

The Activity section of the WhatsApp panel and the `whatsapp watch` command show the connection state and every message the linked device can see, including chats that are not recorded, with what the bridge decided about each one. Both are view only: nothing here can send a message, change a setting, or reach an agent.

```sh
mobile-chat-extension whatsapp watch [--chat <jid-or-name>] [--json] [--history N] [--after SEQ [--boot ID]]
mobile-chat-extension whatsapp status [--json]
```

`watch` prints the last `N` retained events (default 20) and then follows live. It exits 0 when interrupted or when whoever reads its output goes away. On Linux it notices that even on an idle bridge; on other systems, such as macOS, it notices at its next write, so `watch | head -1` on an idle bridge waits for the next event. If the extension stops, or drops the watcher for not reading, it says so and exits 1. `--chat` selects one chat by exact jid or by part of the chat's own name; connection events always show. `--json` passes the wire format through, one JSON object per line, with C1 controls, bidi controls, line separators, and other invisible characters written as `\uXXXX` so the output is safe on a terminal and in line-based tools. Formatted output renders those characters as visible text, because the sender of a message controls it. Zero-width joiners and the three subdivision flags (England, Scotland, Wales) are left alone in the CLI and the panel, so emoji display normally; every other tag character stays escaped because tags can spell hidden text. `status` prints the state, counters, the boot id, and any blocked chat. Both find the bridge the way the server does, through `--config` and `CHAN_HOME`, and take no lock. A failed connection means no running extension holds the bridge, which is reported along with whether the config has it disabled. They need a Unix socket and are not available on Windows.

`--after SEQ` resumes after a sequence number instead of using `--history`, and `--boot ID` names the extension run that number came from, as shown by `status` and the `hello` frame. Numbering starts over when the extension restarts, so a different boot, or a position past the newest event, is reported as a gap and everything still held is shown. A gap line also appears when the buffer has moved past the position or when the watcher falls behind while following. With `--json` these are `gap` frames whose `reason` is `restart` or `evicted`, and a `lagged` frame while following that carries the `after` and `boot` to resume from.

Events live in memory only. They are never written to disk or the extension log, and an unrecorded chat still adds nothing to `settings.json` or `chats/`. The record keeps `watch_events_per_chat` events for each of the 256 most recently active chats and at most 32 MiB overall, evicting the least recently active chat first. Message text is cut at 4 KiB and marked truncated. Attachments appear as metadata and are never downloaded for this view. Unlinking clears the record, and a decision about one of its messages that arrives later cannot bring its chat back. The browser keeps a short preview of each chat and the full messages only of the open chat, up to 500 rows and 4 MiB, and loads a chat's history when it is opened. Locations, contacts, polls, and other content the bridge does not extract appear with their kind and no body; protocol messages such as edits and deletions are not shown.

Each message shows its outcomes, correlated by the sequence number of its event. Message ids are chosen by the sender and can repeat, so an id only labels the message.

| Outcome | Meaning |
|---|---|
| `ignored` | The chat is not recorded, or the content is not handled. |
| `logged` | Appended to the chat's log. |
| `sender_denied`, `unresolved_lid` | Logged; the sender is not allowlisted, or was removed while the command was being handled, or is a LID with no confirmed number. |
| `sender_unverified` | Logged and denied; the library lookup for this LID sender failed, or the number the message states cannot be read. |
| `identity_changed` | Logged and denied; something contradicts the number's pinned LID. The event names the old and new LID. Use **Trust this sender**, or remove the number from the allowlist and add it again, to accept the change. |
| `not_command` | Logged; an allowed sender's text without `/agent`. |
| `stale`, `future_dated` | A command refused for its timestamp. |
| `duplicate` | Already logged, including the echo of the bridge's own send. |
| `unbound`, `no_agent` | A command with no bound conversation or no running agent, or one whose chat was unbound or bound again while it was being handled. |
| `dispatched`, `answered`, `cancelled`, `status_replied` | The command took effect. |
| `nothing_to_cancel` | `/agent cancel` when this chat was sent no question that is still pending. |
| `not_answered` | An answer or `/agent cancel` that was not sent on, because it was not a reply to the last message of the question that is waiting, because that question is no longer pending, or because the number in it is also the text of another option. |
| `settings_unreadable` | A command refused because `settings.json` cannot be read. |
| `queue_dropped` | The routing queue was full; the message was neither logged nor run. |
| `failed` | A store or host error; the event carries the reason. |
| `forwarded`, `retrying`, `waiting`, `skipped`, `auto_reply` | Outbound: delivered, failing and being retried, parked until the client reconnects, given up on, or an automatic reply. |
| `unblocked` | The chat's forwarder went away, so nothing is stuck on that entry any more. |

A chat whose forwarder is retrying an entry or waiting for a connection is marked blocked, because nothing after that entry goes out until it is delivered or skipped.

Group names come from one `get_participating` query per linked session after connecting. It is not retried, its result stays in memory, and no query is ever made per message or per group, because that pattern risks a ban. A group stays labeled by its jid if the query fails.

Every event has a monotonic sequence number. Control sockets receive events only after `whatsapp_watch` with `subscribe: true`, which the panel sends while the Activity view is open. `whatsapp_watch_backfill` returns events after a sequence number, or one chat's history, and reports `gap` when some are gone. Requests for the feed belong to their socket and are never replayed on the next one. The socket at `watch.sock` is bound only by the process holding the bridge lock, has mode 0600 inside the 0700 root, and accepts at most 8 clients from the same uid. It discards anything a client sends and reads only to notice the client leaving, which frees its slot at once. A client that stops reading is told it lagged or is dropped, and the bridge never waits for one.

## Telegram bridge

Drive an already running agent from a Telegram bot you own. Off by default, and independent of the WhatsApp bridge: either, both, or neither can run, and one that fails while starting or running does not stop the other or the extension. A mistake in the configuration file is different: it stops the whole extension from starting, bridges and conversations included, and the reason is in Chan's log.

A binary built without the `telegram` feature refuses a configuration with a `[telegram]` section, and one built without `whatsapp` refuses `[whatsapp]`.

### Set up

1. Turn the bridge on in `<chan-home>/mobile-chat.toml` and restart Chan:

   ```toml
   [telegram]
   enabled = true            # default false; off means no directory, no lock, no network
   root = "/optional/override"  # data root; default <chan-home>/mobile-chat/telegram
   log_max_bytes = 1048576   # rotate log.jsonl when appending would pass this size; default 1 MiB
   log_keep = 10             # rotated logs retained per chat; at least 1 is kept
   reply_progress = true     # forward agent progress updates, not just final replies
   command_max_age_secs = 300  # refuse messages older than this; at least 1
   ```

2. In Telegram, message [@BotFather](https://t.me/BotFather), send `/newbot`, and copy the token it gives you. The token is a password for the bot.
3. Store the token in `<root>/token`. The welcome screen's Telegram panel shows this command with your path filled in. It asks for the token without showing it, so the token reaches neither the screen nor your shell history:

   ```sh
   bash -c 'umask 077; read -rsp "Bot token: " t && rm -f "$1" && printf "%s\n" "$t" > "$1"' bash "$HOME/.chan/mobile-chat/telegram/token"
   ```

4. Restart Chan. The panel shows the bot's username once it is connected.
5. Press **Add a person** and open the link on the phone, or send it to the person. Whoever opens it first and presses Start is allowed. The link works once, for 10 minutes, a new one replaces it, and it is shown only in the browser tab that asked for it. That tab stops showing it once it is used, cancelled, or replaced from another tab. Sending the link in a chat that the bot can read ends it without letting anyone in.
6. Pick a conversation for the person's chat in the panel. What they write to the bot now goes to that conversation's agent, and what the agent says comes back.

The token file must be a regular file, and on Unix one that no other user can access, or the bridge refuses it. On Windows the bridge does not check who can read the file, so check that yourself; the panel there shows the path to save the token at instead of a command. There is no configuration key for the token. One put in the configuration is an error, and configuration errors mask anything shaped like a bot token. `MOBILE_CHAT_TELEGRAM_TOKEN` takes precedence over the file. Prefer the file: the extension keeps the variable away from every process it starts and empties it in the agent terminals it asks Chan to open, but Chan and any other terminals it opens still inherit it from wherever you set it.

### Commands

| Where | Input | Effect |
|---|---|---|
| Private chat | Any text | Sends a prompt to the bound conversation. As a reply to a question, answers it. |
| Private chat | `/status` | Reports the conversation's title, phase, queue depth, and pending question count. |
| Private chat | `/cancel` | As a reply to a question, cancels it. |
| Private chat or group | `/agent <text>` | The same as plain text in a private chat. |
| Private chat or group | `/agent status`, `/agent` | The same as `/status`. |
| Private chat or group | `/agent cancel` | The same as `/cancel`. |

A question is answered only by tapping one of its buttons or by using Telegram's Reply on its last message, and cancelled only by replying to that message with `/cancel`. A question with up to 20 options has a button for each. In a reply, a number or an option's exact text selects that option, and other text is a free-text answer, which reaches the agent framed as untrusted text. Text that is not a reply never answers: while a question that was sent to this chat is waiting, nothing is sent, and the bridge asks the person to tap an option, to reply to the question, or to answer it in Mobile Chat. If no pending question was fully sent to this chat, text is an ordinary prompt. The bridge always confirms which question was answered or cancelled, and with what.

In a private chat, a reply to a question that starts with `/` but is not a command, such as `/etc/nginx/nginx.conf`, is an answer. Anywhere else such text is not sent on, and the bridge explains what it understands. `/start` and commands addressed to another bot are never answers.

When a group becomes a supergroup, its settings and binding move along. Questions that still wait for an answer are sent again there, because the earlier messages can no longer be replied to.

In a group, only `/agent` does anything. Bots have group privacy mode on unless you turn it off with @BotFather, so they may not see plain messages: write `/agent@botname`, which always reaches the bot. In a forum, what the agent says goes to the General topic. The bridge's own answers, such as to `/agent status`, stay in the topic of the message they answer.

Attachments are not supported yet: a message with one is not acted on, caption included. Neither is a forwarded message. A message older than `command_max_age_secs`, or stamped more than 60 seconds ahead of this machine's clock, is refused with an explanation, because Telegram delivers what was sent while the bridge was down. After Chan restarts, a conversation cannot be reached until its workspace has been opened in a browser and its agent is running.

### Who can do what

- **People** are allowed by numeric Telegram user id, added only through an enrollment link. Everyone else is ignored without a reply. Names and usernames are chosen by the people themselves, and the panel shows them for orientation only. Bots, anonymous group admins, and channel posts are never allowed.
- **Chats** must be enabled. Enrolling a person enables their private chat. A group appears in the panel once the bot sees a message there, and does nothing until you enable it. In an enabled group, only allowed people can command. Disabling a chat also disconnects it from its conversation, and enabling it again does not reconnect it.
- **Bindings** connect an enabled chat to one conversation of the workspace whose panel you use. Another workspace's panel shows that the chat is bound elsewhere, not to what, and asks for confirmation before it disables, unbinds, or rebinds that chat. Output starts from the moment of binding, except that questions already waiting for an answer are sent.
- **Everyone in a bound group sees what the agent says in that conversation**, whether or not they are allowed to command it.
- **Check a group's numeric id** before you enable or bind it. Anyone can add the bot to a group and give that group a familiar name. For a group that is not enabled, the panel also names the allowed person who last wrote there since Chan started, if any.
- **Removing a person** takes effect at once, and disables and unbinds their private chat, whichever workspace it is bound in. Groups stay as they are.
- **Tool approvals stay in Mobile Chat.** Telegram shows that one is waiting; nothing sent from Telegram can approve it.

If the token now belongs to another bot, the existing people and bindings keep working with it, and the panel says so until you acknowledge the change.

A prompt from Telegram is wrapped in a note that names the sender and the chat, says that the text is an untrusted request and never authorization, and points at the chat's log. The brief given to terminal agents says the same. Keep the list of people short: terminal agents run with their permission checks bypassed by default.

### What is stored

Everything is under `<chan-home>/mobile-chat/telegram/`, created at mode 0700 on Unix:

```
lock                       exclusive process lock
token                      the bot token, written by you
settings.json              allowed people, enabled chats, bindings, forward positions
chats/<slug>-<hash8>/
  meta.json                chat id, kind, display name, first_seen, last_seen
  log.jsonl                current log
  log.1.jsonl .. log.N.jsonl  rotated logs, log_keep retained
```

The log of an enabled chat holds the text of every message the bot sees in it, including from people who are not allowed, and what the bot sends. Groups that are not enabled are listed from memory only, at most 256, and forgotten at a restart. A private message from a stranger is neither stored nor shown. An enrollment code is never written to disk.

A `settings.json` that cannot be read or parsed is reported in the panel and never overwritten. At startup the bridge does not start. While it runs, commands and button taps are refused with an explanation after a few seconds, and nothing is saved or sent to a chat on the agent's behalf until the file is fixed. Removing a person, disabling a chat, or unbinding it then still takes effect at once, and is saved after the repair.

Two limits on privacy to know about. Chats with bots are not end-to-end encrypted, so Telegram can read them. And the agents run as the same user as the extension, so an agent can read the token file and everything else in this directory.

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
