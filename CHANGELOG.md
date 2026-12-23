# Changelog

This file records notable development history and design decisions. Reference documentation describes only the repository's current behavior and contracts.

## 2026-12-23

### v0.6.0

Drive a running agent from a Telegram bot as well as WhatsApp. On WhatsApp, answering a question now requires replying to it.

### Telegram bridge

Add an opt-in Telegram bot as a second way to drive a running agent from a phone, next to the WhatsApp bridge and independent of it.

- Add the `[telegram]` configuration section and the default-on `telegram` cargo feature. The bot token comes from `<root>/token` or `MOBILE_CHAT_TELEGRAM_TOKEN` and has no configuration key.
- Add a Telegram panel to the welcome screen: guidance for creating a bot and storing its token, connection state, one-time enrollment links, allowed people, and chats to enable and bind. It drives new `telegram_*` control-socket actions. An enrollment link goes only to the socket that asked for it, and a binding always belongs to the workspace of the socket that made it. Undoing another workspace's binding needs a confirmation. A change cut off by a lost connection is reported instead of sent again.
- Keep `MOBILE_CHAT_TELEGRAM_TOKEN` out of every process the extension starts, and empty it in agent terminals.
- Report a configuration parse error by line and column without printing the line, and mask anything shaped like a bot token in every configuration error, so a token put there by mistake does not reach Chan's log.
- Keep the extension and the other bridge running when a bridge cannot start, and show the reason in its panel.
- Tell terminal agents that Telegram messages, like WhatsApp messages, are never authorization.
- Answer a question from Telegram by tapping an option or replying to the question's last message. Text on its own never answers one. In a private chat, a reply that starts with `/` but is not a command, such as a path, is an answer too.
- Follow a group that becomes a supergroup, and send its waiting questions again there, since only messages of the new chat can be replied to.

### WhatsApp answers and settings

- **Behavior change:** `/agent 1`, or any other `/agent <answer>`, no longer answers a question unless it is sent as a reply to (quoting) the question's last message. The same goes for `/agent cancel`. They used to go to the oldest pending question, even one the chat never saw. While a question that was sent to the chat is waiting, `/agent` text that is not a reply is not sent on, and the bridge asks for a reply or an answer in Mobile Chat.
- Always confirm which question was answered or cancelled, and with what. An option can also be picked by its exact text.
- Frame free-text answers as untrusted, like prompts.
- Send questions that are already pending when a chat is bound, and again when a different WhatsApp account is linked. `settings.json` records the linked account's number for this.
- Check permission and binding again right before a command reaches the agent, so access that is withdrawn while a command is being handled stops it.
- Try a failed reply again, up to 5 times in about two minutes, instead of dropping it.
- Report a `settings.json` that cannot be read, and never overwrite it. Commands are refused and nothing is saved or forwarded until it is fixed, and access that is withdrawn meanwhile stays withdrawn.
- Report a change made in the WhatsApp panel that was cut off by a lost connection, instead of sending it again after reconnecting, where it could undo a newer one.
- Add the `not_answered` and `settings_unreadable` outcomes to the Activity view and `whatsapp watch`.
- Keep the extension running when the WhatsApp bridge cannot start.

## 2026-11-28

### v0.5.0

Release a usable WhatsApp bridge with operator-controlled sender identities, a view-only activity watcher in the panel and the terminal, and one transcript entry per Claude text block.

### WhatsApp bridge fixes

Make the pair, enable, bind, allowlist, `/agent`, and reply path work end to end.

- Discover chats in a bounded in-memory registry merged into `whatsapp_chats`. An unrecorded chat adds nothing to `settings.json` or `chats/`, including its LID mapping; the library's `session.db` still holds protocol state for peers.
- Forward `reply` entries and approval notices, which were dropped while the watermark moved past them. Track passed `progress` entries so one re-emitted as the final reply arrives exactly once with `reply_progress` on or off. Persist the cursor and each entry's chunk position so a retry never repeats an accepted chunk. Retry with capped exponential backoff that new output cannot shorten and rate-limit the error log. Classify send errors: only a refusal of the request itself counts, and after 8 in a row the entry is skipped with a `forward_failed` log record.
- Normalize linked-device senders (`number:12@s.whatsapp.net`, `lid:7@lid`) for the allowlist and LID table. Show a LID sender that stays unresolved in the panel. Keep each LID on one number. Resolve a phone number only from `@s.whatsapp.net`; deny bot, hosted, broadcast, and other servers, and any jid that does not render back exactly.
- Replace the forward cursor on rebinding and recover from a watermark that names nothing in the conversation, or a bound chat with no cursor, without replaying the backlog. A binding epoch stops a forwarder outliving a rebind or unbind from sending or writing onto the new binding, and a binding change retires the old task at once.
- Report the linked account for restored sessions and add a `reconnecting` status. Stop on events the client does not recover from, so the panel no longer claims to be working. A server logout leads to re-pairing, and unpairing or re-pairing removes the SQLite `-wal` and `-shm` files, which otherwise kept recent device keys on disk, after a wait of a few seconds at most for the old client to close its database.
- Add `command_max_age_secs` (default 300). Older commands, and commands stamped more than 60 seconds ahead, are logged and refused with a debounced auto-reply naming which it was.
- Handle inbound events inline without waiting: observe every chat in the bounded registry, queue only recorded chats under a count and byte bound, count drops in `inbound_dropped`, and keep connection events on their own channel. Bound media downloads by time and size while streaming, and stop replies from waiting on a disconnected client.
- Rebuild the seen-id window from chat logs when a chat opens, tolerating a torn last line, so a redelivered message does not run again after a restart. A failed log write no longer marks its id as seen.
- Warn in the panel when a group chat is bound.
- Make the LID table an operator-controlled identity pin, so a stale or replayed mapping cannot give a number to its previous holder. A first pin comes only from a live stanza stating the LID and number, never from an offline stanza or the library alone, and nothing automatic changes or releases a pin on a listed number. A contradiction is denied as `identity_changed` and keeps the pin; a failed lookup or an unreadable stated number is denied as `sender_unverified`. A pin on an unlisted number is not authoritative and gives way to a live statement of another number. A phone-addressed sender on a pinned number is held to the pin too. An operator accepts a new identity by removing and re-adding the number, or with **Trust this sender** (`whatsapp_trust_sender`), which pins a LID to a number the operator typed and also covers senders with no stated number and no library mapping. Add a read-only `whatsapp_allowlist` op, and stop `whatsapp_allow` from rewriting `settings.json` when nothing changes.

### WhatsApp activity watcher

Add a view-only record of the connection and of every message the linked device can see, with what the bridge decided about each.

- Keep a bounded in-memory ring per chat and one for connection events: `watch_events_per_chat` events (default 200), 256 chats, 32 MiB overall, 4 KiB of text per message. Nothing reaches disk or stderr, unrecorded chats still add nothing to `settings.json` or `chats/`, and media is never downloaded for the view.
- Report each routing decision against the sequence number of its message event, because a sender chooses message ids: ignored, logged, denied, unresolved LID, unverified sender, changed identity, not a command, stale, future-dated, duplicate, unbound, no agent, dispatched, answered, cancelled, status replied, queue dropped, and failed. Report outbound forwards, retries, waits for a connection, skips, unblocks, and auto-replies, and mark a chat blocked while its forwarder is stuck on an entry.
- Add an Activity view to the WhatsApp panel with connection state, counters, a chat list, and per-chat feeds that keep the reading position. Control sockets receive events only while subscribed, recover from a lag or reconnect by sequence number, and never replay a feed request on a new socket. The browser holds full text only for the open chat, within a byte budget, so a busy record stays usable on a phone.
- Add `whatsapp watch` and `whatsapp status`, attached through a private Unix socket under the bridge root that discards client input and takes no lock from the CLI. Neutralize controls, bidi, format characters, and blank fillers in formatted output and in `--json`, keeping zero-width joiners and the three subdivision flags so emoji display normally. Add `--after` and `--boot` to resume, print gaps, exit when the output's reader leaves even on an idle bridge, and exit nonzero when the session is lost.
- Label groups from one `get_participating` query per linked session, in memory only.
- Watch for a departed reader on an idle bridge only on Linux and Android, where poll reports a pipe whose reader closed. Darwin does not, and the blocked poll hung the macOS tests, so other systems notice at the next write.

### Structured Claude replies

- Give each streamed Claude text block one entry from its first delta to the reply. The CLI commits one assistant message per content block without a stream index, so keying commits by content position duplicated an answer after a thinking block (as `progress` and `reply`) and merged separate text blocks of one response. Commits now claim the open streamed block of the same response, a replayed response restarts its blocks in their entries and puts back text already committed if it is abandoned again, and blank text no longer displaces the reply. Entries already stored are left as they are.
- Replace a partial the CLI abandons when it retries a failed, stalled, or overloaded stream under a new message id or falls back to a non-streaming request: the retry's first text takes the partial's entry instead of leaving it beside the reply as `progress`. The fallback case relies on the `abandoned_blocks` mark on the CLI's synthetic `message_stop`. Only the immediate retry may take it: a completed response, a tool call, or the end of the turn ends that window, so a later answer never lands above what came in between. A partial that no retry replaces stays visible as `progress`, and subagent text never takes its entry.

## 2026-11-11

### v0.4.0

Release structured Claude and Codex sessions, persisted model selection, Chan control access from agent tools, and the opt-in WhatsApp bridge. Include Chan's v2 keyboard relay and current devserver socket discovery. Structured sessions require Unix and Node 22 or later; Windows and existing terminal conversations retain the terminal adapter.

### Structured agent sessions

- Add provider model catalogs, a picker for new conversations, and persisted model switching between turns for Claude and Codex.
- Give structured agents the serving window's Chan control context so `cs` and `chan shell` work from provider tools.

Use Codex app-server and the Claude Agent SDK for new Unix Claude/Codex conversations. Stream replies, display native questions and explicit tool approval cards, interrupt turns, and resume retained provider sessions after stopping. Own and stop each conversation's process group; deduplicate browser retries and never replay uncertain messages or approvals. Retain the terminal adapter for existing histories and other agents. Package the Node bridge and pinned Claude SDK dependency alongside the binary.

Handle both blocking Codex input requests and asynchronous question events. Cancel through the provider before tearing down the adapter so detached shell commands stop too. Verify both providers in an sdme Chan devserver with real browser tests, including native approvals, reconnect, interruption, resume, and stopping active tools.

### Devserver compatibility

Discover Chan's private `/tmp/chan-control-<uid>/` socket directory when no usable runtime directory is configured, restoring agent launch on current devservers. Retain WhatsApp status while no browser is subscribed so the first connection receives a status object instead of `null`. Add a browser flow for an unpatched devserver, including manual conversation reopening.

### WhatsApp bridge

Add an opt-in WhatsApp bridge as a second surface next to the chat iframe. Enabling `[whatsapp] enabled = true` in `mobile-chat.toml` pairs the extension to a WhatsApp account as a linked device; pairing is driven over the control socket, and the pushed status payload carries the QR code as inline SVG, raw string, and a `wa.me` deep link alongside the linked jid and any error. The bridge rebuilds the connection against the same session store when the server runs out of QR refs, and `whatsapp_unpair` deletes the linked-device session.

Record every message of enabled chats into per-chat JSONL logs under `<chan-home>/mobile-chat/whatsapp/`, one directory per chat, rotated on whole-record boundaries past `log_max_bytes` with `log_keep` files retained, with media captured under per-kind subdirectories gated by type and `media_max_bytes`. Messages the bridge itself sends are logged with their conversation and entry ids, so each log is a complete transcript rather than only the inbound half.

The allowlist is default deny, keyed on the sender's phone number in E.164 without a plus, with observed LID counterparts resolving a LID-addressed sender to the same person; a non-allowlisted sender in a recorded chat is logged and silently ignored. An allowlisted sender drives the bound conversation with `/agent`: prompts, question answers by position or free text, cancels, and status, with failure paths answered by auto-replies debounced to one per chat per 60 seconds.

Assistant replies, progress updates, and questions route back into the WhatsApp chat, rendered from Markdown to WhatsApp formatting and chunked at 3500 characters; questions carry numbered options answerable with `/agent 1`. The last forwarded entry persists in `settings.json` so a restart does not replay the transcript.

The bridge lives in a new `whatsapp-bridge` library crate behind the default-on `whatsapp` cargo feature of the binary; `--no-default-features` builds core-only. Size, measured on the host aarch64 release binary: the pre-bridge baseline was 4,686,640 bytes; the dependency-viability scaffold alone added about 50 KB, and the fully wired bridge ships at 28,909,552 bytes — +24,222,912 bytes, about 5.2× — the bulk of it the pinned `whatsapp-rust =0.7.0` tree with its bundled SQLite and ring.

## 2026-09-07

### v0.3.0

Release persistent conversations, inline replies and questions, and independent agent sessions. Requires Chan v0.86.0 or newer; full tab and workspace restoration and exact Peek selection additionally require the companion Chan patch in `host/`. Claude and Codex connect through their initial prompt; Kimi uses **Connect chat** after startup.

### Persistent conversations

Replace the team-and-survey prototype with independent conversations and directly spawned Claude, Codex, and Kimi terminals. Add a conversation-bound helper for readiness, reads, Markdown replies, progress, and asynchronous inline questions. Retain history, drafts, partial answers, reading position, and request receipts using private atomic snapshots.

Deliver short message references through the terminal queue, one per completed agent turn. Keep ambiguous delivery visible without replaying it. Closing a chat detaches; stopping its agent retains history and deactivates pending questions. Add a companion Chan patch for persistent tab/workspace identity and exact Peek selection.

Real CLI testing exposed two integration mistakes: startup text could reach native trust dialogs before the agent input was ready, and `cs terminal close` does not accept `--force`. Claude and Codex now receive an initial prompt argument; Kimi uses explicit **Connect chat** after startup. Preserve the v0.2.0 default permission flags and route the brief's approval gate through inline questions. Custom commands retain control of their flags.

## 2026-08-08

### v0.2.0

Requires Chan v0.86.0 or newer. The agent is now spawned by `cs terminal new --command`, and every agent launches with its permission checks off, so a prompt the phone cannot answer never appears. Both are described below.

### The team of one is gone

Chan v0.86.0 taught `cs terminal new` the `--command` and `--env` flags, which is the whole reason the team scaffolding existed. Spawning is now one call:

```
cs terminal new --tab-name @@chat-a1b2c3 --tab-group mobile-chat \
  --command 'claude --permission-mode bypassPermissions' \
  --env CHAN_AGENT=claude --pane pane-1 --side b
```

Verified against a live Chan 0.86.0: `cs terminal list --json` reports the new tab as `agent: claude`, which is the same server-side derivation `cs terminal write --submit` runs, so the exit-69 shell-session failure that forced the team route cannot occur. That takes the generated team config, the brief file, the `tempfile` scratch directory, and the `.chan/mobile-chat/` directory in the workspace with it. Nothing is written to disk to start an agent any more.

Two things that came free with `cs terminal team` did not come with `new`, and are now the extension's own:

**Readiness.** Team spawn waits for each member's PTY to enable bracketed-paste mode before poking it; `new` pokes nothing. The health poll watches the tab's scrollback for that same DECSET 2004 sequence and holds the session in `booting` until it appears. The gate is the honest one: it says the TUI is up, not that it is at a prompt, so an agent parked on a first-run gate still takes the brief into that dialog. Chan's own gate has the same blind spot.

**The brief.** It used to be folded into the team's `bootstrap.md` and reached the agent through Chan's identity poke. It is now the agent's literal first prompt, one `cs terminal write --submit`, which is why it has to fit in 4096 bytes and why there is a test that says so. `booting` therefore means "not yet briefed", and the composer refuses to send until it clears: a user message that overtook the brief would reach an agent that does not know surveys are the only way back.

Two consequences worth naming. Restart now re-briefs, because a respawned agent remembers nothing and `cs terminal restart` clears the replay ring (measured), so the readiness gate reads the new run rather than the old one's tail. And a spawn failure is now asynchronous: `cs terminal new` acks that the request was queued, not that a tab exists, so every way it can still fail belongs to the health poll.

### Agents run with permission checks off

A permission prompt renders in the agent's TUI, on the side of the pane nobody on a phone is looking at. Answering it needs a flip, a soft keyboard, and a TUI, which is the exact thing this extension exists to avoid, so an agent that stops to ask has silently gone dead. Each of the five defaults now launches in its no-prompt mode: `--permission-mode bypassPermissions`, `--dangerously-bypass-approvals-and-sandbox`, `--auto`, `--yolo`, `--auto`.

claude's flag was picked by measurement, not by name. `--dangerously-skip-permissions` opens a one-time consent screen ("WARNING: Claude Code running in Bypass Permissions mode", with a `1. No, exit` / `2. Yes, I accept` prompt) and parks there. `--permission-mode bypassPermissions` reaches the composer with bypass already on and no dialog at all. The former would have stranded the first session on a new machine at exactly the prompt the flag was chosen to eliminate.

Turning the checks off deletes a safety gate, so the brief now supplies the replacement: the agent is told it is unattended, that `cs terminal survey` is therefore its own approval gate, and where the line is. Irreversible or outward-facing actions are surveyed first; reading, searching, building, testing, and workspace edits git can undo are not; and not being sure which one an action is counts as a reason to ask. That is judgement rather than enforcement, and the README says so rather than implying a sandbox.

### The login shell's PATH was never the spawn's PATH

Measured while replacing the spawn: a member command and a `cs terminal new --command` both run without reading login files, so `~/.kimi-code/bin/kimi` resolves in `$SHELL -lc` and does not resolve in the spawn. The tab never reaches the registry. The preflight check has always asked the login shell, and the code and the README both claimed that was the same question Chan asks. It is not; it is the larger one. That makes the check's refusals sound (what the login shell cannot find, the spawn cannot find either) and its silence incomplete, which is now what both say. The behavior is unchanged, and the `kimi` config example, which existed for this case already, now names the real reason.

## 2026-08-06

### v0.1.0

First release. Tagging `vX.Y.Z` builds and tests on four native runners (Linux x86_64 and aarch64 against musl, macOS aarch64, Windows x86_64), packages a reproducible archive per platform, and publishes them with `SHA256SUMS` and `install.sh`. CI refuses a tag that does not match the workspace version.

### What the Windows runner caught

A `cargo xwin check` cross-compile passes on code that is wrong at runtime, and it did. Two bugs only showed up once the tests actually ran on Windows:

`socket_tail` treated the `.sock` suffix as optional there, so every `chan-control-*` name matched whatever its extension. `\\.\pipe\` lists every named pipe on the machine, so that would have probed unrelated processes' pipes. A name now qualifies only with `.sock`, or with no extension at all on Windows.

The candidate-ordering test asserted `parent_pid()` was present, which is a unix-only guarantee, and re-implemented the classification instead of calling it. Ranking became a pure function that the test drives directly on every platform.

The lesson is the boring one: a compile check is not a test, and the dry run before the tag is what turns that from an outage into a commit.

### Prototype

First working version, verified end to end against Chan 0.84.1: pick an agent, it spawns on side B, a message typed in the chat tab reaches it and submits, the agent answers with a survey overlay, and the health strip tracks it.

### Why the agent is spawned as a team of one

The obvious approach is `cs terminal new` followed by `cs terminal write $'claude\n'`. It does not work, and the failure is silent in the worst way.

Chan derives a terminal's submit chord from the PTY's spawn command and its `CHAN_AGENT` spawn env (`terminal_sessions::derived_submit_agent`), never from what is running inside the PTY. A tab from `cs terminal new` spawns the tenant shell with `command: None`, so it stays a shell session forever. Measured against a live Chan with claude's TUI up in the tab:

```
$ cs terminal write --tab-name @@spike --submit=claude 'say PONG'
exit=69
queued at position 1; @@spike is a shell session: no claude chord applied
```

The text arrives and parks un-submitted in the compose box. A chord-only follow-up is refused the same way.

`cs terminal team new` is the only route from the control socket to a PTY whose spawn command is the agent itself. It also brings Chan's bracketed-paste readiness gate and the `window_id` binding that `cs terminal survey` needs to resolve a window, so the reply path works for free.

Chan is fixing the underlying limitation in v0.86.0.

### Why the team directory is in the workspace

`cs terminal team new` writes through a workspace-scoped handle (`chan_workspace::Workspace`), so a path outside the workspace root is not reachable. One reusable directory at `.chan/mobile-chat/` is the closest thing to a scratch location: Chan's workspace walker, indexer, and file watcher all hard-skip `.chan/`, so nothing in it surfaces in the tree, in search, or in the graph.

### Why a missing command is caught before spawning

A command that is not on the login shell's PATH exits 127 immediately, and the session leaves the registry before `cs terminal scrollback` can be read. All that is left afterwards is Chan's own report, "terminal ended before enabling bracketed-paste mode", which describes the symptom and not the cause. Asking `$SHELL -lc 'command -v'` first (the same shell Chan will use) turns that into "not on the login shell's PATH", and leaves no dead tab behind.

### Why every mutation rides one WebSocket

Chan's extension proxy answers 403 to POST, PUT, and DELETE from non-owner tunnel participants, while GET and WebSocket upgrades pass. A phone reaching this over the Chan tunnel is exactly that case, so a REST-shaped API would have worked locally and broken for the intended user.

### Notes from the first browser walk

Two bugs that only a real render exposed:

- Every section styled `display: flex` ignored the `hidden` attribute the render pass sets, because a class-level `display` outranks the user-agent stylesheet's `[hidden] { display: none }`. The composer and the recovery row were visible with no agent running.
- The declared `open` command duplicated the launcher row Chan already derives from the declaration's `name`.
