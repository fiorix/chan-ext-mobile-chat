# Mobile Chat user flow

Agreed design. This describes the intended experience; `README.md` describes the current implementation.

## Agreed decisions

- One conversation per Chan tab. Claude and Codex use structured sessions; terminal agents run on side B.
- Support Claude, Codex, and Kimi through a shared interaction model.
- Own Codex app-server and Claude Agent SDK processes directly. Retain terminal launch and the helper for other agents and old conversations. Do not provision a Chan team.
- Stream replies and show native questions and explicit tool approval decisions inside the chat iframe.
- Preserve conversation state across reloads and support multiple independent conversations.
- Closing a chat tab hides the conversation and leaves its agent running. A separate **Stop agent** action ends execution while retaining history.
- Structured sessions expose **Interrupt turn**, **Stop agent**, and explicit **Resume session**. Keep **Peek** for terminal agents.
- Investigate the required Chan host changes later.

### WhatsApp bridge

- The WhatsApp client lives in a new workspace library crate, `whatsapp-bridge`, linked into the existing binary behind a default-on cargo feature, not in a separate process. `whatsapp-rust` re-exports its whole stack as one dependency, and Chan already supervises exactly one extension process, so an in-process session is a Chan-wide singleton for free while the extension's own server owns the process lifetime; a second process would add a lifecycle to supervise for no benefit.
- `/agent` targets only a chat explicitly bound to an existing Mobile Chat conversation, never spawns. Spawning from a text message would put an unreviewed launch decision in the path of untrusted input, while a binding makes the target visible and reviewable in `settings.json`; an unbound chat or a stopped agent gets an honest auto-reply instead.
- Final replies, progress updates, and questions all flow back to WhatsApp, and questions are answerable from the phone. A phone-only user must see everything the iframe would show, and a question that cannot be answered remotely would strand the agent exactly like an unanswered permission prompt does, so the `/agent` grammar doubles as the answer channel.
- A question is answered or cancelled only by a reply to its last message or, on Telegram, a tap on one of its buttons. An answer can approve something that cannot be undone, and text on its own cannot be tied to a question: another may have replaced the one its sender saw. So while a question that was sent to the chat waits, such text goes nowhere and the sender is asked to reply. The outcome is always confirmed, because silence would read as success. When the messages of a waiting question can no longer be replied to, because its group became a supergroup or another WhatsApp account was linked, the question is sent again; otherwise it would block the chat with no way to answer it there. The linked account's number is stored to tell that apart from a reconnect, and an account that was never stored counts as unchanged. The rule lives in `bridge-core`, which both bridges share along with routing output, the settings store, and the chat log.
- A `settings.json` that cannot be read is never overwritten, because it holds the allowlist and a person may be halfway through fixing it. Commands are refused, since the allowlist in memory may be out of date. Output waits, since a position that cannot be saved would send messages twice. Withdrawing access holds in memory until it can be saved.
- Chats are discovered in a bounded in-memory registry instead of on disk. A chat has to be visible before someone can enable it, but the bridge's own records must stay limited to chats a person chose to record, so discovery cannot add a directory, a settings entry, or a LID mapping. The library's `session.db` is separate: it necessarily holds protocol state for any peer that messages the account.
- The forward cursor is a watermark plus a small open set of passed `progress` entries. Adapters can re-emit a `progress` entry as the final `reply` under the same id, so a watermark alone either loses that answer or sends it twice.
- A forward failure counts against an entry only when the error names the request itself. An outage, a timeout, or an unclassified error says nothing about the message, so it must never get a reply skipped; a message the server keeps refusing must not block every reply after it.
- Inbound events are handled inline on the client's dispatch path and never wait. Every chat passes one bounded in-memory observe point; only recorded chats enter the routing queue, which is bounded by count and bytes and drops with a visible count, because holding unrecorded traffic or backing up into the client are both worse. Connection events have their own channel and are never dropped.
- A number's first established LID is an identity pin in `settings.json`, and on an allowlisted number only the operator changes it, by removing and re-adding the number or by explicitly trusting a sender with a number they typed. A pin on an unlisted number was never approved, so a live statement of another number replaces it. A first pin needs a live stanza stating the pair: an offline stanza can be a replay, and the library applies it before the bridge sees it, so neither is evidence of who holds a number now. The allowlist is the only access control, and the library cannot be its authority: it applies the LID and number a stanza states before the bridge sees the message, overwriting both directions, so a single replayed stanza can make it vouch for a former holder. Library answers can therefore deny a sender and never create or change a pin. The cost is deliberate: a replay can deny the real holder until the operator re-adds the number. A failed lookup is kept distinct from an empty answer and denies the message.
- The seen-id window is rebuilt from each chat's existing logs rather than a state file. The log already records every id that was acted on, so a second file could only disagree with it.
- Only exact `@s.whatsapp.net` and `@lid` jids identify a person, and a jid must render back byte for byte. The allowlist is the only access control, so anything the parser would merely tolerate is denied.
- The activity watcher is view only and memory only, fed from the inbound gate's single observe point and from the existing routing decisions, so it shows what actually happened and cannot affect it. It attaches through a read-only Unix socket rather than the control socket because a terminal tool should not need the browser's token, and a socket that discards everything it receives cannot be used to drive anything. The CLI takes no lock: only the lock holder binds the socket, so a failed connection already means no live bridge, while probing the lock could make a bridge starting at that moment believe it is locked out.
- Outcomes refer to the sequence number of their message event, not the message id. A sender chooses the id, so correlating on it would let one message wear another's outcome.
- Group names come from one query per linked session. Per-message or per-group metadata queries are the traffic pattern most likely to get an unofficial client banned, and a label is not worth that risk.
- Native tool approvals require the explicit Mobile Chat approval controls. WhatsApp receives the request and directs the user to Mobile Chat; ordinary chat text cannot authorize a tool. Terminal trust dialogs remain in Peek. The extension does not pre-seed durable CLI trust configuration.

### Telegram bridge

- The bridge is a `telegram-bridge` library crate over the same `bridge-core` as WhatsApp, behind its own default-on cargo feature. Both use one host implementation, so a conversation looks and behaves the same from either.
- People are allowed by numeric user id through a one-time link that the operator makes, because Telegram names and usernames can be chosen, copied, and passed on. The link is a bearer secret: it goes only to the control socket that asked, and is never pushed or resent. It does not end with that socket, because opening it on the same phone usually suspends the browser. Each link has a random id that is not a secret and is part of the pushed status. A panel shows its link only while that id is the live one, and cancels by id, so two tabs cannot mislead each other or end each other's link.
- A binding's owner is the authenticated tenant of the control socket, and a request has no field for it. The bot, its people, and its chats are process-wide, but a panel in another workspace learns only that a chat is bound elsewhere. Undoing such a binding is refused unless the request names it, by an opaque id that tells neither its owner nor its conversation, because the panel's list can be out of date and a confirmation covers only the binding that was shown. The library checks this in the same step as the change, since a group that becomes a supergroup brings its binding along at any moment.
- A change made in either bridge's panel that is cut off by a lost connection is not sent again after reconnecting. A phone can wake up hours later, and would undo what was decided in between.
- The token has no configuration key, because the configuration file is easily shared or committed. It is removed from the environment of every child process in the one function that creates them, and a lint refuses any other way to start one. That limits accidents, not a hostile agent: an agent runs as the same user and can read the token file.
- A bridge that cannot start becomes an error in its own panel. Neither bridge is worth losing the other, or the conversations, over.
- The process handles a request to end only while the bridge is on, so that a message being handled can finish. It allows itself less time than Chan does before killing an extension.
- The panel shows a group's numeric id and warns about copied names, because anyone can add a bot to a group. It shows status fields it does not know as text, so a new kind of problem cannot go unseen.

## User flow

### Open a conversation

A new Mobile Chat tab offers **New conversation** and a list of saved conversations to reopen. Each opened tab displays one conversation.

For a new conversation, choose an agent, optionally select a model from its provider catalog, and enter the first message. The extension starts the structured provider in the workspace identified by Chan and shows a connecting state until the provider is ready. Kimi and configured terminal agents start on side B and use **Connect chat** after their normal input is ready. Startup failure retains the original message with its delivery state.

Structured conversations persist the requested model with the agent configuration. The model can change only when the session is ready and has no queued messages or pending questions. The server serializes selection with turn dispatch and rejects attempts while work or questions are pending. Codex receives the choice on `turn/start`; Claude applies `setModel()` before submitting the next message. Resume uses the saved choice. Model discovery initializes a temporary provider process without sending a model turn, then closes it; catalogs are refreshed for each new browser view and session start.

Reopening a conversation restores its history and reconnects to its existing agent when available. If the agent has stopped, the transcript remains visible with a stopped status; reopening does not silently start another agent.

### Talk to the agent

The transcript contains user messages, agent replies, brief progress updates, and questions. Replies render as Markdown and need no acknowledgment button. The composer stays at the bottom. Structured sessions expose interruption in the action menu; terminal sessions expose **Peek** in the header.

Follow-up messages sent while the agent is working queue for later delivery. Sending a message does not implicitly interrupt the agent. Message delivery state should distinguish a saved or queued message from one the agent has acknowledged.

### Answer a question

The agent's question appears as an inline card with choices and a free-text answer. The submitted answer becomes part of the conversation, and the card remains visible as answered.

Questions stay pending until answered, cancelled, or retired by the provider, including while the phone is disconnected. Native callbacks keep their request identity while waiting. Tool approvals use **Approve once** and **Deny**, with no free-text authorization. The terminal adapter retains its helper readiness and queued-answer protocol.

### Leave and return

Reload restores the conversation, latest saved draft, reading position, and pending questions. Reconnection does not itself spawn an agent or resend user messages. Connection loss is visible, including when a draft has not yet been saved.

Closing the tab leaves work running. The saved-conversation list provides a way back. **Stop agent** stops execution without deleting the transcript; pending questions from that execution become inactive. Structured **Resume session** starts a new owned process using the retained provider session ID and matching workspace. Neither reconnect nor resume replays uncertain messages or old approvals.

## Agent interaction

The extension owns the conversation record on the devserver. A private JSONL bridge normalizes Codex app-server events and the Claude Agent SDK stream. The Rust service commits transcript and delivery state before publishing snapshots or sending provider input. Explicit completion releases the next queued message. Model prompts never carry a helper protocol and are never embedded in shell command text.

Each conversation owns one adapter process group, including its provider and tool subprocesses. Stopping or retiring that run terminates its group. Unexpected exit preserves the provider session identity, marks unconfirmed messages uncertain, and requires explicit resume. The terminal adapter continues to use `cs terminal new`, short `cs terminal write` references, and the helper for replies and questions.

## Host boundary

Reliable restoration of the binding between a Chan tab and its conversation needs the companion host bridge in `host/chan.patch`. The extension owns conversation content; the host supplies persistent instance and workspace identities plus exact terminal selection for Peek. Older hosts retain the saved-list recovery path within the current runtime.
