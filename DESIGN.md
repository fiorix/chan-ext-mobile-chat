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
- Native tool approvals require the explicit Mobile Chat approval controls. WhatsApp receives the request and directs the user to Mobile Chat; ordinary chat text cannot authorize a tool. Terminal trust dialogs remain in Peek. The extension does not pre-seed durable CLI trust configuration.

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
