//! Outbound routing: the per-conversation forwarder, entry diffing, retries,
//! and delivery reporting.
//!
//! One forwarder task per bound conversation subscribes to the tenant's
//! `updates` broadcast, re-reads the conversation, and forwards assistant
//! entries after `last_forwarded_entry`, which persists in `settings.json` so
//! a restart does not replay the transcript. A `Lagged` broadcast is safe: the
//! forwarder always diffs by entry id, so a lag only costs a redundant
//! re-read. When the tenant is not loaded there is no channel to subscribe
//! to; the forwarder polls until one appears.
//!
//! The watermark alone cannot describe a transcript whose entries change kind:
//! an adapter can re-emit a `progress` entry as the turn's final `reply` under
//! the same id. Passed `progress` entries therefore stay in a small persisted
//! open set, so the upgrade is delivered when the progress text was withheld
//! and suppressed when that exact text already went out.
//!
//! Failed sends retry with capped exponential backoff that tenant
//! notifications cannot shorten. Each entry's chunk position persists, so a
//! retry never repeats a delivered chunk. Only an error naming the request
//! itself counts against an entry: one refused repeatedly is skipped and noted
//! in the chat log so it cannot block later replies, while outages, timeouts,
//! and unknown errors retry for as long as they last.
//!
//! A question settled before its turn is not sent. It asks nothing of anyone
//! any more, and one that arrives late looks like one that can be answered. The
//! agent's next reply says what became of it. The turn can come long after the
//! conversation was read, so it is read again before each message of a question.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::{Mutex, Notify, broadcast};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::host::{EntryView, Host, QuestionStatus, Resolved};
use crate::ids::{fingerprint, new_id};
use crate::settings::{ForwardCursor, ForwardOpen, ForwardPending, SettingsDoc, SettingsStore};
use crate::sink::{ChatId, Outgoing, QuestionPrompt, SendFailure, SendFailureKind, Sink};
use crate::store::{ChatStore, LogRecord};
use crate::transport::{Rendered, Transport};

/// How long an unsubscribed forwarder waits before re-trying
/// [`Host::subscribe`] and diffing again, and the first send retry delay.
const RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// The longest delay between send retries.
const RETRY_MAX: Duration = Duration::from_secs(300);

/// At most one send-failure line per forwarder in this interval.
const ERROR_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Refusals in a row before an entry is skipped. With the backoff above this
/// is about ten minutes of trying.
pub const MAX_ENTRY_FAILURES: u32 = 8;

/// How many partly delivered entries keep their chunk position.
const MAX_PENDING_ENTRIES: usize = 8;

/// How long a send may wait for the client before the chat shows as blocked.
pub const READY_NOTE_AFTER: Duration = Duration::from_secs(2);

/// How many passed `progress` entries stay eligible to become a final reply.
/// Adapters only upgrade the turn's latest text, so the newest few suffice.
const MAX_OPEN_ENTRIES: usize = 32;

/// What became of one try at delivering an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// One message of the entry went out.
    Forwarded,
    /// A send failed and will be tried again.
    Retrying,
    /// Parked until the client is usable. Not a try.
    Waiting,
    /// Given up on after repeated refusals.
    Skipped,
}

/// One delivery step of a forwarded entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeliveryEvent {
    pub outcome: DeliveryOutcome,
    /// The conversation entry being forwarded.
    pub entry: String,
    /// The service's id of the sent message, once there is one.
    pub message_id: Option<String>,
    /// Human-readable, such as which part went out or why a send failed.
    pub detail: String,
}

/// Told what the forwarders do, for a transport that shows it. Called inline
/// on the delivery path, so implementations must not block. `()` ignores it.
pub trait DeliveryObserver: Send + Sync {
    fn delivery(&self, _chat: &str, _event: DeliveryEvent) {}
    /// The chat's forwarder went away, so nothing is stuck on an entry now.
    fn clear_blocked(&self, _chat: &str) {}
}

impl DeliveryObserver for () {}

/// The binding a forwarding pass acts for, captured when the pass starts.
#[derive(Clone, Copy)]
struct Binding<'a> {
    jid: &'a str,
    owner: &'a str,
    conversation: &'a str,
    epoch: u64,
}

/// How delivering one entry ended, short of an error to retry.
enum Delivery {
    Sent,
    /// Given up on after repeated failures, or a question that needs no answer
    /// any more; the cursor moves past it.
    Skipped,
    /// The conversation could not be read again, or shows another text now.
    /// Leave the entry to the next pass.
    Later,
    /// The chat was rebound; this forwarder must stop.
    Rebound,
}

/// What a second look at a question found.
enum QuestionNow {
    Same,
    /// Answered or cancelled, wherever that happened.
    Settled,
    Unknown,
}

/// Capped exponential delay between retries of a failing pass.
#[derive(Debug, Default)]
struct Backoff(Option<Duration>);

impl Backoff {
    fn next_delay(&mut self) -> Duration {
        let delay = self
            .0
            .map_or(RETRY_INTERVAL, |last| (last * 2).min(RETRY_MAX));
        self.0 = Some(delay);
        delay
    }

    fn reset(&mut self) {
        self.0 = None;
    }
}

/// Rate limit for the send-failure log line.
#[derive(Debug, Default)]
struct ErrorLog {
    last: Option<Instant>,
    suppressed: u64,
}

impl ErrorLog {
    /// How many failures were suppressed since the last line, when this one
    /// should be printed.
    fn admit(&mut self, now: Instant) -> Option<u64> {
        if self
            .last
            .is_some_and(|last| now.duration_since(last) < ERROR_LOG_INTERVAL)
        {
            self.suppressed += 1;
            return None;
        }
        self.last = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

/// One conversation's outbound pipeline: diff assistant entries after
/// `last_forwarded_entry`, render and chunk them, send through the sink, log
/// each sent chunk as bridge traffic, and persist the new watermark. Stateless
/// between calls, so a full re-read after a `Lagged` broadcast loses nothing.
/// Generic over the sink because [`Sink`]'s `impl Future` methods are not
/// object-safe; the host is `Arc<dyn Host>`.
pub struct Forwarder<T: Transport, S: Sink> {
    settings: Arc<Mutex<SettingsStore<T::Settings>>>,
    chats: Arc<Mutex<ChatStore<T>>>,
    sink: Arc<S>,
    host: Arc<dyn Host>,
    reply_progress: bool,
    observer: Arc<dyn DeliveryObserver>,
}

impl<T: Transport, S: Sink> Forwarder<T, S> {
    pub fn new(
        settings: Arc<Mutex<SettingsStore<T::Settings>>>,
        chats: Arc<Mutex<ChatStore<T>>>,
        sink: Arc<S>,
        host: Arc<dyn Host>,
        reply_progress: bool,
    ) -> Self {
        Forwarder {
            settings,
            chats,
            sink,
            host,
            reply_progress,
            observer: Arc::new(()),
        }
    }

    /// Report each delivery to `observer`.
    pub fn with_observer(mut self, observer: Arc<dyn DeliveryObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// Diff and forward one batch for a bound chat; returns how many entries
    /// were sent. `NotLoaded`/`Stopped`/`Missing` conversations forward
    /// nothing but are not an error: the watermark only advances over entries
    /// the host actually showed us. The cursor is saved after every delivered
    /// entry, so a failed send retries from that entry and no earlier one. A
    /// call for a conversation the chat is no longer bound to does nothing.
    pub async fn forward_once(&self, jid: &str, owner: &str, conversation: &str) -> Result<usize> {
        let (epoch, mut cursor, primed, resend) = {
            let mut settings = self.settings.lock().await;
            let Some(epoch) = settings.bound_epoch(jid, owner, conversation) else {
                return Ok(0);
            };
            let chat = settings.chat(jid).unwrap_or_default();
            let cursor = ForwardCursor {
                entry: chat.last_forwarded_entry,
                open: chat.forward_open,
                pending: chat.forward_pending,
            };
            (epoch, cursor, chat.forward_primed, chat.resend_questions)
        };
        let binding = Binding {
            jid,
            owner,
            conversation,
            epoch,
        };
        // Logging sends requires the chat directory; it is created by the
        // inbound side on first contact, so reopen it when it already exists.
        {
            let mut settings = self.settings.lock().await;
            let mut chats = self.chats.lock().await;
            chats.reopen(&mut settings, jid)?;
        }
        let Resolved::Found(view) = self.host.resolve(owner, conversation).await else {
            return Ok(0);
        };
        let assistant: Vec<&EntryView> = view
            .entries
            .iter()
            .filter(|entry| entry.role == "assistant")
            .collect();

        let start = match cursor.entry.as_deref() {
            // Bound without a recorded position, as a hand-edited binding is:
            // what is already there is history, not news.
            None if !primed => {
                cursor = self.prime(binding, &assistant).await?;
                assistant.len()
            }
            None => 0,
            Some(mark) => match assistant.iter().position(|entry| entry.id == mark) {
                Some(index) => index + 1,
                // The mark may be behind a text still streaming; wait for it.
                None if view.streaming => return Ok(0),
                // The mark names nothing in this conversation. Resume from the
                // current end rather than replaying the backlog.
                None => {
                    cursor = self.prime(binding, &assistant).await?;
                    assistant.len()
                }
            },
        };

        if resend {
            for entry in &assistant[..start] {
                let queued = cursor.open.iter().any(|item| item.id == entry.id);
                if question_prompt(entry).is_some() && !queued {
                    cursor.open.push(ForwardOpen {
                        id: entry.id.clone(),
                        sent: None,
                    });
                }
            }
            if !self.save_cursor(binding, &cursor).await? {
                return Ok(0);
            }
        }

        let mut forwarded = 0;
        for entry in &assistant[..start] {
            let Some(slot) = cursor.open.iter().position(|item| item.id == entry.id) else {
                continue;
            };
            if entry.kind == "progress" {
                continue;
            }
            let body = fingerprint(&entry.body);
            if forwardable(entry, self.reply_progress)
                && cursor.open[slot].sent.as_deref() != Some(body.as_str())
            {
                match self.deliver(binding, entry, &mut cursor).await? {
                    Delivery::Sent => forwarded += 1,
                    Delivery::Skipped => {}
                    Delivery::Rebound | Delivery::Later => return Ok(forwarded),
                }
            }
            cursor.open.remove(slot);
            if !self.save_cursor(binding, &cursor).await? {
                return Ok(forwarded);
            }
        }

        let mut unsaved = false;
        for entry in &assistant[start..] {
            let send = forwardable(entry, self.reply_progress);
            let mut delivered = false;
            if send {
                match self.deliver(binding, entry, &mut cursor).await? {
                    Delivery::Sent => {
                        forwarded += 1;
                        delivered = true;
                    }
                    Delivery::Skipped => {}
                    Delivery::Rebound | Delivery::Later => return Ok(forwarded),
                }
            }
            cursor.entry = Some(entry.id.clone());
            if entry.kind == "progress" {
                cursor.open.push(ForwardOpen {
                    id: entry.id.clone(),
                    sent: delivered.then(|| fingerprint(&entry.body)),
                });
                if cursor.open.len() > MAX_OPEN_ENTRIES {
                    cursor.open.remove(0);
                }
            }
            unsaved = true;
            if send {
                unsaved = false;
                if !self.save_cursor(binding, &cursor).await? {
                    return Ok(forwarded);
                }
            }
        }
        if unsaved {
            self.save_cursor(binding, &cursor).await?;
        }
        Ok(forwarded)
    }

    /// Set the cursor at the conversation's current end, leaving only questions
    /// that wait for an answer to be sent.
    async fn prime(&self, binding: Binding<'_>, assistant: &[&EntryView]) -> Result<ForwardCursor> {
        let (entry, open) = primed_cursor_with_questions(assistant.iter().copied());
        let cursor = ForwardCursor {
            entry,
            open,
            pending: Vec::new(),
        };
        self.save_cursor(binding, &cursor).await?;
        Ok(cursor)
    }

    async fn still_bound(&self, binding: Binding<'_>) -> bool {
        self.settings.lock().await.is_bound_to(
            binding.jid,
            binding.owner,
            binding.conversation,
            binding.epoch,
        )
    }

    /// Persist the cursor; `false` means the chat was rebound and this
    /// forwarder must stop.
    async fn save_cursor(&self, binding: Binding<'_>, cursor: &ForwardCursor) -> Result<bool> {
        self.settings.lock().await.advance_forward(
            binding.jid,
            binding.owner,
            binding.conversation,
            binding.epoch,
            cursor,
        )
    }

    /// Persist the cursor with `state` as this entry's delivery position.
    async fn save_position(
        &self,
        binding: Binding<'_>,
        cursor: &ForwardCursor,
        state: &ForwardPending,
    ) -> Result<bool> {
        let mut snapshot = cursor.clone();
        snapshot.pending.push(state.clone());
        if snapshot.pending.len() > MAX_PENDING_ENTRIES {
            snapshot.pending.remove(0);
        }
        self.save_cursor(binding, &snapshot).await
    }

    /// Render one entry and send its undelivered chunks, logging each as
    /// bridge traffic. The binding is re-checked after the client is available
    /// and before every chunk, since either wait can span a rebind. Only a
    /// refusal of the request counts against the entry, and any sign the
    /// client was down clears that count: refusals seen before an outage say
    /// nothing about the session after it.
    async fn deliver(
        &self,
        binding: Binding<'_>,
        entry: &EntryView,
        cursor: &mut ForwardCursor,
    ) -> Result<Delivery> {
        let Rendered { text, chunks } = T::render(entry);
        let digest = fingerprint(&text);
        let prompt = question_prompt(entry);
        let resumed = cursor
            .pending
            .iter()
            .position(|item| item.id == entry.id)
            .map(|index| cursor.pending.remove(index))
            .filter(|item| item.rendered == digest);
        let mut state = resumed.unwrap_or_else(|| ForwardPending {
            id: entry.id.clone(),
            rendered: digest,
            chunks_sent: 0,
            failures: 0,
        });
        let chat = ChatId(binding.jid.to_string());
        while let Some(chunk) = chunks.get(state.chunks_sent) {
            if self.wait_ready(binding, &entry.id).await? {
                state.failures = 0;
            }
            if entry.kind == "question" {
                match self.question_now(binding, entry).await {
                    QuestionNow::Same => {}
                    QuestionNow::Settled => {
                        self.observer.clear_blocked(binding.jid);
                        return Ok(Delivery::Skipped);
                    }
                    // What went out of it so far was saved as it did.
                    QuestionNow::Unknown => return Ok(Delivery::Later),
                }
            }
            // A message whose position cannot be saved would be sent again.
            self.settings.lock().await.ensure_writable()?;
            if !self.still_bound(binding).await {
                self.observer.clear_blocked(binding.jid);
                return Ok(Delivery::Rebound);
            }
            let last = state.chunks_sent + 1 == chunks.len();
            let message = Outgoing {
                text: chunk,
                question: prompt.filter(|_| last),
            };
            match self.sink.send_rendered(&chat, message).await {
                Ok(id) => {
                    if prompt.is_some() {
                        // On a failure it stays in memory, and the cursor's own
                        // save reports it.
                        let _ = self.settings.lock().await.note_question(
                            binding.jid,
                            binding.owner,
                            binding.conversation,
                            &entry.id,
                            &id,
                            last,
                        );
                    }
                    self.log_sent(
                        binding.jid,
                        binding.conversation,
                        &entry.id,
                        &id,
                        &T::log_text(chunk),
                    )
                    .await;
                    self.note(
                        binding,
                        &entry.id,
                        DeliveryOutcome::Forwarded,
                        Some(id),
                        format!("part {} of {}", state.chunks_sent + 1, chunks.len()),
                    );
                    state.chunks_sent += 1;
                    state.failures = 0;
                    if state.chunks_sent < chunks.len()
                        && !self.save_position(binding, cursor, &state).await?
                    {
                        self.observer.clear_blocked(binding.jid);
                        return Ok(Delivery::Rebound);
                    }
                }
                Err(error) => {
                    match SendFailure::kind_of(&error) {
                        SendFailureKind::Rejected => state.failures += 1,
                        SendFailureKind::Unavailable => state.failures = 0,
                        SendFailureKind::Unknown => {}
                    }
                    if state.failures >= MAX_ENTRY_FAILURES {
                        self.log_skipped(binding, &state, chunks.len(), &error)
                            .await;
                        self.note(
                            binding,
                            &entry.id,
                            DeliveryOutcome::Skipped,
                            None,
                            format!(
                                "refused {} times, {} of {} parts sent: {error:#}",
                                state.failures,
                                state.chunks_sent,
                                chunks.len(),
                            ),
                        );
                        return Ok(Delivery::Skipped);
                    }
                    self.note(
                        binding,
                        &entry.id,
                        DeliveryOutcome::Retrying,
                        None,
                        format!(
                            "part {} of {}: {error:#}",
                            state.chunks_sent + 1,
                            chunks.len(),
                        ),
                    );
                    // The retry can still use the position kept in memory.
                    let _ = self.save_position(binding, cursor, &state).await;
                    return Err(error);
                }
            }
        }
        Ok(Delivery::Sent)
    }

    /// Whether a question about to be sent is still the one to send.
    async fn question_now(&self, binding: Binding<'_>, entry: &EntryView) -> QuestionNow {
        let resolved = self.host.resolve(binding.owner, binding.conversation).await;
        let Resolved::Found(view) = resolved else {
            return QuestionNow::Unknown;
        };
        match view.entries.iter().find(|now| now.id == entry.id) {
            Some(now) if is_settled(now) => QuestionNow::Settled,
            Some(now) if now == entry => QuestionNow::Same,
            _ => QuestionNow::Unknown,
        }
    }

    fn note(
        &self,
        binding: Binding<'_>,
        entry: &str,
        outcome: DeliveryOutcome,
        message_id: Option<String>,
        detail: String,
    ) {
        self.observer.delivery(
            binding.jid,
            DeliveryEvent {
                outcome,
                entry: entry.to_string(),
                message_id,
                detail,
            },
        );
    }

    /// Wait for the client to be usable. A wait that outlasts a moment shows
    /// the chat as blocked: nothing else reports an entry parked on an outage.
    async fn wait_ready(&self, binding: Binding<'_>, entry: &str) -> Result<bool> {
        let ready = self.sink.ready();
        tokio::pin!(ready);
        tokio::select! {
            result = &mut ready => return result,
            () = tokio::time::sleep(READY_NOTE_AFTER) => {}
        }
        self.note(
            binding,
            entry,
            DeliveryOutcome::Waiting,
            None,
            format!("waiting for {} to reconnect", T::NAME),
        );
        ready.await
    }

    /// Record that an entry was given up on, where someone reading the chat's
    /// transcript will see it.
    async fn log_skipped(
        &self,
        binding: Binding<'_>,
        state: &ForwardPending,
        chunks: usize,
        error: &anyhow::Error,
    ) {
        let note = format!(
            "Not delivered after {} refused sends ({} of {chunks} parts went out): {error:#}",
            state.failures, state.chunks_sent,
        );
        eprintln!(
            "mobile-chat: {} skipped entry {} of conversation {}: {note}",
            T::LOG_TAG,
            state.id,
            binding.conversation
        );
        let now = chrono::Utc::now();
        let record = LogRecord {
            ts: now.to_rfc3339(),
            ts_unix: now.timestamp().max(0) as u64,
            id: new_id(T::ID_PREFIX),
            chat: binding.jid.to_string(),
            sender: binding.jid.to_string(),
            sender_lid: None,
            push_name: String::new(),
            from_me: true,
            kind: "other".to_string(),
            text: Some(note),
            media: None,
            quoted_id: None,
            origin: Some("forward_failed".to_string()),
            conversation: Some(binding.conversation.to_string()),
            entry: Some(state.id.clone()),
        };
        let _ = self.chats.lock().await.append(binding.jid, &record);
    }

    async fn log_sent(
        &self,
        jid: &str,
        conversation: &str,
        entry_id: &str,
        message_id: &str,
        text: &str,
    ) {
        let now = chrono::Utc::now();
        let record = LogRecord {
            ts: now.to_rfc3339(),
            ts_unix: now.timestamp().max(0) as u64,
            id: message_id.to_string(),
            chat: jid.to_string(),
            sender: jid.to_string(),
            sender_lid: None,
            push_name: String::new(),
            from_me: true,
            kind: "text".to_string(),
            text: Some(text.to_string()),
            media: None,
            quoted_id: None,
            origin: Some("agent".to_string()),
            conversation: Some(conversation.to_string()),
            entry: Some(entry_id.to_string()),
        };
        let _ = self.chats.lock().await.append(jid, &record);
    }

    /// The per-conversation task: catch up once, then diff on every
    /// notification until the binding disappears and the manager aborts the
    /// task. Runs until the broadcast closes and no re-subscription succeeds.
    /// After a failed pass only the backoff timer retries: notifications that
    /// arrive meanwhile are absorbed by the next pass. A delay the server asked
    /// for stands in for the backoff's, which then does not grow.
    pub async fn run(
        self: Arc<Self>,
        jid: String,
        owner: String,
        conversation: String,
        mut updates: Option<broadcast::Receiver<()>>,
    ) {
        let mut backoff = Backoff::default();
        let mut errors = ErrorLog::default();
        loop {
            match self.forward_once(&jid, &owner, &conversation).await {
                Ok(_) => backoff.reset(),
                Err(error) => {
                    if let Some(suppressed) = errors.admit(Instant::now()) {
                        eprintln!(
                            "mobile-chat: {} forward for conversation {conversation}: \
                             {error:#} ({suppressed} similar suppressed)",
                            T::LOG_TAG
                        );
                    }
                    let delay = match SendFailure::retry_after_of(&error) {
                        Some(asked) => asked.max(RETRY_INTERVAL),
                        None => backoff.next_delay(),
                    };
                    tokio::time::sleep(delay).await;
                    if let Some(receiver) = &mut updates {
                        loop {
                            match receiver.try_recv() {
                                Ok(()) | Err(broadcast::error::TryRecvError::Lagged(_)) => {}
                                Err(broadcast::error::TryRecvError::Empty) => break,
                                Err(broadcast::error::TryRecvError::Closed) => {
                                    updates = None;
                                    break;
                                }
                            }
                        }
                    }
                    continue;
                }
            }
            match &mut updates {
                Some(receiver) => {
                    if matches!(
                        receiver.recv().await,
                        Err(broadcast::error::RecvError::Closed)
                    ) {
                        updates = None;
                    }
                }
                None => {
                    tokio::time::sleep(RETRY_INTERVAL).await;
                    updates = self.host.subscribe(&owner).await;
                }
            }
        }
    }
}

fn is_settled(entry: &EntryView) -> bool {
    let question = entry.question.as_ref();
    question.is_some_and(|question| question.status != QuestionStatus::Pending)
}

/// The question an entry still needs answered, for its last message.
fn question_prompt(entry: &EntryView) -> Option<QuestionPrompt<'_>> {
    let question = entry.question.as_ref()?;
    (entry.kind == "question" && question.status == QuestionStatus::Pending).then_some(
        QuestionPrompt {
            entry: &entry.id,
            options: &question.options,
        },
    )
}

/// Whether an assistant entry goes out: final answers (`reply` from structured
/// adapters and approval notices, `message` from the terminal helper) and
/// questions always, `progress` only when configured; anything else is skipped
/// but still advances the watermark.
fn forwardable(entry: &EntryView, reply_progress: bool) -> bool {
    match entry.kind.as_str() {
        "reply" | "message" | "question" => true,
        "progress" => reply_progress,
        _ => false,
    }
}

/// The forward cursor for a transcript whose backlog must not be sent: the
/// watermark at the last of `entries` (assistant `(id, kind)` pairs, oldest
/// first, ending before any text still streaming), with its `progress` entries
/// left open so a turn already running can still deliver its final answer.
pub fn primed_cursor<'a>(
    entries: impl Iterator<Item = (&'a str, &'a str)>,
) -> (Option<String>, Vec<ForwardOpen>) {
    let mut watermark = None;
    let mut open = Vec::new();
    for (id, kind) in entries {
        watermark = Some(id.to_string());
        if kind == "progress" {
            open.push(ForwardOpen {
                id: id.to_string(),
                sent: None,
            });
            if open.len() > MAX_OPEN_ENTRIES {
                open.remove(0);
            }
        }
    }
    (watermark, open)
}

/// [`primed_cursor`] for the assistant's `entries`, with the questions among
/// them that still wait for an answer left open too, so that a new binding
/// delivers those.
pub fn primed_cursor_with_questions<'a>(
    entries: impl Iterator<Item = &'a EntryView> + Clone,
) -> (Option<String>, Vec<ForwardOpen>) {
    let assistant = entries.filter(|entry| entry.role == "assistant");
    let (watermark, mut open) = primed_cursor(
        assistant
            .clone()
            .map(|entry| (entry.id.as_str(), entry.kind.as_str())),
    );
    let waiting = assistant.filter(|entry| question_prompt(entry).is_some());
    open.extend(waiting.map(|entry| ForwardOpen {
        id: entry.id.clone(),
        sent: None,
    }));
    (watermark, open)
}

/// Owns the one-task-per-binding forwarders: reconciles the running set
/// against `settings.json` on every [`ForwarderSet::sync`], so a newly bound
/// chat acquires a forwarder and an unbound or re-bound chat loses or
/// replaces its task. [`ForwarderSet::supervise`] runs that reconciliation on
/// an interval for the process lifetime.
pub struct ForwarderSet<T: Transport, S: Sink> {
    settings: Arc<Mutex<SettingsStore<T::Settings>>>,
    chats: Arc<Mutex<ChatStore<T>>>,
    sink: Arc<S>,
    host: Arc<dyn Host>,
    reply_progress: bool,
    running: HashMap<String, RunningForwarder>,
    wake: Arc<Notify>,
    observer: Arc<dyn DeliveryObserver>,
}

struct RunningForwarder {
    owner: String,
    conversation: String,
    epoch: u64,
    task: JoinHandle<()>,
}

/// Dropping a `JoinHandle` detaches its task, so without this a stopped bridge
/// would keep forwarding.
impl<T: Transport, S: Sink> Drop for ForwarderSet<T, S> {
    fn drop(&mut self) {
        for running in self.running.values() {
            running.task.abort();
        }
    }
}

impl<T: Transport, S: Sink + 'static> ForwarderSet<T, S> {
    pub fn new(
        settings: Arc<Mutex<SettingsStore<T::Settings>>>,
        chats: Arc<Mutex<ChatStore<T>>>,
        sink: Arc<S>,
        host: Arc<dyn Host>,
        reply_progress: bool,
    ) -> Self {
        ForwarderSet {
            settings,
            chats,
            sink,
            host,
            reply_progress,
            running: HashMap::new(),
            wake: Arc::new(Notify::new()),
            observer: Arc::new(()),
        }
    }

    /// Report deliveries to `observer`.
    pub fn with_observer(mut self, observer: Arc<dyn DeliveryObserver>) -> Self {
        self.observer = observer;
        self
    }

    /// Notifying this makes [`ForwarderSet::supervise`] reconcile at once, so
    /// a binding change retires the old task without waiting for the interval.
    pub fn waker(&self) -> Arc<Notify> {
        self.wake.clone()
    }

    /// How many forwarder tasks are running; mostly for tests.
    pub fn running_len(&self) -> usize {
        self.running.len()
    }

    /// Reconcile running forwarders with the current bindings.
    pub async fn sync(&mut self) -> Result<()> {
        let bindings: HashMap<String, (String, String, u64)> = self
            .settings
            .lock()
            .await
            .get()
            .chats()
            .iter()
            .filter_map(|(jid, chat)| {
                Some((
                    jid.clone(),
                    (
                        chat.owner.clone()?,
                        chat.conversation.clone()?,
                        chat.binding_epoch,
                    ),
                ))
            })
            .collect();

        self.running.retain(|jid, running| {
            let keep = bindings
                .get(jid)
                .is_some_and(|(owner, conversation, epoch)| {
                    running.owner == *owner
                        && running.conversation == *conversation
                        && running.epoch == *epoch
                })
                && !running.task.is_finished();
            if !keep {
                running.task.abort();
                self.observer.clear_blocked(jid);
            }
            keep
        });

        for (jid, (owner, conversation, epoch)) in bindings {
            if self.running.contains_key(&jid) {
                continue;
            }
            let forwarder = Arc::new(
                Forwarder::new(
                    self.settings.clone(),
                    self.chats.clone(),
                    self.sink.clone(),
                    self.host.clone(),
                    self.reply_progress,
                )
                .with_observer(self.observer.clone()),
            );
            let updates = self.host.subscribe(&owner).await;
            let task_jid = jid.clone();
            let task_owner = owner.clone();
            let task_conversation = conversation.clone();
            let task = tokio::spawn(async move {
                forwarder
                    .run(task_jid, task_owner, task_conversation, updates)
                    .await;
            });
            self.running.insert(
                jid,
                RunningForwarder {
                    owner,
                    conversation,
                    epoch,
                    task,
                },
            );
        }
        Ok(())
    }

    /// Reconcile forever, every `interval` or when woken; spawned by the
    /// bridge at startup.
    pub async fn supervise(mut self, interval: Duration) {
        let wake = self.waker();
        loop {
            let _ = self.sync().await;
            tokio::select! {
                () = tokio::time::sleep(interval) => {}
                () = wake.notified() => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::host::{ConversationView, QuestionView, SendRequest};
    use crate::testing::{ChatStore, Settings, SettingsStore, TestTransport};
    use std::sync::Mutex as StdMutex;

    const JID: &str = "5511987654321@s.whatsapp.net";
    const OWNER: &str = "owner:ws";
    const CONV: &str = "conv1";

    #[derive(Default)]
    struct RecordingSink {
        sent: StdMutex<Vec<(String, String)>>,
        /// Fail every send once this many have succeeded.
        fail_after: StdMutex<Option<usize>>,
        /// Fail any send whose text contains this.
        fail_containing: StdMutex<Option<String>>,
        /// Fail with this kind while `fail_after` applies.
        fail_kind: StdMutex<Option<SendFailureKind>>,
        /// Report the transport as down.
        offline: StdMutex<bool>,
        /// The next `ready` reports having waited.
        waited: StdMutex<bool>,
        attempts: StdMutex<usize>,
    }

    impl RecordingSink {
        fn sent(&self) -> Vec<(String, String)> {
            self.sent.lock().unwrap().clone()
        }

        fn fail_after(&self, sends: Option<usize>) {
            *self.fail_after.lock().unwrap() = sends;
        }

        fn fail_containing(&self, text: &str) {
            *self.fail_containing.lock().unwrap() = Some(text.to_string());
        }

        fn fail_with(&self, kind: SendFailureKind) {
            *self.fail_kind.lock().unwrap() = Some(kind);
        }

        fn wait_once(&self) {
            *self.waited.lock().unwrap() = true;
        }

        fn set_offline(&self, offline: bool) {
            *self.offline.lock().unwrap() = offline;
        }

        fn attempts(&self) -> usize {
            *self.attempts.lock().unwrap()
        }

        fn bodies(&self) -> Vec<String> {
            self.sent().into_iter().map(|(_, text)| text).collect()
        }
    }

    impl Sink for RecordingSink {
        async fn send_text(&self, chat: &ChatId, text: &str) -> Result<String> {
            *self.attempts.lock().unwrap() += 1;
            if *self.offline.lock().unwrap() {
                return Err(SendFailure::new(SendFailureKind::Unavailable, "offline").into());
            }
            let mut sent = self.sent.lock().unwrap();
            if self
                .fail_containing
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|needle| text.contains(needle))
            {
                return Err(SendFailure::new(SendFailureKind::Rejected, "refused").into());
            }
            if self
                .fail_after
                .lock()
                .unwrap()
                .is_some_and(|limit| sent.len() >= limit)
            {
                return Err(match *self.fail_kind.lock().unwrap() {
                    Some(kind) => SendFailure::new(kind, "send failed").into(),
                    None => anyhow::anyhow!("send failed"),
                });
            }
            let id = format!("wa-msg-{}", sent.len());
            sent.push((chat.0.clone(), text.to_string()));
            Ok(id)
        }

        async fn ready(&self) -> Result<bool> {
            Ok(std::mem::take(&mut *self.waited.lock().unwrap()))
        }
    }

    struct FakeConversation {
        view: ConversationView,
        updates: broadcast::Sender<()>,
    }

    /// The host side of a bound conversation: a mutable in-memory view plus
    /// its notification channel.
    #[derive(Default)]
    struct FakeHost {
        conversations: StdMutex<HashMap<(String, String), FakeConversation>>,
        subscribes: StdMutex<usize>,
    }

    impl FakeHost {
        fn bind(&self, view: ConversationView) {
            self.conversations.lock().unwrap().insert(
                (OWNER.to_string(), CONV.to_string()),
                FakeConversation {
                    view,
                    updates: broadcast::channel(32).0,
                },
            );
        }

        fn push_entry(&self, entry: EntryView) {
            let mut conversations = self.conversations.lock().unwrap();
            let conversation = conversations
                .get_mut(&(OWNER.to_string(), CONV.to_string()))
                .expect("bound");
            conversation.view.entries.push(entry);
        }

        fn set_kind(&self, id: &str, kind: &str, body: Option<&str>) {
            let mut conversations = self.conversations.lock().unwrap();
            let conversation = conversations
                .get_mut(&(OWNER.to_string(), CONV.to_string()))
                .expect("bound");
            let entry = conversation
                .view
                .entries
                .iter_mut()
                .find(|entry| entry.id == id)
                .expect("entry exists");
            entry.kind = kind.to_string();
            if let Some(body) = body {
                entry.body = body.to_string();
            }
        }

        fn set_streaming(&self, streaming: bool) {
            let mut conversations = self.conversations.lock().unwrap();
            let conversation = conversations
                .get_mut(&(OWNER.to_string(), CONV.to_string()))
                .expect("bound");
            conversation.view.streaming = streaming;
        }

        fn notify(&self) {
            let conversations = self.conversations.lock().unwrap();
            let conversation = conversations
                .get(&(OWNER.to_string(), CONV.to_string()))
                .expect("bound");
            let _ = conversation.updates.send(());
        }

        fn subscribe(&self) -> broadcast::Receiver<()> {
            let conversations = self.conversations.lock().unwrap();
            let conversation = conversations
                .get(&(OWNER.to_string(), CONV.to_string()))
                .expect("bound");
            conversation.updates.subscribe()
        }
    }

    impl Host for FakeHost {
        fn resolve<'a>(
            &'a self,
            owner: &'a str,
            conversation: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Resolved> + Send + 'a>> {
            Box::pin(async move {
                match self
                    .conversations
                    .lock()
                    .unwrap()
                    .get(&(owner.into(), conversation.into()))
                {
                    Some(found) => Resolved::Found(found.view.clone()),
                    None => Resolved::NotLoaded,
                }
            })
        }

        fn send<'a>(
            &'a self,
            _owner: &'a str,
            _conversation: &'a str,
            _send: SendRequest,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
            Box::pin(async { Ok(()) })
        }

        fn subscribe<'a>(
            &'a self,
            owner: &'a str,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<broadcast::Receiver<()>>> + Send + 'a>,
        > {
            Box::pin(async move {
                *self.subscribes.lock().unwrap() += 1;
                let conversations = self.conversations.lock().unwrap();
                conversations
                    .iter()
                    .find(|(key, _)| key.0 == owner)
                    .map(|(_, found)| found.updates.subscribe())
            })
        }
    }

    struct Fixture {
        settings: Arc<Mutex<SettingsStore>>,
        settings_path: std::path::PathBuf,
        chats: Arc<Mutex<ChatStore>>,
        sink: Arc<RecordingSink>,
        host: Arc<FakeHost>,
        root: tempfile::TempDir,
        reply_progress: bool,
    }

    fn fixture(reply_progress: bool) -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let store_root = root.path().join("whatsapp");
        let settings_path = store_root.join("settings.json");
        let mut settings = Settings {
            version: 1,
            ..Settings::default()
        };
        let chat = settings.chats.entry(JID.to_string()).or_default();
        chat.record = true;
        chat.owner = Some(OWNER.to_string());
        chat.conversation = Some(CONV.to_string());
        chat.forward_primed = true;
        std::fs::create_dir_all(&store_root).unwrap();
        std::fs::write(&settings_path, serde_json::to_vec(&settings).unwrap()).unwrap();
        let mut chats = ChatStore::new(&store_root, 1024 * 1024, 10).unwrap();
        let mut settings_store = SettingsStore::new(settings_path.clone()).unwrap();
        // The chat directory exists, as a prior inbound created it.
        chats
            .ensure_chat(&mut settings_store, JID, "dm", "Alex", 1_700_000_000)
            .unwrap();
        Fixture {
            settings: Arc::new(Mutex::new(settings_store)),
            settings_path,
            chats: Arc::new(Mutex::new(chats)),
            sink: Arc::new(RecordingSink::default()),
            host: Arc::new(FakeHost::default()),
            root,
            reply_progress,
        }
    }

    impl Fixture {
        fn forwarder(&self) -> Forwarder<TestTransport, RecordingSink> {
            Forwarder::new(
                self.settings.clone(),
                self.chats.clone(),
                self.sink.clone(),
                self.host.clone(),
                self.reply_progress,
            )
        }

        fn last_forwarded(&self) -> Option<String> {
            let settings: Settings =
                serde_json::from_slice(&std::fs::read(&self.settings_path).unwrap()).unwrap();
            settings.chats[JID].last_forwarded_entry.clone()
        }

        /// The bridge-traffic log records (from_me with origin "agent").
        fn sent_records(&self) -> Vec<LogRecord> {
            let name = {
                let settings: Settings =
                    serde_json::from_slice(&std::fs::read(&self.settings_path).unwrap()).unwrap();
                settings.chats[JID]
                    .dir
                    .clone()
                    .expect("chat directory indexed")
            };
            // ensure_chat ran at first forward (log append requires it).
            let log = self
                .root
                .path()
                .join("whatsapp/chats")
                .join(name)
                .join("log.jsonl");
            let Ok(contents) = std::fs::read_to_string(log) else {
                return Vec::new();
            };
            contents
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .filter(|record: &LogRecord| record.from_me)
                .collect()
        }
    }

    fn entry(id: &str, kind: &str, body: &str) -> EntryView {
        EntryView {
            id: id.to_string(),
            kind: kind.to_string(),
            body: body.to_string(),
            role: "assistant".to_string(),
            agent_name: "claude".to_string(),
            question: None,
        }
    }

    fn question(id: &str, body: &str, options: &[&str]) -> EntryView {
        EntryView {
            id: id.to_string(),
            kind: "question".to_string(),
            body: body.to_string(),
            role: "assistant".to_string(),
            agent_name: "claude".to_string(),
            question: Some(QuestionView {
                options: options.iter().map(ToString::to_string).collect(),
                status: QuestionStatus::Pending,
            }),
        }
    }

    fn transcript() -> ConversationView {
        ConversationView {
            title: "Deploy".to_string(),
            phase: "Running".to_string(),
            queue_depth: 0,
            pending_questions: 1,
            streaming: false,
            entries: vec![
                EntryView {
                    role: "user".to_string(),
                    ..entry("u1", "message", "ignored: a user entry")
                },
                entry("m1", "message", "The build is **green**."),
                entry("p1", "progress", "Still testing..."),
                question("q1", "Where should we run this?", &["Local", "Remote"]),
            ],
        }
    }

    #[tokio::test]
    async fn progress_is_skipped_when_reply_progress_is_off_but_the_watermark_advances() {
        let fixture = fixture(false);
        fixture.host.bind(transcript());
        let forwarded = fixture
            .forwarder()
            .forward_once(JID, OWNER, CONV)
            .await
            .unwrap();
        assert_eq!(forwarded, 2);
        assert!(
            !fixture
                .sink
                .bodies()
                .iter()
                .any(|body| body.contains("Still testing"))
        );
        // The skipped progress entry still advances the watermark, so a
        // later run with reply_progress on does not replay it.
        assert_eq!(fixture.last_forwarded().as_deref(), Some("q1"));
    }

    #[tokio::test]
    async fn last_forwarded_entry_prevents_replay_after_restart() {
        let fixture = fixture(true);
        fixture.host.bind(transcript());
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 3);

        // A restart: a fresh forwarder over a fresh store handle on the same
        // settings.json forwards nothing.
        let settings = Arc::new(Mutex::new(
            SettingsStore::new(fixture.settings_path.clone()).unwrap(),
        ));
        let restarted = Forwarder::new(
            settings,
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            true,
        );
        assert_eq!(restarted.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert_eq!(fixture.sink.sent().len(), 3, "nothing replayed");
    }

    #[tokio::test]
    async fn a_lagged_broadcast_recovers_by_full_diff() {
        let fixture = fixture(true);
        fixture.host.bind(transcript());
        let mut receiver = fixture.host.subscribe();

        // A notification storm while nobody polls overflows the 32-capacity
        // channel.
        for _ in 0..100 {
            fixture.host.notify();
        }
        assert!(
            matches!(
                receiver.recv().await,
                Err(broadcast::error::RecvError::Lagged(_))
            ),
            "the receiver must have lagged"
        );

        // The Lagged arm: a full diff. Nothing lost, nothing duplicated.
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 3);
        assert_eq!(fixture.sink.sent().len(), 3);

        // Further notifications after the catch-up forward nothing new.
        fixture.host.notify();
        // Post-lag catch-up can itself report another Lagged when a send
        // races in; the forwarder's loop treats every arm alike, and so does
        // this test.
        loop {
            match receiver.recv().await {
                Ok(()) => break,
                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                Err(broadcast::error::RecvError::Closed) => panic!("channel closed"),
            }
        }
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert_eq!(fixture.sink.sent().len(), 3, "no duplicates");
    }

    #[tokio::test]
    async fn the_run_loop_forwards_on_notification_without_duplicates() {
        let fixture = fixture(true);
        let mut view = transcript();
        view.entries.clear();
        fixture.host.bind(view);

        let forwarder = Arc::new(fixture.forwarder());
        let task = tokio::spawn({
            let forwarder = forwarder.clone();
            let receiver = fixture.host.subscribe();
            async move {
                forwarder
                    .run(
                        JID.to_string(),
                        OWNER.to_string(),
                        CONV.to_string(),
                        Some(receiver),
                    )
                    .await
            }
        });

        fixture
            .host
            .push_entry(entry("m1", "message", "hello from the agent"));
        fixture.host.notify();
        wait_for(|| fixture.sink.sent().len() == 1).await;

        fixture
            .host
            .push_entry(entry("m2", "message", "second message"));
        fixture.host.notify();
        wait_for(|| fixture.sink.sent().len() == 2).await;

        // A redundant notification re-reads and diffs to nothing.
        fixture.host.notify();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fixture.sink.sent().len(), 2, "no duplicates");
        assert_eq!(fixture.last_forwarded().as_deref(), Some("m2"));

        task.abort();
    }

    fn view(entries: Vec<EntryView>) -> ConversationView {
        ConversationView {
            entries,
            ..ConversationView::default()
        }
    }

    #[tokio::test]
    async fn a_final_reply_forwards() {
        let fixture = fixture(false);
        fixture
            .host
            .bind(view(vec![entry("r1", "reply", "THE FINAL ANSWER")]));
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies(), ["THE FINAL ANSWER"]);
        assert_eq!(fixture.last_forwarded().as_deref(), Some("r1"));
    }

    #[tokio::test]
    async fn progress_upgraded_to_reply_is_delivered_when_progress_is_off() {
        let fixture = fixture(false);
        fixture
            .host
            .bind(view(vec![entry("e1", "progress", "the answer")]));
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert_eq!(fixture.last_forwarded().as_deref(), Some("e1"));

        fixture.host.set_kind("e1", "reply", None);
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies(), ["the answer"]);

        // Delivered once: the entry left the open set.
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert_eq!(fixture.sink.sent().len(), 1);
    }

    #[tokio::test]
    async fn progress_upgraded_to_reply_is_not_sent_twice_when_progress_is_on() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("e1", "progress", "the answer")]));
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);

        fixture.host.set_kind("e1", "reply", None);
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert_eq!(fixture.sink.bodies(), ["the answer"]);
    }

    #[tokio::test]
    async fn an_upgrade_with_different_text_delivers_the_final_text() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("e1", "progress", "draft")]));
        let forwarder = fixture.forwarder();
        forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
        fixture.host.set_kind("e1", "reply", Some("final"));
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies(), ["draft", "final"]);
    }

    #[tokio::test]
    async fn the_open_set_survives_a_restart() {
        let fixture = fixture(false);
        fixture
            .host
            .bind(view(vec![entry("e1", "progress", "the answer")]));
        fixture
            .forwarder()
            .forward_once(JID, OWNER, CONV)
            .await
            .unwrap();
        fixture.host.set_kind("e1", "reply", None);
        let restarted = Forwarder::new(
            Arc::new(Mutex::new(
                SettingsStore::new(fixture.settings_path.clone()).unwrap(),
            )),
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            false,
        );
        assert_eq!(restarted.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies(), ["the answer"]);
    }

    #[tokio::test]
    async fn the_open_set_is_bounded() {
        let fixture = fixture(false);
        let entries = (0..MAX_OPEN_ENTRIES + 10)
            .map(|n| entry(&format!("p{n}"), "progress", "working"))
            .collect();
        fixture.host.bind(view(entries));
        fixture
            .forwarder()
            .forward_once(JID, OWNER, CONV)
            .await
            .unwrap();
        let open = fixture
            .settings
            .lock()
            .await
            .chat(JID)
            .unwrap()
            .forward_open;
        assert_eq!(open.len(), MAX_OPEN_ENTRIES);
        assert_eq!(open[0].id, "p10", "the newest entries stay open");
    }

    #[tokio::test]
    async fn a_mid_batch_failure_does_not_resend_delivered_entries() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("m1", "reply", "first"),
            entry("m2", "reply", "second"),
            entry("m3", "reply", "third"),
        ]));
        let forwarder = fixture.forwarder();
        fixture.sink.fail_after(Some(1));
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        assert_eq!(fixture.last_forwarded().as_deref(), Some("m1"));

        fixture.sink.fail_after(None);
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 2);
        assert_eq!(fixture.sink.bodies(), ["first", "second", "third"]);
        assert_eq!(fixture.last_forwarded().as_deref(), Some("m3"));
    }

    #[tokio::test]
    async fn a_failed_upgrade_stays_open_and_retries() {
        let fixture = fixture(false);
        fixture
            .host
            .bind(view(vec![entry("e1", "progress", "the answer")]));
        let forwarder = fixture.forwarder();
        forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
        fixture.host.set_kind("e1", "reply", None);
        fixture.sink.fail_after(Some(0));
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        fixture.sink.fail_after(None);
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies(), ["the answer"]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_run_loop_retries_a_failed_send_without_a_notification() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "the answer")]));
        fixture.sink.fail_after(Some(0));
        let forwarder = Arc::new(fixture.forwarder());
        let task = tokio::spawn({
            let forwarder = forwarder.clone();
            let receiver = fixture.host.subscribe();
            async move {
                forwarder
                    .run(
                        JID.to_string(),
                        OWNER.to_string(),
                        CONV.to_string(),
                        Some(receiver),
                    )
                    .await
            }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(fixture.sink.sent().is_empty());
        fixture.sink.fail_after(None);
        tokio::time::sleep(RETRY_INTERVAL * 2).await;
        assert_eq!(fixture.sink.bodies(), ["the answer"]);
        task.abort();
    }

    #[tokio::test]
    async fn an_unmatched_watermark_recovers_without_replaying_backlog() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("old1", "reply", "backlog"),
            entry("old2", "progress", "more backlog"),
        ]));
        fixture
            .settings
            .lock()
            .await
            .set_last_forwarded_entry(JID, "from-another-conversation")
            .unwrap();
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert!(fixture.sink.sent().is_empty(), "no backlog replayed");
        assert_eq!(fixture.last_forwarded().as_deref(), Some("old2"));

        fixture.host.push_entry(entry("new1", "reply", "fresh"));
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies(), ["fresh"]);
    }

    #[tokio::test]
    async fn an_unmatched_watermark_on_an_empty_conversation_forwards_what_comes_next() {
        let fixture = fixture(true);
        fixture.host.bind(view(Vec::new()));
        fixture
            .settings
            .lock()
            .await
            .set_last_forwarded_entry(JID, "from-another-conversation")
            .unwrap();
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert_eq!(fixture.last_forwarded(), None);
        fixture
            .host
            .push_entry(entry("r1", "reply", "first answer"));
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
    }

    #[tokio::test]
    async fn a_watermark_hidden_behind_a_stream_is_not_treated_as_unmatched() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("a", "reply", "earlier"),
            entry("b", "progress", "visible again later"),
        ]));
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 2);
        assert_eq!(fixture.last_forwarded().as_deref(), Some("b"));

        // The host's view truncates at a stream, hiding the watermark entry.
        fixture.host.set_streaming(true);
        {
            let mut conversations = fixture.host.conversations.lock().unwrap();
            let found = conversations
                .get_mut(&(OWNER.to_string(), CONV.to_string()))
                .unwrap();
            found.view.entries.truncate(1);
        }
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert_eq!(
            fixture.last_forwarded().as_deref(),
            Some("b"),
            "the cursor must not jump back while the view is partial"
        );
    }

    #[tokio::test]
    async fn a_forwarder_outliving_a_rebind_neither_sends_nor_moves_the_cursor() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("old", "reply", "stale")]));
        let forwarder = fixture.forwarder();
        fixture
            .settings
            .lock()
            .await
            .set_binding(JID, "conv2", OWNER)
            .unwrap();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert!(fixture.sink.sent().is_empty());
        assert_eq!(fixture.last_forwarded(), None);
    }

    /// Rebinds the chat the moment the next message reaches the sink, the way
    /// a person can while the old conversation's forwarder is mid-batch.
    struct RebindingSink {
        settings: Arc<Mutex<SettingsStore>>,
        sent: StdMutex<Vec<String>>,
    }

    impl Sink for RebindingSink {
        async fn send_text(&self, _chat: &ChatId, text: &str) -> Result<String> {
            self.sent.lock().unwrap().push(text.to_string());
            self.settings
                .lock()
                .await
                .set_binding(JID, "conv2", OWNER)?;
            Ok("wa-msg".to_string())
        }
    }

    #[tokio::test]
    async fn a_rebind_during_a_batch_stops_it_and_keeps_the_new_cursor_clean() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("m1", "reply", "first"),
            entry("m2", "reply", "second"),
        ]));
        let sink = Arc::new(RebindingSink {
            settings: fixture.settings.clone(),
            sent: StdMutex::default(),
        });
        let forwarder = Forwarder::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            sink.clone(),
            fixture.host.clone(),
            true,
        );
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(*sink.sent.lock().unwrap(), ["first"]);
        assert_eq!(fixture.last_forwarded(), None);
    }

    /// Rebinds the chat while the forwarder is reading the old conversation.
    struct RebindOnResolve {
        settings: Arc<Mutex<SettingsStore>>,
        view: ConversationView,
    }

    impl Host for RebindOnResolve {
        fn resolve<'a>(
            &'a self,
            _owner: &'a str,
            _conversation: &'a str,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Resolved> + Send + 'a>> {
            Box::pin(async move {
                self.settings
                    .lock()
                    .await
                    .set_binding(JID, "conv2", OWNER)
                    .unwrap();
                Resolved::Found(self.view.clone())
            })
        }

        fn send<'a>(
            &'a self,
            _owner: &'a str,
            _conversation: &'a str,
            _send: SendRequest,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
            Box::pin(async { Ok(()) })
        }

        fn subscribe<'a>(
            &'a self,
            _owner: &'a str,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = Option<broadcast::Receiver<()>>> + Send + 'a>,
        > {
            Box::pin(async { None })
        }
    }

    #[tokio::test]
    async fn a_rebind_while_reading_the_old_conversation_sends_nothing() {
        let fixture = fixture(true);
        let host = Arc::new(RebindOnResolve {
            settings: fixture.settings.clone(),
            view: view(vec![entry("m1", "reply", "from the old conversation")]),
        });
        let forwarder = Forwarder::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            fixture.sink.clone(),
            host,
            true,
        );
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        assert!(fixture.sink.sent().is_empty());
        assert_eq!(fixture.last_forwarded(), None);
    }

    fn spawn_run(fixture: &Fixture) -> JoinHandle<()> {
        let forwarder = Arc::new(fixture.forwarder());
        let receiver = fixture.host.subscribe();
        tokio::spawn(async move {
            forwarder
                .run(
                    JID.to_string(),
                    OWNER.to_string(),
                    CONV.to_string(),
                    Some(receiver),
                )
                .await
        })
    }

    /// Records from the chat log whose origin marks a skipped entry.
    fn skip_records(fixture: &Fixture) -> Vec<LogRecord> {
        fixture
            .sent_records()
            .into_iter()
            .filter(|record| record.origin.as_deref() == Some("forward_failed"))
            .collect()
    }

    #[test]
    fn retry_delays_double_up_to_the_cap_and_reset() {
        let mut backoff = Backoff::default();
        let delays: Vec<u64> = (0..8).map(|_| backoff.next_delay().as_secs()).collect();
        assert_eq!(delays, [5, 10, 20, 40, 80, 160, 300, 300]);
        backoff.reset();
        assert_eq!(backoff.next_delay(), RETRY_INTERVAL);
    }

    #[tokio::test(start_paused = true)]
    async fn the_failure_log_is_rate_limited_and_counts_what_it_dropped() {
        let mut log = ErrorLog::default();
        assert_eq!(log.admit(Instant::now()), Some(0));
        assert_eq!(log.admit(Instant::now()), None);
        tokio::time::sleep(ERROR_LOG_INTERVAL - Duration::from_secs(1)).await;
        assert_eq!(log.admit(Instant::now()), None);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(log.admit(Instant::now()), Some(2));
    }

    #[tokio::test(start_paused = true)]
    async fn a_persistent_failure_never_resends_a_delivered_chunk() {
        let fixture = fixture(true);
        let long = "word ".repeat(1200);
        fixture.host.bind(view(vec![entry("m1", "reply", &long)]));
        fixture.sink.fail_after(Some(1));
        let task = spawn_run(&fixture);
        tokio::time::sleep(Duration::from_secs(300)).await;
        assert_eq!(fixture.sink.sent().len(), 1, "the first chunk went once");
        assert!(fixture.sink.attempts() > 2, "the second chunk was retried");

        fixture.sink.fail_after(None);
        tokio::time::sleep(RETRY_MAX * 2).await;
        task.abort();
        let bodies = fixture.sink.bodies();
        assert_eq!(bodies.len(), 2);
        assert!(bodies[0].contains("(1/2)") && bodies[1].contains("(2/2)"));
        assert_eq!(fixture.last_forwarded().as_deref(), Some("m1"));
        assert!(
            fixture
                .settings
                .lock()
                .await
                .chat(JID)
                .unwrap()
                .forward_pending
                .is_empty()
        );
    }

    #[tokio::test]
    async fn the_chunk_position_survives_a_restart() {
        let fixture = fixture(true);
        let long = "word ".repeat(1200);
        fixture.host.bind(view(vec![entry("m1", "reply", &long)]));
        fixture.sink.fail_after(Some(1));
        assert!(
            fixture
                .forwarder()
                .forward_once(JID, OWNER, CONV)
                .await
                .is_err()
        );
        fixture.sink.fail_after(None);
        let restarted = Forwarder::new(
            Arc::new(Mutex::new(
                SettingsStore::new(fixture.settings_path.clone()).unwrap(),
            )),
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            true,
        );
        assert_eq!(restarted.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        let bodies = fixture.sink.bodies();
        assert_eq!(bodies.len(), 2);
        assert!(bodies[1].contains("(2/2)"), "resumes at the second chunk");
    }

    #[tokio::test]
    async fn a_changed_text_does_not_inherit_a_chunk_position() {
        let fixture = fixture(true);
        let long = "word ".repeat(1200);
        fixture.host.bind(view(vec![entry("m1", "reply", &long)]));
        fixture.sink.fail_after(Some(1));
        let forwarder = fixture.forwarder();
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        fixture.sink.fail_after(None);
        fixture
            .host
            .set_kind("m1", "reply", Some("short final text"));
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies().last().unwrap(), "short final text");
    }

    #[tokio::test(start_paused = true)]
    async fn tenant_notifications_cannot_bypass_the_backoff() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "answer")]));
        fixture.sink.fail_after(Some(0));
        let task = spawn_run(&fixture);
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(fixture.sink.attempts(), 1);
        for _ in 0..50 {
            fixture.host.notify();
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
        assert_eq!(fixture.sink.attempts(), 1, "still inside the first delay");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(fixture.sink.attempts(), 2);
        // The notifications queued during the delay do not fire a burst.
        tokio::time::sleep(Duration::from_secs(8)).await;
        assert_eq!(fixture.sink.attempts(), 2, "the next delay is 10s");
        task.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanently_failing_entry_is_skipped_noted_and_stops_blocking() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("bad", "reply", "POISON"),
            entry("good", "reply", "the next answer"),
        ]));
        fixture.sink.fail_containing("POISON");
        let task = spawn_run(&fixture);
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert!(fixture.sink.sent().is_empty(), "order holds while retrying");
        assert!(skip_records(&fixture).is_empty());

        tokio::time::sleep(Duration::from_secs(1200)).await;
        task.abort();
        assert_eq!(fixture.sink.bodies(), ["the next answer"]);
        assert_eq!(fixture.sink.attempts(), MAX_ENTRY_FAILURES as usize + 1);
        assert_eq!(fixture.last_forwarded().as_deref(), Some("good"));
        let skipped = skip_records(&fixture);
        assert_eq!(skipped.len(), 1);
        assert_eq!(skipped[0].entry.as_deref(), Some("bad"));
        assert!(
            skipped[0]
                .text
                .as_deref()
                .unwrap()
                .contains("Not delivered")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_persistent_second_chunk_failure_sends_the_first_chunk_once() {
        let fixture = fixture(true);
        let long = "word ".repeat(1500);
        fixture.host.bind(view(vec![
            entry("m1", "reply", &long),
            entry("m2", "reply", "next"),
        ]));
        fixture.sink.fail_after(Some(1));
        let task = spawn_run(&fixture);
        tokio::time::sleep(Duration::from_secs(900)).await;
        task.abort();
        assert_eq!(fixture.sink.bodies().len(), 1, "first chunk exactly once");
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_window_of_any_length_loses_no_reply() {
        for kind in [
            None,
            Some(SendFailureKind::Unavailable),
            Some(SendFailureKind::Unknown),
        ] {
            for window in [300u64, 600, 620, 900, 6 * 3600] {
                let fixture = fixture(true);
                fixture
                    .host
                    .bind(view(vec![entry("m1", "reply", "THE FINAL ANSWER")]));
                if let Some(kind) = kind {
                    fixture.sink.fail_with(kind);
                }
                fixture.sink.fail_after(Some(0));
                let task = spawn_run(&fixture);
                tokio::time::sleep(Duration::from_secs(window)).await;
                assert!(skip_records(&fixture).is_empty(), "{kind:?} {window}s");
                fixture.sink.fail_after(None);
                tokio::time::sleep(RETRY_MAX * 2).await;
                task.abort();
                assert_eq!(
                    fixture.sink.bodies(),
                    ["THE FINAL ANSWER"],
                    "{kind:?} for {window}s"
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn refusals_before_an_outage_do_not_count_after_it() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "THE FINAL ANSWER")]));
        fixture.sink.fail_with(SendFailureKind::Rejected);
        fixture.sink.fail_after(Some(0));
        let task = spawn_run(&fixture);
        // t=0,5,15,35,75,155,315: seven refusals.
        tokio::time::sleep(Duration::from_secs(320)).await;
        let failures = fixture
            .settings
            .lock()
            .await
            .chat(JID)
            .unwrap()
            .forward_pending[0]
            .failures;
        assert_eq!(failures, MAX_ENTRY_FAILURES - 1);

        fixture.sink.set_offline(true);
        tokio::time::sleep(Duration::from_secs(24 * 3600)).await;
        assert!(skip_records(&fixture).is_empty());
        assert_eq!(
            fixture
                .settings
                .lock()
                .await
                .chat(JID)
                .unwrap()
                .forward_pending[0]
                .failures,
            0,
            "a failure while down clears the count"
        );

        // One refusal right after reconnecting is one, not the eighth.
        fixture.sink.set_offline(false);
        let before = fixture.sink.attempts();
        while fixture.sink.attempts() == before {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        fixture.sink.fail_after(None);
        tokio::time::sleep(Duration::from_secs(3600)).await;
        task.abort();
        assert_eq!(fixture.sink.bodies(), ["THE FINAL ANSWER"]);
        assert!(skip_records(&fixture).is_empty());
    }

    #[tokio::test]
    async fn waiting_for_the_client_clears_the_refusal_count() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "answer")]));
        fixture.sink.fail_with(SendFailureKind::Rejected);
        fixture.sink.fail_after(Some(0));
        let forwarder = fixture.forwarder();
        for _ in 0..3 {
            assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        }
        fixture.sink.wait_once();
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        let chat = fixture.settings.lock().await.chat(JID).unwrap();
        assert_eq!(
            chat.forward_pending[0].failures, 1,
            "only the one after the wait"
        );
    }

    #[tokio::test]
    async fn an_unknown_failure_neither_counts_nor_clears() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "answer")]));
        fixture.sink.fail_with(SendFailureKind::Rejected);
        fixture.sink.fail_after(Some(0));
        let forwarder = fixture.forwarder();
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        fixture.sink.fail_with(SendFailureKind::Unknown);
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        let chat = fixture.settings.lock().await.chat(JID).unwrap();
        assert_eq!(chat.forward_pending[0].failures, 1);
    }

    /// Parks inside send_text, the way a live send waits on a device query.
    struct SendParkedSink {
        gate: Notify,
        parked: Notify,
        sent: StdMutex<Vec<String>>,
    }

    impl SendParkedSink {
        fn new() -> Arc<Self> {
            Arc::new(SendParkedSink {
                gate: Notify::new(),
                parked: Notify::new(),
                sent: StdMutex::default(),
            })
        }
    }

    impl Sink for SendParkedSink {
        async fn send_text(&self, _chat: &ChatId, text: &str) -> Result<String> {
            self.parked.notify_one();
            self.gate.notified().await;
            self.sent.lock().unwrap().push(text.to_string());
            Ok("wa-msg".to_string())
        }
    }

    #[tokio::test]
    async fn a_rebind_through_the_set_aborts_a_send_in_flight() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("m1", "reply", "from the OLD conversation"),
            entry("m2", "reply", "old two"),
        ]));
        let sink = SendParkedSink::new();
        let set = ForwarderSet::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            sink.clone(),
            fixture.host.clone(),
            true,
        );
        let wake = set.waker();
        let supervisor = tokio::spawn(set.supervise(Duration::from_secs(3600)));
        sink.parked.notified().await;
        fixture
            .settings
            .lock()
            .await
            .set_binding_at(JID, "conv2", OWNER, None, Vec::new())
            .unwrap();
        wake.notify_one();
        tokio::time::sleep(Duration::from_millis(100)).await;
        for _ in 0..10 {
            sink.gate.notify_one();
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        supervisor.abort();
        assert!(sink.sent.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_unbind_and_rebind_during_a_send_keeps_the_primed_cursor() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("m1", "reply", "backlog one"),
            entry("m2", "reply", "backlog two"),
            entry("m3", "reply", "backlog three"),
        ]));
        let sink = SendParkedSink::new();
        let forwarder = Arc::new(Forwarder::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            sink.clone(),
            fixture.host.clone(),
            true,
        ));
        let task = tokio::spawn(async move { forwarder.forward_once(JID, OWNER, CONV).await });
        sink.parked.notified().await;
        {
            let mut settings = fixture.settings.lock().await;
            settings.clear_binding(JID).unwrap();
            settings
                .set_binding_at(JID, CONV, OWNER, Some("m3"), Vec::new())
                .unwrap();
        }
        sink.gate.notify_one();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            sink.sent.lock().unwrap().len() <= 1,
            "only the send already in flight may finish"
        );
        assert_eq!(fixture.last_forwarded().as_deref(), Some("m3"));
    }

    #[tokio::test(start_paused = true)]
    async fn an_outage_of_any_length_never_skips_a_reply() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "answer")]));
        fixture.sink.fail_after(Some(0));
        fixture.sink.set_offline(true);
        let task = spawn_run(&fixture);
        tokio::time::sleep(Duration::from_secs(6 * 3600)).await;
        assert!(fixture.sink.attempts() > MAX_ENTRY_FAILURES as usize);
        assert!(skip_records(&fixture).is_empty());
        assert_eq!(fixture.last_forwarded(), None);

        fixture.sink.set_offline(false);
        fixture.sink.fail_after(None);
        tokio::time::sleep(RETRY_MAX * 2).await;
        task.abort();
        assert_eq!(fixture.sink.bodies(), ["answer"]);
    }

    #[tokio::test]
    async fn a_delivered_chunk_clears_the_failure_count() {
        let fixture = fixture(true);
        let long = "word ".repeat(1200);
        fixture.host.bind(view(vec![entry("m1", "reply", &long)]));
        fixture.sink.fail_with(SendFailureKind::Rejected);
        fixture.sink.fail_after(Some(0));
        let forwarder = fixture.forwarder();
        for _ in 0..MAX_ENTRY_FAILURES - 1 {
            assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        }
        fixture.sink.fail_after(Some(1));
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        let chat = fixture.settings.lock().await.chat(JID).unwrap();
        assert_eq!(chat.forward_pending[0].chunks_sent, 1);
        assert_eq!(chat.forward_pending[0].failures, 1);
    }

    /// A send that cannot be saved must not repeat: the cursor stays in memory.
    #[tokio::test(start_paused = true)]
    async fn an_unsavable_cursor_does_not_resend_the_reply() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "THE FINAL ANSWER")]));
        // The temporary file of a save cannot be created over a directory.
        let blocker = fixture
            .settings_path
            .with_file_name(format!(".settings.json.tmp-{}", std::process::id()));
        std::fs::create_dir(&blocker).unwrap();
        let task = spawn_run(&fixture);
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(fixture.sink.bodies(), ["THE FINAL ANSWER"]);
        // Nor does anything else go out until a save works again.
        fixture.host.bind(view(vec![
            entry("m1", "reply", "THE FINAL ANSWER"),
            entry("m2", "reply", "more"),
        ]));
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(fixture.sink.bodies().len(), 1);
        std::fs::remove_dir(&blocker).unwrap();
        tokio::time::sleep(Duration::from_secs(600)).await;
        task.abort();
        assert_eq!(fixture.sink.bodies(), ["THE FINAL ANSWER", "more"]);
    }

    #[tokio::test]
    async fn nothing_is_sent_while_the_settings_cannot_be_read() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "answer")]));
        let good = std::fs::read(&fixture.settings_path).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        std::fs::write(&fixture.settings_path, "{").unwrap();
        let forwarder = fixture.forwarder();
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        assert!(fixture.sink.bodies().is_empty());
        std::thread::sleep(Duration::from_millis(5));
        std::fs::write(&fixture.settings_path, good).unwrap();
        forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
        assert_eq!(fixture.sink.bodies(), ["answer"]);
    }

    #[tokio::test]
    async fn a_question_is_remembered_with_every_message_it_went_out_as() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("m1", "reply", "plain"),
            question("q1", &"word ".repeat(1200), &["Yes"]),
        ]));
        fixture.sink.fail_after(Some(2));
        let forwarder = fixture.forwarder();
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        let known = |chat: Option<crate::settings::ChatSettings>| chat.unwrap().questions;
        let partly = known(fixture.settings.lock().await.chat(JID));
        assert_eq!(partly.len(), 1, "the plain reply is not one");
        assert_eq!(
            (partly[0].messages.len(), partly[0].is_complete()),
            (1, false)
        );

        fixture.sink.fail_after(None);
        forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
        let mut reopened = SettingsStore::new(fixture.settings_path.clone()).unwrap();
        let questions = known(reopened.chat(JID));
        assert_eq!(questions[0].entry, "q1");
        assert!(questions[0].is_from(OWNER, CONV));
        assert_eq!(questions[0].messages.len(), 2);
        assert_eq!(questions[0].last, questions[0].messages[1..]);
    }

    #[tokio::test]
    async fn binding_can_deliver_waiting_questions_without_the_backlog() {
        let fixture = fixture(true);
        let mut settled = question("q2", "Settled?", &["Yes"]);
        settled.question.as_mut().unwrap().status = QuestionStatus::Answered;
        let entries = vec![
            entry("m1", "reply", "old"),
            question("q1", "Now?", &["Yes"]),
            settled,
            entry("m2", "reply", "old too"),
        ];
        fixture.host.bind(view(entries.clone()));
        let (mark, open) = primed_cursor_with_questions(entries.iter());
        assert_eq!(mark.as_deref(), Some("m2"));
        fixture
            .settings
            .lock()
            .await
            .set_binding_at(JID, CONV, OWNER, mark.as_deref(), open)
            .unwrap();
        let forwarder = fixture.forwarder();
        for _ in 0..2 {
            forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
            assert_eq!(fixture.sink.bodies(), ["Now?"]);
        }
    }

    /// Waits for a client the way the live sink does, until released.
    struct ParkedSink {
        gate: Notify,
        parked: Notify,
        sent: StdMutex<Vec<String>>,
    }

    impl ParkedSink {
        fn new() -> Arc<Self> {
            Arc::new(ParkedSink {
                gate: Notify::new(),
                parked: Notify::new(),
                sent: StdMutex::default(),
            })
        }
    }

    impl Sink for ParkedSink {
        async fn ready(&self) -> Result<bool> {
            self.parked.notify_one();
            self.gate.notified().await;
            Ok(true)
        }

        async fn send_text(&self, _chat: &ChatId, text: &str) -> Result<String> {
            self.sent.lock().unwrap().push(text.to_string());
            Ok("wa-msg".to_string())
        }
    }

    fn parked_forwarder(
        fixture: &Fixture,
        sink: &Arc<ParkedSink>,
    ) -> Arc<Forwarder<TestTransport, ParkedSink>> {
        Arc::new(Forwarder::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            sink.clone(),
            fixture.host.clone(),
            true,
        ))
    }

    #[tokio::test]
    async fn a_send_parked_across_a_rebind_does_not_go_out() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![entry(
            "m1",
            "reply",
            "from the OLD conversation",
        )]));
        let sink = ParkedSink::new();
        let forwarder = parked_forwarder(&fixture, &sink);
        let task = tokio::spawn(async move { forwarder.forward_once(JID, OWNER, CONV).await });
        sink.parked.notified().await;
        fixture
            .settings
            .lock()
            .await
            .set_binding_at(JID, "conv2", OWNER, None, Vec::new())
            .unwrap();
        sink.gate.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the old pass stops instead of parking again")
            .unwrap()
            .unwrap();
        assert!(sink.sent.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_chunk_after_a_rebind_does_not_go_out() {
        let fixture = fixture(true);
        let long = "word ".repeat(1200);
        fixture.host.bind(view(vec![entry("m1", "reply", &long)]));
        let sink = ParkedSink::new();
        let forwarder = parked_forwarder(&fixture, &sink);
        let task = tokio::spawn(async move { forwarder.forward_once(JID, OWNER, CONV).await });
        sink.parked.notified().await;
        sink.gate.notify_one();
        // Parked again before the second chunk.
        sink.parked.notified().await;
        fixture
            .settings
            .lock()
            .await
            .set_binding_at(JID, "conv2", OWNER, None, Vec::new())
            .unwrap();
        sink.gate.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the old pass stops instead of parking again")
            .unwrap()
            .unwrap();
        assert_eq!(sink.sent.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn unbinding_and_rebinding_the_same_conversation_mid_batch_replays_nothing() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("m1", "reply", "backlog one"),
            entry("m2", "reply", "backlog two"),
            entry("m3", "reply", "backlog three"),
        ]));
        let sink = ParkedSink::new();
        let forwarder = parked_forwarder(&fixture, &sink);
        let task = tokio::spawn(async move { forwarder.forward_once(JID, OWNER, CONV).await });
        sink.parked.notified().await;
        {
            let mut settings = fixture.settings.lock().await;
            settings.clear_binding(JID).unwrap();
            settings
                .set_binding_at(JID, CONV, OWNER, Some("m3"), Vec::new())
                .unwrap();
        }
        sink.gate.notify_one();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .expect("the old pass stops instead of parking again")
            .unwrap()
            .unwrap();
        assert!(sink.sent.lock().unwrap().is_empty());
        assert_eq!(fixture.last_forwarded().as_deref(), Some("m3"));
    }

    #[tokio::test]
    async fn a_hand_edited_binding_with_no_cursor_primes_instead_of_replaying() {
        let fixture = fixture(true);
        fixture.host.bind(transcript());
        let mut settings: Settings =
            serde_json::from_slice(&std::fs::read(&fixture.settings_path).unwrap()).unwrap();
        settings.chats.get_mut(JID).unwrap().forward_primed = false;
        // A distinct mtime, so the store reloads the edit.
        std::thread::sleep(Duration::from_millis(5));
        std::fs::write(
            &fixture.settings_path,
            serde_json::to_vec(&settings).unwrap(),
        )
        .unwrap();

        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        let sent = fixture.sink.bodies();
        assert_eq!(sent.len(), 1, "of the history, only the open question");
        assert_eq!(fixture.last_forwarded().as_deref(), Some("q1"));

        fixture.host.push_entry(entry("r1", "reply", "fresh"));
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies()[1..], ["fresh"]);
    }

    #[tokio::test]
    async fn an_unprimed_binding_on_an_empty_conversation_forwards_its_first_reply() {
        let fixture = fixture(true);
        fixture.host.bind(view(Vec::new()));
        let mut settings: Settings =
            serde_json::from_slice(&std::fs::read(&fixture.settings_path).unwrap()).unwrap();
        settings.chats.get_mut(JID).unwrap().forward_primed = false;
        std::thread::sleep(Duration::from_millis(5));
        std::fs::write(
            &fixture.settings_path,
            serde_json::to_vec(&settings).unwrap(),
        )
        .unwrap();
        let forwarder = fixture.forwarder();
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 0);
        fixture
            .host
            .push_entry(entry("r1", "reply", "first answer"));
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 1);
        assert_eq!(fixture.sink.bodies(), ["first answer"]);
    }

    #[tokio::test]
    async fn the_periodic_sync_carries_a_hand_edit_to_the_recorded_snapshot() {
        let fixture = fixture(true);
        fixture.host.bind(view(Vec::new()));
        let recorded = fixture.settings.lock().await.recorded();
        let added = "12036300001@g.us";
        assert!(!recorded.contains(added));
        let mut settings: Settings =
            serde_json::from_slice(&std::fs::read(&fixture.settings_path).unwrap()).unwrap();
        settings.chats.entry(added.to_string()).or_default().record = true;
        std::thread::sleep(Duration::from_millis(5));
        std::fs::write(
            &fixture.settings_path,
            serde_json::to_vec(&settings).unwrap(),
        )
        .unwrap();
        let mut set = ForwarderSet::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            true,
        );
        set.sync().await.unwrap();
        assert!(recorded.contains(added));
    }

    #[tokio::test]
    async fn a_new_epoch_replaces_the_running_forwarder() {
        let fixture = fixture(true);
        fixture.host.bind(view(Vec::new()));
        let mut set = ForwarderSet::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            true,
        );
        set.sync().await.unwrap();
        let first = set.running[JID].task.id();
        set.sync().await.unwrap();
        assert_eq!(set.running[JID].task.id(), first, "same epoch keeps it");
        {
            let mut settings = fixture.settings.lock().await;
            settings.clear_binding(JID).unwrap();
            settings
                .set_binding_at(JID, CONV, OWNER, None, Vec::new())
                .unwrap();
        }
        set.sync().await.unwrap();
        assert_ne!(set.running[JID].task.id(), first);
    }

    #[tokio::test(start_paused = true)]
    async fn a_wake_reconciles_without_waiting_for_the_interval() {
        let fixture = fixture(true);
        fixture.host.bind(view(Vec::new()));
        let set = ForwarderSet::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            true,
        );
        let wake = set.waker();
        let task = tokio::spawn(set.supervise(Duration::from_secs(3600)));
        tokio::time::sleep(Duration::from_secs(1)).await;
        let before = *fixture.host.subscribes.lock().unwrap();
        fixture
            .settings
            .lock()
            .await
            .set_binding_at(JID, CONV, OWNER, None, Vec::new())
            .unwrap();
        wake.notify_one();
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            *fixture.host.subscribes.lock().unwrap(),
            before + 1,
            "the new binding's forwarder started inside a second"
        );
        task.abort();
    }

    #[test]
    fn a_primed_cursor_marks_the_end_and_keeps_progress_open() {
        let (watermark, open) =
            primed_cursor([("m1", "reply"), ("p1", "progress"), ("q1", "question")].into_iter());
        assert_eq!(watermark.as_deref(), Some("q1"));
        assert_eq!(
            open,
            [ForwardOpen {
                id: "p1".to_string(),
                sent: None
            }]
        );
        assert_eq!(primed_cursor(std::iter::empty()), (None, Vec::new()));
    }

    #[tokio::test]
    async fn forwarder_set_acquires_and_drops_forwarders_with_bindings() {
        let fixture = fixture(true);
        fixture.host.bind(transcript());
        let mut set = ForwarderSet::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            true,
        );
        set.sync().await.unwrap();
        assert_eq!(set.running_len(), 1, "a new binding acquires a forwarder");

        // The acquired forwarder catches up on its own.
        wait_for(|| !fixture.sink.sent().is_empty()).await;

        fixture.settings.lock().await.clear_binding(JID).unwrap();
        set.sync().await.unwrap();
        assert_eq!(set.running_len(), 0, "an unbound chat loses its forwarder");
    }

    #[tokio::test]
    async fn dropping_the_set_ends_its_forwarders() {
        let fixture = fixture(true);
        let idle = Arc::strong_count(&fixture.sink);
        let mut set = ForwarderSet::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            true,
        );
        set.sync().await.unwrap();
        assert_eq!(set.running_len(), 1);
        drop(set);
        // Each forwarder holds the sink.
        wait_for(|| Arc::strong_count(&fixture.sink) == idle).await;
    }

    /// The question entry id and options a message carried.
    type Asked = Option<(String, Vec<String>)>;

    /// Records the question each rendered message carried, or fails
    /// asking for `retry_after`.
    #[derive(Default)]
    struct RenderedSink {
        sent: StdMutex<Vec<Asked>>,
        retry_after: StdMutex<Option<Duration>>,
        attempts: StdMutex<usize>,
    }

    impl Sink for RenderedSink {
        async fn send_text(&self, _chat: &ChatId, _text: &str) -> Result<String> {
            panic!("forwarded entries go through send_rendered")
        }

        async fn send_rendered(&self, _chat: &ChatId, message: Outgoing<'_>) -> Result<String> {
            *self.attempts.lock().unwrap() += 1;
            if let Some(delay) = *self.retry_after.lock().unwrap() {
                return Err(SendFailure::new(SendFailureKind::Unknown, "slow down")
                    .with_retry_after(delay)
                    .into());
            }
            let mut sent = self.sent.lock().unwrap();
            sent.push(
                message
                    .question
                    .map(|question| (question.entry.to_string(), question.options.to_vec())),
            );
            Ok(format!("id-{}", sent.len()))
        }
    }

    fn rendered_forwarder(
        fixture: &Fixture,
        sink: &Arc<RenderedSink>,
    ) -> Forwarder<TestTransport, RenderedSink> {
        Forwarder::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            sink.clone(),
            fixture.host.clone(),
            true,
        )
    }

    #[tokio::test]
    async fn only_the_last_message_of_a_pending_question_carries_it() {
        let fixture = fixture(true);
        let mut answered = question("q2", "Again?", &["Yes"]);
        answered.question.as_mut().unwrap().status = QuestionStatus::Answered;
        fixture.host.bind(view(vec![
            entry("m1", "reply", "plain"),
            question("q1", &"word ".repeat(1200), &["Local", "Remote"]),
            answered,
        ]));
        let sink = Arc::new(RenderedSink::default());
        let forwarder = rendered_forwarder(&fixture, &sink);
        assert_eq!(forwarder.forward_once(JID, OWNER, CONV).await.unwrap(), 2);
        let asked = (
            "q1".to_string(),
            vec!["Local".to_string(), "Remote".to_string()],
        );
        assert_eq!(*sink.sent.lock().unwrap(), [None, None, Some(asked)]);
        let chat = fixture.settings.lock().await.chat(JID).unwrap();
        let mark = chat.last_forwarded_entry;
        assert_eq!(mark.as_deref(), Some("q2"), "the settled one is passed");
    }

    #[tokio::test]
    async fn questions_out_of_reach_are_sent_again_and_nothing_else() {
        let fixture = fixture(true);
        let long = "word ".repeat(1200);
        fixture.host.bind(view(vec![
            question("q0", "Settled?", &["Yes"]),
            entry("m1", "reply", "old"),
            question("q1", "Now?", &["Yes"]),
            entry("m2", "reply", "old too"),
            question("q2", &long, &["Yes"]),
        ]));
        // The last one went out in part.
        fixture.sink.fail_after(Some(5));
        let forwarder = fixture.forwarder();
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        fixture.sink.fail_after(None);
        settle(&fixture, "q0");
        let mut settings = fixture.settings.lock().await;
        let epoch = settings.bound_epoch(JID, OWNER, CONV).unwrap();
        let moved = settings.update(|doc| {
            doc.chats.get_mut(JID).unwrap().questions_out_of_reach();
            true
        });
        moved.unwrap();
        assert!(!settings.is_bound_to(JID, OWNER, CONV, epoch));
        assert!(settings.chat(JID).unwrap().questions.is_empty());
        drop(settings);

        let before = fixture.sink.bodies().len();
        for _ in 0..3 {
            forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
        }
        let again = fixture.sink.bodies().split_off(before);
        assert_eq!(again.len(), 3, "{again:?}");
        assert_eq!(again[0], "Now?");
        assert!(again[1].ends_with("(1/2)") && again[2].ends_with("(2/2)"));
        let chat = fixture.settings.lock().await.chat(JID).unwrap();
        assert!(!chat.resend_questions && chat.forward_open.is_empty());
        assert!(chat.questions.iter().all(|known| known.is_complete()));
        assert_eq!(chat.questions.len(), 2);
    }

    fn settle(fixture: &Fixture, id: &str) {
        let mut conversations = fixture.host.conversations.lock().unwrap();
        for conversation in conversations.values_mut() {
            for entry in &mut conversation.view.entries {
                if let Some(question) = entry.question.as_mut().filter(|_| entry.id == id) {
                    question.status = QuestionStatus::Answered;
                }
            }
        }
    }

    #[tokio::test]
    async fn a_question_settled_after_a_failed_send_is_dropped() {
        for sent_parts in [0, 1] {
            let fixture = fixture(true);
            fixture.host.bind(view(vec![
                question("q1", &"word ".repeat(1200), &["Yes"]),
                entry("m1", "reply", "done"),
            ]));
            fixture.sink.fail_after(Some(sent_parts));
            let forwarder = fixture.forwarder();
            assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
            settle(&fixture, "q1");
            fixture.sink.fail_after(None);
            forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
            let bodies = fixture.sink.bodies();
            assert_eq!(bodies.len(), sent_parts + 1);
            assert_eq!(bodies[sent_parts], "done", "it does not block the rest");
            let chat = fixture.settings.lock().await.chat(JID).unwrap();
            assert_eq!(chat.last_forwarded_entry.as_deref(), Some("m1"));
            assert!(chat.forward_pending.is_empty());
        }
    }

    /// Waiting for the client can take longer than answering in the web UI.
    #[tokio::test]
    async fn a_question_settled_while_a_send_waits_is_dropped() {
        for change in ["settled", "gone", "reworded"] {
            let fixture = fixture(true);
            fixture
                .host
                .bind(view(vec![question("q1", "Now?", &["Yes"])]));
            let sink = Arc::new(ParkedSink {
                gate: Notify::new(),
                parked: Notify::new(),
                sent: StdMutex::default(),
            });
            let forwarder = Arc::new(parked_forwarder(&fixture, &sink));
            let pass = {
                let forwarder = forwarder.clone();
                tokio::spawn(async move { forwarder.forward_once(JID, OWNER, CONV).await })
            };
            sink.parked.notified().await;
            match change {
                "settled" => settle(&fixture, "q1"),
                "gone" => fixture.host.conversations.lock().unwrap().clear(),
                _ => fixture.host.set_kind("q1", "question", Some("Never?")),
            }
            sink.gate.notify_one();
            assert_eq!(pass.await.unwrap().unwrap(), 0, "{change}");
            assert!(sink.sent.lock().unwrap().is_empty(), "{change}");
            let chat = fixture.settings.lock().await.chat(JID).unwrap();
            let passed = chat.last_forwarded_entry.is_some();
            assert_eq!(passed, change == "settled", "{change}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_delay_the_server_asked_for_replaces_the_backoff() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "answer")]));
        let sink = Arc::new(RenderedSink::default());
        *sink.retry_after.lock().unwrap() = Some(Duration::from_secs(40));
        let forwarder = Arc::new(rendered_forwarder(&fixture, &sink));
        let receiver = fixture.host.subscribe();
        let task = tokio::spawn(async move {
            forwarder
                .run(JID.into(), OWNER.into(), CONV.into(), Some(receiver))
                .await
        });
        let attempts = || *sink.attempts.lock().unwrap();
        tokio::time::sleep(Duration::from_secs(39)).await;
        assert_eq!(attempts(), 1, "not before the server allows it");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(attempts(), 2);

        // A delay under the first backoff step cannot make it spin.
        *sink.retry_after.lock().unwrap() = Some(Duration::ZERO);
        tokio::time::sleep(Duration::from_secs(40)).await;
        assert_eq!(attempts(), 3);
        tokio::time::sleep(RETRY_INTERVAL - Duration::from_secs(2)).await;
        assert_eq!(attempts(), 3);
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(attempts(), 4);
        task.abort();
    }

    #[derive(Default)]
    struct RecordingObserver(StdMutex<Vec<(String, DeliveryEvent)>>);

    impl DeliveryObserver for RecordingObserver {
        fn delivery(&self, chat: &str, event: DeliveryEvent) {
            self.0.lock().unwrap().push((chat.to_string(), event));
        }
    }

    #[tokio::test]
    async fn an_observer_is_told_of_retries_and_deliveries() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("m1", "reply", "answer")]));
        fixture.sink.set_offline(true);
        let observer = Arc::new(RecordingObserver::default());
        let forwarder = fixture.forwarder().with_observer(observer.clone());
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        fixture.sink.set_offline(false);
        forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
        let event = |outcome, message_id: Option<&str>, detail: &str| {
            (
                JID.to_string(),
                DeliveryEvent {
                    outcome,
                    entry: "m1".to_string(),
                    message_id: message_id.map(ToString::to_string),
                    detail: detail.to_string(),
                },
            )
        };
        assert_eq!(
            *observer.0.lock().unwrap(),
            [
                event(DeliveryOutcome::Retrying, None, "part 1 of 1: offline"),
                event(DeliveryOutcome::Forwarded, Some("wa-msg-0"), "part 1 of 1"),
            ]
        );
    }

    async fn wait_for(condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("condition timed out");
    }
}
