//! A bounded, in-memory record of what the linked device sees and what the
//! bridge decided about it, for the Activity view and `whatsapp watch`.
//!
//! It is view-only by construction: nothing here sends, changes settings, or
//! reaches an agent, and nothing is written to disk or stderr. Anyone can make
//! the account see a new chat, so every dimension has a bound: events per
//! chat, number of chats, bytes per event, and bytes overall. Inserts run on
//! the client's event dispatch path, so they take one short lock and never
//! wait; live delivery is a broadcast whose slow receivers lag rather than
//! push back.
//!
//! Every event carries a process-wide monotonic `seq`. A client that lagged
//! or reconnected asks for events after the last one it holds, and
//! [`Backfill::gap`] says whether any in that range are gone.

use std::collections::{BTreeMap, BinaryHeap, HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bridge_core::route_out::{DeliveryEvent, DeliveryObserver, DeliveryOutcome};
use serde::Serialize;
use tokio::sync::broadcast;

use crate::client::{ConnEvent, Inbound, MediaKind};
use crate::route_in::kind_name;

/// Events kept per chat unless configured otherwise.
pub const DEFAULT_EVENTS_PER_CHAT: usize = 200;

/// The most events per chat a configuration may ask for.
pub const MAX_EVENTS_PER_CHAT: usize = 2000;

/// Chats kept; the least recently active is evicted.
pub const MAX_CHATS: usize = 256;

/// Bytes kept across all chats, so the per-chat bounds cannot multiply out.
pub const MAX_TOTAL_BYTES: usize = 32 * 1024 * 1024;

/// Longest message text kept; longer text is cut and marked truncated.
pub const MAX_TEXT_BYTES: usize = 4096;

const MAX_CAPTION_BYTES: usize = 1024;
const MAX_DETAIL_BYTES: usize = 512;
const MAX_FIELD_BYTES: usize = 128;
const MAX_NAME_BYTES: usize = 256;
const PREVIEW_BYTES: usize = 120;
const MAX_SYSTEM_EVENTS: usize = 256;
const MAX_GROUP_NAMES: usize = 1024;
const MAX_STUCK_CHATS: usize = 1024;

/// How far a live receiver may fall behind before it is told it lagged.
const LIVE_EVENTS: usize = 512;

/// What became of a message, or of something sent on the chat's behalf.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Outcome {
    /// The chat is not recorded: seen here and nowhere else.
    Ignored,
    Logged,
    SenderDenied,
    UnresolvedLid,
    /// A LID sender whose number could not be established for this message:
    /// a lookup failed, or the stated number is unreadable. Denied.
    SenderUnverified,
    /// A number's pinned LID is contradicted. Denied, the pin is kept, and
    /// `detail` names the old and new LID and how to accept the change.
    IdentityChanged,
    NotCommand,
    Stale,
    FutureDated,
    Duplicate,
    /// Not bound to a conversation, or bound to another one by the time the
    /// command was about to run.
    Unbound,
    NoAgent,
    Dispatched,
    Answered,
    Cancelled,
    /// `/agent cancel` with no question waiting that this chat was sent.
    NothingToCancel,
    /// An answer, cancel or prompt that did not say which waiting question it
    /// was for, or what it said about it was unusable. `detail` is what the
    /// sender was told.
    NotAnswered,
    /// `settings.json` cannot be read and may hold a revocation, so nothing is
    /// run. `detail` says what is wrong with it.
    SettingsUnreadable,
    StatusReplied,
    /// The routing queue was full, so the message was neither logged nor run.
    QueueDropped,
    /// A store or host failure; `detail` says which.
    Failed,
    Forwarded,
    Retrying,
    /// Delivery is parked until the client reconnects. Not a try.
    Waiting,
    Skipped,
    /// The chat's forwarder went away, so nothing is stuck on the entry now.
    Unblocked,
    AutoReply,
}

impl Outcome {
    /// Whether the chat's outbound delivery is stuck on an entry.
    fn is_stuck(self) -> bool {
        matches!(self, Outcome::Retrying | Outcome::Waiting)
    }
}

/// Attachment metadata. The bytes are never fetched for this view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MediaEvent {
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mime: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub file_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub caption: Option<String>,
}

/// One message as the linked device saw it. Every string is sender-controlled
/// or derived from the wire, so renderers must treat it as untrusted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct MessageEvent {
    pub id: String,
    pub chat_kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat_name: Option<String>,
    pub sender: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sender_alt: Option<String>,
    pub push_name: String,
    pub from_me: bool,
    pub kind: &'static str,
    pub text: String,
    /// True when the text or caption was cut to fit.
    pub truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub media: Option<MediaEvent>,
    /// The message's own timestamp, as claimed by the sender's device.
    pub sent_at: i64,
}

/// Something the bridge sent, or tried to send, into a chat.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OutboundEvent {
    pub outcome: Outcome,
    /// The WhatsApp id of the sent message, once there is one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// The conversation entry being forwarded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub entry: Option<String>,
    /// The inbound message this answers.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_reply_to: Option<String>,
    /// The `seq` of that message's event, which unlike its id is unique.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub in_reply_to_seq: Option<u64>,
    /// Which try this is, on a `retrying` event. Set when recorded.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum EventBody {
    Message(MessageEvent),
    /// A decision about one message. `message_seq` is that message's event:
    /// ids are chosen by the sender and can repeat, so they only label it.
    Outcome {
        id: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        message_seq: Option<u64>,
        outcome: Outcome,
        #[serde(skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Outbound(OutboundEvent),
    /// A connection or lifecycle transition.
    System {
        event: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Event {
    pub seq: u64,
    /// When the bridge recorded it, in Unix seconds.
    pub at: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat: Option<String>,
    #[serde(flatten)]
    pub body: EventBody,
}

impl Event {
    /// Roughly what this event keeps in memory.
    fn weight(&self) -> usize {
        fn opt(value: &Option<String>) -> usize {
            value.as_ref().map_or(0, String::len)
        }
        let body = match &self.body {
            EventBody::Message(message) => {
                let media = message.media.as_ref().map_or(0, |media| {
                    opt(&media.mime) + opt(&media.file_name) + opt(&media.caption)
                });
                message.id.len()
                    + opt(&message.chat_name)
                    + message.sender.len()
                    + opt(&message.sender_alt)
                    + message.push_name.len()
                    + message.text.len()
                    + media
            }
            EventBody::Outcome { id, detail, .. } => id.len() + opt(detail),
            EventBody::Outbound(outbound) => {
                opt(&outbound.id)
                    + opt(&outbound.entry)
                    + opt(&outbound.in_reply_to)
                    + opt(&outbound.detail)
            }
            EventBody::System { event, detail } => event.len() + opt(detail),
        };
        std::mem::size_of::<Event>() + opt(&self.chat) + body
    }
}

/// A chat whose outbound delivery is stuck on one entry. Nothing after that
/// entry goes out until it is delivered or skipped.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Blocked {
    pub entry: String,
    pub since: i64,
    pub attempts: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// One chat in the Activity list.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChatSummary {
    pub jid: String,
    pub kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub last_at: i64,
    pub last_seq: u64,
    pub events: usize,
    pub preview: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocked: Option<Blocked>,
}

/// Where the record stands, without the events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Overview {
    /// Differs after an extension restart, when `seq` starts over.
    pub boot: i64,
    pub head_seq: u64,
    pub messages: u64,
    pub outcomes: BTreeMap<Outcome, u64>,
    /// Most recently active first.
    pub chats: Vec<ChatSummary>,
}

/// Events after a position, oldest first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Backfill {
    pub events: Vec<Arc<Event>>,
    pub head_seq: u64,
    /// Every event after this seq that still exists is in `events`.
    pub complete_after: u64,
    /// Events after the requested position exist no longer, or did not fit.
    pub gap: bool,
}

#[derive(Debug, Clone, Copy)]
struct Limits {
    per_chat: usize,
    chats: usize,
    total_bytes: usize,
}

#[derive(Debug)]
struct ChatRing {
    kind: &'static str,
    name: Option<String>,
    events: VecDeque<Arc<Event>>,
    bytes: usize,
    touched: u64,
    last_at: i64,
    last_seq: u64,
    preview: String,
    blocked: Option<Blocked>,
}

impl ChatRing {
    fn new(kind: &'static str) -> Self {
        ChatRing {
            kind,
            name: None,
            events: VecDeque::new(),
            bytes: 0,
            touched: 0,
            last_at: 0,
            last_seq: 0,
            preview: String::new(),
            blocked: None,
        }
    }
}

#[derive(Debug)]
struct Inner {
    limits: Limits,
    seq: u64,
    tick: u64,
    chats: HashMap<String, ChatRing>,
    system: VecDeque<Arc<Event>>,
    total_bytes: usize,
    /// The highest seq no longer held, for gap detection.
    evicted_through: u64,
    /// The newest seq of an account that has been cleared. A decision about
    /// one of its messages can still arrive, and must not bring its chat back.
    cleared_through: u64,
    /// Chats stuck on an entry. Kept apart from the rings so that a chat
    /// evicted while blocked can still be told it is free.
    stuck: HashMap<String, String>,
    group_names: HashMap<String, String>,
    messages: u64,
    outcomes: BTreeMap<Outcome, u64>,
}

impl Inner {
    fn note_evicted(&mut self, seq: u64) {
        self.evicted_through = self.evicted_through.max(seq);
    }

    fn append(&mut self, jid: &str, kind: &'static str, event: Arc<Event>) {
        self.tick += 1;
        let tick = self.tick;
        let weight = event.weight();
        let per_chat = self.limits.per_chat;
        let ring = self
            .chats
            .entry(jid.to_string())
            .or_insert_with(|| ChatRing::new(kind));
        if ring.kind == "other" {
            ring.kind = kind;
        }
        ring.touched = tick;
        ring.last_at = event.at;
        ring.last_seq = event.seq;
        if let EventBody::Outbound(outbound) = &event.body {
            match outbound.outcome {
                Outcome::Retrying | Outcome::Waiting
                    if self.stuck.len() < MAX_STUCK_CHATS || self.stuck.contains_key(jid) =>
                {
                    self.stuck
                        .insert(jid.to_string(), outbound.entry.clone().unwrap_or_default());
                }
                Outcome::Forwarded | Outcome::Skipped | Outcome::Unblocked => {
                    self.stuck.remove(jid);
                }
                _ => {}
            }
        }
        let mut replaced = 0;
        if let EventBody::Outbound(outbound) = &event.body
            && outbound.outcome.is_stuck()
        {
            // A long outage retries for hours; keep one row for it rather than
            // letting retries push the chat's messages out of the ring.
            let repeats = ring.events.back().is_some_and(|last| {
                matches!(&last.body, EventBody::Outbound(previous)
                    if previous.outcome.is_stuck() && previous.entry == outbound.entry)
            });
            if repeats && let Some(previous) = ring.events.pop_back() {
                replaced = previous.weight();
            }
        }
        match &event.body {
            EventBody::Message(message) => {
                ring.preview = preview(message);
            }
            EventBody::Outbound(outbound) => match outbound.outcome {
                Outcome::Retrying | Outcome::Waiting => {
                    let entry = outbound.entry.clone().unwrap_or_default();
                    let tried = u32::from(outbound.outcome == Outcome::Retrying);
                    match &mut ring.blocked {
                        Some(blocked) if blocked.entry == entry => {
                            blocked.attempts = blocked.attempts.saturating_add(tried);
                            blocked.detail = outbound.detail.clone();
                        }
                        blocked => {
                            *blocked = Some(Blocked {
                                entry,
                                since: event.at,
                                attempts: tried,
                                detail: outbound.detail.clone(),
                            });
                        }
                    }
                }
                Outcome::Forwarded | Outcome::Skipped | Outcome::Unblocked => ring.blocked = None,
                _ => {}
            },
            _ => {}
        }
        ring.events.push_back(event);
        ring.bytes = ring.bytes + weight - replaced;
        self.total_bytes = self.total_bytes + weight - replaced;
        let mut popped = Vec::new();
        while ring.events.len() > per_chat {
            let Some(old) = ring.events.pop_front() else {
                break;
            };
            let old_weight = old.weight();
            ring.bytes -= old_weight;
            self.total_bytes -= old_weight;
            popped.push(old.seq);
        }
        for seq in popped {
            self.note_evicted(seq);
        }
        self.enforce_bounds(jid);
    }

    /// Evict around the chat just written to, which goes last.
    fn enforce_bounds(&mut self, keep: &str) {
        while self.chats.len() > self.limits.chats {
            let Some(oldest) = self.least_recent(keep) else {
                break;
            };
            self.remove_chat(&oldest);
        }
        while self.total_bytes > self.limits.total_bytes {
            let victim = self.least_recent(keep).unwrap_or_else(|| keep.to_string());
            let Some(ring) = self.chats.get_mut(&victim) else {
                break;
            };
            // The newest event of the active chat always stays.
            if victim == keep && ring.events.len() <= 1 {
                break;
            }
            let Some(old) = ring.events.pop_front() else {
                self.chats.remove(&victim);
                continue;
            };
            let weight = old.weight();
            ring.bytes -= weight;
            let empty = ring.events.is_empty();
            self.total_bytes -= weight;
            self.note_evicted(old.seq);
            if empty {
                self.chats.remove(&victim);
            }
        }
    }

    fn least_recent(&self, keep: &str) -> Option<String> {
        self.chats
            .iter()
            .filter(|(jid, _)| jid.as_str() != keep)
            .min_by_key(|(_, ring)| ring.touched)
            .map(|(jid, _)| jid.clone())
    }

    fn remove_chat(&mut self, jid: &str) {
        if let Some(ring) = self.chats.remove(jid) {
            self.total_bytes -= ring.bytes;
            if let Some(last) = ring.events.back() {
                self.note_evicted(last.seq);
            }
        }
    }
}

/// The record. Shared by the inbound gate, the router, the forwarders, and
/// whatever is watching.
#[derive(Debug)]
pub struct Activity {
    inner: Mutex<Inner>,
    live: broadcast::Sender<Arc<Event>>,
    boot: i64,
}

impl Default for Activity {
    fn default() -> Self {
        Self::new(DEFAULT_EVENTS_PER_CHAT)
    }
}

impl Activity {
    /// A record keeping up to `events_per_chat` events per chat, clamped to
    /// `1..=`[`MAX_EVENTS_PER_CHAT`].
    pub fn new(events_per_chat: usize) -> Self {
        Self::with_limits(
            events_per_chat.clamp(1, MAX_EVENTS_PER_CHAT),
            MAX_CHATS,
            MAX_TOTAL_BYTES,
        )
    }

    fn with_limits(per_chat: usize, chats: usize, total_bytes: usize) -> Self {
        let (live, _) = broadcast::channel(LIVE_EVENTS);
        Activity {
            inner: Mutex::new(Inner {
                limits: Limits {
                    per_chat,
                    chats,
                    total_bytes,
                },
                seq: 0,
                tick: 0,
                chats: HashMap::new(),
                system: VecDeque::new(),
                total_bytes: 0,
                evicted_through: 0,
                cleared_through: 0,
                stuck: HashMap::new(),
                group_names: HashMap::new(),
                messages: 0,
                outcomes: BTreeMap::new(),
            }),
            live,
            boot: chrono::Utc::now().timestamp_millis(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Assign the next seq and publish, under the lock so that receivers see
    /// events in seq order.
    fn stamp(&self, inner: &mut Inner, chat: Option<String>, body: EventBody) -> Arc<Event> {
        inner.seq += 1;
        let event = Arc::new(Event {
            seq: inner.seq,
            at: chrono::Utc::now().timestamp(),
            chat,
            body,
        });
        // An error only means nobody is watching.
        let _ = self.live.send(event.clone());
        event
    }

    fn record(&self, inner: &mut Inner, jid: &str, kind: &'static str, body: EventBody) {
        let event = self.stamp(inner, Some(jid.to_string()), body);
        inner.append(jid, kind, event);
    }

    /// Subscribe to events as they are recorded. Subscribe before taking a
    /// [`Activity::backfill`] and skip what it covered, so nothing falls
    /// between the two.
    pub fn subscribe(&self) -> broadcast::Receiver<Arc<Event>> {
        self.live.subscribe()
    }

    /// Record a message the linked device received or sent.
    pub fn message(&self, inbound: &Inbound) -> u64 {
        self.message_as(inbound, kind_name(inbound.kind))
    }

    /// Record a message under an explicit kind, for content the bridge does
    /// not otherwise extract. Returns the event's sequence number, which
    /// decisions about this message refer to.
    pub fn message_as(&self, inbound: &Inbound, kind: &'static str) -> u64 {
        let jid = clip(&inbound.chat.0, MAX_FIELD_BYTES).0;
        let chat_kind = chat_kind(&jid, inbound.is_group);
        let (text, mut truncated) = clip(&inbound.text, MAX_TEXT_BYTES);
        let media = inbound.media.as_ref().map(|media| {
            let caption = media.caption.as_deref().map(|caption| {
                let (caption, cut) = clip(caption, MAX_CAPTION_BYTES);
                truncated |= cut;
                caption
            });
            MediaEvent {
                kind: media_name(media.kind),
                mime: media.mime.as_deref().map(field),
                file_name: media
                    .file_name
                    .as_deref()
                    .map(|name| clip(name, MAX_NAME_BYTES).0),
                bytes: media.file_length,
                caption,
            }
        });
        let push_name = clip(inbound.push_name.trim(), MAX_NAME_BYTES).0;
        let mut inner = self.lock();
        let chat_name = if chat_kind == "group" {
            inner.group_names.get(&jid).cloned()
        } else if chat_kind == "dm" && !inbound.from_me && !push_name.is_empty() {
            Some(push_name.clone())
        } else {
            inner.chats.get(&jid).and_then(|ring| ring.name.clone())
        };
        let body = EventBody::Message(MessageEvent {
            id: field(&inbound.id),
            chat_kind,
            chat_name: chat_name.clone(),
            sender: field(&inbound.sender),
            sender_alt: inbound.sender_alt.as_deref().map(field),
            push_name,
            from_me: inbound.from_me,
            kind,
            text,
            truncated,
            media,
            sent_at: inbound.timestamp_unix,
        });
        inner.messages += 1;
        self.record(&mut inner, &jid, chat_kind, body);
        if let Some(ring) = inner.chats.get_mut(&jid)
            && chat_name.is_some()
        {
            ring.name = chat_name;
        }
        inner.seq
    }

    /// Record what became of a message in `chat`. `message_seq` is its event
    /// from [`Activity::message`].
    pub fn outcome(
        &self,
        chat: &str,
        id: &str,
        message_seq: Option<u64>,
        outcome: Outcome,
        detail: Option<&str>,
    ) {
        let jid = clip(chat, MAX_FIELD_BYTES).0;
        let kind = chat_kind(&jid, jid.ends_with("@g.us"));
        let body = EventBody::Outcome {
            id: field(id),
            message_seq,
            outcome,
            detail: detail.map(|detail| clip(detail, MAX_DETAIL_BYTES).0),
        };
        let mut inner = self.lock();
        if message_seq.is_some_and(|seq| seq <= inner.cleared_through) {
            return;
        }
        *inner.outcomes.entry(outcome).or_default() += 1;
        self.record(&mut inner, &jid, kind, body);
    }

    /// Record something sent, retried, or given up on in `chat`.
    pub fn outbound(&self, chat: &str, mut event: OutboundEvent) {
        let jid = clip(chat, MAX_FIELD_BYTES).0;
        let kind = chat_kind(&jid, jid.ends_with("@g.us"));
        event.id = event.id.as_deref().map(field);
        event.entry = event.entry.as_deref().map(field);
        event.in_reply_to = event.in_reply_to.as_deref().map(field);
        event.detail = event
            .detail
            .as_deref()
            .map(|detail| clip(detail, MAX_DETAIL_BYTES).0);
        let mut inner = self.lock();
        if event
            .in_reply_to_seq
            .is_some_and(|seq| seq <= inner.cleared_through)
        {
            return;
        }
        if event.outcome == Outcome::Retrying {
            let blocked = inner.chats.get(&jid).and_then(|ring| ring.blocked.as_ref());
            let tries = blocked
                .filter(|blocked| Some(&blocked.entry) == event.entry.as_ref())
                .map_or(0, |blocked| blocked.attempts);
            event.attempt = Some(tries.saturating_add(1));
        }
        *inner.outcomes.entry(event.outcome).or_default() += 1;
        self.record(&mut inner, &jid, kind, EventBody::Outbound(event));
    }

    /// Record a connection or lifecycle transition.
    pub fn system(&self, event: &str, detail: Option<&str>) {
        let body = EventBody::System {
            event: field(event),
            detail: detail.map(|detail| clip(detail, MAX_DETAIL_BYTES).0),
        };
        let mut inner = self.lock();
        let stamped = self.stamp(&mut inner, None, body);
        inner.system.push_back(stamped);
        if inner.system.len() > MAX_SYSTEM_EVENTS
            && let Some(old) = inner.system.pop_front()
        {
            inner.note_evicted(old.seq);
        }
    }

    /// Record a connection event. A pairing code is a credential and never
    /// enters the record, only the fact that one was issued.
    pub fn connection(&self, event: &ConnEvent) {
        let (name, detail) = match event {
            ConnEvent::PairingQrCode { .. } => ("pairing_code", None),
            ConnEvent::PairingQrCodesExhausted { .. } => ("pairing_codes_exhausted", None),
            ConnEvent::PairSuccess { .. } => ("paired", None),
            ConnEvent::PairError { detail } => ("pair_error", Some(detail.clone())),
            ConnEvent::LoggedOut { reason, .. } => ("logged_out", Some(reason.clone())),
            ConnEvent::Connected => ("connected", None),
            ConnEvent::Disconnected { reason } => ("disconnected", Some(reason.clone())),
            ConnEvent::ConnectFailure {
                reason,
                message,
                retryable,
            } => (
                if *retryable {
                    "connect_retrying"
                } else {
                    "connect_failed"
                },
                Some(match message {
                    Some(message) => format!("{reason}: {message}"),
                    None => reason.clone(),
                }),
            ),
            ConnEvent::TemporaryBan { detail, expire } => (
                "temporary_ban",
                Some(format!("{detail} (expires in {expire:?})")),
            ),
            ConnEvent::StreamReplaced => ("stream_replaced", None),
            ConnEvent::ClientOutdated => ("client_outdated", None),
            ConnEvent::PushName { .. } => return,
        };
        self.system(name, detail.as_deref());
    }

    /// Stop showing a chat as blocked: its forwarder is gone. Recorded as an
    /// event so that watchers holding the blocked state drop it too.
    pub fn clear_blocked(&self, chat: &str) {
        let jid = clip(chat, MAX_FIELD_BYTES).0;
        let kind = chat_kind(&jid, jid.ends_with("@g.us"));
        let mut inner = self.lock();
        let Some(entry) = inner.stuck.get(&jid).cloned() else {
            return;
        };
        *inner.outcomes.entry(Outcome::Unblocked).or_default() += 1;
        let body = EventBody::Outbound(OutboundEvent {
            outcome: Outcome::Unblocked,
            id: None,
            entry: Some(entry),
            in_reply_to: None,
            in_reply_to_seq: None,
            attempt: None,
            detail: Some("no longer being forwarded".to_string()),
        });
        self.record(&mut inner, &jid, kind, body);
    }

    /// Label groups with their subjects. Memory only.
    pub fn set_group_names(&self, names: impl IntoIterator<Item = (String, String)>) {
        let names: HashMap<String, String> = names
            .into_iter()
            .take(MAX_GROUP_NAMES)
            .map(|(jid, name)| (field(&jid), clip(name.trim(), MAX_NAME_BYTES).0))
            .filter(|(_, name)| !name.is_empty())
            .collect();
        let mut inner = self.lock();
        for (jid, ring) in &mut inner.chats {
            if let Some(name) = names.get(jid) {
                ring.name = Some(name.clone());
            }
        }
        inner.group_names = names;
    }

    /// Forget everything about the linked account's chats, when it goes away.
    /// `seq` keeps counting, so clients see a gap rather than a reset.
    pub fn clear(&self) {
        let mut inner = self.lock();
        let held = inner.seq;
        inner.chats.clear();
        inner.system.clear();
        inner.stuck.clear();
        inner.group_names.clear();
        inner.total_bytes = 0;
        inner.messages = 0;
        inner.outcomes.clear();
        inner.note_evicted(held);
        inner.cleared_through = held;
        drop(inner);
        self.system("cleared", None);
    }

    /// Up to `limit` events and `max_bytes` after `after`, the newest that
    /// fit, oldest first.
    pub fn backfill(&self, after: u64, limit: usize, max_bytes: usize) -> Backfill {
        let inner = self.lock();
        let rings = inner
            .chats
            .values()
            .map(|ring| &ring.events)
            .chain(std::iter::once(&inner.system));
        let (events, cut) = newest(rings, after, limit, max_bytes);
        let complete_after = cut.max(inner.evicted_through);
        Backfill {
            events,
            head_seq: inner.seq,
            complete_after,
            gap: complete_after > after,
        }
    }

    /// The newest held events of one chat, oldest first.
    pub fn chat_events(&self, chat: &str, limit: usize, max_bytes: usize) -> Backfill {
        let jid = clip(chat, MAX_FIELD_BYTES).0;
        let inner = self.lock();
        let ring = inner.chats.get(&jid).map(|ring| &ring.events);
        let (events, cut) = newest(ring.into_iter(), 0, limit, max_bytes);
        Backfill {
            events,
            head_seq: inner.seq,
            complete_after: cut,
            gap: cut > 0,
        }
    }

    /// The newest held connection and lifecycle events, oldest first.
    pub fn system_events(&self, limit: usize, max_bytes: usize) -> Backfill {
        let inner = self.lock();
        let (events, cut) = newest(std::iter::once(&inner.system), 0, limit, max_bytes);
        Backfill {
            events,
            head_seq: inner.seq,
            complete_after: cut,
            gap: cut > 0,
        }
    }

    /// Counters and the chat list, most recently active first.
    pub fn overview(&self) -> Overview {
        let inner = self.lock();
        let mut chats: Vec<(u64, ChatSummary)> = inner
            .chats
            .iter()
            .map(|(jid, ring)| {
                (
                    ring.touched,
                    ChatSummary {
                        jid: jid.clone(),
                        kind: ring.kind,
                        name: ring.name.clone(),
                        last_at: ring.last_at,
                        last_seq: ring.last_seq,
                        events: ring.events.len(),
                        preview: ring.preview.clone(),
                        blocked: ring.blocked.clone(),
                    },
                )
            })
            .collect();
        chats.sort_unstable_by_key(|(touched, _)| std::cmp::Reverse(*touched));
        Overview {
            boot: self.boot,
            head_seq: inner.seq,
            messages: inner.messages,
            outcomes: inner.outcomes.clone(),
            chats: chats.into_iter().map(|(_, chat)| chat).collect(),
        }
    }
}

/// The newest events after `after` across seq-ordered rings, within the
/// bounds, oldest first, and the seq of the newest one left out. Runs under
/// the event-path lock, so the work follows `limit` and not what is held.
fn newest<'a>(
    rings: impl Iterator<Item = &'a VecDeque<Arc<Event>>>,
    after: u64,
    limit: usize,
    max_bytes: usize,
) -> (Vec<Arc<Event>>, u64) {
    let rings: Vec<&VecDeque<Arc<Event>>> = rings.collect();
    let mut heads: BinaryHeap<(u64, usize, usize)> = rings
        .iter()
        .enumerate()
        .filter_map(|(ring, events)| {
            let last = events.back()?;
            (last.seq > after).then_some((last.seq, ring, events.len() - 1))
        })
        .collect();
    let mut picked = Vec::new();
    let mut bytes = 0usize;
    while let Some((seq, ring, index)) = heads.pop() {
        let event = &rings[ring][index];
        bytes = bytes.saturating_add(event.weight());
        if picked.len() >= limit || bytes > max_bytes {
            picked.reverse();
            return (picked, seq);
        }
        picked.push(event.clone());
        if index > 0 && rings[ring][index - 1].seq > after {
            heads.push((rings[ring][index - 1].seq, ring, index - 1));
        }
    }
    picked.reverse();
    (picked, 0)
}

fn preview(message: &MessageEvent) -> String {
    let text = message
        .media
        .as_ref()
        .and_then(|media| media.caption.as_deref())
        .filter(|_| message.text.is_empty())
        .unwrap_or(&message.text);
    if text.is_empty() {
        format!("[{}]", message.kind)
    } else {
        clip(text, PREVIEW_BYTES).0
    }
}

fn field(value: &str) -> String {
    clip(value, MAX_FIELD_BYTES).0
}

/// `value` cut to at most `max` bytes on a character boundary, and whether it
/// was cut.
fn clip(value: &str, max: usize) -> (String, bool) {
    if value.len() <= max {
        return (value.to_string(), false);
    }
    let mut end = max;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    (value[..end].to_string(), true)
}

fn media_name(kind: MediaKind) -> &'static str {
    match kind {
        MediaKind::Image => "image",
        MediaKind::Video => "video",
        MediaKind::Audio => "audio",
        MediaKind::Voice => "voice",
        MediaKind::Document => "document",
        MediaKind::Sticker => "sticker",
    }
}

fn chat_kind(jid: &str, is_group: bool) -> &'static str {
    let server = jid.rsplit_once('@').map_or("", |(_, server)| server);
    match server {
        "g.us" => "group",
        "broadcast" if jid == "status@broadcast" => "status",
        "broadcast" => "broadcast",
        "newsletter" => "newsletter",
        "s.whatsapp.net" | "lid" if !is_group => "dm",
        _ => "other",
    }
}

impl DeliveryObserver for Activity {
    fn delivery(&self, chat: &str, event: DeliveryEvent) {
        self.outbound(
            chat,
            OutboundEvent {
                outcome: match event.outcome {
                    DeliveryOutcome::Forwarded => Outcome::Forwarded,
                    DeliveryOutcome::Retrying => Outcome::Retrying,
                    DeliveryOutcome::Waiting => Outcome::Waiting,
                    DeliveryOutcome::Skipped => Outcome::Skipped,
                },
                id: event.message_id,
                entry: Some(event.entry),
                in_reply_to: None,
                in_reply_to_seq: None,
                attempt: None,
                detail: Some(event.detail),
            },
        );
    }

    fn clear_blocked(&self, chat: &str) {
        Activity::clear_blocked(self, chat);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{ChatId, InboundKind};

    const DM: &str = "447700900123@s.whatsapp.net";
    const GROUP: &str = "120363000000000001@g.us";

    fn inbound(chat: &str, id: &str, text: &str) -> Inbound {
        Inbound {
            id: id.to_string(),
            chat: ChatId(chat.to_string()),
            sender: DM.to_string(),
            sender_alt: None,
            push_name: "Alex".to_string(),
            timestamp: "2026-09-07T12:34:56Z".to_string(),
            timestamp_unix: 1_757_248_496,
            from_me: false,
            is_group: chat.ends_with("@g.us"),
            kind: InboundKind::Text,
            text: text.to_string(),
            media: None,
            quoted_id: None,
            activity_seq: None,
            is_offline: false,
        }
    }

    fn seqs(backfill: &Backfill) -> Vec<u64> {
        backfill.events.iter().map(|event| event.seq).collect()
    }

    fn group(n: usize) -> String {
        format!("1203630000{n:05}@g.us")
    }

    #[test]
    fn sequence_numbers_are_monotonic_across_chats_and_system_events() {
        let activity = Activity::default();
        activity.message(&inbound(DM, "a", "one"));
        activity.system("connected", None);
        activity.message(&inbound(GROUP, "b", "two"));
        activity.outcome(DM, "a", None, Outcome::Logged, None);
        let all = activity.backfill(0, 100, usize::MAX);
        assert_eq!(seqs(&all), [1, 2, 3, 4]);
        assert_eq!(all.head_seq, 4);
        assert!(!all.gap);
        assert_eq!(seqs(&activity.backfill(2, 100, usize::MAX)), [3, 4]);
    }

    #[test]
    fn each_chat_is_bounded_and_keeps_its_newest_events() {
        let activity = Activity::new(3);
        for n in 0..10 {
            activity.message(&inbound(DM, &format!("m{n}"), "text"));
        }
        let overview = activity.overview();
        assert_eq!(overview.chats[0].events, 3);
        assert_eq!(overview.messages, 10, "counters outlive the ring");
        assert_eq!(seqs(&activity.backfill(0, 100, usize::MAX)), [8, 9, 10]);
    }

    #[test]
    fn events_per_chat_is_clamped() {
        for (asked, kept) in [(0, 1), (MAX_EVENTS_PER_CHAT + 5, MAX_EVENTS_PER_CHAT)] {
            let activity = Activity::new(asked);
            assert_eq!(activity.lock().limits.per_chat, kept);
        }
    }

    #[test]
    fn the_least_recently_active_chat_is_evicted() {
        let activity = Activity::with_limits(10, 3, usize::MAX);
        for n in 0..3 {
            activity.message(&inbound(&group(n), "m", "text"));
        }
        // Activity of any kind refreshes a chat.
        activity.outcome(&group(0), "m", None, Outcome::Logged, None);
        activity.message(&inbound(&group(3), "m", "text"));
        let chats: Vec<String> = activity
            .overview()
            .chats
            .into_iter()
            .map(|chat| chat.jid)
            .collect();
        assert_eq!(chats, [group(3), group(0), group(2)]);
        assert_eq!(activity.lock().chats.len(), 3);
    }

    #[test]
    fn a_flood_of_new_chats_stays_within_the_chat_bound() {
        let activity = Activity::default();
        for n in 0..(MAX_CHATS * 3) {
            activity.message(&inbound(&group(n), "m", "text"));
        }
        assert_eq!(activity.overview().chats.len(), MAX_CHATS);
    }

    #[test]
    fn total_bytes_are_bounded_across_chats() {
        let body = "x".repeat(1024);
        let one = {
            let probe = Activity::default();
            probe.message(&inbound(DM, "m", &body));
            probe.lock().total_bytes
        };
        let activity = Activity::with_limits(100, 100, one * 5);
        for n in 0..50 {
            activity.message(&inbound(&group(n % 7), "m", &body));
            assert!(activity.lock().total_bytes <= one * 5 + 64);
        }
        let inner = activity.lock();
        let summed: usize = inner.chats.values().map(|ring| ring.bytes).sum();
        assert_eq!(summed, inner.total_bytes, "the accounting stays exact");
    }

    #[test]
    fn the_newest_event_survives_a_byte_bound_smaller_than_it() {
        let activity = Activity::with_limits(10, 10, 1);
        activity.message(&inbound(DM, "a", "first"));
        activity.message(&inbound(DM, "b", "second"));
        let all = activity.backfill(0, 10, usize::MAX);
        assert_eq!(seqs(&all), [2]);
        assert!(all.gap);
    }

    #[test]
    fn long_text_is_cut_on_a_character_boundary_and_marked() {
        let activity = Activity::default();
        activity.message(&inbound(DM, "m", &"\u{e9}".repeat(MAX_TEXT_BYTES)));
        let all = activity.backfill(0, 10, usize::MAX);
        let EventBody::Message(message) = &all.events[0].body else {
            panic!("a message event");
        };
        assert!(message.truncated);
        assert!(message.text.len() <= MAX_TEXT_BYTES);
        assert!(message.text.chars().all(|c| c == '\u{e9}'));
    }

    #[test]
    fn every_untrusted_field_is_bounded() {
        let activity = Activity::default();
        let huge = "y".repeat(100_000);
        let mut message = inbound(&format!("{huge}@g.us"), &huge, &huge);
        message.sender = huge.clone();
        message.sender_alt = Some(huge.clone());
        message.push_name = huge.clone();
        activity.message(&message);
        activity.outcome(&huge, &huge, None, Outcome::Failed, Some(&huge));
        activity.outbound(
            &huge,
            OutboundEvent {
                outcome: Outcome::Retrying,
                id: Some(huge.clone()),
                entry: Some(huge.clone()),
                in_reply_to: Some(huge.clone()),
                in_reply_to_seq: None,
                attempt: None,
                detail: Some(huge.clone()),
            },
        );
        activity.system(&huge, Some(&huge));
        activity.set_group_names([(huge.clone(), huge.clone())]);
        for event in activity.backfill(0, 10, usize::MAX).events {
            assert!(event.weight() < 8 * 1024, "{}", event.weight());
        }
    }

    #[test]
    fn a_short_text_is_not_marked_truncated() {
        let activity = Activity::default();
        activity.message(&inbound(DM, "m", "hello"));
        let all = activity.backfill(0, 10, usize::MAX);
        let EventBody::Message(message) = &all.events[0].body else {
            panic!("a message event");
        };
        assert!(!message.truncated);
        assert_eq!(message.text, "hello");
    }

    #[test]
    fn a_gap_is_reported_only_past_what_the_client_holds() {
        let activity = Activity::new(2);
        for n in 0..5 {
            activity.message(&inbound(DM, &format!("m{n}"), "text"));
        }
        assert!(activity.backfill(0, 10, usize::MAX).gap, "1..3 are gone");
        assert!(activity.backfill(2, 10, usize::MAX).gap, "3 is gone");
        let caught_up = activity.backfill(3, 10, usize::MAX);
        assert!(!caught_up.gap, "the client already holds through 3");
        assert_eq!(seqs(&caught_up), [4, 5]);
    }

    #[test]
    fn a_backfill_past_its_limit_keeps_the_newest_and_reports_a_gap() {
        let activity = Activity::default();
        for n in 0..10 {
            activity.message(&inbound(DM, &format!("m{n}"), "text"));
        }
        let limited = activity.backfill(0, 3, usize::MAX);
        assert_eq!(seqs(&limited), [8, 9, 10]);
        assert!(limited.gap);
        let one = activity.backfill(9, 10, usize::MAX).events[0].weight();
        let by_bytes = activity.backfill(0, 100, one * 2);
        assert_eq!(by_bytes.events.len(), 2);
        assert!(by_bytes.gap);
    }

    #[tokio::test]
    async fn live_events_arrive_in_order_and_a_slow_receiver_lags() {
        let activity = Activity::default();
        let mut receiver = activity.subscribe();
        activity.message(&inbound(DM, "a", "one"));
        assert_eq!(receiver.recv().await.unwrap().seq, 1);
        for n in 0..(LIVE_EVENTS + 8) {
            activity.message(&inbound(DM, &format!("m{n}"), "text"));
        }
        assert!(matches!(
            receiver.recv().await,
            Err(broadcast::error::RecvError::Lagged(8))
        ));
    }

    #[test]
    fn inserting_without_a_watcher_does_not_fail() {
        let activity = Activity::default();
        activity.message(&inbound(DM, "a", "one"));
        activity.system("connected", None);
        assert_eq!(activity.overview().head_seq, 2);
    }

    #[test]
    fn a_retrying_entry_marks_the_chat_blocked_until_delivered() {
        let activity = Activity::default();
        let retry = |detail: &str| OutboundEvent {
            outcome: Outcome::Retrying,
            id: None,
            entry: Some("e1".to_string()),
            in_reply_to: None,
            in_reply_to_seq: None,
            attempt: None,
            detail: Some(detail.to_string()),
        };
        activity.outbound(DM, retry("offline"));
        activity.outbound(DM, retry("still offline"));
        let blocked = activity.overview().chats[0].blocked.clone().unwrap();
        assert_eq!((blocked.entry.as_str(), blocked.attempts), ("e1", 2));
        assert_eq!(blocked.detail.as_deref(), Some("still offline"));
        assert_eq!(
            activity.overview().chats[0].events,
            1,
            "repeated retries of one entry keep one row"
        );
        activity.outbound(
            DM,
            OutboundEvent {
                outcome: Outcome::Forwarded,
                id: Some("wa-1".to_string()),
                entry: Some("e1".to_string()),
                in_reply_to: None,
                in_reply_to_seq: None,
                attempt: None,
                detail: None,
            },
        );
        assert_eq!(activity.overview().chats[0].blocked, None);
    }

    #[test]
    fn retries_are_numbered_per_entry() {
        let activity = Activity::default();
        let retry = |entry: &str| OutboundEvent {
            outcome: Outcome::Retrying,
            id: None,
            entry: Some(entry.to_string()),
            in_reply_to: None,
            in_reply_to_seq: None,
            attempt: None,
            detail: None,
        };
        let attempt = || {
            let held = activity.chat_events(DM, 1, usize::MAX);
            match &held.events[0].body {
                EventBody::Outbound(outbound) => outbound.attempt,
                other => panic!("an outbound event, got {other:?}"),
            }
        };
        activity.outbound(DM, retry("e1"));
        assert_eq!(attempt(), Some(1));
        activity.outbound(DM, retry("e1"));
        assert_eq!(attempt(), Some(2));
        activity.outbound(DM, retry("e2"));
        assert_eq!(attempt(), Some(1), "another entry starts over");
    }

    #[test]
    fn one_chats_history_is_available_whatever_the_others_did() {
        let activity = Activity::default();
        activity.message(&inbound(DM, "quiet", "still here"));
        for n in 0..50 {
            activity.message(&inbound(GROUP, &format!("m{n}"), "noise"));
        }
        let held = activity.chat_events(DM, 10, usize::MAX);
        assert_eq!(held.events.len(), 1);
        assert!(!held.gap);
        assert_eq!(held.head_seq, 51);
        let newest = activity.chat_events(GROUP, 3, usize::MAX);
        assert_eq!(seqs(&newest), [49, 50, 51]);
        assert!(newest.gap);
        assert!(
            activity
                .chat_events("nobody@g.us", 3, 100)
                .events
                .is_empty()
        );
    }

    #[test]
    fn a_skipped_entry_and_a_gone_forwarder_clear_the_block() {
        let activity = Activity::default();
        let event = |outcome| OutboundEvent {
            outcome,
            id: None,
            entry: Some("e1".to_string()),
            in_reply_to: None,
            in_reply_to_seq: None,
            attempt: None,
            detail: None,
        };
        activity.outbound(DM, event(Outcome::Retrying));
        activity.outbound(DM, event(Outcome::Skipped));
        assert_eq!(activity.overview().chats[0].blocked, None);
        activity.outbound(DM, event(Outcome::Retrying));
        activity.clear_blocked(DM);
        assert_eq!(activity.overview().chats[0].blocked, None);
    }

    #[test]
    fn clearing_a_blocked_chat_tells_live_watchers() {
        let activity = Activity::default();
        let mut live = activity.subscribe();
        let event = |outcome| OutboundEvent {
            outcome,
            id: None,
            entry: Some("e1".to_string()),
            in_reply_to: None,
            in_reply_to_seq: None,
            attempt: None,
            detail: None,
        };
        activity.outbound(DM, event(Outcome::Retrying));
        live.try_recv().unwrap();
        activity.clear_blocked(DM);
        let cleared = live.try_recv().expect("an event for watchers");
        let EventBody::Outbound(outbound) = &cleared.body else {
            panic!("an outbound event");
        };
        assert_eq!(outbound.outcome, Outcome::Unblocked);
        assert_eq!(outbound.entry.as_deref(), Some("e1"));
        assert_eq!(activity.overview().chats[0].blocked, None);
        activity.clear_blocked(DM);
        assert!(live.try_recv().is_err(), "nothing to clear, nothing to say");
    }

    #[test]
    fn an_evicted_blocked_chat_is_still_told_it_is_free() {
        let activity = Activity::with_limits(10, 2, usize::MAX);
        let stuck = OutboundEvent {
            outcome: Outcome::Retrying,
            id: None,
            entry: Some("e1".to_string()),
            in_reply_to: None,
            in_reply_to_seq: None,
            attempt: None,
            detail: None,
        };
        activity.outbound(&group(0), stuck);
        activity.message(&inbound(&group(1), "m", "text"));
        activity.message(&inbound(&group(2), "m", "text"));
        assert!(!activity.lock().chats.contains_key(&group(0)), "evicted");
        let mut live = activity.subscribe();
        activity.clear_blocked(&group(0));
        let event = live.try_recv().expect("an unblocked event");
        assert_eq!(event.chat.as_deref(), Some(group(0).as_str()));
        let EventBody::Outbound(outbound) = &event.body else {
            panic!("an outbound event");
        };
        assert_eq!(outbound.outcome, Outcome::Unblocked);
        assert_eq!(outbound.entry.as_deref(), Some("e1"));
        activity.clear_blocked(&group(0));
        assert!(live.try_recv().is_err(), "said once");
    }

    #[test]
    fn clearing_the_record_forgets_stuck_chats() {
        let activity = Activity::default();
        activity.outbound(
            DM,
            OutboundEvent {
                outcome: Outcome::Waiting,
                id: None,
                entry: Some("e1".to_string()),
                in_reply_to: None,
                in_reply_to_seq: None,
                attempt: None,
                detail: None,
            },
        );
        activity.clear();
        activity.clear_blocked(DM);
        assert!(activity.overview().chats.is_empty());
    }

    #[test]
    fn waiting_for_a_connection_blocks_without_counting_a_try() {
        let activity = Activity::default();
        let event = |outcome| OutboundEvent {
            outcome,
            id: None,
            entry: Some("e1".to_string()),
            in_reply_to: None,
            in_reply_to_seq: None,
            attempt: None,
            detail: None,
        };
        activity.outbound(DM, event(Outcome::Waiting));
        assert_eq!(
            activity.overview().chats[0]
                .blocked
                .clone()
                .unwrap()
                .attempts,
            0
        );
        activity.outbound(DM, event(Outcome::Retrying));
        activity.outbound(DM, event(Outcome::Waiting));
        let chat = activity.overview().chats.remove(0);
        assert_eq!(chat.blocked.unwrap().attempts, 1);
        assert_eq!(chat.events, 1, "one row for one stuck entry");
    }

    #[test]
    fn a_late_decision_cannot_bring_a_cleared_chat_back() {
        let activity = Activity::default();
        let seq = activity.message(&inbound(DM, "m", "old account"));
        activity.clear();
        activity.outcome(DM, "m", Some(seq), Outcome::Dispatched, None);
        activity.outbound(
            DM,
            OutboundEvent {
                outcome: Outcome::AutoReply,
                id: Some("wa-1".to_string()),
                entry: None,
                in_reply_to: Some("m".to_string()),
                in_reply_to_seq: Some(seq),
                attempt: None,
                detail: None,
            },
        );
        let overview = activity.overview();
        assert!(overview.chats.is_empty());
        assert!(overview.outcomes.is_empty());

        let fresh = activity.message(&inbound(DM, "n", "new account"));
        activity.outcome(DM, "n", Some(fresh), Outcome::Logged, None);
        assert_eq!(activity.overview().chats[0].events, 2);
    }

    #[test]
    fn a_backfill_merges_chats_in_seq_order_within_its_limit() {
        let activity = Activity::default();
        for n in 0..30 {
            let chat = group(n % 3);
            activity.message(&inbound(&chat, &format!("m{n}"), "text"));
        }
        activity.system("connected", None);
        let all = activity.backfill(0, usize::MAX, usize::MAX);
        assert_eq!(seqs(&all), (1..=31).collect::<Vec<_>>());
        assert_eq!((all.complete_after, all.gap), (0, false));
        let newest = activity.backfill(20, 4, usize::MAX);
        assert_eq!(seqs(&newest), [28, 29, 30, 31]);
        assert_eq!((newest.complete_after, newest.gap), (27, true));
        assert!(!activity.backfill(27, 4, usize::MAX).gap);
    }

    #[test]
    fn a_large_record_is_read_without_cloning_all_of_it() {
        let activity = Activity::new(MAX_EVENTS_PER_CHAT);
        for n in 0..40_000usize {
            activity.outcome(&group(n % MAX_CHATS), "i", None, Outcome::Logged, None);
        }
        let probe = activity.backfill(0, 8, usize::MAX);
        let oldest_kept = probe.events[0].clone();
        assert_eq!(probe.events.len(), 8);
        // Only what was returned gained a reference.
        let unreturned = activity
            .lock()
            .chats
            .values()
            .flat_map(|ring| ring.events.iter())
            .filter(|event| event.seq < oldest_kept.seq)
            .all(|event| Arc::strong_count(event) == 1);
        assert!(unreturned);
    }

    #[test]
    fn system_history_is_available_on_its_own() {
        let activity = Activity::default();
        activity.message(&inbound(DM, "m", "text"));
        activity.system("connected", None);
        let held = activity.system_events(10, usize::MAX);
        assert_eq!(seqs(&held), [2]);
        assert!(!held.gap);
    }

    #[test]
    fn retries_cannot_push_messages_out_of_the_ring() {
        let activity = Activity::new(3);
        activity.message(&inbound(DM, "a", "keep me"));
        for _ in 0..50 {
            activity.outbound(
                DM,
                OutboundEvent {
                    outcome: Outcome::Retrying,
                    id: None,
                    entry: Some("e1".to_string()),
                    in_reply_to: None,
                    in_reply_to_seq: None,
                    attempt: None,
                    detail: None,
                },
            );
        }
        let all = activity.backfill(0, 10, usize::MAX);
        assert_eq!(all.events.len(), 2);
        assert!(matches!(all.events[0].body, EventBody::Message(_)));
        let inner = activity.lock();
        let summed: usize = inner.chats.values().map(|ring| ring.bytes).sum();
        assert_eq!(summed, inner.total_bytes);
    }

    #[test]
    fn every_outcome_serializes_with_its_id_and_is_counted() {
        let activity = Activity::default();
        let all = [
            (Outcome::Ignored, "ignored"),
            (Outcome::Logged, "logged"),
            (Outcome::SenderDenied, "sender_denied"),
            (Outcome::UnresolvedLid, "unresolved_lid"),
            (Outcome::NotCommand, "not_command"),
            (Outcome::Stale, "stale"),
            (Outcome::FutureDated, "future_dated"),
            (Outcome::Duplicate, "duplicate"),
            (Outcome::Unbound, "unbound"),
            (Outcome::NoAgent, "no_agent"),
            (Outcome::Dispatched, "dispatched"),
            (Outcome::Answered, "answered"),
            (Outcome::Cancelled, "cancelled"),
            (Outcome::NothingToCancel, "nothing_to_cancel"),
            (Outcome::NotAnswered, "not_answered"),
            (Outcome::SettingsUnreadable, "settings_unreadable"),
            (Outcome::StatusReplied, "status_replied"),
            (Outcome::QueueDropped, "queue_dropped"),
            (Outcome::Failed, "failed"),
            (Outcome::Forwarded, "forwarded"),
            (Outcome::Retrying, "retrying"),
            (Outcome::Waiting, "waiting"),
            (Outcome::Unblocked, "unblocked"),
            (Outcome::SenderUnverified, "sender_unverified"),
            (Outcome::IdentityChanged, "identity_changed"),
            (Outcome::Skipped, "skipped"),
            (Outcome::AutoReply, "auto_reply"),
        ];
        for (outcome, name) in all {
            activity.outcome(DM, "msg-1", None, outcome, None);
            let event = activity.backfill(activity.overview().head_seq - 1, 1, usize::MAX);
            let json = serde_json::to_value(&*event.events[0]).unwrap();
            assert_eq!(json["type"], "outcome");
            assert_eq!(json["id"], "msg-1");
            assert_eq!(json["outcome"], name);
            assert_eq!(activity.overview().outcomes[&outcome], 1);
        }
    }

    #[test]
    fn message_events_serialize_flat_with_media_metadata() {
        let activity = Activity::default();
        activity.set_group_names([(GROUP.to_string(), "Family".to_string())]);
        let mut message = inbound(GROUP, "m1", "hi");
        message.sender_alt = Some("12345678901234@lid".to_string());
        activity.message(&message);
        let event = activity.backfill(0, 1, usize::MAX);
        let json = serde_json::to_value(&*event.events[0]).unwrap();
        assert_eq!(json["type"], "message");
        assert_eq!(json["seq"], 1);
        assert_eq!(json["chat"], GROUP);
        assert_eq!(json["chat_kind"], "group");
        assert_eq!(json["chat_name"], "Family");
        assert_eq!(json["sender_alt"], "12345678901234@lid");
        assert_eq!(json["push_name"], "Alex");
        assert_eq!(json["kind"], "text");
    }

    #[test]
    fn a_group_is_named_by_its_subject_and_never_by_a_member() {
        let activity = Activity::default();
        activity.message(&inbound(GROUP, "m1", "hi"));
        assert_eq!(activity.overview().chats[0].name, None);
        activity.set_group_names([(GROUP.to_string(), " Family ".to_string())]);
        assert_eq!(activity.overview().chats[0].name.as_deref(), Some("Family"));
        activity.message(&inbound(GROUP, "m2", "hi"));
        assert_eq!(activity.overview().chats[0].name.as_deref(), Some("Family"));
    }

    #[test]
    fn a_dm_is_named_by_its_peer_and_not_by_the_account() {
        let activity = Activity::default();
        activity.message(&inbound(DM, "m1", "hi"));
        let mut own = inbound(DM, "m2", "hello");
        own.from_me = true;
        own.push_name = "The Account".to_string();
        activity.message(&own);
        assert_eq!(activity.overview().chats[0].name.as_deref(), Some("Alex"));
    }

    #[test]
    fn chat_kinds_cover_every_server_the_device_can_see() {
        for (jid, is_group, kind) in [
            (DM, false, "dm"),
            ("12345678901234@lid", false, "dm"),
            (GROUP, true, "group"),
            ("status@broadcast", true, "status"),
            ("1234@broadcast", false, "broadcast"),
            ("1234@newsletter", false, "newsletter"),
            ("1234@bot", false, "other"),
            ("nonsense", false, "other"),
        ] {
            assert_eq!(chat_kind(jid, is_group), kind, "{jid}");
        }
    }

    #[test]
    fn a_pairing_code_never_enters_the_record() {
        let activity = Activity::default();
        activity.connection(&ConnEvent::PairingQrCode {
            code: "secret-ref,noise,identity".to_string(),
            timeout: std::time::Duration::from_secs(60),
        });
        let all = activity.backfill(0, 10, usize::MAX);
        let json = serde_json::to_string(&*all.events[0]).unwrap();
        assert!(json.contains("pairing_code"));
        assert!(!json.contains("secret"));
    }

    #[test]
    fn connection_transitions_land_in_the_system_buffer() {
        let activity = Activity::default();
        activity.connection(&ConnEvent::Connected);
        activity.connection(&ConnEvent::Disconnected {
            reason: "stream end".to_string(),
        });
        activity.connection(&ConnEvent::PushName {
            name: "Alex".to_string(),
        });
        let all = activity.backfill(0, 10, usize::MAX);
        assert_eq!(all.events.len(), 2, "a name sync is not a transition");
        assert!(all.events.iter().all(|event| event.chat.is_none()));
        assert!(activity.overview().chats.is_empty());
    }

    #[test]
    fn the_system_buffer_is_bounded() {
        let activity = Activity::default();
        for _ in 0..(MAX_SYSTEM_EVENTS + 10) {
            activity.system("connected", None);
        }
        assert_eq!(activity.lock().system.len(), MAX_SYSTEM_EVENTS);
        assert!(activity.backfill(0, usize::MAX, usize::MAX).gap);
    }

    #[test]
    fn clearing_forgets_chats_but_keeps_counting() {
        let activity = Activity::default();
        activity.set_group_names([(GROUP.to_string(), "Family".to_string())]);
        activity.message(&inbound(GROUP, "m1", "hi"));
        activity.clear();
        let overview = activity.overview();
        assert!(overview.chats.is_empty());
        assert_eq!(overview.head_seq, 2, "the clear itself is an event");
        assert_eq!(activity.lock().total_bytes, 0);
        let all = activity.backfill(0, 10, usize::MAX);
        assert!(all.gap);
        assert_eq!(seqs(&all), [2]);
        activity.message(&inbound(GROUP, "m2", "hi"));
        assert_eq!(activity.overview().chats[0].name, None, "names are gone");
    }
}
