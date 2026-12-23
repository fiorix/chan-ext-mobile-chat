//! whatsapp-rust wiring: Bot construction, the [`Sink`] and [`WaSink`]
//! implementations over `whatsapp_rust::Client`, and conversion of
//! whatsapp-rust events into the bridge's internal inbound types.
//!
//! Those two traits are the seam that keeps routing, allowlist, rotation and
//! chunking logic under unit test: the real implementation wraps the WhatsApp
//! client, tests use a stub that records what would have been sent.

use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use whatsapp_rust::buffa::Message as _;
use whatsapp_rust::download::{DownloadWriter, Downloadable};
use whatsapp_rust::http::UreqHttpClient;
use whatsapp_rust::prelude::*;
use whatsapp_rust::types::events::{
    ConnectFailure, Disconnected, EventHandler, LoggedOut, PairError, PairSuccess, PairingQrCode,
    PairingQrCodesExhausted, SelfPushNameUpdated, TemporaryBan,
};
use whatsapp_rust::types::message::MessageSource;
use whatsapp_rust::{ErrorChainExt, SendError};

pub use bridge_core::sink::{ChatId, SendFailure, SendFailureKind, Sink};

use crate::command::identity;
use crate::inbound::InboundGate;
use crate::pairing::LinkedAccount;

/// The kind of content an inbound message carries. Serialized as snake_case
/// because it lands in the log record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InboundKind {
    Text,
    Image,
    Video,
    Audio,
    Voice,
    Document,
    Sticker,
    Reaction,
    /// Reserved for bodies the bridge logs without extracting content.
    Other,
}

/// The attachment category of a media descriptor. `Voice` is an audio
/// message with the protobuf `ptt` flag set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MediaKind {
    Image,
    Video,
    Audio,
    Voice,
    Document,
    Sticker,
}

/// Handle to an attachment of an inbound message, carried inside
/// [`MediaDesc`] and consumed by [`WaSink::download`]. Retains the protobuf
/// message so the sink can stream the [`Downloadable`] payload on demand
/// without the routing and logging layers touching whatsapp-rust types.
#[derive(Debug, Clone)]
pub struct MediaRef {
    kind: MediaKind,
    message: Arc<wa::Message>,
}

impl MediaRef {
    /// The underlying protobuf payload, when `kind` still matches a media
    /// accessor on the (wrapper-unwrapped) message.
    pub fn downloadable(&self) -> Option<&dyn Downloadable> {
        let base = self.message.get_base_message();
        match self.kind {
            MediaKind::Image => base
                .image_message
                .as_option()
                .map(|m| m as &dyn Downloadable),
            MediaKind::Video => base
                .video_message
                .as_option()
                .map(|m| m as &dyn Downloadable),
            MediaKind::Audio | MediaKind::Voice => base
                .audio_message
                .as_option()
                .map(|m| m as &dyn Downloadable),
            MediaKind::Document => base
                .document_message
                .as_option()
                .map(|m| m as &dyn Downloadable),
            MediaKind::Sticker => base
                .sticker_message
                .as_option()
                .map(|m| m as &dyn Downloadable),
        }
    }

    pub fn kind(&self) -> MediaKind {
        self.kind
    }

    /// Roughly what this handle keeps in memory: the retained protobuf.
    pub(crate) fn retained_bytes(&self) -> usize {
        self.message.encoded_len() as usize
    }
}

/// Owned description of an attachment: everything the log writer and the
/// media gate need, plus the sink handle for the actual download.
#[derive(Debug, Clone)]
pub struct MediaDesc {
    pub kind: MediaKind,
    pub mime: Option<String>,
    pub file_name: Option<String>,
    pub caption: Option<String>,
    pub file_length: Option<u64>,
    pub download: MediaRef,
}

/// The message a quote names, from its `context_info`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuotedId {
    pub id: String,
    /// Whether the quote says that this account wrote it, in this very chat.
    /// Senders choose message ids, so an id alone can also name something else.
    pub is_ours: bool,
}

/// The names of the linked account, as far as they are known.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OwnAccount {
    phone: Option<Jid>,
    lid: Option<Jid>,
}

impl OwnAccount {
    fn of(client: &Client) -> Self {
        OwnAccount {
            phone: client.pn(),
            lid: client.lid(),
        }
    }

    /// Whether a jid is this account on any device. An unreadable one is not.
    fn is(&self, jid: &str) -> bool {
        let Some(named) = identity(jid) else {
            return false;
        };
        let mut own = [&self.phone, &self.lid].into_iter().flatten();
        own.any(|own| identity(&own.to_non_ad_string()).as_ref() == Some(&named))
    }
}

/// An inbound WhatsApp message converted to the bridge's own shape at the
/// edge, so the routing and logging layers never touch whatsapp-rust types.
#[derive(Debug, Clone)]
pub struct Inbound {
    /// WhatsApp message id, the dedupe key.
    pub id: String,
    pub chat: ChatId,
    pub sender: String,
    /// LID/PN counterpart of `sender`, when the stanza exposes one.
    pub sender_alt: Option<String>,
    pub push_name: String,
    /// RFC 3339 UTC, from `MessageInfo::timestamp`.
    pub timestamp: String,
    /// The same instant in whole seconds, for cheap log tailing.
    pub timestamp_unix: i64,
    pub from_me: bool,
    pub is_group: bool,
    pub kind: InboundKind,
    /// Body text. Populated by the `conversation` variant, by
    /// `extended_text_message.text`, and by `reaction_message.text` (the
    /// emoji, for `Reaction` kind). Media captions live in
    /// [`MediaDesc::caption`], not here.
    pub text: String,
    pub media: Option<MediaDesc>,
    /// The message this one replies to.
    pub quoted_id: Option<QuotedId>,
    /// This message's event in the activity record, set by the inbound gate.
    /// Ids are chosen by the sender and can repeat; this cannot.
    pub activity_seq: Option<u64>,
    /// Delivered from the server's offline queue rather than live. Such a
    /// stanza can be arbitrarily old, so it never establishes an identity.
    pub is_offline: bool,
}

/// Connection and pairing events from whatsapp-rust, reduced to what the
/// pairing state machine consumes. Detail strings come from the event's own
/// fields where it carries them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConnEvent {
    /// A fresh QR payload; `timeout` is how long it stays valid.
    PairingQrCode { code: String, timeout: Duration },
    /// All six pairing refs are used up; the client must be rebuilt.
    PairingQrCodesExhausted { disconnected: bool },
    /// Linking succeeded; `id` is the account jid.
    PairSuccess { id: String },
    /// Linking failed; `detail` is the event's error text.
    PairError { detail: String },
    /// The server forced a logout.
    LoggedOut { on_connect: bool, reason: String },
    /// The stream is up (fires on every connect, paired or not).
    Connected,
    /// The transport ended; the client reconnects on its own.
    Disconnected { reason: String },
    /// The server refused the connection; `retryable` when the client keeps
    /// trying by itself.
    ConnectFailure {
        reason: String,
        message: Option<String>,
        retryable: bool,
    },
    /// Temporary ban; `detail` is the server's reason, `expire` the duration.
    TemporaryBan { detail: String, expire: Duration },
    /// Another device took over the stream.
    StreamReplaced,
    /// The client version is no longer accepted.
    ClientOutdated,
    /// The linked account's own display name changed or finished syncing.
    PushName { name: String },
}

/// The result of converting one whatsapp-rust `Event` at the edge.
#[derive(Debug)]
pub enum Conversion {
    /// Inbound messages worth keeping; empty when the batch held none.
    Messages(Vec<Inbound>),
    /// A connection or pairing event for the state machine.
    Conn(ConnEvent),
    /// Receipts, presence, history sync, and everything else the bridge
    /// does not act on.
    Ignored,
}

/// Convert one whatsapp-rust event into the internal types. `Event` and its
/// payloads are `#[non_exhaustive]`, so payload matches keep a `..` rest.
pub fn convert_event(event: &Event) -> Conversion {
    match event {
        Event::Messages(batch) => {
            let account = OwnAccount::default();
            let messages = batch.iter();
            Conversion::Messages(
                messages
                    .filter_map(|message| inbound_from(message, &account))
                    .collect(),
            )
        }
        _ => match conn_event(event) {
            Some(conn) => Conversion::Conn(conn),
            None => Conversion::Ignored,
        },
    }
}

/// Reduce a non-message event to a [`ConnEvent`]; `None` for the events the
/// bridge ignores.
pub fn conn_event(event: &Event) -> Option<ConnEvent> {
    match event {
        Event::PairingQrCode(PairingQrCode { code, timeout, .. }) => {
            Some(ConnEvent::PairingQrCode {
                code: code.clone(),
                timeout: *timeout,
            })
        }
        Event::PairingQrCodesExhausted(PairingQrCodesExhausted { disconnected, .. }) => {
            Some(ConnEvent::PairingQrCodesExhausted {
                disconnected: *disconnected,
            })
        }
        Event::PairSuccess(PairSuccess { id, .. }) => {
            Some(ConnEvent::PairSuccess { id: id.to_string() })
        }
        Event::PairError(PairError { error, .. }) => Some(ConnEvent::PairError {
            detail: error.clone(),
        }),
        Event::LoggedOut(LoggedOut {
            on_connect, reason, ..
        }) => Some(ConnEvent::LoggedOut {
            on_connect: *on_connect,
            reason: format!("{reason:?}"),
        }),
        Event::Connected(_) => Some(ConnEvent::Connected),
        Event::Disconnected(Disconnected { reason, .. }) => Some(ConnEvent::Disconnected {
            reason: reason.to_string(),
        }),
        Event::ConnectFailure(ConnectFailure {
            reason, message, ..
        }) => Some(ConnEvent::ConnectFailure {
            reason: format!("{reason:?}"),
            message: message.clone(),
            retryable: reason.should_reconnect(),
        }),
        Event::TemporaryBan(TemporaryBan {
            code,
            expire,
            message,
            ..
        }) => Some(ConnEvent::TemporaryBan {
            detail: message.clone().unwrap_or_else(|| code.to_string()),
            expire: expire.to_std().unwrap_or(Duration::ZERO),
        }),
        Event::StreamReplaced(_) => Some(ConnEvent::StreamReplaced),
        Event::ClientOutdated(_) => Some(ConnEvent::ClientOutdated),
        Event::SelfPushNameUpdated(SelfPushNameUpdated { new_name, .. }) => {
            Some(ConnEvent::PushName {
                name: new_name.clone(),
            })
        }
        _ => None,
    }
}

/// Convert one decrypted inbound message into the internal type; `None` for
/// empty or unsupported bodies (wrapper-only stanzas with no content).
/// `account` is who quotes of this bridge's messages have to name.
pub fn inbound_from(inbound: &InboundMessage, account: &OwnAccount) -> Option<Inbound> {
    let info = &inbound.info;
    let message = inbound.message.get_base_message();
    let quoted_from = |context: &whatsapp_rust::buffa::MessageField<wa::ContextInfo>| {
        quoted_from(context.as_option()?, &info.source, account)
    };

    let mut kind = InboundKind::Text;
    let mut text = message.conversation.clone().unwrap_or_default();
    if text.is_empty()
        && let Some(ext) = message.extended_text_message.as_option()
    {
        text = ext.text.clone().unwrap_or_default();
    }
    let mut quoted_id = message
        .extended_text_message
        .as_option()
        .and_then(|ext| quoted_from(&ext.context_info));

    let mut media = None;
    if let Some(image) = message.image_message.as_option() {
        kind = InboundKind::Image;
        if quoted_id.is_none() {
            quoted_id = quoted_from(&image.context_info);
        }
        media = Some(media_desc(
            MediaKind::Image,
            image.mimetype.clone(),
            None,
            image.caption.clone(),
            image.file_length,
            &inbound.message,
        ));
    } else if let Some(video) = message.video_message.as_option() {
        kind = InboundKind::Video;
        if quoted_id.is_none() {
            quoted_id = quoted_from(&video.context_info);
        }
        media = Some(media_desc(
            MediaKind::Video,
            video.mimetype.clone(),
            None,
            video.caption.clone(),
            video.file_length,
            &inbound.message,
        ));
    } else if let Some(audio) = message.audio_message.as_option() {
        let voice = audio.ptt.unwrap_or_default();
        kind = if voice {
            InboundKind::Voice
        } else {
            InboundKind::Audio
        };
        if quoted_id.is_none() {
            quoted_id = quoted_from(&audio.context_info);
        }
        media = Some(media_desc(
            if voice {
                MediaKind::Voice
            } else {
                MediaKind::Audio
            },
            audio.mimetype.clone(),
            None,
            None,
            audio.file_length,
            &inbound.message,
        ));
    } else if let Some(document) = message.document_message.as_option() {
        kind = InboundKind::Document;
        if quoted_id.is_none() {
            quoted_id = quoted_from(&document.context_info);
        }
        media = Some(media_desc(
            MediaKind::Document,
            document.mimetype.clone(),
            document.file_name.clone(),
            document.caption.clone(),
            document.file_length,
            &inbound.message,
        ));
    } else if let Some(sticker) = message.sticker_message.as_option() {
        kind = InboundKind::Sticker;
        media = Some(media_desc(
            MediaKind::Sticker,
            sticker.mimetype.clone(),
            None,
            None,
            sticker.file_length,
            &inbound.message,
        ));
    } else if text.is_empty()
        && let Some(reaction) = message.reaction_message.as_option()
    {
        kind = InboundKind::Reaction;
        text = reaction.text.clone().unwrap_or_default();
    }

    if text.is_empty() && media.is_none() {
        return None;
    }

    Some(Inbound {
        id: info.id.clone(),
        chat: ChatId(info.source.chat.to_string()),
        sender: info.source.sender.to_string(),
        sender_alt: info.source.sender_alt.as_ref().map(ToString::to_string),
        push_name: info.push_name.clone(),
        timestamp: info.timestamp.to_rfc3339(),
        timestamp_unix: info.timestamp.timestamp(),
        from_me: info.source.is_from_me,
        is_group: info.source.is_group,
        kind,
        text,
        media,
        quoted_id,
        activity_seq: None,
        is_offline: info.is_offline,
    })
}

/// A message [`inbound_from`] has no body for, described for the activity
/// view: a location, contact, poll, and so on. `None` for stanzas a person
/// never sees as a message, such as key distribution and protocol control.
pub fn unhandled_from(inbound: &InboundMessage) -> Option<(Inbound, &'static str)> {
    let message = inbound.message.get_base_message();
    if message.protocol_message.as_option().is_some() {
        return None;
    }
    let kind = if message.location_message.as_option().is_some()
        || message.live_location_message.as_option().is_some()
    {
        "location"
    } else if message.contact_message.as_option().is_some()
        || message.contacts_array_message.as_option().is_some()
    {
        "contact"
    } else if message.poll_creation_message.as_option().is_some() {
        "poll"
    } else if message.event_message.as_option().is_some() {
        "event"
    } else if message.group_invite_message.as_option().is_some() {
        "group_invite"
    } else {
        let mut rest = message.clone();
        rest.sender_key_distribution_message = Default::default();
        rest.fast_ratchet_key_sender_key_distribution_message = Default::default();
        rest.message_context_info = Default::default();
        if rest.encoded_len() == 0 {
            return None;
        }
        "other"
    };
    let info = &inbound.info;
    Some((
        Inbound {
            id: info.id.clone(),
            chat: ChatId(info.source.chat.to_string()),
            sender: info.source.sender.to_string(),
            sender_alt: info.source.sender_alt.as_ref().map(ToString::to_string),
            push_name: info.push_name.clone(),
            timestamp: info.timestamp.to_rfc3339(),
            timestamp_unix: info.timestamp.timestamp(),
            from_me: info.source.is_from_me,
            is_group: info.source.is_group,
            kind: InboundKind::Other,
            text: String::new(),
            media: None,
            quoted_id: None,
            activity_seq: None,
            is_offline: info.is_offline,
        },
        kind,
    ))
}

/// WhatsApp's clients name the author of what they quote in every kind of
/// chat, and the chat only if it is another one. A quote without an author is
/// therefore not taken for one of ours.
fn quoted_from(
    context: &wa::ContextInfo,
    source: &MessageSource,
    account: &OwnAccount,
) -> Option<QuotedId> {
    let id = context.stanza_id.clone()?;
    let by_us = context
        .participant
        .as_deref()
        .is_some_and(|author| account.is(author));
    let is_here = context.remote_jid.as_deref().is_none_or(|chat| {
        let Ok(jid) = chat.parse::<Jid>() else {
            return false;
        };
        // A private chat has the name of either side, in either form.
        let sides = [Some(&source.sender), source.sender_alt.as_ref()];
        jid.is_same_chat_as(&source.chat)
            || !source.is_group
                && (account.is(chat)
                    || sides
                        .into_iter()
                        .flatten()
                        .any(|side| jid.is_same_chat_as(side)))
    });
    Some(QuotedId {
        id,
        is_ours: by_us && is_here,
    })
}

fn media_desc(
    kind: MediaKind,
    mime: Option<String>,
    file_name: Option<String>,
    caption: Option<String>,
    file_length: Option<u64>,
    message: &Arc<wa::Message>,
) -> MediaDesc {
    MediaDesc {
        kind,
        mime,
        file_name,
        caption,
        file_length,
        download: MediaRef {
            kind,
            message: message.clone(),
        },
    }
}

/// A spawned bot and its client handle. The axum server owns the process
/// lifetime, so the [`BotHandle`] is kept here (dropping it aborts the bot
/// task) rather than awaited.
pub struct Connection {
    handle: BotHandle,
    client: Arc<Client>,
}

impl Connection {
    /// Full client API: sending, downloading, profile queries.
    pub fn client(&self) -> Arc<Client> {
        self.client.clone()
    }

    /// Stop this connection's bot so a fresh client can be built against the
    /// same `session.db` (the only resume path after QR ref exhaustion, since
    /// `Client::disconnect()` is final for an instance).
    pub fn abort(&self) {
        self.handle.abort();
    }

    /// The account of this connection's session, once it holds one: restored
    /// from `session.db` at startup, or written there by pairing.
    pub fn account(&self) -> Option<LinkedAccount> {
        account_of(self.client.pn().as_ref(), &self.client.push_name())
    }

    /// Stop the bot and wait, within a bound, for the last reference to the
    /// client to go, which closes its SQLite pool. Callers delete the session
    /// afterwards, and an open pool could otherwise keep writing to it. Returns
    /// whether the client was released inside the bound.
    pub async fn shutdown(self) -> bool {
        let Connection { handle, client } = self;
        let released = Arc::downgrade(&client);
        drop(client);
        // A timeout drops the handle, which aborts the bot task.
        let _ = tokio::time::timeout(SHUTDOWN_GRACE, handle.shutdown()).await;
        let deadline = tokio::time::Instant::now() + RELEASE_GRACE;
        while released.strong_count() > 0 {
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        true
    }
}

/// How long a graceful disconnect may take before the bot task is aborted.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(3);

/// How long background tasks get to drop their client references.
const RELEASE_GRACE: Duration = Duration::from_secs(2);

/// The account named by a device store's phone jid and push name, device
/// stripped. No jid means the store holds no linked session.
fn account_of(pn: Option<&Jid>, push_name: &str) -> Option<LinkedAccount> {
    let pn = pn?;
    Some(LinkedAccount {
        jid: pn.to_non_ad_string(),
        push_name: (!push_name.is_empty()).then(|| push_name.to_string()),
    })
}

/// Delete a linked-device session: `session.db` and the `-wal` and `-shm`
/// files of its WAL mode, which hold recent device keys and Signal state. The
/// database goes first: SQLite discards a WAL it finds beside an empty
/// database, while a database left without its WAL would come back as an older
/// session with rolled-back ratchets.
pub fn remove_session(session_db: &Path) -> Result<()> {
    let name = session_db
        .file_name()
        .with_context(|| format!("session path has no file name: {}", session_db.display()))?
        .to_string_lossy()
        .into_owned();
    for file in [name.clone(), format!("{name}-wal"), format!("{name}-shm")] {
        let path = session_db.with_file_name(file);
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error).with_context(|| format!("removing {}", path.display()));
            }
        }
    }
    Ok(())
}

/// How long one media download may run, and the bound on the HTTP call under
/// it. The default agent has no timeout, so without this a stalled CDN would
/// pin a blocking thread after the download future was dropped.
pub const MEDIA_DOWNLOAD_TIMEOUT: Duration = Duration::from_secs(120);

const HTTP_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// The library's HTTP client with its default buffers, plus timeouts.
fn http_client(call_timeout: Duration) -> UreqHttpClient {
    let agent: ureq::Agent = ureq::config::Config::builder()
        .input_buffer_size(16 * 1024)
        .output_buffer_size(16 * 1024)
        .max_idle_connections(3)
        .max_idle_connections_per_host(2)
        .timeout_connect(Some(HTTP_CONNECT_TIMEOUT))
        .timeout_global(Some(call_timeout))
        .build()
        .into();
    UreqHttpClient::with_agent(agent)
}

/// Feeds the client's events to the bridge. Runs inline on the client's
/// dispatch path, so nothing here may wait: connection events go to their own
/// unbounded channel, which carries only a handful and is never dropped, and
/// messages go through the [`InboundGate`].
struct BridgeEvents {
    conn_tx: mpsc::UnboundedSender<ConnEvent>,
    gate: Arc<InboundGate>,
    /// The client these come from, set before it runs. Weak, because the
    /// client owns this handler.
    client: Arc<OnceLock<Weak<Client>>>,
}

impl BridgeEvents {
    fn account(&self) -> OwnAccount {
        let client = self.client.get().and_then(Weak::upgrade);
        client.map_or_else(OwnAccount::default, |client| OwnAccount::of(&client))
    }
}

impl EventHandler for BridgeEvents {
    fn handle_event(&self, event: Arc<Event>) {
        if let Event::Messages(batch) = &*event {
            let account = self.account();
            for message in batch.iter() {
                match inbound_from(message, &account) {
                    Some(inbound) => self.gate.admit(inbound),
                    None => {
                        if let Some((inbound, kind)) = unhandled_from(message) {
                            self.gate.watch_only(&inbound, kind);
                        }
                    }
                }
            }
            return;
        }
        match convert_event(&event) {
            Conversion::Messages(_) => {}
            Conversion::Conn(conn) => {
                let _ = self.conn_tx.send(conn);
            }
            Conversion::Ignored => {}
        }
    }
}

/// Build the bot over `session_db` and spawn it. `skip_history_sync` keeps
/// startup cheap; QR/pairing events flow to `conn_tx`, inbound messages to
/// `gate`. The returned [`Connection`] must stay alive for the bot to keep
/// running.
pub async fn connect(
    session_db: &Path,
    conn_tx: mpsc::UnboundedSender<ConnEvent>,
    gate: Arc<InboundGate>,
) -> Result<Connection> {
    let url = session_db
        .to_str()
        .with_context(|| format!("session.db path is not UTF-8: {}", session_db.display()))?;
    let store = SqliteStore::new(url).await?;
    let own_client = Arc::new(OnceLock::new());
    let bot = Bot::builder()
        .with_backend(store)
        .with_http_client(http_client(MEDIA_DOWNLOAD_TIMEOUT))
        .skip_history_sync()
        .with_event_handler(BridgeEvents {
            conn_tx,
            gate,
            client: own_client.clone(),
        })
        .build()
        .await?;
    let _ = own_client.set(Arc::downgrade(&bot.client()));
    let handle = bot.spawn();
    let client = handle.client();
    Ok(Connection { handle, client })
}

/// Classify a library send error. Only a refusal that names this request
/// counts as [`SendFailureKind::Rejected`].
fn classify_send_error(error: &SendError) -> SendFailureKind {
    if matches!(error, SendError::NotLoggedIn) || error.is_transport_unavailable() {
        return SendFailureKind::Unavailable;
    }
    if error.is_timeout() {
        return SendFailureKind::Unknown;
    }
    if matches!(error, SendError::InvalidRequest(_)) {
        return SendFailureKind::Rejected;
    }
    error
        .server_rejection()
        .map_or(SendFailureKind::Unknown, |rejection| {
            rejection_kind(rejection.code, rejection.error_type, rejection.backoff)
        })
}

/// A 4xx refuses the request, except for session (401), timeout (408), and
/// throttling (429) codes, and anything the server asks to be retried.
fn rejection_kind(code: u16, error_type: Option<&str>, backoff: Option<u32>) -> SendFailureKind {
    let refused = (400..500).contains(&code)
        && !matches!(code, 401 | 408 | 429)
        && error_type != Some("wait")
        && backoff.is_none();
    if refused {
        SendFailureKind::Rejected
    } else {
        SendFailureKind::Unknown
    }
}

/// Send text through a client, classifying any failure. Fails at once while
/// the client is down rather than waiting inside the send for a reconnect.
pub async fn send_text_via(client: &Arc<Client>, chat: &ChatId, text: &str) -> Result<String> {
    if !client_usable(client) {
        return Err(
            SendFailure::new(SendFailureKind::Unavailable, "WhatsApp is not connected.").into(),
        );
    }
    let to: Jid = chat.0.parse().map_err(|error| {
        SendFailure::new(
            SendFailureKind::Rejected,
            format!("invalid chat jid {}: {error}", chat.0),
        )
    })?;
    let message = wa::Message {
        conversation: Some(text.to_owned()),
        ..Default::default()
    };
    match client.send_message(to, message).await {
        Ok(sent) => Ok(sent.message_id),
        Err(error) => {
            Err(SendFailure::new(classify_send_error(&error), format!("{error:#}")).into())
        }
    }
}

/// Whether a send could go out through this client right now.
pub fn client_usable(client: &Client) -> bool {
    client.is_connected() && client.is_logged_in()
}

/// The library's mapping for either side of a LID/phone pair. `Ok(None)` means
/// the library has no entry; an error means it could not say.
pub async fn lid_mapping_via(client: &Client, jid: &str) -> Result<Option<LidMapping>> {
    let parsed: Jid = jid
        .parse()
        .map_err(|error| anyhow::anyhow!("invalid jid {jid}: {error}"))?;
    let entry = client
        .get_lid_pn_entry(&parsed)
        .await
        .context("reading the library's LID mapping")?;
    Ok(entry.map(|entry| LidMapping {
        lid: entry.lid.to_string(),
        phone: entry.phone_number.to_string(),
    }))
}

/// A real client over a real store at `session_db`, built but never run, so
/// nothing connects. Building spawns the library's load of the store's LID
/// mapping into its cache; this returns only after that load has finished.
/// Left to run whenever it is scheduled, the load can read the store before a
/// newer mapping for a number is written and apply it after, and when both
/// mappings carry the same second the stale one becomes the number's LID.
#[cfg(test)]
pub(crate) async fn offline_bot(session_db: &Path) -> (Bot, Arc<Client>) {
    let started = Arc::new(std::sync::Mutex::new(Some(Vec::new())));
    let store = SqliteStore::new(session_db.to_str().unwrap())
        .await
        .unwrap();
    let bot = Bot::builder()
        .with_backend(store)
        .with_runtime(StartupTasks(started.clone()))
        .skip_history_sync()
        .build()
        .await
        .unwrap();
    let mut tasks = started.lock().unwrap().take().unwrap();
    // The cache load, then the background saver, which runs until shutdown.
    assert_eq!(tasks.len(), 2, "the library's startup tasks changed");
    tasks.swap_remove(0).await.unwrap();
    let client = bot.client();
    (bot, client)
}

/// Tokio, keeping a handle to each task spawned while the slot is `Some`.
#[cfg(test)]
struct StartupTasks(Arc<std::sync::Mutex<Option<Vec<tokio::task::JoinHandle<()>>>>>);

#[cfg(test)]
impl whatsapp_rust::Runtime for StartupTasks {
    fn spawn(
        &self,
        future: std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'static>>,
    ) -> whatsapp_rust::wacore::runtime::AbortHandle {
        let task = tokio::spawn(future);
        let abort = task.abort_handle();
        if let Some(tasks) = self.0.lock().unwrap().as_mut() {
            tasks.push(task);
        }
        whatsapp_rust::wacore::runtime::AbortHandle::new(move || abort.abort())
    }

    fn sleep(&self, duration: Duration) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        whatsapp_rust::Runtime::sleep(&whatsapp_rust::TokioRuntime, duration)
    }

    fn spawn_blocking(
        &self,
        f: Box<dyn FnOnce() + Send + 'static>,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send>> {
        whatsapp_rust::Runtime::spawn_blocking(&whatsapp_rust::TokioRuntime, f)
    }

    fn yield_now(&self) -> Option<std::pin::Pin<Box<dyn Future<Output = ()> + Send>>> {
        None
    }
}

/// Stops a [`LimitedFile`] once the download that owns it is abandoned.
struct HaltOnDrop(Arc<AtomicBool>);

impl Drop for HaltOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// The file a download streams into. The library writes from a blocking thread
/// that outlives a cancelled future, so this refuses further bytes once halted,
/// and past `max_bytes` so an oversized body stops at the cap. A refused write
/// also fails the library's next-host retry, which starts by truncating.
struct LimitedFile {
    file: std::fs::File,
    written: u64,
    max_bytes: u64,
    halted: Arc<AtomicBool>,
}

impl LimitedFile {
    fn check(&self, incoming: usize) -> std::io::Result<()> {
        if self.halted.load(Ordering::Acquire) {
            return Err(std::io::Error::other("media download was abandoned"));
        }
        if self.written.saturating_add(incoming as u64) > self.max_bytes {
            self.halted.store(true, Ordering::Release);
            return Err(std::io::Error::other("media is over the size limit"));
        }
        Ok(())
    }
}

impl std::io::Write for LimitedFile {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.check(buf.len())?;
        let written = self.file.write(buf)?;
        self.written += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

impl std::io::Seek for LimitedFile {
    fn seek(&mut self, position: std::io::SeekFrom) -> std::io::Result<u64> {
        self.file.seek(position)
    }
}

impl DownloadWriter for LimitedFile {
    fn truncate(&mut self, len: u64) -> std::io::Result<()> {
        self.file.set_len(len)?;
        self.written = len;
        self.check(0)
    }
}

/// Stream `media` into `to`, stopping at `max_bytes`. Dropping this future
/// halts the blocking write behind it.
pub async fn download_via(
    client: &Client,
    media: &MediaRef,
    to: &Path,
    max_bytes: u64,
) -> Result<u64> {
    let downloadable = media
        .downloadable()
        .with_context(|| format!("message has no {:?} media to download", media.kind()))?;
    let file = std::fs::File::create(to).with_context(|| format!("creating {}", to.display()))?;
    let halted = Arc::new(AtomicBool::new(false));
    let _halt = HaltOnDrop(halted.clone());
    let writer = LimitedFile {
        file,
        written: 0,
        max_bytes,
        halted,
    };
    let writer = client.download_to_writer(downloadable, writer).await?;
    let bytes = writer
        .file
        .metadata()
        .with_context(|| format!("statting {}", to.display()))?
        .len();
    if bytes == 0 {
        bail!("download of {:?} media wrote no bytes", media.kind());
    }
    Ok(bytes)
}

/// The live sink over `whatsapp_rust::Client`.
pub struct WaClient {
    client: Arc<Client>,
}

impl WaClient {
    pub fn new(client: Arc<Client>) -> Self {
        Self { client }
    }
}

impl Sink for WaClient {
    async fn send_text(&self, chat: &ChatId, text: &str) -> Result<String> {
        send_text_via(&self.client, chat, text).await
    }
}

impl WaSink for WaClient {
    async fn lid_mapping(&self, jid: &str) -> Result<Option<LidMapping>> {
        lid_mapping_via(&self.client, jid).await
    }

    async fn download(&self, media: &MediaRef, to: &Path) -> Result<u64> {
        download_via(&self.client, media, to, u64::MAX).await
    }
}

/// One LID/phone pair as the WhatsApp library holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LidMapping {
    /// The LID user part.
    pub lid: String,
    /// The phone number user part.
    pub phone: String,
}

/// What the WhatsApp side needs of its client beyond sending: attachments and
/// the library's identity mapping.
pub trait WaSink: Sink {
    /// The library's LID/phone mapping for a `lid` or phone jid. `Ok(None)`
    /// means it has no entry; an error means it could not answer, which must
    /// never be read as the absence of a contradiction.
    fn lid_mapping(
        &self,
        _jid: &str,
    ) -> impl std::future::Future<Output = Result<Option<LidMapping>>> + Send {
        async { Ok(None) }
    }
    /// Stream `media` into `to`; returns bytes written.
    fn download(
        &self,
        media: &MediaRef,
        to: &Path,
    ) -> impl std::future::Future<Output = Result<u64>> + Send;
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    use whatsapp_rust::buffa;
    use whatsapp_rust::types::events::{
        ClientOutdated, ConnectFailureReason, Connected, OfflineSyncCompleted, StreamReplaced,
        TempBanReason,
    };
    use whatsapp_rust::types::message::MessageSource;

    fn jid(s: &str) -> Jid {
        s.parse().unwrap()
    }

    fn message_info() -> MessageInfo {
        MessageInfo {
            source: MessageSource {
                chat: jid("12036300001@g.us"),
                sender: jid("5511987654321@s.whatsapp.net"),
                is_from_me: false,
                is_group: true,
                sender_alt: Some(jid("12345678901234@lid")),
                ..Default::default()
            },
            id: "3EB0FAKE".to_string(),
            push_name: "Alex".to_string(),
            timestamp: Utc.with_ymd_and_hms(2026, 9, 7, 12, 34, 56).unwrap(),
            ..Default::default()
        }
    }

    fn as_inbound(message: wa::Message) -> InboundMessage {
        InboundMessage::builder()
            .message(Arc::new(message))
            .info(Arc::new(message_info()))
            .build()
    }

    #[test]
    fn conn_event_converts_pairing_payloads() {
        let qr = Event::PairingQrCode(
            PairingQrCode::builder()
                .code("ref,noise,identity,adv,web".to_string())
                .timeout(Duration::from_secs(60))
                .build(),
        );
        let Conversion::Conn(ConnEvent::PairingQrCode { code, timeout }) = convert_event(&qr)
        else {
            panic!("expected a pairing QR event, got {:?}", convert_event(&qr));
        };
        assert_eq!(code, "ref,noise,identity,adv,web");
        assert_eq!(timeout, Duration::from_secs(60));

        let exhausted = Event::PairingQrCodesExhausted(
            PairingQrCodesExhausted::builder()
                .disconnected(true)
                .build(),
        );
        let Conversion::Conn(ConnEvent::PairingQrCodesExhausted { disconnected }) =
            convert_event(&exhausted)
        else {
            panic!("expected exhausted event");
        };
        assert!(disconnected);

        let connected = Event::Connected(Connected::builder().build());
        assert!(matches!(
            convert_event(&connected),
            Conversion::Conn(ConnEvent::Connected)
        ));

        let replaced = Event::StreamReplaced(StreamReplaced::builder().build());
        assert!(matches!(
            convert_event(&replaced),
            Conversion::Conn(ConnEvent::StreamReplaced)
        ));
    }

    #[test]
    fn the_offline_flag_survives_conversion() {
        let body = || wa::Message {
            conversation: Some("hello".to_string()),
            ..Default::default()
        };
        assert!(
            !inbound_from(&as_inbound(body()), &OwnAccount::default())
                .unwrap()
                .is_offline
        );
        let offline = InboundMessage::builder()
            .message(Arc::new(body()))
            .info(Arc::new(MessageInfo {
                is_offline: true,
                ..message_info()
            }))
            .build();
        assert!(
            inbound_from(&offline, &OwnAccount::default())
                .unwrap()
                .is_offline
        );
    }

    #[test]
    fn content_the_bridge_does_not_extract_is_described_for_the_view() {
        let location = wa::Message {
            location_message: buffa::MessageField::some(Default::default()),
            ..Default::default()
        };
        let (inbound, kind) = unhandled_from(&as_inbound(location)).expect("a location");
        assert_eq!(kind, "location");
        assert_eq!(inbound.id, "3EB0FAKE");
        assert!(inbound.text.is_empty() && inbound.media.is_none());

        let protocol = wa::Message {
            protocol_message: buffa::MessageField::some(Default::default()),
            ..Default::default()
        };
        assert!(unhandled_from(&as_inbound(protocol)).is_none());
        let keys = wa::Message {
            sender_key_distribution_message: buffa::MessageField::some(Default::default()),
            ..Default::default()
        };
        assert!(unhandled_from(&as_inbound(keys)).is_none());
    }

    #[test]
    fn conn_event_converts_failures_with_details() {
        let ban = Event::TemporaryBan(
            TemporaryBan::builder()
                .code(TempBanReason::SentToTooManyPeople)
                .expire(chrono::Duration::seconds(3600))
                .message("slow down".to_string())
                .build(),
        );
        let Conversion::Conn(ConnEvent::TemporaryBan { detail, expire }) = convert_event(&ban)
        else {
            panic!("expected a temporary ban event");
        };
        assert_eq!(detail, "slow down");
        assert_eq!(expire, Duration::from_secs(3600));

        let failure = Event::ConnectFailure(
            ConnectFailure::builder()
                .reason(ConnectFailureReason::ServiceUnavailable)
                .message("try later".to_string())
                .build(),
        );
        let Conversion::Conn(ConnEvent::ConnectFailure {
            reason,
            message,
            retryable,
        }) = convert_event(&failure)
        else {
            panic!("expected a connect failure event");
        };
        assert!(retryable, "the client retries a service outage itself");
        assert_eq!(
            reason,
            format!("{:?}", ConnectFailureReason::ServiceUnavailable)
        );
        assert_eq!(message.as_deref(), Some("try later"));

        let logged_out = Event::LoggedOut(
            LoggedOut::builder()
                .on_connect(true)
                .reason(ConnectFailureReason::LoggedOut)
                .build(),
        );
        let Conversion::Conn(ConnEvent::LoggedOut { on_connect, .. }) = convert_event(&logged_out)
        else {
            panic!("expected a logged out event");
        };
        assert!(on_connect);

        let outdated = Event::ClientOutdated(ClientOutdated::builder().build());
        assert!(matches!(
            convert_event(&outdated),
            Conversion::Conn(ConnEvent::ClientOutdated)
        ));
    }

    #[test]
    fn a_terminal_connect_failure_is_not_retryable() {
        let failure = Event::ConnectFailure(
            ConnectFailure::builder()
                .reason(ConnectFailureReason::BadUserAgent)
                .build(),
        );
        assert!(matches!(
            convert_event(&failure),
            Conversion::Conn(ConnEvent::ConnectFailure {
                retryable: false,
                ..
            })
        ));
    }

    #[test]
    fn a_self_push_name_update_converts() {
        let update = Event::SelfPushNameUpdated(
            SelfPushNameUpdated::builder()
                .from_server(true)
                .old_name(String::new())
                .new_name("Alex".to_string())
                .build(),
        );
        assert!(matches!(
            convert_event(&update),
            Conversion::Conn(ConnEvent::PushName { name }) if name == "Alex"
        ));
    }

    #[test]
    fn the_account_strips_the_device_and_treats_an_empty_name_as_unknown() {
        let pn = jid("5511987654321:12@s.whatsapp.net");
        assert_eq!(
            account_of(Some(&pn), "Alex"),
            Some(LinkedAccount {
                jid: "5511987654321@s.whatsapp.net".to_string(),
                push_name: Some("Alex".to_string()),
            })
        );
        assert_eq!(account_of(Some(&pn), "").unwrap().push_name, None);
        assert_eq!(account_of(None, "Alex"), None);
    }

    #[test]
    fn removing_a_session_takes_its_sidecars_and_nothing_else() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("session.db");
        for name in [
            "session.db",
            "session.db-wal",
            "session.db-shm",
            "settings.json",
        ] {
            std::fs::write(dir.path().join(name), b"x").unwrap();
        }
        remove_session(&db).unwrap();
        for name in ["session.db", "session.db-wal", "session.db-shm"] {
            assert!(!dir.path().join(name).exists(), "{name} must be gone");
        }
        assert!(dir.path().join("settings.json").exists());
        remove_session(&db).expect("removing an absent session is a no-op");
    }

    #[tokio::test]
    async fn a_removed_session_leaves_no_key_material_for_the_next_pairing() {
        use whatsapp_rust::store::traits::SignalStore;
        let live = tempfile::tempdir().unwrap();
        let store = SqliteStore::new(live.path().join("session.db").to_str().unwrap())
            .await
            .unwrap();
        store.put_identity("peer.0", [7; 32]).await.unwrap();
        // An open store keeps recent commits in the WAL: copy that on-disk
        // state, which is what a session left behind looks like.
        let left = tempfile::tempdir().unwrap();
        for name in ["session.db", "session.db-wal", "session.db-shm"] {
            std::fs::copy(live.path().join(name), left.path().join(name)).unwrap();
        }
        drop(store);
        assert!(
            std::fs::metadata(left.path().join("session.db-wal"))
                .unwrap()
                .len()
                > 0
        );

        let db = left.path().join("session.db");
        remove_session(&db).unwrap();
        for name in ["session.db", "session.db-wal", "session.db-shm"] {
            assert!(!left.path().join(name).exists(), "{name} must be gone");
        }
        let next = SqliteStore::new(db.to_str().unwrap()).await.unwrap();
        assert_eq!(next.load_identity("peer.0").await.unwrap(), None);
    }

    /// An offline client whose store maps 12345678901234 to 447700900123.
    async fn offline_client(dir: &Path) -> (Bot, Arc<Client>) {
        use whatsapp_rust::store::traits::LidPnMappingEntry;
        let (bot, client) = offline_bot(&dir.join("session.db")).await;
        client
            .persistence_manager()
            .backend()
            .put_lid_mapping(&LidPnMappingEntry {
                lid: "12345678901234".to_string(),
                phone_number: "447700900123".to_string(),
                created_at: 1,
                updated_at: 1,
                learning_source: "usync".to_string(),
            })
            .await
            .unwrap();
        (bot, client)
    }

    /// Lookups through a real client; everything else is unused.
    struct ClientLookups(Arc<Client>);

    impl Sink for ClientLookups {
        async fn send_text(&self, _chat: &ChatId, _text: &str) -> Result<String> {
            bail!("not used")
        }
    }

    impl WaSink for ClientLookups {
        async fn lid_mapping(&self, jid: &str) -> Result<Option<LidMapping>> {
            lid_mapping_via(&self.0, jid).await
        }

        async fn download(&self, _media: &MediaRef, _to: &Path) -> Result<u64> {
            bail!("not used")
        }
    }

    #[tokio::test]
    async fn a_lid_resolves_through_the_librarys_own_mapping() {
        let dir = tempfile::tempdir().unwrap();
        let (_bot, client) = offline_client(dir.path()).await;
        let sink = ClientLookups(client);
        assert_eq!(
            crate::route_in::confirmed_lid_phone(&sink, "12345678901234")
                .await
                .unwrap()
                .as_deref(),
            Some("447700900123")
        );
        assert_eq!(
            crate::route_in::confirmed_lid_phone(&sink, "99999999999999")
                .await
                .unwrap(),
            None,
            "unmapped stays unresolved"
        );
    }

    #[tokio::test]
    async fn a_superseded_lid_no_longer_resolves_to_the_number() {
        use whatsapp_rust::lid_pn_cache::LearningSource;
        let dir = tempfile::tempdir().unwrap();
        let (_bot, client) = offline_client(dir.path()).await;
        // offline_client seeded 12345678901234 -> 447700900123, the old owner.
        for source in [
            LearningSource::Usync,
            LearningSource::PeerLidMessage,
            LearningSource::PeerPnMessage,
        ] {
            client
                .add_lid_pn_mapping("77777777777777", "447700900123", source)
                .await
                .unwrap();
        }
        let forward = client
            .get_lid_pn_entry(&jid("447700900123@s.whatsapp.net"))
            .await
            .unwrap()
            .map(|entry| entry.lid.to_string());
        assert_eq!(forward.as_deref(), Some("77777777777777"));
        let sink = ClientLookups(client);
        assert_eq!(
            crate::route_in::confirmed_lid_phone(&sink, "12345678901234")
                .await
                .unwrap(),
            None,
            "a LID the number moved away from must not resolve to it"
        );
        assert_eq!(
            crate::route_in::confirmed_lid_phone(&sink, "77777777777777")
                .await
                .unwrap()
                .as_deref(),
            Some("447700900123")
        );
    }

    #[tokio::test]
    async fn a_superseded_lid_learned_through_the_cache_path_stays_unresolved() {
        use whatsapp_rust::lid_pn_cache::LearningSource;
        let dir = tempfile::tempdir().unwrap();
        let (_bot, client) = offline_client(dir.path()).await;
        let phone = "447700900123";
        client
            .add_lid_pn_mapping("40000000000001", phone, LearningSource::PeerLidMessage)
            .await
            .unwrap();
        client
            .add_lid_pn_mapping("40000000000002", phone, LearningSource::Usync)
            .await
            .unwrap();
        client
            .add_lid_pn_mapping("40000000000002", phone, LearningSource::PeerLidMessage)
            .await
            .unwrap();
        let sink = ClientLookups(client);
        assert_eq!(
            crate::route_in::confirmed_lid_phone(&sink, "40000000000001")
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            crate::route_in::confirmed_lid_phone(&sink, "40000000000002")
                .await
                .unwrap()
                .as_deref(),
            Some(phone)
        );
    }

    #[test]
    fn only_a_refusal_of_the_request_counts_as_rejected() {
        use whatsapp_rust::request::IqError;
        let classify = |error: SendError| classify_send_error(&error);
        let server = |code, error_type: Option<&str>, backoff| {
            SendError::Iq(IqError::ServerError {
                code,
                text: String::new(),
                error_type: error_type.map(ToString::to_string),
                backoff,
            })
        };
        assert_eq!(
            classify(SendError::InvalidRequest("bad jid".to_string())),
            SendFailureKind::Rejected
        );
        assert_eq!(classify(server(403, None, None)), SendFailureKind::Rejected);
        assert_eq!(
            classify(server(406, Some("cancel"), None)),
            SendFailureKind::Rejected
        );

        assert_eq!(
            classify(SendError::NotLoggedIn),
            SendFailureKind::Unavailable
        );
        assert_eq!(
            classify(SendError::Iq(IqError::NotConnected)),
            SendFailureKind::Unavailable
        );
        assert_eq!(
            classify(SendError::Iq(IqError::InternalChannelClosed)),
            SendFailureKind::Unavailable
        );
        assert_eq!(
            classify(SendError::Iq(IqError::Timeout)),
            SendFailureKind::Unknown
        );
        for transient in [
            server(401, None, None),
            server(408, None, None),
            server(429, None, None),
            server(500, None, None),
            server(503, None, None),
            server(403, Some("wait"), None),
            server(403, None, Some(30)),
        ] {
            assert_eq!(classify(transient), SendFailureKind::Unknown);
        }
        assert_eq!(
            classify(SendError::Internal(anyhow::anyhow!("encrypt failed"))),
            SendFailureKind::Unknown
        );
    }

    #[test]
    fn a_limited_file_stops_at_the_cap_and_after_a_halt() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().unwrap();
        let halted = Arc::new(AtomicBool::new(false));
        let mut file = LimitedFile {
            file: std::fs::File::create(dir.path().join("media")).unwrap(),
            written: 0,
            max_bytes: 10,
            halted: halted.clone(),
        };
        file.write_all(&[1; 10]).unwrap();
        assert!(file.write_all(&[1; 1]).is_err(), "over the cap");
        assert_eq!(
            std::fs::metadata(dir.path().join("media")).unwrap().len(),
            10
        );
        assert!(halted.load(Ordering::Acquire));
        assert!(
            DownloadWriter::truncate(&mut file, 0).is_err(),
            "the next host's attempt is refused before it fetches"
        );
    }

    #[test]
    fn dropping_a_download_halts_its_blocking_writer() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().unwrap();
        let halted = Arc::new(AtomicBool::new(false));
        let guard = HaltOnDrop(halted.clone());
        let mut file = LimitedFile {
            file: std::fs::File::create(dir.path().join("media")).unwrap(),
            written: 0,
            max_bytes: u64::MAX,
            halted,
        };
        file.write_all(b"before").unwrap();
        drop(guard);
        assert!(file.write_all(b"after").is_err());
    }

    /// The bound the blocking download thread relies on: a CDN that goes
    /// quiet mid-body must end the read. Loopback only.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_stalled_body_ends_at_the_http_timeout() {
        use whatsapp_rust::http::{HttpClient, HttpRequest};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let (done_tx, done_rx) = std::sync::mpsc::channel::<()>();
        let server = std::thread::spawn(move || {
            use std::io::{Read as _, Write as _};
            let (mut stream, _) = listener.accept().unwrap();
            let mut request = [0u8; 1024];
            let _ = stream.read(&mut request);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1000\r\n\r\npartial");
            let _ = stream.flush();
            // Hold the socket open, sending nothing more.
            let _ = done_rx.recv_timeout(Duration::from_secs(10));
        });
        let started = std::time::Instant::now();
        let read = tokio::task::spawn_blocking(move || {
            use std::io::Read as _;
            let client = http_client(Duration::from_millis(500));
            let mut response = client.execute_streaming(HttpRequest::get(url)).unwrap();
            let mut body = Vec::new();
            response.body.read_to_end(&mut body)
        })
        .await
        .unwrap();
        assert!(read.is_err(), "the stalled read must fail");
        let elapsed = started.elapsed();
        done_tx.send(()).unwrap();
        server.join().unwrap();
        assert!(elapsed < Duration::from_secs(5), "{elapsed:?}");
    }

    #[tokio::test]
    async fn a_full_queue_never_holds_back_connection_events() {
        use whatsapp_rust::types::events::{BatchOrigin, MessageBatch};
        let dir = tempfile::tempdir().unwrap();
        let mut store =
            crate::settings::SettingsStore::new(dir.path().join("settings.json")).unwrap();
        store.set_record("12036300001@g.us", true).unwrap();
        let seen = Arc::new(std::sync::Mutex::new(crate::discovery::ChatRegistry::new()));
        let (gate, mut queue) = InboundGate::new(seen.clone(), store.recorded());
        let gate = Arc::new(gate);
        let (conn_tx, mut conn_rx) = mpsc::unbounded_channel();
        let events = BridgeEvents {
            conn_tx,
            gate: gate.clone(),
            client: Arc::default(),
        };
        let burst = crate::inbound::INBOUND_QUEUE_MESSAGES + 25;
        for n in 0..burst {
            let mut info = message_info();
            info.id = format!("id-{n}");
            let inbound = InboundMessage::builder()
                .message(Arc::new(wa::Message {
                    conversation: Some("hello".to_string()),
                    ..Default::default()
                }))
                .info(Arc::new(info))
                .build();
            let batch = MessageBatch::builder()
                .messages(Arc::from(vec![inbound]))
                .origin(BatchOrigin::Live)
                .build();
            // Nothing reads the queue, as when the router is busy.
            events.handle_event(Arc::new(Event::Messages(batch)));
        }
        events.handle_event(Arc::new(Event::StreamReplaced(
            StreamReplaced::builder().build(),
        )));
        assert_eq!(conn_rx.recv().await, Some(ConnEvent::StreamReplaced));
        assert_eq!(gate.dropped(), 25, "overflow is dropped and counted");
        for n in 0..crate::inbound::INBOUND_QUEUE_MESSAGES {
            let queued = tokio::time::timeout(Duration::from_secs(5), queue.recv())
                .await
                .expect("a message is queued")
                .unwrap();
            assert_eq!(queued.id, format!("id-{n}"), "in order");
        }
    }

    /// The old store outliving its deletion must not disturb the new session.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_late_release_of_the_old_store_leaves_the_new_session_intact() {
        use whatsapp_rust::store::traits::SignalStore;
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("session.db");
        let old = SqliteStore::new(db.to_str().unwrap()).await.unwrap();
        old.put_identity("old.0", [1; 32]).await.unwrap();

        remove_session(&db).unwrap();
        let new = SqliteStore::new(db.to_str().unwrap()).await.unwrap();
        new.put_identity("new.0", [2; 32]).await.unwrap();
        drop(old);
        tokio::time::sleep(Duration::from_millis(500)).await;
        new.put_identity("new.1", [3; 32]).await.unwrap();

        // The on-disk state as a crash would leave it.
        let crash = tempfile::tempdir().unwrap();
        for name in ["session.db", "session.db-wal", "session.db-shm"] {
            let _ = std::fs::copy(dir.path().join(name), crash.path().join(name));
        }
        let reopened = SqliteStore::new(crash.path().join("session.db").to_str().unwrap())
            .await
            .unwrap();
        assert!(reopened.load_identity("new.0").await.unwrap().is_some());
        assert!(reopened.load_identity("new.1").await.unwrap().is_some());
        assert_eq!(reopened.load_identity("old.0").await.unwrap(), None);
    }

    #[test]
    fn ignores_events_the_bridge_does_not_act_on() {
        let receipt = Event::OfflineSyncCompleted(OfflineSyncCompleted::builder().count(0).build());
        assert!(matches!(convert_event(&receipt), Conversion::Ignored));
    }

    #[test]
    fn inbound_text_extracts_envelope_and_body() {
        let message = wa::Message {
            conversation: Some("hello there".to_string()),
            ..Default::default()
        };
        let inbound = inbound_from(&as_inbound(message), &OwnAccount::default())
            .expect("a text message converts");

        assert_eq!(inbound.id, "3EB0FAKE");
        assert_eq!(inbound.chat, ChatId("12036300001@g.us".to_string()));
        assert_eq!(inbound.sender, "5511987654321@s.whatsapp.net");
        assert_eq!(inbound.sender_alt.as_deref(), Some("12345678901234@lid"));
        assert_eq!(inbound.push_name, "Alex");
        assert_eq!(inbound.timestamp, "2026-09-07T12:34:56+00:00");
        assert_eq!(inbound.timestamp_unix, 1_788_784_496);
        assert!(!inbound.from_me);
        assert!(inbound.is_group);
        assert_eq!(inbound.kind, InboundKind::Text);
        assert_eq!(inbound.text, "hello there");
        assert!(inbound.media.is_none());
        assert!(inbound.quoted_id.is_none());
    }

    #[test]
    fn inbound_extended_text_and_quote_extract() {
        let message = wa::Message {
            extended_text_message: buffa::MessageField::some(wa::message::ExtendedTextMessage {
                text: Some("see this".to_string()),
                context_info: buffa::MessageField::some(wa::ContextInfo {
                    stanza_id: Some("QUOTED1".to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let inbound = inbound_from(&as_inbound(message), &OwnAccount::default())
            .expect("extended text converts");
        assert_eq!(inbound.kind, InboundKind::Text);
        assert_eq!(inbound.text, "see this");
        assert_eq!(inbound.quoted_id.unwrap().id, "QUOTED1");
    }

    /// Whether a quote stating this author and chat is one of our message, in
    /// a group or in a private chat with [`message_info`]'s sender.
    fn quotes_us(author: Option<&str>, chat: Option<&str>, group: bool) -> bool {
        let account = OwnAccount {
            phone: Some("15550001111:3@s.whatsapp.net".parse().unwrap()),
            lid: Some("99988877766655:3@lid".parse().unwrap()),
        };
        let message = wa::Message {
            extended_text_message: buffa::MessageField::some(wa::message::ExtendedTextMessage {
                text: Some("/agent 1".to_string()),
                context_info: buffa::MessageField::some(wa::ContextInfo {
                    stanza_id: Some("QUOTED1".to_string()),
                    participant: author.map(ToString::to_string),
                    remote_jid: chat.map(ToString::to_string),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut info = message_info();
        if !group {
            info.source.chat = info.source.sender.clone();
            info.source.is_group = false;
        }
        let inbound = InboundMessage::builder()
            .message(Arc::new(message))
            .info(Arc::new(info))
            .build();
        let quoted = inbound_from(&inbound, &account).unwrap().quoted_id;
        quoted.expect("a quote is kept either way").is_ours
    }

    #[test]
    fn a_quote_is_ours_only_if_it_names_this_account_and_chat() {
        const US: &str = "15550001111@s.whatsapp.net";
        for group in [true, false] {
            for author in [US, "15550001111:7@s.whatsapp.net", "99988877766655@lid"] {
                assert!(quotes_us(Some(author), None, group), "{author}");
            }
            for author in [
                None,
                Some(""),
                Some("not a jid"),
                Some("15550001111"),
                Some("447700900123@s.whatsapp.net"),
                // The same digits, but not the same kind of name.
                Some("15550001111@lid"),
                Some("99988877766655@s.whatsapp.net"),
            ] {
                assert!(!quotes_us(author, None, group), "{author:?}");
            }
            for elsewhere in ["12036399999@g.us", "status@broadcast", "?"] {
                assert!(!quotes_us(Some(US), Some(elsewhere), group), "{elsewhere}");
            }
        }
        assert!(quotes_us(Some(US), Some("12036300001@g.us"), true));
        for side in ["5511987654321@s.whatsapp.net", "12345678901234@lid", US] {
            assert!(quotes_us(Some(US), Some(side), false), "{side}");
            assert!(!quotes_us(Some(US), Some(side), true), "{side}");
        }
    }

    #[tokio::test]
    async fn quotes_are_checked_against_the_linked_account() {
        use whatsapp_rust::store::commands::DeviceCommand;
        let dir = tempfile::tempdir().unwrap();
        let (_bot, client) = offline_client(dir.path()).await;
        let seen = Arc::new(std::sync::Mutex::new(crate::discovery::ChatRegistry::new()));
        let (gate, _queue) = InboundGate::new(seen, Default::default());
        let events = BridgeEvents {
            conn_tx: mpsc::unbounded_channel().0,
            gate: Arc::new(gate),
            client: Arc::default(),
        };
        assert_eq!(events.account(), OwnAccount::default());
        events.client.set(Arc::downgrade(&client)).unwrap();
        assert_eq!(events.account(), OwnAccount::default(), "not linked yet");
        let store = client.persistence_manager();
        for (jid, lid) in [
            ("15550001111:3@s.whatsapp.net", false),
            ("999888777:3@lid", true),
        ] {
            assert!(!events.account().is(jid), "{jid}");
            let named = Some(jid.parse().unwrap());
            store
                .process_command(match lid {
                    true => DeviceCommand::SetLid(named),
                    false => DeviceCommand::SetId(named),
                })
                .await;
            assert!(events.account().is(jid), "{jid}");
        }
        assert!(!events.account().is("447700900123@s.whatsapp.net"));
    }

    /// What this library writes when it quotes, as WhatsApp Web does.
    #[test]
    fn an_ordinary_quote_names_its_author_in_every_kind_of_chat() {
        for chat in ["12036300001@g.us", "5511987654321@s.whatsapp.net"] {
            let chat: Jid = chat.parse().unwrap();
            let author: Jid = "15550001111:3@s.whatsapp.net".parse().unwrap();
            let context = whatsapp_rust::wacore::proto_helpers::build_quote_context_with_info(
                "QUOTED1",
                &author,
                &chat,
                &chat,
                &wa::Message::default(),
            );
            assert_eq!(context.participant.as_deref(), Some(&*author.to_string()));
            assert_eq!(context.remote_jid, None);
        }
    }

    #[test]
    fn inbound_image_extracts_media_descriptor() {
        let message = wa::Message {
            image_message: buffa::MessageField::some(wa::message::ImageMessage {
                mimetype: Some("image/jpeg".to_string()),
                caption: Some("a cat".to_string()),
                file_length: Some(123_456),
                ..Default::default()
            }),
            ..Default::default()
        };
        let inbound =
            inbound_from(&as_inbound(message), &OwnAccount::default()).expect("image converts");

        assert_eq!(inbound.kind, InboundKind::Image);
        assert!(
            inbound.text.is_empty(),
            "captions live in the media descriptor"
        );
        let media = inbound.media.expect("media descriptor present");
        assert_eq!(media.kind, MediaKind::Image);
        assert_eq!(media.mime.as_deref(), Some("image/jpeg"));
        assert_eq!(media.caption.as_deref(), Some("a cat"));
        assert_eq!(media.file_length, Some(123_456));
        assert!(media.download.downloadable().is_some());
    }

    #[test]
    fn inbound_audio_ptt_distinguishes_voice() {
        let voice = wa::Message {
            audio_message: buffa::MessageField::some(wa::message::AudioMessage {
                ptt: Some(true),
                mimetype: Some("audio/ogg; codecs=opus".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let inbound =
            inbound_from(&as_inbound(voice), &OwnAccount::default()).expect("voice note converts");
        assert_eq!(inbound.kind, InboundKind::Voice);
        assert_eq!(inbound.media.as_ref().unwrap().kind, MediaKind::Voice);

        let audio = wa::Message {
            audio_message: buffa::MessageField::some(wa::message::AudioMessage {
                mimetype: Some("audio/mpeg".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let inbound =
            inbound_from(&as_inbound(audio), &OwnAccount::default()).expect("audio converts");
        assert_eq!(inbound.kind, InboundKind::Audio);
    }

    #[test]
    fn inbound_document_extracts_file_name() {
        let message = wa::Message {
            document_message: buffa::MessageField::some(wa::message::DocumentMessage {
                mimetype: Some("application/pdf".to_string()),
                file_name: Some("report.pdf".to_string()),
                file_length: Some(9),
                ..Default::default()
            }),
            ..Default::default()
        };
        let inbound =
            inbound_from(&as_inbound(message), &OwnAccount::default()).expect("document converts");
        assert_eq!(inbound.kind, InboundKind::Document);
        let media = inbound.media.expect("media descriptor present");
        assert_eq!(media.file_name.as_deref(), Some("report.pdf"));
        assert!(media.download.downloadable().is_some());
    }

    #[test]
    fn inbound_reaction_extracts_emoji() {
        let message = wa::Message {
            reaction_message: buffa::MessageField::some(wa::message::ReactionMessage {
                text: Some("\u{1F44D}".to_string()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let inbound =
            inbound_from(&as_inbound(message), &OwnAccount::default()).expect("reaction converts");
        assert_eq!(inbound.kind, InboundKind::Reaction);
        assert_eq!(inbound.text, "\u{1F44D}");
    }

    #[test]
    fn inbound_skips_empty_and_wrapper_only_messages() {
        let empty = inbound_from(&as_inbound(wa::Message::default()), &OwnAccount::default());
        assert!(empty.is_none(), "an empty body must not convert");

        let wrapper = wa::Message {
            ephemeral_message: buffa::MessageField::some(wa::message::FutureProofMessage {
                message: buffa::MessageField::some(wa::Message {
                    conversation: Some("inside".to_string()),
                    ..Default::default()
                }),
            }),
            ..Default::default()
        };
        let inbound = inbound_from(&as_inbound(wrapper), &OwnAccount::default())
            .expect("wrapper must unwrap");
        assert_eq!(inbound.text, "inside");
    }
}
