//! A blocking client for the parts of the Telegram Bot API the bridge uses,
//! and a [`Poller`] that long-polls on its own thread.
//!
//! See <https://core.telegram.org/bots/api>.

use std::collections::BTreeSet;
use std::fmt;
use std::sync::mpsc as std_mpsc;
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};

/// Telegram's limit on [`Button::callback_data`], in bytes; at least one.
pub const CALLBACK_DATA_MAX_BYTES: usize = 64;

/// The most a long poll may ask for: the Bot API server caps it here.
pub const POLL_TIMEOUT_MAX: Duration = Duration::from_secs(50);

/// The Bot API server refuses longer tokens before looking at them.
const TOKEN_MAX_BYTES: usize = 80;

/// A bot token of plausible shape. It is a password that travels in the URL
/// path, so `Debug` and `Display` show only the bot's public id.
#[derive(Clone, PartialEq, Eq)]
pub struct BotToken(String);

impl BotToken {
    /// Check the `<bot id>:<secret>` shape, ignoring surrounding whitespace.
    /// What passes is safe to put in a URL path unescaped.
    pub fn parse(raw: &str) -> Result<Self, InvalidToken> {
        let raw = raw.trim();
        let (id, secret) = raw.split_once(':').ok_or(InvalidToken)?;
        let valid = raw.len() <= TOKEN_MAX_BYTES
            && !id.starts_with('0')
            && !id.is_empty()
            && id.bytes().all(|b| b.is_ascii_digit())
            && id.parse::<i64>().is_ok()
            && !secret.is_empty()
            && secret
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'));
        if valid {
            Ok(BotToken(raw.to_string()))
        } else {
            Err(InvalidToken)
        }
    }

    /// The bot's user id, the public half of the token.
    pub fn bot_id(&self) -> i64 {
        self.parts().0.parse().unwrap_or_default()
    }

    /// The token itself, for storing it.
    pub fn expose(&self) -> &str {
        &self.0
    }

    fn parts(&self) -> (&str, &str) {
        self.0.split_once(':').unwrap_or_default()
    }

    /// Remove the secret from text that came from outside this module.
    fn redact(&self, text: &str) -> String {
        text.replace(self.parts().1, "<redacted>")
    }
}

impl fmt::Display for BotToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:<redacted>", self.parts().0)
    }
}

impl fmt::Debug for BotToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "BotToken({self})")
    }
}

/// The text is not a bot token. It does not say what the text was.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidToken;

impl fmt::Display for InvalidToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("not a Telegram bot token; expected <number>:<letters, digits, - or _>")
    }
}

impl std::error::Error for InvalidToken {}

/// Why a call failed. No variant can contain the bot token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApiError {
    /// Telegram does not accept the token.
    Unauthorized,
    /// Another process polls with this token, or a webhook is set.
    Conflict(String),
    /// Too many requests; nothing was done. `retry_after` is how long
    /// Telegram asked to wait, when it said.
    RateLimited { retry_after: Option<Duration> },
    /// The group became a supergroup; use this chat id from now on.
    ChatMigrated { chat_id: i64 },
    /// Telegram refused this request, and repeating it will not change that.
    /// A 403 means the bot was blocked or removed from the chat.
    Refused { code: u16, description: String },
    /// A network failure, timeout, or server error. The request may still
    /// have been carried out, so repeating a send can duplicate it.
    Transport(String),
    /// Telegram reported success with a result this client cannot read. The
    /// request was carried out.
    InvalidResponse(String),
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ApiError::Unauthorized => f.write_str("Telegram does not accept the bot token"),
            ApiError::Conflict(detail) => write!(f, "Telegram polling conflict: {detail}"),
            ApiError::RateLimited {
                retry_after: Some(wait),
            } => write!(f, "Telegram rate limit; retry in {}s", wait.as_secs()),
            ApiError::RateLimited { retry_after: None } => f.write_str("Telegram rate limit"),
            ApiError::ChatMigrated { chat_id } => {
                write!(f, "the group became supergroup {chat_id}")
            }
            ApiError::Refused { code, description } => {
                write!(f, "Telegram refused the request ({code}): {description}")
            }
            ApiError::Transport(detail) => write!(f, "Telegram request failed: {detail}"),
            ApiError::InvalidResponse(detail) => {
                write!(f, "unreadable Telegram response: {detail}")
            }
        }
    }
}

impl std::error::Error for ApiError {}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct User {
    pub id: i64,
    pub is_bot: bool,
    pub first_name: String,
    pub last_name: Option<String>,
    /// Without the `@`.
    pub username: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChatKind {
    Private,
    Group,
    Supergroup,
    Channel,
    #[serde(other)]
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Chat {
    pub id: i64,
    #[serde(rename = "type")]
    pub kind: ChatKind,
    /// Absent for private chats.
    pub title: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(try_from = "Value")]
pub struct Message {
    pub message_id: i64,
    /// Unix time. Zero for a message the bot can no longer read, which only
    /// happens in [`CallbackQuery::message`].
    pub date: i64,
    pub chat: Chat,
    /// Absent for channel posts. A message sent on behalf of a chat, such as
    /// by an anonymous admin, carries a placeholder user here.
    pub from: Option<User>,
    pub text: Option<String>,
    /// The caption of attached media.
    pub caption: Option<String>,
    /// The id of the message this one replies to, if that is known to be one
    /// of this chat. What is written in a forum topic without replying to
    /// anything names the topic's first message.
    pub reply_to: Option<i64>,
    /// Whether it replies to anything, wherever that is.
    pub is_reply: bool,
    pub thread_id: Option<i64>,
    /// Whether it carries content other than `text` and `caption`.
    pub has_media: bool,
    /// The kind of that content; set exactly when `has_media` is.
    pub media: Option<MediaKind>,
    pub is_forwarded: bool,
    /// Whether an inline bot wrote it. `from` is the user who picked it.
    pub via_bot: bool,
    /// Whether it was sent as a chat: by an anonymous admin, as a channel, or
    /// by a linked channel. `from` is then a placeholder.
    pub has_sender_chat: bool,
    /// On the last message of a group that became this supergroup.
    pub migrate_to_chat_id: Option<i64>,
    /// On the first message of a supergroup that was this group.
    pub migrate_from_chat_id: Option<i64>,
}

impl Message {
    /// Whether the sender wrote this themselves, rather than passing on what
    /// someone else wrote or posting as a chat.
    pub fn is_senders_own(&self) -> bool {
        !self.is_forwarded && !self.via_bot && !self.has_sender_chat
    }
}

/// What a message carries besides text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MediaKind {
    Image,
    Video,
    Audio,
    Voice,
    Document,
    Sticker,
    Other,
}

impl MediaKind {
    /// The name chat logs use.
    pub fn as_str(self) -> &'static str {
        match self {
            MediaKind::Image => "image",
            MediaKind::Video => "video",
            MediaKind::Audio => "audio",
            MediaKind::Voice => "voice",
            MediaKind::Document => "document",
            MediaKind::Sticker => "sticker",
            MediaKind::Other => "other",
        }
    }
}

/// Fields of `Message` that hold content, and what they are; the first one
/// present decides. Service messages are not listed.
const MEDIA_FIELDS: &[(&str, MediaKind)] = &[
    // An animation also fills `document`.
    ("animation", MediaKind::Video),
    ("audio", MediaKind::Audio),
    ("document", MediaKind::Document),
    ("live_photo", MediaKind::Image),
    ("photo", MediaKind::Image),
    ("sticker", MediaKind::Sticker),
    ("video", MediaKind::Video),
    ("video_note", MediaKind::Video),
    ("voice", MediaKind::Voice),
    ("checklist", MediaKind::Other),
    ("contact", MediaKind::Other),
    ("dice", MediaKind::Other),
    ("game", MediaKind::Other),
    ("location", MediaKind::Other),
    ("paid_media", MediaKind::Other),
    ("poll", MediaKind::Other),
    ("rich_message", MediaKind::Other),
    ("story", MediaKind::Other),
    ("venue", MediaKind::Other),
    ("widget", MediaKind::Other),
];

impl TryFrom<Value> for Message {
    type Error = serde_json::Error;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        #[derive(Deserialize)]
        struct Reply {
            message_id: i64,
            chat: Chat,
        }
        #[derive(Deserialize)]
        struct Raw {
            message_id: i64,
            date: i64,
            chat: Chat,
            from: Option<User>,
            text: Option<String>,
            caption: Option<String>,
            reply_to_message: Option<Reply>,
            message_thread_id: Option<i64>,
            migrate_to_chat_id: Option<i64>,
            migrate_from_chat_id: Option<i64>,
        }
        let media = MEDIA_FIELDS
            .iter()
            .find(|(field, _)| value.get(field).is_some())
            .map(|(_, kind)| *kind);
        // Presence is enough, whatever the fields look like inside.
        let is_forwarded = value.get("forward_origin").is_some();
        let via_bot = value.get("via_bot").is_some();
        let has_sender_chat = value.get("sender_chat").is_some();
        // A reply to another chat's message or to a story. Its number means
        // something else there, so it must not be taken for one from here.
        let replies_elsewhere =
            value.get("external_reply").is_some() || value.get("reply_to_story").is_some();
        let is_reply = replies_elsewhere || value.get("reply_to_message").is_some();
        let raw: Raw = serde_json::from_value(value)?;
        let reply_to = raw
            .reply_to_message
            .filter(|reply| !replies_elsewhere && reply.chat.id == raw.chat.id)
            .map(|reply| reply.message_id);
        Ok(Message {
            message_id: raw.message_id,
            date: raw.date,
            chat: raw.chat,
            from: raw.from,
            text: raw.text,
            caption: raw.caption,
            reply_to,
            is_reply,
            thread_id: raw.message_thread_id,
            has_media: media.is_some(),
            media,
            is_forwarded,
            via_bot,
            has_sender_chat,
            migrate_to_chat_id: raw.migrate_to_chat_id,
            migrate_from_chat_id: raw.migrate_from_chat_id,
        })
    }
}

/// A press of an inline keyboard button.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CallbackQuery {
    /// For [`ApiClient::answer_callback_query`].
    pub id: String,
    pub from: User,
    /// The message the button belongs to.
    pub message: Option<Message>,
    pub data: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Update {
    pub update_id: i64,
    pub kind: UpdateKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateKind {
    Message(Box<Message>),
    CallbackQuery(Box<CallbackQuery>),
    /// A type this client does not read, or one that did not parse. It still
    /// has to be confirmed like any other.
    Unsupported {
        reason: String,
    },
}

impl Update {
    /// `None` if there is no `update_id`, without which it cannot be handled.
    fn parse(mut value: Value) -> Option<Self> {
        fn read<T: DeserializeOwned>(
            field: &str,
            value: Value,
            wrap: fn(Box<T>) -> UpdateKind,
        ) -> UpdateKind {
            match serde_json::from_value(value) {
                Ok(parsed) => wrap(Box::new(parsed)),
                Err(error) => UpdateKind::Unsupported {
                    reason: format!("unreadable {field}: {error}"),
                },
            }
        }
        let update_id = value.get("update_id")?.as_i64()?;
        let mut take = |field: &str| value.get_mut(field).map(Value::take);
        let kind = if let Some(message) = take("message") {
            read("message", message, UpdateKind::Message)
        } else if let Some(query) = take("callback_query") {
            read("callback_query", query, UpdateKind::CallbackQuery)
        } else {
            UpdateKind::Unsupported {
                reason: "not a message or callback query".to_string(),
            }
        };
        Some(Update { update_id, kind })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Button {
    pub text: String,
    /// Comes back in [`CallbackQuery::data`]. Telegram refuses a message
    /// where it is empty or over [`CALLBACK_DATA_MAX_BYTES`].
    pub callback_data: String,
}

/// Rows of buttons under a message.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct InlineKeyboard {
    #[serde(rename = "inline_keyboard")]
    pub rows: Vec<Vec<Button>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BotCommand {
    /// Without the `/`: 1-32 lowercase letters, digits and underscores.
    pub command: String,
    /// 1-256 characters.
    pub description: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Html,
    Plain,
}

/// A message to send. Build one with [`html`](Self::html) or
/// [`plain`](Self::plain) and set the optional fields as needed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutgoingMessage {
    pub chat_id: i64,
    pub text: String,
    pub format: Format,
    /// The forum topic to post in.
    pub thread_id: Option<i64>,
    /// The message to reply to. If it is gone, the message is sent anyway.
    pub reply_to: Option<i64>,
    pub keyboard: Option<InlineKeyboard>,
}

impl OutgoingMessage {
    pub fn html(chat_id: i64, text: impl Into<String>) -> Self {
        OutgoingMessage {
            chat_id,
            text: text.into(),
            format: Format::Html,
            thread_id: None,
            reply_to: None,
            keyboard: None,
        }
    }

    pub fn plain(chat_id: i64, text: impl Into<String>) -> Self {
        OutgoingMessage {
            format: Format::Plain,
            ..Self::html(chat_id, text)
        }
    }
}

#[derive(Debug, Clone)]
pub struct ApiConfig {
    /// Scheme and host, without a trailing slash. Requests carry the token,
    /// so anything but loopback must be `https`.
    pub base_url: String,
    pub connect_timeout: Duration,
    /// Bound on a whole call. A long poll gets this on top of its own wait.
    pub call_timeout: Duration,
}

impl Default for ApiConfig {
    fn default() -> Self {
        ApiConfig {
            base_url: "https://api.telegram.org".to_string(),
            connect_timeout: Duration::from_secs(10),
            call_timeout: Duration::from_secs(30),
        }
    }
}

/// A Bot API client. Every method blocks for up to
/// [`ApiConfig::call_timeout`], so async code calls them through
/// `spawn_blocking`; for updates use a [`Poller`]. Clones share connections.
#[derive(Clone)]
pub struct ApiClient {
    agent: ureq::Agent,
    token: BotToken,
    config: ApiConfig,
}

impl fmt::Debug for ApiClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiClient")
            .field("token", &self.token)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl ApiClient {
    pub fn new(token: BotToken, config: ApiConfig) -> Self {
        let agent = ureq::config::Config::builder()
            .timeout_connect(Some(config.connect_timeout))
            // Errors carry their details in the body.
            .http_status_as_error(false)
            // The API does not redirect, and following one would hand the
            // request to another host.
            .max_redirects(0)
            .build()
            .into();
        ApiClient {
            agent,
            token,
            config,
        }
    }

    /// The bot's own account. A cheap way to check the token.
    pub fn get_me(&self) -> Result<User, ApiError> {
        self.call("getMe", &json!({}))
    }

    /// Wait up to `wait` ([`POLL_TIMEOUT_MAX`] at most) for messages and
    /// callback queries, oldest first.
    ///
    /// An `offset` confirms every update below it, and Telegram then forgets
    /// them. Without one this returns the earliest unconfirmed updates.
    pub fn get_updates(
        &self,
        offset: Option<i64>,
        wait: Duration,
    ) -> Result<Vec<Update>, ApiError> {
        let wait = wait.min(POLL_TIMEOUT_MAX);
        let mut params = json!({
            "timeout": wait.as_secs(),
            "allowed_updates": ["message", "callback_query"],
        });
        if let Some(offset) = offset {
            params["offset"] = offset.into();
        }
        let items: Vec<Value> =
            self.call_within("getUpdates", &params, wait + self.config.call_timeout)?;
        let received = items.len();
        let updates: Vec<Update> = items.into_iter().filter_map(Update::parse).collect();
        if updates.is_empty() && received > 0 {
            return Err(ApiError::InvalidResponse(
                "updates without an update_id".to_string(),
            ));
        }
        Ok(updates)
    }

    /// Send a message and return its id.
    pub fn send_message(&self, message: &OutgoingMessage) -> Result<i64, ApiError> {
        #[derive(Deserialize)]
        struct Sent {
            message_id: i64,
        }
        let mut params = json!({
            "chat_id": message.chat_id,
            "text": message.text,
            "link_preview_options": { "is_disabled": true },
        });
        if message.format == Format::Html {
            params["parse_mode"] = "HTML".into();
        }
        if let Some(thread_id) = message.thread_id {
            params["message_thread_id"] = thread_id.into();
        }
        if let Some(reply_to) = message.reply_to {
            params["reply_parameters"] = json!({
                "message_id": reply_to,
                "allow_sending_without_reply": true,
            });
        }
        if let Some(keyboard) = &message.keyboard {
            params["reply_markup"] = json!(keyboard);
        }
        self.call("sendMessage", &params)
            .map(|sent: Sent| sent.message_id)
    }

    /// Acknowledge a button press, which stops its progress indicator. `text`
    /// (200 characters at most) shows as a notification, or as a dialog the
    /// user has to dismiss if `alert` is set.
    pub fn answer_callback_query(
        &self,
        query_id: &str,
        text: Option<&str>,
        alert: bool,
    ) -> Result<(), ApiError> {
        let mut params = json!({ "callback_query_id": query_id, "show_alert": alert });
        if let Some(text) = text {
            params["text"] = text.into();
        }
        self.call("answerCallbackQuery", &params).map(drop::<Value>)
    }

    /// Replace the buttons of a sent message, or remove them with `None`.
    /// Telegram refuses a change that changes nothing.
    pub fn edit_message_reply_markup(
        &self,
        chat_id: i64,
        message_id: i64,
        keyboard: Option<&InlineKeyboard>,
    ) -> Result<(), ApiError> {
        let mut params = json!({ "chat_id": chat_id, "message_id": message_id });
        if let Some(keyboard) = keyboard {
            params["reply_markup"] = json!(keyboard);
        }
        self.call("editMessageReplyMarkup", &params)
            .map(drop::<Value>)
    }

    /// Set the command menu shown in every chat, 100 commands at most.
    pub fn set_my_commands(&self, commands: &[BotCommand]) -> Result<(), ApiError> {
        self.call("setMyCommands", &json!({ "commands": commands }))
            .map(drop::<Value>)
    }

    /// Remove any webhook, which would make [`get_updates`](Self::get_updates)
    /// fail. Updates waiting for it are kept.
    pub fn delete_webhook(&self) -> Result<(), ApiError> {
        self.call("deleteWebhook", &json!({ "drop_pending_updates": false }))
            .map(drop::<Value>)
    }

    fn call<T: DeserializeOwned>(&self, method: &str, params: &Value) -> Result<T, ApiError> {
        self.call_within(method, params, self.config.call_timeout)
    }

    fn call_within<T: DeserializeOwned>(
        &self,
        method: &str,
        params: &Value,
        timeout: Duration,
    ) -> Result<T, ApiError> {
        let url = format!("{}/bot{}/{method}", self.config.base_url, self.token.0);
        let exchange = || {
            let mut response = self
                .agent
                .post(url)
                .config()
                .timeout_global(Some(timeout))
                .build()
                .content_type("application/json")
                .send(params.to_string())?;
            let body = response.body_mut().read_to_vec()?;
            Ok((response.status().as_u16(), body))
        };
        let (status, body) = exchange()
            .map_err(|error| ApiError::Transport(self.token.redact(&describe(&error))))?;
        self.read_response(status, &body)
    }

    fn read_response<T: DeserializeOwned>(&self, status: u16, body: &[u8]) -> Result<T, ApiError> {
        #[derive(Deserialize, Default)]
        struct Parameters {
            migrate_to_chat_id: Option<i64>,
            retry_after: Option<u64>,
        }
        #[derive(Deserialize)]
        struct Envelope {
            ok: bool,
            result: Option<Value>,
            error_code: Option<u16>,
            description: Option<String>,
            parameters: Option<Parameters>,
        }
        // Telegram always answers in JSON. Anything else came from something
        // in between, whose 401 or 404 says nothing about the token.
        let Ok(envelope) = serde_json::from_slice::<Envelope>(body) else {
            return Err(ApiError::Transport(format!(
                "HTTP status {status} without a Bot API response"
            )));
        };
        if envelope.ok {
            return serde_json::from_value(envelope.result.unwrap_or_default())
                .map_err(|error| ApiError::InvalidResponse(self.token.redact(&error.to_string())));
        }
        let code = match status {
            200..300 => envelope.error_code.unwrap_or(status),
            _ => status,
        };
        let description = self.token.redact(
            &envelope
                .description
                .unwrap_or_else(|| "no reason given".into()),
        );
        let parameters = envelope.parameters.unwrap_or_default();
        if let Some(chat_id) = parameters.migrate_to_chat_id {
            return Err(ApiError::ChatMigrated { chat_id });
        }
        Err(match code {
            // Methods here are fixed, so "not found" can only be the token.
            401 | 404 => ApiError::Unauthorized,
            409 => ApiError::Conflict(description),
            429 => ApiError::RateLimited {
                retry_after: parameters.retry_after.map(Duration::from_secs),
            },
            408 => ApiError::Transport(format!("{code}: {description}")),
            400..500 => ApiError::Refused { code, description },
            _ => ApiError::Transport(format!("{code}: {description}")),
        })
    }
}

/// Describe a transport error without the variants that quote the URL.
fn describe(error: &ureq::Error) -> String {
    match error {
        ureq::Error::BadUri(_) | ureq::Error::Http(_) | ureq::Error::RequireHttpsOnly(_) => {
            "invalid request URL".to_string()
        }
        other => other.to_string(),
    }
}

#[derive(Debug, Clone)]
pub struct PollConfig {
    /// How long one poll waits for updates, from a second, below which it would
    /// spin, to [`POLL_TIMEOUT_MAX`].
    pub wait: Duration,
    /// Delay after a first failure. It doubles with each further one, up to
    /// `retry_max`; a longer wait asked for by Telegram takes precedence.
    pub retry_min: Duration,
    pub retry_max: Duration,
}

impl Default for PollConfig {
    fn default() -> Self {
        PollConfig {
            wait: POLL_TIMEOUT_MAX,
            retry_min: Duration::from_secs(1),
            retry_max: Duration::from_secs(60),
        }
    }
}

/// How many updates may wait in the channel. More just stay on the thread.
const UPDATE_QUEUE: usize = 16;

/// Long-polls on its own thread and hands updates over one at a time.
///
/// Delivery is at least once. The next poll, which is what makes Telegram
/// forget a batch, waits until every update of the batch is
/// [confirmed](Self::confirm). An update that never is holds up polling, and
/// is delivered again after a restart; so is one confirmed just before the
/// poller went away, so callers that cannot repeat work compare update ids.
///
/// Dropping the poller does not block. Its thread ends once the poll in
/// flight does, and what that poll returns stays unconfirmed. A new poller
/// can start meanwhile: Telegram ends the older of two polls.
#[derive(Debug)]
pub struct Poller {
    updates: mpsc::Receiver<Result<Update, ApiError>>,
    confirmed: std_mpsc::Sender<i64>,
    healthy: watch::Receiver<bool>,
}

impl Poller {
    /// Start polling. Fails only if the thread cannot be created.
    pub fn spawn(client: ApiClient, config: PollConfig) -> std::io::Result<Self> {
        let (update_tx, updates) = mpsc::channel(UPDATE_QUEUE);
        let (confirmed, confirmed_rx) = std_mpsc::channel();
        let (healthy_tx, healthy) = watch::channel(true);
        // Not `spawn_blocking`: a runtime waits for those on shutdown, which
        // here would take as long as the poll in flight.
        std::thread::Builder::new()
            .name("telegram-poll".to_string())
            .spawn(move || poll(&client, &config, &update_tx, &confirmed_rx, &healthy_tx))?;
        Ok(Poller {
            updates,
            confirmed,
            healthy,
        })
    }

    /// Whether the latest poll succeeded, one without updates included. It
    /// turns false before [`recv`](Self::recv) returns the failure.
    pub fn healthy(&self) -> watch::Receiver<bool> {
        self.healthy.clone()
    }

    /// The next update, or a failed poll. Failures are retried after a delay,
    /// except [`ApiError::Unauthorized`], after which this returns `None`.
    /// Cancel safe.
    pub async fn recv(&mut self) -> Option<Result<Update, ApiError>> {
        self.updates.recv().await
    }

    /// Mark one update as handled. It does not cover earlier updates.
    pub fn confirm(&self, update_id: i64) {
        // The thread may have ended after an `Unauthorized`.
        let _ = self.confirmed.send(update_id);
    }
}

/// The poller thread. Every wait ends when the [`Poller`] is dropped, which
/// closes both channels.
fn poll(
    client: &ApiClient,
    config: &PollConfig,
    updates: &mpsc::Sender<Result<Update, ApiError>>,
    confirmed: &std_mpsc::Receiver<i64>,
    healthy: &watch::Sender<bool>,
) {
    let set_healthy = |now: bool| {
        healthy.send_if_modified(|was| std::mem::replace(was, now) != now);
    };
    let wait = config.wait.max(Duration::from_secs(1));
    let mut offset = None;
    let mut backoff = config.retry_min;
    while !updates.is_closed() {
        let batch = match client.get_updates(offset, wait) {
            Ok(batch) => batch,
            Err(error) => {
                let mut delay = backoff;
                if let ApiError::RateLimited {
                    retry_after: Some(wait),
                } = &error
                {
                    delay = delay.max(*wait);
                }
                let fatal = error == ApiError::Unauthorized;
                set_healthy(false);
                if updates.blocking_send(Err(error)).is_err() || fatal {
                    return;
                }
                // Nothing is outstanding here, so a confirmation is surplus
                // and must not shorten the wait. Measured by elapsed time,
                // since adding a delay chosen by the server to an `Instant`
                // could overflow.
                let failed_at = Instant::now();
                loop {
                    match confirmed.recv_timeout(delay.saturating_sub(failed_at.elapsed())) {
                        Ok(_) => {}
                        Err(std_mpsc::RecvTimeoutError::Timeout) => break,
                        Err(std_mpsc::RecvTimeoutError::Disconnected) => return,
                    }
                }
                backoff = (backoff * 2).min(config.retry_max);
                continue;
            }
        };
        set_healthy(true);
        backoff = config.retry_min;
        // The offset has done its work once a poll succeeds. Keeping it would
        // skip updates after a quiet week, when Telegram restarts the ids
        // from a random number.
        offset = batch.iter().map(|update| update.update_id + 1).max();
        let mut outstanding: BTreeSet<i64> = batch.iter().map(|update| update.update_id).collect();
        for update in batch {
            if updates.blocking_send(Ok(update)).is_err() {
                return;
            }
        }
        while !outstanding.is_empty() {
            match confirmed.recv() {
                Ok(update_id) => outstanding.remove(&update_id),
                Err(_) => return,
            };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};

    const TOKEN: &str = "123456:TEST-secret_part";
    const SECRET: &str = "TEST-secret_part";
    const PATIENCE: Duration = Duration::from_secs(5);

    enum Reply {
        Json(u16, Value),
        Raw(String),
        /// Keep the connection open without answering.
        Hang,
    }

    /// Answers one request per reply, in order, then stops listening.
    struct FakeServer {
        base_url: String,
        requests: std_mpsc::Receiver<(String, Value)>,
    }

    impl FakeServer {
        fn new(replies: Vec<Reply>) -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let base_url = format!("http://{}", listener.local_addr().unwrap());
            let (tx, requests) = std_mpsc::channel();
            std::thread::spawn(move || {
                let mut held = Vec::new();
                for reply in replies {
                    let (mut stream, _) = listener.accept().unwrap();
                    let request = read_request(&mut stream);
                    let raw = match reply {
                        Reply::Json(status, body) => http(status, "", &body.to_string()),
                        Reply::Raw(raw) => raw,
                        Reply::Hang => {
                            held.push(stream);
                            let _ = tx.send(request);
                            continue;
                        }
                    };
                    stream.write_all(raw.as_bytes()).unwrap();
                    let _ = tx.send(request);
                }
                // Hold hung connections until the test drops its receiver.
                while !held.is_empty() && tx.send((String::new(), Value::Null)).is_ok() {
                    std::thread::sleep(Duration::from_millis(10));
                }
            });
            FakeServer { base_url, requests }
        }

        fn client(&self) -> ApiClient {
            client(&self.base_url)
        }

        fn request(&self) -> (String, Value) {
            self.requests.recv_timeout(PATIENCE).unwrap()
        }
    }

    fn http(status: u16, headers: &str, body: &str) -> String {
        format!(
            "HTTP/1.1 {status} X\r\nConnection: close\r\nContent-Length: {}\r\n{headers}\r\n{body}",
            body.len()
        )
    }

    fn read_request(stream: &mut TcpStream) -> (String, Value) {
        let mut data = Vec::new();
        let mut buffer = [0; 4096];
        loop {
            let text = String::from_utf8_lossy(&data);
            if let Some((head, body)) = text.split_once("\r\n\r\n") {
                let length = head
                    .lines()
                    .filter_map(|line| line.split_once(':'))
                    .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                    .map_or(0, |(_, value)| value.trim().parse().unwrap());
                if body.len() >= length {
                    let path = head.split(' ').nth(1).unwrap().to_string();
                    return (path, serde_json::from_str(body).unwrap());
                }
            }
            let read = stream.read(&mut buffer).unwrap();
            assert!(read > 0, "request cut short");
            data.extend_from_slice(&buffer[..read]);
        }
    }

    fn client(base_url: &str) -> ApiClient {
        ApiClient::new(
            BotToken::parse(TOKEN).unwrap(),
            ApiConfig {
                base_url: base_url.to_string(),
                connect_timeout: Duration::from_secs(2),
                call_timeout: Duration::from_secs(5),
            },
        )
    }

    fn ok(result: Value) -> Reply {
        Reply::Json(200, json!({ "ok": true, "result": result }))
    }

    fn failed(code: u16, description: &str, parameters: Value) -> Reply {
        Reply::Json(
            code,
            json!({
                "ok": false,
                "error_code": code,
                "description": description,
                "parameters": parameters,
            }),
        )
    }

    /// The error of one `getMe` answered with `reply`.
    fn error_of(reply: Reply) -> ApiError {
        let error = FakeServer::new(vec![reply]).client().get_me().unwrap_err();
        assert_no_secret(&error);
        error
    }

    fn assert_no_secret(value: &(impl fmt::Debug + fmt::Display)) {
        for text in [
            value.to_string(),
            format!("{value:?}"),
            format!("{value:#?}"),
        ] {
            assert!(!text.contains(SECRET), "{text}");
        }
    }

    fn message(update_id: i64) -> Value {
        json!({
            "update_id": update_id,
            "message": {
                "message_id": 7,
                "date": 1_700_000_000,
                "chat": { "id": -1_001_234_567_890_i64, "type": "supergroup", "title": "Ops" },
                "from": { "id": 5_000_000_000_i64, "is_bot": false, "first_name": "Ana" },
                "text": "hi",
            },
        })
    }

    #[test]
    fn tokens_are_validated_and_redacted() {
        let token = BotToken::parse(&format!(" {TOKEN}\n")).unwrap();
        assert_eq!(token.expose(), TOKEN);
        assert_eq!(token.bot_id(), 123_456);
        assert_eq!(token.to_string(), "123456:<redacted>");
        assert_no_secret(&token);
        let debug = format!("{:?}", client("http://127.0.0.1:1"));
        assert!(!debug.contains(SECRET), "{debug}");

        let long = format!("1:{}", "a".repeat(TOKEN_MAX_BYTES));
        for bad in [
            "",
            "123456",
            ":abc",
            "123456:",
            "0123:abc",
            "-1:abc",
            "12a:abc",
            "99999999999999999999:abc",
            "1:a/b",
            "1:a?b",
            "1:a#b",
            "1:a%2f",
            "1:a b",
            "1:a:b",
            "1:a\r\nb",
            "1:\u{e9}",
            &long,
        ] {
            assert_eq!(BotToken::parse(bad), Err(InvalidToken), "{bad:?}");
        }
    }

    #[test]
    fn transport_errors_never_contain_the_token() {
        let closed = {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            format!("http://{}", listener.local_addr().unwrap())
        };
        for base_url in [
            closed.as_str(),
            "http://127.0.0.1:99999",
            "http://bad host",
            "nonsense://127.0.0.1",
            "",
        ] {
            let error = client(base_url).get_me().unwrap_err();
            assert!(matches!(error, ApiError::Transport(_)), "{error:?}");
            assert_no_secret(&error);
        }
        let token = BotToken::parse(TOKEN).unwrap();
        for error in [
            ureq::Error::BadUri(format!("/bot{TOKEN}/getMe")),
            ureq::Error::RequireHttpsOnly(format!("http://x/bot{TOKEN}/getMe")),
            ureq::Error::Other(format!("at /bot{TOKEN}/getMe").into()),
            std::io::Error::other(format!("at {SECRET}")).into(),
        ] {
            assert_no_secret(&token.redact(&describe(&error)));
        }
    }

    #[test]
    fn errors_are_classified() {
        let none = json!({});
        assert_eq!(
            error_of(failed(401, "Unauthorized", none.clone())),
            ApiError::Unauthorized
        );
        assert_eq!(
            error_of(failed(404, "Not Found", none.clone())),
            ApiError::Unauthorized
        );
        assert_eq!(
            error_of(failed(409, "Conflict: other", none.clone())),
            ApiError::Conflict("Conflict: other".to_string())
        );
        assert_eq!(
            error_of(failed(429, "Too Many", json!({ "retry_after": 7 }))),
            ApiError::RateLimited {
                retry_after: Some(Duration::from_secs(7))
            }
        );
        assert_eq!(
            error_of(failed(429, "Too Many", none.clone())),
            ApiError::RateLimited { retry_after: None }
        );
        assert_eq!(
            error_of(failed(
                400,
                "Bad Request: upgraded",
                json!({ "migrate_to_chat_id": -1_001_234_567_890_i64 })
            )),
            ApiError::ChatMigrated {
                chat_id: -1_001_234_567_890
            }
        );
        // A description that echoes the request is redacted too.
        assert_eq!(
            error_of(failed(403, &format!("blocked {TOKEN}"), none.clone())),
            ApiError::Refused {
                code: 403,
                description: "blocked 123456:<redacted>".to_string()
            }
        );
        for reply in [
            failed(500, "Internal", none.clone()),
            failed(408, "Timeout", none),
            Reply::Raw(http(502, "", "<html>Bad Gateway</html>")),
            // From a proxy, not from Telegram.
            Reply::Raw(http(404, "", "<html>Not Found</html>")),
            Reply::Raw(http(200, "", "<html>Log in</html>")),
            Reply::Raw("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\n{".to_string()),
            Reply::Raw(String::new()),
        ] {
            let error = error_of(reply);
            assert!(matches!(error, ApiError::Transport(_)), "{error:?}");
        }
        let error = error_of(ok(json!({ "id": "not a number" })));
        assert!(matches!(error, ApiError::InvalidResponse(_)), "{error:?}");
    }

    #[test]
    fn redirects_are_not_followed() {
        let target = FakeServer::new(vec![ok(json!({}))]);
        let location = format!("Location: {}/elsewhere\r\n", target.base_url);
        for status in [302, 307] {
            let error = error_of(Reply::Raw(http(status, &location, "")));
            assert!(matches!(error, ApiError::Transport(_)), "{error:?}");
        }
        assert!(target.requests.try_recv().is_err());
    }

    #[test]
    fn a_stalled_call_times_out() {
        let server = FakeServer::new(vec![Reply::Hang, Reply::Hang]);
        let mut client = server.client();
        client.config.call_timeout = Duration::from_millis(100);
        let started = Instant::now();
        for error in [
            client.get_me().unwrap_err(),
            client.get_updates(None, Duration::ZERO).unwrap_err(),
        ] {
            assert!(matches!(error, ApiError::Transport(_)), "{error:?}");
            assert_no_secret(&error);
        }
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn a_poll_may_outlast_the_call_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = client(&format!("http://{}", listener.local_addr().unwrap()));
        client.config.call_timeout = Duration::from_millis(100);
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            read_request(&mut stream);
            std::thread::sleep(Duration::from_millis(200));
            stream
                .write_all(http(200, "", r#"{"ok":true,"result":[]}"#).as_bytes())
                .unwrap();
        });
        assert_eq!(client.get_updates(None, Duration::from_secs(1)), Ok(vec![]));
        server.join().unwrap();
    }

    #[test]
    fn requests_carry_the_documented_parameters() {
        let server = FakeServer::new(vec![
            ok(json!({ "id": 123_456, "is_bot": true, "first_name": "B", "username": "b_bot" })),
            ok(json!([])),
            ok(json!({ "message_id": 9 })),
            ok(json!({ "message_id": 10 })),
            ok(json!(true)),
            ok(json!({ "message_id": 9 })),
            ok(json!(true)),
            ok(json!(true)),
        ]);
        let client = server.client();
        let path = |method: &str| format!("/bot{TOKEN}/{method}");
        let keyboard = InlineKeyboard {
            rows: vec![vec![Button {
                text: "Yes".to_string(),
                callback_data: "y".to_string(),
            }]],
        };

        assert_eq!(client.get_me().unwrap().username.as_deref(), Some("b_bot"));
        assert_eq!(server.request(), (path("getMe"), json!({})));

        client
            .get_updates(Some(5), Duration::from_secs(90))
            .unwrap();
        assert_eq!(
            server.request(),
            (
                path("getUpdates"),
                json!({
                    "offset": 5,
                    "timeout": 50,
                    "allowed_updates": ["message", "callback_query"],
                })
            )
        );

        let html = OutgoingMessage {
            thread_id: Some(3),
            reply_to: Some(4),
            keyboard: Some(keyboard),
            ..OutgoingMessage::html(-5, "<b>x</b>")
        };
        assert_eq!(client.send_message(&html), Ok(9));
        assert_eq!(
            server.request(),
            (
                path("sendMessage"),
                json!({
                    "chat_id": -5,
                    "text": "<b>x</b>",
                    "parse_mode": "HTML",
                    "link_preview_options": { "is_disabled": true },
                    "message_thread_id": 3,
                    "reply_parameters": { "message_id": 4, "allow_sending_without_reply": true },
                    "reply_markup": {
                        "inline_keyboard": [[{ "text": "Yes", "callback_data": "y" }]],
                    },
                })
            )
        );
        assert_eq!(
            client.send_message(&OutgoingMessage::plain(1, "<x")),
            Ok(10)
        );
        assert_eq!(
            server.request(),
            (
                path("sendMessage"),
                json!({
                    "chat_id": 1,
                    "text": "<x",
                    "link_preview_options": { "is_disabled": true },
                })
            )
        );

        client
            .answer_callback_query("q", Some("done"), false)
            .unwrap();
        assert_eq!(
            server.request(),
            (
                path("answerCallbackQuery"),
                json!({ "callback_query_id": "q", "show_alert": false, "text": "done" })
            )
        );
        client.edit_message_reply_markup(1, 9, None).unwrap();
        assert_eq!(
            server.request(),
            (
                path("editMessageReplyMarkup"),
                json!({ "chat_id": 1, "message_id": 9 })
            )
        );
        client
            .set_my_commands(&[BotCommand {
                command: "list".to_string(),
                description: "List sessions".to_string(),
            }])
            .unwrap();
        assert_eq!(
            server.request(),
            (
                path("setMyCommands"),
                json!({ "commands": [{ "command": "list", "description": "List sessions" }] })
            )
        );
        client.delete_webhook().unwrap();
        assert_eq!(
            server.request(),
            (
                path("deleteWebhook"),
                json!({ "drop_pending_updates": false })
            )
        );
    }

    #[test]
    fn updates_parse_one_by_one() {
        let mut photo = message(2);
        let fields = photo["message"].as_object_mut().unwrap();
        fields.remove("text");
        fields.insert("caption".to_string(), json!("look"));
        fields.insert("photo".to_string(), json!([]));
        fields.insert("forward_origin".to_string(), json!({ "type": "user" }));
        let quoted = json!({ "message_id": 6, "chat": fields["chat"] });
        fields.insert("reply_to_message".to_string(), quoted);
        fields.insert("message_thread_id".to_string(), json!(3));
        let user = json!({ "id": 1, "is_bot": false, "first_name": "A", "last_name": "B" });
        let server = FakeServer::new(vec![
            ok(json!([
                message(1),
                photo,
                { "update_id": 3, "message": { "message_id": "seven" } },
                { "update_id": 4, "poll": {} },
                { "no_id": true },
                {
                    "update_id": 5,
                    "callback_query": {
                        "id": "77",
                        "from": user,
                        // What Telegram sends for a message it no longer has.
                        "message": {
                            "message_id": 7, "date": 0, "chat": { "id": 1, "type": "private" },
                        },
                        "data": "y",
                    },
                },
                { "update_id": 6, "message": { "message_id": 8, "date": 1,
                    "chat": { "id": 1, "type": "new_kind" } } },
            ])),
            ok(json!([{ "no_id": true }])),
        ]);
        let client = server.client();
        let updates = client.get_updates(None, Duration::ZERO).unwrap();
        let ids: Vec<i64> = updates.iter().map(|update| update.update_id).collect();
        assert_eq!(ids, [1, 2, 3, 4, 5, 6]);

        let UpdateKind::Message(text) = &updates[0].kind else {
            panic!("{updates:?}");
        };
        assert_eq!(text.chat.id, -1_001_234_567_890);
        assert_eq!(text.chat.kind, ChatKind::Supergroup);
        assert_eq!(text.from.as_ref().unwrap().id, 5_000_000_000);
        assert_eq!(text.text.as_deref(), Some("hi"));
        assert!(!text.has_media && !text.is_forwarded && text.reply_to.is_none());

        let UpdateKind::Message(photo) = &updates[1].kind else {
            panic!("{updates:?}");
        };
        assert_eq!(photo.caption.as_deref(), Some("look"));
        assert!(photo.has_media && photo.is_forwarded);
        assert_eq!((photo.reply_to, photo.thread_id), (Some(6), Some(3)));

        assert!(matches!(updates[2].kind, UpdateKind::Unsupported { .. }));
        assert!(matches!(updates[3].kind, UpdateKind::Unsupported { .. }));
        let UpdateKind::CallbackQuery(query) = &updates[4].kind else {
            panic!("{updates:?}");
        };
        assert_eq!(
            (query.id.as_str(), query.data.as_deref()),
            ("77", Some("y"))
        );
        assert_eq!(query.message.as_ref().unwrap().message_id, 7);
        let UpdateKind::Message(other) = &updates[5].kind else {
            panic!("{updates:?}");
        };
        assert_eq!(other.chat.kind, ChatKind::Other);

        // Nothing here can be confirmed, so polling again would not help.
        let error = client.get_updates(None, Duration::ZERO).unwrap_err();
        assert!(matches!(error, ApiError::InvalidResponse(_)), "{error:?}");
    }

    fn quick() -> PollConfig {
        PollConfig {
            wait: Duration::from_secs(1),
            retry_min: Duration::from_millis(1),
            retry_max: Duration::from_millis(2),
        }
    }

    async fn next(poller: &mut Poller) -> Option<Result<Update, ApiError>> {
        tokio::time::timeout(PATIENCE, poller.recv()).await.unwrap()
    }

    #[tokio::test]
    async fn a_batch_is_confirmed_only_once_all_of_it_is_handled() {
        let server = FakeServer::new(vec![
            ok(json!([message(10), message(11)])),
            failed(500, "Internal", json!({})),
            ok(json!([])),
            Reply::Hang,
        ]);
        let mut poller = Poller::spawn(server.client(), quick()).unwrap();
        assert_eq!(next(&mut poller).await.unwrap().unwrap().update_id, 10);
        assert_eq!(next(&mut poller).await.unwrap().unwrap().update_id, 11);
        assert_eq!(server.request().1.get("offset"), None);

        // Confirming the later one does not cover the earlier.
        poller.confirm(11);
        assert!(
            server
                .requests
                .recv_timeout(Duration::from_millis(50))
                .is_err()
        );
        poller.confirm(10);
        assert_eq!(server.request().1["offset"], 12);

        // The failed poll may not have confirmed anything, so its offset is
        // repeated; after a success it is dropped.
        let error = next(&mut poller).await.unwrap().unwrap_err();
        assert!(matches!(error, ApiError::Transport(_)), "{error:?}");
        assert_eq!(server.request().1["offset"], 12);
        assert_eq!(server.request().1.get("offset"), None);
    }

    #[tokio::test]
    async fn an_unreadable_update_is_delivered_and_can_be_confirmed() {
        let server = FakeServer::new(vec![
            ok(json!([{ "update_id": 1, "message": 5 }])),
            Reply::Hang,
        ]);
        let mut poller = Poller::spawn(server.client(), quick()).unwrap();
        let update = next(&mut poller).await.unwrap().unwrap();
        assert!(matches!(update.kind, UpdateKind::Unsupported { .. }));
        poller.confirm(update.update_id);
        server.request();
        assert_eq!(server.request().1["offset"], 2);
    }

    #[test]
    fn message_origins_kinds_and_migrations_are_read() {
        let read = |field: &str, value: Value| -> Message {
            let mut message = message(1)["message"].take();
            message[field] = value;
            serde_json::from_value(message).unwrap()
        };
        assert!(read("text", json!("hi")).is_senders_own());
        // By presence: a shape this client does not know still counts.
        assert!(read("via_bot", json!(7)).via_bot);
        assert!(read("sender_chat", json!({})).has_sender_chat);
        for field in ["via_bot", "sender_chat", "forward_origin"] {
            assert!(!read(field, json!({})).is_senders_own(), "{field}");
        }
        for (field, kind) in [
            ("photo", "image"),
            ("video_note", "video"),
            ("audio", "audio"),
            ("voice", "voice"),
            ("document", "document"),
            ("sticker", "sticker"),
            ("poll", "other"),
        ] {
            let message = read(field, json!({}));
            assert!(message.has_media);
            assert_eq!(message.media.unwrap().as_str(), kind);
        }
        let mut gif = message(1)["message"].take();
        gif["document"] = json!({});
        gif["animation"] = json!({});
        let gif: Message = serde_json::from_value(gif).unwrap();
        assert_eq!(gif.media, Some(MediaKind::Video));
        assert_eq!(read("text", json!("hi")).media, None);
        let to = read("migrate_to_chat_id", json!(-1_001_i64));
        assert_eq!(to.migrate_to_chat_id, Some(-1_001));
        let from = read("migrate_from_chat_id", json!(-7));
        assert_eq!(from.migrate_from_chat_id, Some(-7));
    }

    #[tokio::test]
    async fn an_empty_poll_restores_health_and_confirms_nothing() {
        let server = FakeServer::new(vec![
            ok(json!([message(5)])),
            failed(500, "Internal", json!({})),
            ok(json!([])),
            Reply::Hang,
        ]);
        let mut poller = Poller::spawn(server.client(), quick()).unwrap();
        let mut healthy = poller.healthy();
        assert_eq!(next(&mut poller).await.unwrap().unwrap().update_id, 5);
        poller.confirm(5);
        assert!(next(&mut poller).await.unwrap().is_err());
        let recovered = healthy.wait_for(|healthy| *healthy);
        drop(tokio::time::timeout(PATIENCE, recovered).await.unwrap());
        let offsets: Vec<Value> = (0..4)
            .map(|_| server.request().1["offset"].clone())
            .collect();
        // The failed poll's offset is sent again; the empty one had it applied.
        assert_eq!(offsets, [json!(null), json!(6), json!(6), json!(null)]);
    }

    #[tokio::test]
    async fn surplus_confirmations_do_not_shorten_the_retry_delay() {
        let server = FakeServer::new(vec![failed(500, "Internal", json!({})), Reply::Hang]);
        let delay = Duration::from_millis(200);
        let config = PollConfig {
            retry_min: delay,
            ..quick()
        };
        let started = Instant::now();
        let mut poller = Poller::spawn(server.client(), config).unwrap();
        for _ in 0..3 {
            poller.confirm(99);
        }
        assert!(next(&mut poller).await.unwrap().is_err());
        server.request();
        server.request();
        assert!(started.elapsed() >= delay, "{:?}", started.elapsed());
    }

    #[tokio::test]
    async fn a_refused_token_ends_polling() {
        let server = FakeServer::new(vec![
            failed(409, "Conflict", json!({})),
            failed(401, "Unauthorized", json!({})),
        ]);
        let mut poller = Poller::spawn(server.client(), quick()).unwrap();
        assert!(matches!(
            next(&mut poller).await,
            Some(Err(ApiError::Conflict(_)))
        ));
        assert_eq!(next(&mut poller).await, Some(Err(ApiError::Unauthorized)));
        assert_eq!(next(&mut poller).await, None);
        poller.confirm(1);
    }

    #[test]
    fn shutdown_does_not_wait_for_the_poll() {
        let server = FakeServer::new(vec![Reply::Hang]);
        let started = Instant::now();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let config = PollConfig {
                wait: POLL_TIMEOUT_MAX,
                ..quick()
            };
            let poller = Poller::spawn(server.client(), config).unwrap();
            server.request();
            drop(poller);
        });
        drop(runtime);
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    /// The thread ends without another request, whatever it was waiting for.
    #[test]
    fn a_dropped_poller_ends_its_thread() {
        for (reply, retry) in [
            (ok(json!([message(1)])), Duration::ZERO),
            (failed(500, "Internal", json!({})), Duration::from_secs(60)),
        ] {
            let server = FakeServer::new(vec![reply]);
            let client = server.client();
            let (update_tx, mut updates) = mpsc::channel(1);
            let (confirmed, confirmed_rx) = std_mpsc::channel();
            let config = PollConfig {
                retry_min: retry,
                ..quick()
            };
            let thread = std::thread::spawn(move || {
                poll(
                    &client,
                    &config,
                    &update_tx,
                    &confirmed_rx,
                    &watch::Sender::new(true),
                )
            });
            assert!(updates.blocking_recv().is_some());
            confirmed.send(99).unwrap();
            drop((updates, confirmed));
            let started = Instant::now();
            thread.join().unwrap();
            assert!(started.elapsed() < Duration::from_secs(2));
        }
    }
}
