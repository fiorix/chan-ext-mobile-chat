//! Sending: the [`Sink`] the core forwards through, direct replies, and what
//! each Bot API error means for a message.

use std::fmt::Display;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bridge_core::ids::new_id;
use bridge_core::sink::{ChatId, Outgoing, SendFailure, SendFailureKind, Sink};
use bridge_core::transport::Transport;
use tokio::sync::{oneshot, watch};
use tokio::time::Instant;

use crate::api::{ApiClient, ApiError, Format, OutgoingMessage};
use crate::bot::Shared;
use crate::telegram_text::MESSAGE_MAX_UTF16;
use crate::transport::{Telegram, html_to_text, keyboard, question_tag};

/// The pause after a rate limit that does not say how long.
const DEFAULT_PAUSE: Duration = Duration::from_secs(5);

/// Run a blocking call on a thread of its own. The runtime waits for its own
/// blocking pool on shutdown, which here could take a whole request timeout.
pub(crate) async fn detached<R: Send + 'static>(
    client: &ApiClient,
    call: impl FnOnce(&ApiClient) -> Result<R, ApiError> + Send + 'static,
) -> Result<R, ApiError> {
    let client = client.clone();
    let (tx, rx) = oneshot::channel();
    std::thread::Builder::new()
        .name("telegram-call".to_string())
        .spawn(move || {
            let _ = tx.send(call(&client));
        })
        .map_err(|error| ApiError::Transport(format!("cannot start a thread: {error}")))?;
    rx.await
        .unwrap_or_else(|_| Err(ApiError::Transport("the request ended early".to_string())))
}

pub(crate) struct TelegramSink {
    shared: Arc<Shared>,
    client: ApiClient,
    bot_id: i64,
    /// Set by a rate limit: nothing is sent before then.
    paused_until: watch::Sender<Option<Instant>>,
}

impl TelegramSink {
    pub(crate) fn new(shared: Arc<Shared>, client: ApiClient, bot_id: i64) -> Self {
        TelegramSink {
            shared,
            client,
            bot_id,
            paused_until: watch::Sender::new(None),
        }
    }

    /// The log's id for a message. Telegram numbers messages per bot in
    /// private chats and basic groups and per chat in supergroups, so a bare
    /// number could repeat after a bot change or a migration and make a new
    /// message look like one already handled.
    pub(crate) fn message_key(&self, chat_id: i64, message_id: impl Display) -> String {
        format!("{}:{chat_id}:{message_id}", self.bot_id)
    }

    /// [`call`](Self::call), in the core's terms and not during a pause: that
    /// fails at once and says how long is left of it.
    pub(crate) async fn call_unless_paused<R: Send + 'static>(
        &self,
        call: impl FnOnce(&ApiClient) -> Result<R, ApiError> + Send + 'static,
    ) -> Result<R> {
        self.ensure_unpaused()?;
        self.call(call)
            .await
            .map_err(|error| failure(&error).into())
    }

    fn ensure_unpaused(&self) -> Result<()> {
        let until = *self.paused_until.borrow();
        let left = until.map_or(Duration::ZERO, |until| {
            until.saturating_duration_since(Instant::now())
        });
        if left.is_zero() {
            return Ok(());
        }
        let retry_after = Some(left);
        Err(failure(&ApiError::RateLimited { retry_after }).into())
    }

    /// Call the API, pausing the bot if it is rate limited.
    pub(crate) async fn call<R: Send + 'static>(
        &self,
        call: impl FnOnce(&ApiClient) -> Result<R, ApiError> + Send + 'static,
    ) -> Result<R, ApiError> {
        let result = detached(&self.client, call).await;
        if let Err(ApiError::RateLimited { retry_after }) = &result {
            let until = Instant::now() + retry_after.unwrap_or(DEFAULT_PAUSE);
            self.paused_until.send_modify(|paused| {
                *paused = Some(paused.map_or(until, |other| other.max(until)));
            });
        }
        result
    }

    /// Wait out a pause; returns whether there was one.
    async fn unpaused(&self) -> bool {
        let mut waited = false;
        loop {
            let until = *self.paused_until.borrow();
            match until {
                Some(until) if until > Instant::now() => {
                    waited = true;
                    tokio::time::sleep_until(until).await;
                }
                _ => return waited,
            }
        }
    }

    /// Send plain text, answering `reply_to` when given. Fails at once during a
    /// pause, saying how long is left of it.
    pub(crate) async fn reply(
        &self,
        chat_id: i64,
        text: &str,
        reply_to: Option<i64>,
    ) -> Result<String> {
        self.ensure_unpaused()?;
        let mut message = OutgoingMessage::plain(chat_id, text);
        message.reply_to = reply_to;
        let sent = self.send(message).await;
        self.finish(chat_id, sent).await
    }

    async fn send(&self, message: OutgoingMessage) -> Result<i64, ApiError> {
        self.call(move |client| client.send_message(&message)).await
    }

    /// The outcome of a send in the core's terms.
    async fn finish(&self, chat_id: i64, sent: Result<i64, ApiError>) -> Result<String> {
        let error = match sent {
            Ok(message_id) => return Ok(self.message_key(chat_id, message_id)),
            // It was sent; only its number is unknown. An error here would
            // send it again.
            Err(ApiError::InvalidResponse(_)) => {
                return Ok(self.message_key(chat_id, new_id(Telegram::ID_PREFIX)));
            }
            Err(error) => error,
        };
        if let ApiError::ChatMigrated { chat_id: new } = error {
            self.shared
                .migrate_chat(chat_id, new)
                .await
                .context("moving a group's settings to its supergroup")?;
        }
        Err(failure(&error).into())
    }
}

/// Whether a [`TelegramSink::message_key`] is this bot's, whatever the chat.
pub(crate) fn is_key_of(bot_id: i64, key: &str) -> bool {
    key.split_once(':').map(|(bot, _)| bot) == Some(&bot_id.to_string())
}

fn failure(error: &ApiError) -> SendFailure {
    let kind = match error {
        ApiError::Unauthorized | ApiError::Conflict(_) => SendFailureKind::Unavailable,
        ApiError::Refused { .. } => SendFailureKind::Rejected,
        ApiError::RateLimited { .. }
        | ApiError::ChatMigrated { .. }
        | ApiError::Transport(_)
        | ApiError::InvalidResponse(_) => SendFailureKind::Unknown,
    };
    let failure = SendFailure::new(kind, error.to_string());
    match error {
        ApiError::RateLimited { retry_after } => {
            failure.with_retry_after(retry_after.unwrap_or(DEFAULT_PAUSE))
        }
        _ => failure,
    }
}

/// Whether Telegram refused the markup, which is the one refusal that says
/// the same text would do without it.
fn cannot_parse(error: &ApiError) -> bool {
    matches!(error, ApiError::Refused { code: 400, description }
        if description.to_ascii_lowercase().contains("can't parse entities"))
}

fn parse_chat(chat: &ChatId) -> Result<i64> {
    chat.0.parse().map_err(|_| {
        SendFailure::new(
            SendFailureKind::Rejected,
            format!("not a Telegram chat id: {}", chat.0),
        )
        .into()
    })
}

impl Sink for TelegramSink {
    async fn ready(&self) -> Result<bool> {
        Ok(self.unpaused().await)
    }

    async fn send_text(&self, chat: &ChatId, text: &str) -> Result<String> {
        self.reply(parse_chat(chat)?, text, None).await
    }

    async fn send_rendered(&self, chat: &ChatId, message: Outgoing<'_>) -> Result<String> {
        let chat_id = parse_chat(chat)?;
        let mut outgoing = OutgoingMessage::html(chat_id, message.text);
        if let Some(question) = message.question {
            // If the chat was rebound just now, the tag names an entry the new
            // conversation does not have, and the buttons do nothing.
            outgoing.keyboard = self.shared.binding(chat_id).await.and_then(|binding| {
                let tag = question_tag(
                    &binding.owner,
                    &binding.conversation,
                    question.entry,
                    question.options,
                );
                keyboard(&tag, question.options)
            });
        }
        let mut sent = self.send(outgoing.clone()).await;
        if sent.as_ref().is_err_and(cannot_parse) {
            let mut plain = html_to_text(message.text, true);
            if plain.encode_utf16().count() > MESSAGE_MAX_UTF16 {
                plain = html_to_text(message.text, false);
            }
            outgoing.format = Format::Plain;
            outgoing.text = plain;
            sent = self.send(outgoing).await;
        }
        self.finish(chat_id, sent).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{CONV, Fake, OWNER, TOKEN, options, shared};
    use bridge_core::settings::SettingsDoc;
    use bridge_core::sink::QuestionPrompt;
    use serde_json::json;

    const GROUP: i64 = -70;

    async fn fixture() -> (Fake, Arc<Shared>, TelegramSink, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let fake = Fake::start();
        let shared = shared(dir.path());
        shared
            .settings
            .lock()
            .await
            .update(|doc| {
                doc.chats_mut().entry(GROUP.to_string()).or_default().record = true;
                true
            })
            .unwrap();
        shared
            .settings
            .lock()
            .await
            .set_binding_at(&GROUP.to_string(), CONV, OWNER, Some("e9"), Vec::new())
            .unwrap();
        let sink = TelegramSink::new(shared.clone(), fake.client(), 123_456);
        (fake, shared, sink, dir)
    }

    fn rendered(text: &str) -> Outgoing<'_> {
        Outgoing {
            text,
            question: None,
        }
    }

    fn group() -> ChatId {
        ChatId(GROUP.to_string())
    }

    #[tokio::test]
    async fn html_falls_back_to_text_only_when_it_does_not_parse() {
        let (fake, _shared, sink, _dir) = fixture().await;
        fake.fail(
            "sendMessage",
            400,
            "Bad Request: can't parse entities: x",
            json!({}),
        );
        let shown = options(&["a"]);
        let question = Outgoing {
            text: "<b>a</b> &lt; b",
            question: Some(QuestionPrompt {
                entry: "q",
                options: &shown,
            }),
        };
        let id = sink.send_rendered(&group(), question).await.unwrap();
        assert!(id.starts_with("123456:-70:"), "{id:?}");
        let sent = fake.calls("sendMessage");
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0]["parse_mode"], "HTML");
        assert_eq!(sent[1]["parse_mode"], json!(null));
        assert_eq!(sent[1]["text"], "a < b");
        assert_eq!(sent[0]["reply_markup"], sent[1]["reply_markup"]);
        assert!(sent[1]["reply_markup"].is_object());

        for (code, description) in [
            (400, "Bad Request: chat not found"),
            (403, "Forbidden: can't parse entities"),
        ] {
            fake.fail("sendMessage", code, description, json!({}));
            let error = sink
                .send_rendered(&group(), rendered("<b>x</b>"))
                .await
                .unwrap_err();
            assert_eq!(SendFailure::kind_of(&error), SendFailureKind::Rejected);
        }
        assert_eq!(fake.calls("sendMessage").len(), 4, "no second try");
    }

    #[tokio::test]
    async fn errors_say_what_they_mean_for_the_message() {
        let (fake, _shared, sink, _dir) = fixture().await;
        for (code, kind) in [
            (401, SendFailureKind::Unavailable),
            (409, SendFailureKind::Unavailable),
            (400, SendFailureKind::Rejected),
            (403, SendFailureKind::Rejected),
            (500, SendFailureKind::Unknown),
        ] {
            fake.fail("sendMessage", code, &format!("no {TOKEN}"), json!({}));
            let error = sink.send_text(&group(), "x").await.unwrap_err();
            assert_eq!(SendFailure::kind_of(&error), kind, "{code}");
            assert!(!format!("{error:?}").contains("secret"), "{error:?}");
        }
        fake.raw("sendMessage", json!({ "ok": true, "result": "?" }));
        let id = sink.send_text(&group(), "x").await.unwrap();
        assert!(id.starts_with("123456:-70:tg-"), "accepted: {id}");
        assert!(is_key_of(123_456, &id));
        assert!(!is_key_of(123_456, "1234567:-70:1") && !is_key_of(123_456, "123456"));
        assert!(sink.send_text(&ChatId("x".into()), "x").await.is_err());
    }

    #[tokio::test]
    async fn a_rate_limit_pauses_the_whole_bot() {
        let (fake, _shared, sink, _dir) = fixture().await;
        assert!(!sink.ready().await.unwrap());
        fake.fail("sendMessage", 429, "Too Many", json!({ "retry_after": 1 }));
        let error = sink.send_text(&group(), "x").await.unwrap_err();
        assert_eq!(
            SendFailure::retry_after_of(&error),
            Some(Duration::from_secs(1))
        );
        assert_eq!(SendFailure::kind_of(&error), SendFailureKind::Unknown);
        let moment = Duration::from_millis(50);
        assert!(tokio::time::timeout(moment, sink.ready()).await.is_err());
        let other = ChatId("5".into());
        // A reply is told how long is left, so that its retry can wait that out.
        let error = sink.send_text(&other, "x").await.unwrap_err();
        let left = SendFailure::retry_after_of(&error).unwrap();
        assert!(!left.is_zero() && left < Duration::from_secs(1));
        assert_eq!(fake.calls("sendMessage").len(), 1, "other chats wait too");
        assert!(sink.ready().await.unwrap(), "and it ends");
        sink.send_text(&other, "x").await.unwrap();
    }

    #[tokio::test]
    async fn a_migrated_group_keeps_its_binding() {
        let (fake, shared, sink, _dir) = fixture().await;
        let migrate = json!({ "migrate_to_chat_id": -10070 });
        fake.fail("sendMessage", 400, "upgraded", migrate.clone());
        let error = sink
            .send_rendered(&group(), rendered("x"))
            .await
            .unwrap_err();
        assert_eq!(
            SendFailure::kind_of(&error),
            SendFailureKind::Unknown,
            "does not count against the entry"
        );
        assert!(shared.binding(GROUP).await.is_none());
        let binding = shared.binding(-10070).await.unwrap();
        assert_eq!(binding.conversation, CONV);
        let moved = shared.settings.lock().await.chat("-10070").unwrap();
        assert!(moved.record);
        assert_eq!(moved.last_forwarded_entry.as_deref(), Some("e9"));

        // A reply claiming a private chat migrated changes nothing.
        shared
            .settings
            .lock()
            .await
            .update(|doc| {
                doc.enroll(5, "Ana".into(), 0);
                true
            })
            .unwrap();
        fake.fail("sendMessage", 400, "upgraded", migrate);
        assert!(sink.send_text(&ChatId("5".into()), "x").await.is_err());
        assert!(shared.settings.lock().await.get().is_enabled(5));
    }
}
