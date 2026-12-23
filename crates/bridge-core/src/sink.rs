//! Sending into a chat: the [`Sink`] seam and what a failed send means.

use std::future::Future;
use std::time::Duration;

use anyhow::Result;
use serde::{Deserialize, Serialize};

/// A chat identifier in the transport's own form. Newtype so raw id strings do
/// not leak into the routing layers.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ChatId(pub String);

/// One rendered message of a forwarded entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Outgoing<'a> {
    pub text: &'a str,
    /// Set on the last message of a question still waiting for an answer.
    pub question: Option<QuestionPrompt<'a>>,
}

/// A message the service accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sent {
    pub id: String,
    /// The service's own time for it, in the clock that stamps incoming
    /// messages, when it said.
    pub at: Option<i64>,
}

impl From<String> for Sent {
    fn from(id: String) -> Self {
        Sent { id, at: None }
    }
}

/// The question an [`Outgoing`] message asks, for a transport that can offer
/// its options as controls.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuestionPrompt<'a> {
    /// The entry id an answer names in [`crate::host::SendRequest::question`].
    pub entry: &'a str,
    /// May be empty: the question then takes free text only.
    pub options: &'a [String],
}

/// Sending through a small async trait, so tests substitute a recording stub
/// for a live client.
pub trait Sink: Send + Sync {
    /// Wait until a send could go out; returns whether it had to wait. A sink
    /// whose client comes and goes parks here, so callers can re-check their
    /// intent after the wait.
    fn ready(&self) -> impl Future<Output = Result<bool>> + Send {
        async { Ok(false) }
    }

    /// Send plain `text` to `chat`; returns the service's message id. A failure
    /// may carry a [`SendFailure`] saying what it means for the message.
    fn send_text(&self, chat: &ChatId, text: &str) -> impl Future<Output = Result<String>> + Send;

    /// Send one message rendered by [`crate::transport::Transport::render`],
    /// failing like [`Sink::send_text`], which it defaults to.
    fn send_rendered(
        &self,
        chat: &ChatId,
        message: Outgoing<'_>,
    ) -> impl Future<Output = Result<Sent>> + Send {
        async move { self.send_text(chat, message.text).await.map(Sent::from) }
    }
}

/// What a failed send says about the message, so routing can decide without
/// seeing the transport's error types.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendFailureKind {
    /// The transport or session is down; nothing is known about the message.
    Unavailable,
    /// The request itself was refused, and repeating it will not change that.
    Rejected,
    /// Anything else, timeouts included: not evidence against the message.
    Unknown,
}

/// The error a [`Sink`] returns to classify a failed send.
#[derive(Debug)]
pub struct SendFailure {
    pub kind: SendFailureKind,
    /// How long the server asked to be left alone, when it said.
    pub retry_after: Option<Duration>,
    detail: String,
}

impl SendFailure {
    pub fn new(kind: SendFailureKind, detail: impl Into<String>) -> Self {
        SendFailure {
            kind,
            retry_after: None,
            detail: detail.into(),
        }
    }

    /// Carry the delay the server asked for before the next try.
    pub fn with_retry_after(mut self, delay: Duration) -> Self {
        self.retry_after = Some(delay);
        self
    }

    /// The kind of a send error; an unclassified one is [`SendFailureKind::Unknown`].
    pub fn kind_of(error: &anyhow::Error) -> SendFailureKind {
        error
            .downcast_ref::<SendFailure>()
            .map_or(SendFailureKind::Unknown, |failure| failure.kind)
    }

    /// The server's requested delay, when a send error carries one.
    pub fn retry_after_of(error: &anyhow::Error) -> Option<Duration> {
        error.downcast_ref::<SendFailure>()?.retry_after
    }
}

impl std::fmt::Display for SendFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.detail)
    }
}

impl std::error::Error for SendFailure {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unclassified_send_error_is_unknown() {
        assert_eq!(
            SendFailure::kind_of(&anyhow::anyhow!("boom")),
            SendFailureKind::Unknown
        );
        let rejected: anyhow::Error = SendFailure::new(SendFailureKind::Rejected, "no").into();
        assert_eq!(SendFailure::kind_of(&rejected), SendFailureKind::Rejected);
    }
}
