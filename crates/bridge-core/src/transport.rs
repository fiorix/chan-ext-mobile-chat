//! What a transport supplies to the core at compile time.

use crate::host::EntryView;
use crate::settings::SettingsDoc;

/// A messaging service, as a type-level parameter of [`crate::store::ChatStore`]
/// and [`crate::route_out::Forwarder`]. Implemented on a marker type; stores of
/// two transports are distinct types and cannot be mixed up.
pub trait Transport: 'static {
    /// The service's name in text a person reads.
    const NAME: &'static str;
    /// The service's name in stderr lines.
    const LOG_TAG: &'static str;
    /// Prefix of ids the bridge generates, see [`crate::ids::new_id`].
    const ID_PREFIX: &'static str;
    /// The transport's `settings.json` document.
    type Settings: SettingsDoc;

    /// Render an assistant entry, a `question` included, into the messages it
    /// goes out as. Must be deterministic: a retry renders again and resumes
    /// at the first message not yet sent.
    fn render(entry: &EntryView) -> Rendered;

    /// What the chat log keeps for a rendered message that was sent. Override
    /// it when the wire format is not something to read, such as HTML.
    fn log_text(chunk: &str) -> String {
        chunk.to_string()
    }
}

/// An entry rendered for sending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rendered {
    /// The whole rendered text. Its fingerprint is persisted with the delivery
    /// position, and a different text starts over at the first chunk.
    pub text: String,
    /// The messages to send, in order.
    pub chunks: Vec<String>,
}
