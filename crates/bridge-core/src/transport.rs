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

    /// Whether a logged message is the last one of a question, going by the
    /// instructions every question ends with. Only asked about questions the
    /// settings say nothing about. When in doubt it is not, and the question
    /// cannot be answered from the chat.
    fn ends_question(_logged: &str) -> bool {
        false
    }
}

/// [`Transport::ends_question`] for questions that end with `instructions`,
/// which the last of several messages follows with a `(2/2)` marker. The same
/// words in the middle of a question do not count.
pub fn ends_with_instructions(logged: &str, instructions: &str) -> bool {
    let logged = logged.trim_end();
    let marker = logged.rsplit_once('\n').and_then(|(text, line)| {
        let (part, total) = line.strip_prefix('(')?.strip_suffix(')')?.split_once('/')?;
        Some((
            text,
            part.parse::<usize>().ok()?,
            total.parse::<usize>().ok()?,
        ))
    });
    match marker {
        Some((text, part, total)) => part == total && text.trim_end().ends_with(instructions),
        None => logged.ends_with(instructions),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_last_message_ends_with_the_instructions() {
        for (logged, expected) in [
            ("Delete it?\n\nReply now", true),
            ("Delete it?\n\nReply now\n(2/2)", true),
            ("Someone wrote: Reply now\n(1/2)", false),
            ("Reply now or later", false),
            ("Reply now\n(x/2)", false),
            ("", false),
        ] {
            let ends = ends_with_instructions(logged, "Reply now");
            assert_eq!(ends, expected, "{logged:?}");
        }
    }
}
