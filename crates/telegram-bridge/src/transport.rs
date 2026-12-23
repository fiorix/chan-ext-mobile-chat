//! Telegram as a [`bridge_core::transport::Transport`]: its names, how an
//! entry is rendered, and the buttons that answer a question.

use bridge_core::answer::one_line;
use bridge_core::host::{EntryView, QuestionStatus};
use bridge_core::transport::{Rendered, Transport, ends_with_instructions};
use sha2::{Digest, Sha256};

use crate::api::{Button, InlineKeyboard};
use crate::settings::Settings;
use crate::telegram_text::{self, is_label};

/// The marker type for Telegram.
pub struct Telegram;

pub type ChatStore = bridge_core::store::ChatStore<Telegram>;

/// Past this many options a question has no buttons: the keyboard would bury
/// the question, and part of one would hide the rest. The options are
/// numbered in the text either way.
pub const MAX_BUTTONS: usize = 20;

const BUTTON_LABEL_CHARS: usize = 48;

/// Bytes of the question hash in a button, 128 bits.
const TAG_BYTES: usize = 16;

const CALLBACK_PREFIX: &str = "q:";

/// What every question ends with.
const GROUP_HINT: &str = "In a group, reply with /agent and your answer, or /agent cancel.";

impl Transport for Telegram {
    const NAME: &'static str = "Telegram";
    const LOG_TAG: &'static str = "telegram";
    const ID_PREFIX: &'static str = "tg";
    type Settings = Settings;

    fn render(entry: &EntryView) -> Rendered {
        let chunks = match entry.kind.as_str() {
            "question" => telegram_text::render(&question_markdown(entry)),
            _ => telegram_text::render(&entry.body),
        };
        let chunks: Vec<String> = chunks.into_iter().map(|chunk| chunk.html).collect();
        Rendered {
            text: chunks.join("\n"),
            chunks,
        }
    }

    fn log_text(chunk: &str) -> String {
        html_to_text(chunk, true)
    }

    fn ends_question(logged: &str) -> bool {
        ends_with_instructions(logged, GROUP_HINT)
    }
}

fn question_markdown(entry: &EntryView) -> String {
    let mut out = format!(
        "**Question from {}**\n\n{}",
        escape_markdown(&entry.agent_name),
        entry.body
    );
    // An unclosed code block would take the options in with it.
    let fences = entry
        .body
        .lines()
        .filter(|line| line.trim_start().starts_with("```"))
        .count();
    if fences % 2 == 1 {
        out.push_str("\n```");
    }
    out.push_str("\n\n");
    let options = entry
        .question
        .as_ref()
        .map_or(&[][..], |question| &question.options);
    for (index, option) in options.iter().enumerate() {
        // Escaped, so that the numbers stay the ones an answer refers to.
        out.push_str(&format!("{}\\. {}\n", index + 1, escape_markdown(option)));
    }
    let pending = entry
        .question
        .as_ref()
        .is_some_and(|question| question.status == QuestionStatus::Pending);
    let hint = match options.len() {
        0 => "Reply to this message with your answer or /cancel.",
        1..=MAX_BUTTONS if pending => {
            "Tap an option, or reply to this message with its number, your own answer or /cancel."
        }
        _ => "Reply to this message with an option's number, your own answer or /cancel.",
    };
    out.push('\n');
    out.push_str(&escape_markdown(hint));
    out.push(' ');
    out.push_str(GROUP_HINT);
    out
}

/// Text that Markdown shows as it is, on one line.
fn escape_markdown(text: &str) -> String {
    let mut out = String::new();
    for word in text.split_whitespace() {
        if !out.is_empty() {
            out.push(' ');
        }
        for c in word.chars() {
            if c.is_ascii_punctuation() {
                out.push('\\');
            }
            out.push(c);
        }
    }
    out
}

/// Undo [`telegram_text`]'s HTML. That is the only input: it writes a fixed
/// set of tags and escapes every `<` and `>` that is not part of one. Link
/// targets follow their text when `with_urls` is set.
pub(crate) fn html_to_text(html: &str, with_urls: bool) -> String {
    let mut out = String::new();
    let mut link: Option<(String, usize)> = None;
    let mut rest = html;
    while let Some((text, tail)) = rest.split_once('<') {
        out.push_str(&unescape(text));
        let (tag, tail) = tail.split_once('>').unwrap_or((tail, ""));
        rest = tail;
        if let Some(url) = tag
            .strip_prefix("a href=\"")
            .and_then(|url| url.strip_suffix('"'))
        {
            link = Some((unescape(url), out.len()));
        } else if tag == "/a"
            && let Some((url, start)) = link.take()
            && with_urls
            && !is_label(&out[start..], &url)
        {
            out.push_str(&format!(" ({url})"));
        }
    }
    out.push_str(&unescape(rest));
    out
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&amp;", "&")
}

/// What a button says about its question, so that a tap can be checked with
/// nothing kept in between. It covers the options too: an index only means
/// something for the options that were shown.
pub(crate) fn question_tag(
    owner: &str,
    conversation: &str,
    entry: &str,
    options: &[String],
) -> String {
    let mut hash = Sha256::new();
    let options = options.iter().map(String::as_str);
    for part in [owner, conversation, entry].into_iter().chain(options) {
        // With lengths, or different splits of the same text would be equal.
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    hash.finalize()[..TAG_BYTES]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// One button per option, or `None` if there are none or too many.
pub(crate) fn keyboard(tag: &str, options: &[String]) -> Option<InlineKeyboard> {
    if options.is_empty() || options.len() > MAX_BUTTONS {
        return None;
    }
    let rows = options
        .iter()
        .enumerate()
        .map(|(index, option)| {
            vec![Button {
                text: one_line(&format!("{}. {}", index + 1, option), BUTTON_LABEL_CHARS),
                callback_data: format!("{CALLBACK_PREFIX}{tag}:{index}"),
            }]
        })
        .collect();
    Some(InlineKeyboard { rows })
}

/// The question tag and option index a button carries.
pub(crate) fn parse_callback(data: &str) -> Option<(&str, usize)> {
    let (tag, index) = data.strip_prefix(CALLBACK_PREFIX)?.split_once(':')?;
    Some((tag, index.parse().ok()?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::CALLBACK_DATA_MAX_BYTES;
    use crate::testing::{options, question};

    /// Only that message can be replied to with an answer.
    #[test]
    fn the_last_message_of_a_question_is_recognized() {
        for words in (0..1700).step_by(17) {
            let mut entry = question("q1", &["Local", "Remote"]);
            entry.body = "word ".repeat(words) + GROUP_HINT;
            let chunks = Telegram::render(&entry).chunks;
            let ends = |chunk: &String| Telegram::ends_question(&Telegram::log_text(chunk));
            let (last, earlier) = chunks.split_last().unwrap();
            assert!(ends(last), "{last}");
            assert!(!earlier.iter().any(ends));
        }
    }

    #[test]
    fn a_question_lists_its_options_verbatim() {
        let entry = question("q1", &["Local *now*", "3) <Remote>\n# x"]);
        let rendered = Telegram::render(&entry);
        assert_eq!(rendered, Telegram::render(&entry), "deterministic");
        assert_eq!(
            Telegram::log_text(&rendered.chunks[0]),
            "Question from claude\n\nWhere?\n\n1. Local *now*\n2. 3) <Remote> # x\n\n\
             Tap an option, or reply to this message with its number, your own answer or /cancel. \
             In a group, reply with /agent and your answer, or /agent cancel."
        );
        assert!(rendered.chunks[0].contains("&lt;Remote&gt;"));

        let mut unclosed = entry;
        unclosed.body = "```sh\nls".into();
        let html = Telegram::render(&unclosed).chunks.join("");
        assert!(html.find("</pre>").or(html.find("</code></pre>")) < html.find("1. Local"));
    }

    #[test]
    fn html_reads_back_as_text() {
        let html = Telegram::render(&EntryView {
            kind: "reply".into(),
            ..question("e", &[])
        });
        assert_eq!(html.chunks, ["Where?"]);
        let chunk = &telegram_text::render(
            "**a** & `x < y && \"z\"` [docs](https://e.org/?a=1&b=2) <https://e.org> &amp;lt;",
        )[0];
        assert_eq!(html_to_text(&chunk.html, true), chunk.plain);
        assert!(!html_to_text(&chunk.html, false).contains("?a=1"));
    }

    #[test]
    fn buttons_fit_and_identify_one_question() {
        let long = "x".repeat(500);
        let shown = options(&[&long, "b"]);
        let tag = question_tag("owner", "conv", &long, &shown);
        let keyboard = keyboard(&tag, &shown).unwrap();
        assert_eq!(keyboard.rows.len(), 2);
        for (index, row) in keyboard.rows.iter().enumerate() {
            assert!(row[0].callback_data.len() <= CALLBACK_DATA_MAX_BYTES);
            assert!(row[0].text.chars().count() <= BUTTON_LABEL_CHARS);
            assert_eq!(
                parse_callback(&row[0].callback_data),
                Some((tag.as_str(), index))
            );
        }
        for other in [
            question_tag("owner2", "conv", &long, &shown),
            question_tag("owner", "conv2", &long, &shown),
            question_tag("ownerc", "onv", &long, &shown),
            question_tag("owner", "conv", "e", &shown),
            question_tag("owner", "conv", &long, &options(&[&long, "c"])),
        ] {
            assert_ne!(other, tag);
        }
        for junk in ["", "q:", "q:ab", "q:ab:", "q:ab:-1", "x:ab:0"] {
            assert_eq!(parse_callback(junk), None, "{junk}");
        }
    }

    #[test]
    fn too_many_options_means_no_buttons_and_no_mention_of_them() {
        let many = vec!["x".to_string(); MAX_BUTTONS + 1];
        assert_eq!(keyboard("t", &many), None);
        assert_eq!(keyboard("t", &[]), None);
        assert!(keyboard("t", &many[1..]).is_some());
        let many: Vec<&str> = many.iter().map(String::as_str).collect();
        for shown in [&many[..], &[]] {
            let text = Telegram::render(&question("q", shown)).text;
            assert!(!text.contains("Tap"), "{text}");
        }
    }
}
