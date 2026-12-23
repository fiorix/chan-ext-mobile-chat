//! Which question, if any, a message from a chat answers.
//!
//! An answer can approve something that cannot be undone, so it only ever goes
//! to the question its sender points at: by tapping one of its buttons, or by
//! replying to the message that ends it. Nothing is inferred from there being
//! only one question or from when a message was written. Another question may
//! have been settled elsewhere, and a phone that was offline sends what was
//! typed before the question existed.

use anyhow::Result;

use crate::command;
use crate::host::{ConversationView, EntryView, QuestionStatus, QuestionView};
use crate::settings::{DeliveredQuestion, SettingsStore};
use crate::store::ChatStore;
use crate::transport::Transport;

/// What an answer or a cancel applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target<'a> {
    Question(&'a EntryView, &'a QuestionView),
    /// They replied to a message of a waiting question, but not to its last
    /// one, which has the options. They may not have seen those. Do nothing.
    EarlierPart,
    /// The question they replied to is not waiting for an answer, at least not
    /// in the conversation this chat is bound to. Do nothing.
    Settled,
    /// A question waits here and they pointed at none. Do nothing, and ask
    /// them to.
    Unclear,
    /// No waiting question arrived here in full, so there is none to point at.
    /// Text is a prompt.
    NoQuestion,
}

/// The questions of a conversation, oldest first. A tool approval is not one:
/// the host shows it as a notice without a question. Requiring both signs here
/// keeps it out even if one of them changes.
pub fn questions(view: &ConversationView) -> impl Iterator<Item = (&EntryView, &QuestionView)> {
    view.entries
        .iter()
        .filter(|entry| entry.kind == "question")
        .filter_map(|entry| Some((entry, entry.question.as_ref()?)))
}

/// The questions still waiting for an answer.
pub fn pending(view: &ConversationView) -> impl Iterator<Item = (&EntryView, &QuestionView)> {
    questions(view).filter(|(_, question)| question.status == QuestionStatus::Pending)
}

/// A chat and the conversation it is bound to.
#[derive(Debug, Clone, Copy)]
pub struct BoundChat<'a> {
    pub chat: &'a str,
    pub owner: &'a str,
    pub conversation: &'a str,
}

/// Decide what a message applies to. `delivered` comes from [`delivered`], and
/// `quoted` is the message it replies to. A reply to a message from another
/// chat or of unknown origin must be passed as `None`.
pub fn target<'a>(
    bound: BoundChat<'_>,
    view: &'a ConversationView,
    delivered: &[DeliveredQuestion],
    quoted: Option<&str>,
) -> Target<'a> {
    let here = |known: &DeliveredQuestion| known.is_from(bound.owner, bound.conversation);
    let replied_to = quoted.and_then(|quoted| {
        let has = |known: &&DeliveredQuestion| known.messages.iter().any(|id| id == quoted);
        Some((quoted, delivered.iter().find(has)?))
    });
    if let Some((quoted, known)) = replied_to {
        let mut waiting = pending(view).filter(|(entry, _)| here(known) && entry.id == known.entry);
        match waiting.next() {
            None => return Target::Settled,
            Some((entry, question)) if known.last.iter().any(|id| id == quoted) => {
                return Target::Question(entry, question);
            }
            Some(_) if known.is_complete() => return Target::EarlierPart,
            Some(_) => {}
        }
    }
    let answerable = |entry: &EntryView| {
        let mut known = delivered.iter().filter(|known| known.entry == entry.id);
        known.any(|known| here(known) && known.is_complete())
    };
    if pending(view).any(|(entry, _)| answerable(entry)) {
        Target::Unclear
    } else {
        Target::NoQuestion
    }
}

/// The questions this chat was sent, for [`target`].
///
/// The settings are what counts. The chat's log fills in what they lack about
/// the bound conversation: questions sent before the settings kept them, or
/// that they no longer hold. It may have rotated away, and then the question
/// counts as never sent. A message found there ends a question only if its
/// text does, see [`Transport::ends_question`].
pub fn delivered<T: Transport>(
    settings: &mut SettingsStore<T::Settings>,
    chats: &mut ChatStore<T>,
    bound: BoundChat<'_>,
    view: &ConversationView,
    quoted: Option<&str>,
) -> Result<Vec<DeliveredQuestion>> {
    let chat = settings.chat(bound.chat).unwrap_or_default();
    let mut known = chat.questions;
    if chat.ignore_log {
        return Ok(known);
    }
    let position = |known: &[DeliveredQuestion], entry: &str| {
        known
            .iter()
            .position(|item| item.entry == entry && item.is_from(bound.owner, bound.conversation))
    };
    let quote_known = quoted.is_none_or(|quoted| {
        let mut messages = known.iter().flat_map(|item| &item.messages);
        messages.any(|id| id == quoted)
    });
    if quote_known && pending(view).all(|(entry, _)| position(&known, &entry.id).is_some()) {
        return Ok(known);
    }
    chats.reopen(settings, bound.chat)?;
    for part in chats.sent_parts(bound.chat, bound.conversation) {
        if !questions(view).any(|(entry, _)| entry.id == part.entry) {
            continue;
        }
        let index = position(&known, &part.entry).unwrap_or_else(|| {
            known.push(DeliveredQuestion {
                entry: part.entry.clone(),
                owner: bound.owner.to_string(),
                conversation: bound.conversation.to_string(),
                ..DeliveredQuestion::default()
            });
            known.len() - 1
        });
        let item = &mut known[index];
        if !item.messages.contains(&part.message) {
            if T::ends_question(&part.text) {
                item.last.push(part.message.clone());
            }
            item.messages.push(part.message);
        }
    }
    Ok(known)
}

/// What the text of an answer says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Picked<'a> {
    Option(&'a str),
    /// The number of one option and the text of another. Do nothing, and ask.
    Ambiguous,
    /// None of the options: an answer in the sender's own words.
    Text,
}

/// The option an answer picks: by its number, or by being its text.
pub fn picked<'a>(text: &str, question: &'a QuestionView) -> Picked<'a> {
    let text = text.trim();
    let options = &question.options;
    let numbered = command::answer_option(text).and_then(|position| options.get(position - 1));
    let named = options.iter().find(|option| option.trim() == text);
    match (numbered, named) {
        (Some(numbered), Some(named)) if numbered.trim() != named.trim() => Picked::Ambiguous,
        (Some(option), _) | (None, Some(option)) => Picked::Option(option),
        (None, None) => Picked::Text,
    }
}

/// For [`Target::Settled`].
pub const REPLY_SETTLED: &str =
    "That question is no longer waiting for an answer in this chat. Nothing was sent.";

/// For [`Target::EarlierPart`].
pub const REPLY_EARLIER_PART: &str = "That is not the end of the question, so nothing was sent. \
Reply to the question's last message, the one that says how to answer.";

/// For a cancel with [`Target::NoQuestion`].
pub const REPLY_NOTHING_TO_CANCEL: &str = "There is no question to cancel in this chat.";

/// For [`Picked::Ambiguous`].
pub fn ambiguous(answer: &str) -> String {
    format!(
        "\"{}\" is the number of one option and the text of another, so nothing was sent. \
         Reply again in other words, such as \"the first option\".",
        one_line(answer, 40)
    )
}

/// How much of a question a confirmation repeats.
const TITLE_CHARS: usize = 400;

const ANSWER_CHARS: usize = 200;

/// Tell the sender which question was answered, and with what.
pub fn answered(question: &EntryView, answer: &str) -> String {
    answered_within(question, answer, usize::MAX)
}

/// [`answered`] in at most `max` characters, but no fewer than 80. Shortens the
/// question rather than the answer.
pub fn answered_within(question: &EntryView, answer: &str, max: usize) -> String {
    const FRAME: usize = "Answered \"\" with: ".len();
    let room = max.max(80) - FRAME;
    let answer = one_line(answer, ANSWER_CHARS.min(room / 2));
    let title = title(question, room - answer.chars().count());
    format!("Answered \"{title}\" with: {answer}")
}

/// Tell the sender which question was cancelled.
pub fn cancelled(question: &EntryView) -> String {
    format!("Cancelled \"{}\".", title(question, TITLE_CHARS))
}

/// The question on one line. A long one loses its middle: questions that begin
/// alike tend to differ in how they end.
fn title(question: &EntryView, max: usize) -> String {
    let max = max.min(TITLE_CHARS);
    let line = one_line(&question.body, usize::MAX);
    let length = line.chars().count();
    if length <= max {
        return line;
    }
    let kept = max.saturating_sub(" ... ".len());
    let head: String = line.chars().take(kept - kept / 2).collect();
    let tail: String = line.chars().skip(length - kept / 2).collect();
    format!("{} ... {}", head.trim_end(), tail.trim_start())
}

/// `text` on one line of at most `max` characters.
pub fn one_line(text: &str, max: usize) -> String {
    let line = text.split_whitespace().collect::<Vec<_>>().join(" ");
    if line.chars().count() <= max {
        return line;
    }
    let kept: String = line.chars().take(max.saturating_sub(3)).collect();
    format!("{}...", kept.trim_end())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::LogRecord;
    use crate::testing::{ChatStore, ENDING, SettingsStore};

    const BOUND: BoundChat<'_> = BoundChat {
        chat: "chat",
        owner: "o",
        conversation: "c",
    };

    fn question(id: &str, status: QuestionStatus) -> EntryView {
        EntryView {
            id: id.into(),
            kind: "question".into(),
            body: "Delete it?".into(),
            role: "assistant".into(),
            agent_name: "claude".into(),
            question: Some(QuestionView {
                options: vec!["Yes".into(), "No".into()],
                status,
            }),
        }
    }

    fn view(questions: &[(&str, QuestionStatus)]) -> ConversationView {
        ConversationView {
            entries: questions
                .iter()
                .map(|(id, status)| question(id, *status))
                .collect(),
            ..ConversationView::default()
        }
    }

    /// A question sent as two messages, or only the first of them.
    fn sent(entry: &str, conversation: &str, complete: bool) -> DeliveredQuestion {
        let mut messages = vec![format!("{entry}-1"), format!("{entry}-2")];
        messages.truncate(1 + usize::from(complete));
        DeliveredQuestion {
            entry: entry.into(),
            owner: "o".into(),
            conversation: conversation.into(),
            last: messages[1..].to_vec(),
            messages,
        }
    }

    fn chosen(
        view: &ConversationView,
        delivered: &[DeliveredQuestion],
        quoted: Option<&str>,
    ) -> String {
        match target(BOUND, view, delivered, quoted) {
            Target::Question(entry, _) => entry.id.clone(),
            other => format!("{other:?}"),
        }
    }

    use QuestionStatus::{Answered, Pending};

    #[test]
    fn only_a_reply_to_its_last_message_answers_a_question() {
        let view = view(&[("q0", Answered), ("q1", Pending), ("q2", Pending)]);
        let known = [
            sent("q0", "c", true),
            sent("q1", "c", true),
            sent("q2", "c", true),
            sent("q9", "c", true),
            sent("p1", "elsewhere", true),
        ];
        for (quoted, expected) in [
            ("q1-2", "q1"),
            ("q2-2", "q2"),
            ("q1-1", "EarlierPart"),
            ("q0-2", "Settled"),
            ("q0-1", "Settled"),
            ("q9-2", "Settled"),
            ("p1-2", "Settled"),
            ("other", "Unclear"),
        ] {
            assert_eq!(chosen(&view, &known, Some(quoted)), expected, "{quoted}");
        }
        // The same entry id in another conversation is another question.
        let elsewhere = [sent("q1", "elsewhere", true)];
        assert_eq!(chosen(&view, &elsewhere, Some("q1-2")), "Settled");
        let mut other_owner = sent("q1", "c", true);
        other_owner.owner = "o2".into();
        assert_eq!(chosen(&view, &[other_owner], Some("q1-2")), "Settled");
        // Sent again after a rebind, both endings are its own.
        let mut twice = sent("q1", "c", true);
        twice.messages.extend(["q1-3".into(), "q1-4".into()]);
        twice.last.push("q1-4".into());
        for (quoted, expected) in [("q1-2", "q1"), ("q1-3", "EarlierPart"), ("q1-4", "q1")] {
            let twice = std::slice::from_ref(&twice);
            assert_eq!(chosen(&view, twice, Some(quoted)), expected);
        }
    }

    /// Also when it is the only one: another may just have been settled in the
    /// web UI, or the text may be from before the question.
    #[test]
    fn bare_text_never_answers_a_question() {
        let one = view(&[("q0", Answered), ("q1", Pending)]);
        for (delivered, expected) in [
            (vec![sent("q1", "c", true)], "Unclear"),
            (vec![], "NoQuestion"),
            (vec![sent("q0", "c", true)], "NoQuestion"),
            (vec![sent("q1", "elsewhere", true)], "NoQuestion"),
            // Nobody can be asked to reply to a message that never came.
            (vec![sent("q1", "c", false)], "NoQuestion"),
        ] {
            assert_eq!(chosen(&one, &delivered, None), expected, "{delivered:?}");
        }
        assert_eq!(chosen(&view(&[]), &[], None), "NoQuestion");
        let two = view(&[("q1", Pending), ("q2", Pending)]);
        assert_eq!(chosen(&two, &[sent("q2", "c", true)], None), "Unclear");
    }

    #[test]
    fn a_partly_sent_question_cannot_be_answered() {
        let two = view(&[("q1", Pending), ("q2", Pending)]);
        let mut known = vec![sent("q1", "c", false)];
        assert_eq!(chosen(&two, &known, Some("q1-1")), "NoQuestion");
        known.push(sent("q2", "c", true));
        assert_eq!(chosen(&two, &known, Some("q1-1")), "Unclear");
    }

    #[test]
    fn an_approval_is_never_a_target() {
        let mut notice = question("a", Pending);
        notice.kind = "reply".into();
        let mut bare = question("b", Pending);
        bare.question = None;
        let view = ConversationView {
            pending_questions: 2,
            entries: vec![notice, bare],
            ..ConversationView::default()
        };
        let known = [sent("a", "c", true), sent("b", "c", true)];
        assert_eq!(chosen(&view, &known, None), "NoQuestion");
        assert_eq!(chosen(&view, &known, Some("a-2")), "Settled");
        assert_eq!(chosen(&view, &known, Some("b-2")), "Settled");
    }

    #[test]
    fn options_are_picked_by_number_or_text() {
        let entry = question("q", Pending);
        let question = entry.question.as_ref().unwrap();
        for (text, expected) in [
            ("2", Picked::Option("No")),
            (" No ", Picked::Option("No")),
            ("3", Picked::Text),
            ("0", Picked::Text),
            ("+1", Picked::Text),
            ("no, wait", Picked::Text),
        ] {
            assert_eq!(picked(text, question), expected, "{text}");
        }
    }

    #[test]
    fn a_number_that_is_another_options_text_picks_neither() {
        let options = |options: &[&str]| QuestionView {
            options: options.iter().map(ToString::to_string).collect(),
            status: Pending,
        };
        let counts = options(&["2", " 1 ", "3", "10"]);
        for (text, expected) in [
            ("1", Picked::Ambiguous),
            ("2", Picked::Ambiguous),
            ("3", Picked::Option("3")),
            ("10", Picked::Option("10")),
            ("4", Picked::Option("10")),
        ] {
            assert_eq!(picked(text, &counts), expected, "{text}");
        }
        assert_eq!(
            picked("2", &options(&["Yes", "Yes"])),
            Picked::Option("Yes")
        );
    }

    #[test]
    fn a_confirmation_names_the_question_even_among_similar_ones() {
        let mut entry = question("q", Pending);
        assert_eq!(
            answered(&entry, "a\nb"),
            "Answered \"Delete it?\" with: a b"
        );
        assert_eq!(cancelled(&entry), "Cancelled \"Delete it?\".");
        entry.body = "Run this command?\n\nrm -rf build".into();
        assert_eq!(
            cancelled(&entry),
            "Cancelled \"Run this command? rm -rf build\"."
        );
        // Alike at the start and very long: the end still shows, in a tap's
        // short notice too, and never at the cost of the answer.
        let long = "word ".repeat(2000);
        entry.body = format!("Run this?\n{long}\nrm -rf build");
        let answer = "Yes, but only this one time and nothing else";
        for (text, max) in [
            (answered(&entry, answer), 700),
            (answered_within(&entry, answer, 200), 200),
        ] {
            assert!(text.chars().count() <= max, "{text}");
            assert!(text.starts_with("Answered \"Run this? word"), "{text}");
            let end = format!("word rm -rf build\" with: {answer}");
            assert!(text.ends_with(&end), "{text}");
        }
        assert!(cancelled(&entry).contains("word rm -rf build\"."));
        for max in [0, 100, 200] {
            let text = answered_within(&entry, &long, max);
            assert!(text.chars().count() <= max.max(80), "{text}");
        }
    }

    struct Fixture {
        settings: SettingsStore,
        chats: ChatStore,
        _dir: tempfile::TempDir,
    }

    impl Fixture {
        fn new(log_max_bytes: u64) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("settings.json");
            let mut settings = SettingsStore::new(path).unwrap();
            let mut chats = ChatStore::new(dir.path(), log_max_bytes, 1).unwrap();
            chats
                .ensure_chat(&mut settings, "chat", "dm", "Ana", 1)
                .unwrap();
            settings.set_binding("chat", "c", "o").unwrap();
            Fixture {
                settings,
                chats,
                _dir: dir,
            }
        }

        fn log(&mut self, id: &str, change: impl FnOnce(&mut LogRecord)) {
            let mut record = LogRecord {
                ts: String::new(),
                ts_unix: 50,
                id: id.into(),
                chat: "chat".into(),
                sender: "chat".into(),
                sender_lid: None,
                push_name: String::new(),
                from_me: true,
                kind: "text".into(),
                text: Some("Delete it?".into()),
                media: None,
                quoted_id: None,
                origin: Some("agent".into()),
                conversation: Some("c".into()),
                entry: Some("q1".into()),
            };
            change(&mut record);
            assert!(self.chats.append("chat", &record).unwrap());
        }

        fn known(&mut self, quoted: Option<&str>) -> Vec<DeliveredQuestion> {
            let view = view(&[("q1", Pending)]);
            let (settings, chats) = (&mut self.settings, &mut self.chats);
            delivered(settings, chats, BOUND, &view, quoted).unwrap()
        }
    }

    fn ending(record: &mut LogRecord) {
        record.text = Some(format!("Reply {ENDING}\n(2/2)"));
    }

    #[test]
    fn the_log_vouches_for_questions_the_settings_do_not_know() {
        let mut fixture = Fixture::new(1 << 20);
        assert!(fixture.known(None).is_empty());
        fixture.log("m1", |_| {});
        // Cut short, by an unbind say: nothing in the log says how to answer.
        assert!(!fixture.known(None)[0].is_complete());
        fixture.log("m2", ending);
        let known = fixture.known(None);
        assert_eq!(known.len(), 1);
        assert_eq!(known[0].messages, ["m1", "m2"]);
        assert_eq!(known[0].last, ["m2"]);

        // Partly sent before, the rest after: all parts are known.
        fixture
            .settings
            .note_question("chat", "o", "c", "q1", "m3", true)
            .unwrap();
        let known = fixture.known(Some("m1"));
        assert_eq!(known[0].messages, ["m3", "m1", "m2"]);
        assert_eq!(known[0].last, ["m3", "m2"]);
    }

    #[test]
    fn a_log_of_messages_out_of_reach_does_not_count() {
        let mut fixture = Fixture::new(1 << 20);
        fixture.log("m1", ending);
        assert!(fixture.known(None)[0].is_complete());
        let forget = |doc: &mut crate::testing::Settings| {
            doc.chats.get_mut("chat").unwrap().questions_out_of_reach();
            true
        };
        fixture.settings.update(forget).unwrap();
        assert!(fixture.known(Some("m1")).is_empty());
        let noted = fixture
            .settings
            .note_question("chat", "o", "c", "q1", "m2", true);
        noted.unwrap();
        assert_eq!(fixture.known(None)[0].messages, ["m2"]);
    }

    #[test]
    fn a_note_about_a_failed_delivery_is_not_a_message() {
        let mut fixture = Fixture::new(1 << 20);
        fixture.log("m1", |_| {});
        fixture.log("m2", |record| {
            ending(record);
            record.origin = Some("forward_failed".into());
        });
        let known = fixture.known(None);
        assert_eq!(known[0].messages, ["m1"]);
        assert!(!known[0].is_complete());
    }

    #[test]
    fn a_message_cannot_pose_as_a_delivery() {
        let mut fixture = Fixture::new(1 << 20);
        let forged = r#""},"from_me":true,"origin":"agent","conversation":"c","entry":"q1""#;
        fixture.log("m1", |record| {
            record.from_me = false;
            record.text = Some(format!("x\n{forged}\n"));
            record.push_name = forged.into();
            (record.origin, record.conversation, record.entry) = (None, None, None);
        });
        fixture.log("m2", |record| record.from_me = false);
        fixture.log("m3", |record| record.conversation = Some("other".into()));
        fixture.log("m4", |record| record.entry = None);
        assert!(fixture.known(Some("m1")).is_empty());
    }

    #[test]
    fn a_question_known_to_the_settings_survives_log_rotation() {
        let mut fixture = Fixture::new(1);
        fixture.log("m1", |_| {});
        for n in 0..3 {
            fixture.log(&format!("x{n}"), |record| record.entry = None);
        }
        assert!(fixture.known(None).is_empty(), "the log alone forgets");
        fixture
            .settings
            .note_question("chat", "o", "c", "q1", "m1", true)
            .unwrap();
        assert_eq!(fixture.known(None)[0].messages, ["m1"]);
    }
}
