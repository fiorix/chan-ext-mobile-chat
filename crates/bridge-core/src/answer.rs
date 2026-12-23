//! Which question, if any, a message from a chat answers.
//!
//! An answer can approve something that cannot be undone, so it only ever goes
//! to a question its sender must have meant: the one they replied to, or the
//! only one waiting, provided this chat had been sent all of it before they
//! wrote. In every other case nothing is answered and they are asked to say
//! which.

use anyhow::Result;

use crate::command;
use crate::host::{ConversationView, EntryView, QuestionStatus, QuestionView};
use crate::settings::{DeliveredQuestion, SettingsStore};
use crate::store::ChatStore;
use crate::transport::Transport;

/// Added to a delivery time taken from the local clock, which may differ from
/// the service's clock that stamps incoming messages. Erring this way asks
/// someone who answers within seconds to reply to the question instead.
pub(crate) const LOCAL_CLOCK_MARGIN_SECS: i64 = 5;

/// What an answer or a cancel applies to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Target<'a> {
    Question(&'a EntryView, &'a QuestionView),
    /// The question they replied to is not waiting for an answer, at least not
    /// in the conversation this chat is bound to. Do nothing.
    Settled,
    /// They may mean a question, but not certainly or not certainly which. Do
    /// nothing, and ask them to reply to the question.
    Unclear,
    /// This chat was sent no question that is waiting. Text is a prompt.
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

/// Decide what a message applies to. `delivered` comes from [`delivered`],
/// `quoted` is the message it replies to, and `sent_unix` when it was sent.
/// Times have whole seconds, so a question from the same second does not count
/// as earlier.
pub fn target<'a>(
    bound: BoundChat<'_>,
    view: &'a ConversationView,
    delivered: &[DeliveredQuestion],
    quoted: Option<&str>,
    sent_unix: i64,
) -> Target<'a> {
    let is_here = |known: &&DeliveredQuestion| known.is_from(bound.owner, bound.conversation);
    let replied_to = quoted.and_then(|quoted| {
        let has = |known: &&DeliveredQuestion| known.messages.iter().any(|id| id == quoted);
        delivered.iter().find(has)
    });
    if let Some(known) = replied_to {
        let waiting = Some(known)
            .filter(is_here)
            .and_then(|known| pending(view).find(|(entry, _)| entry.id == known.entry));
        return match waiting {
            Some((entry, question)) if known.complete_at.is_some() => {
                Target::Question(entry, question)
            }
            Some(_) => Target::Unclear,
            None => Target::Settled,
        };
    }
    let mut waiting = pending(view).map(|(entry, question)| {
        let known = delivered
            .iter()
            .filter(is_here)
            .find(|known| known.entry == entry.id);
        (entry, question, known)
    });
    let (first, second) = (waiting.next(), waiting.next());
    match (first, second) {
        (Some((entry, question, Some(known))), None)
            if quoted.is_none() && known.complete_at.is_some_and(|at| at < sent_unix) =>
        {
            Target::Question(entry, question)
        }
        (first, second) => {
            let mut all = first.into_iter().chain(second).chain(waiting);
            if all.any(|(_, _, known)| known.is_some()) {
                Target::Unclear
            } else {
                Target::NoQuestion
            }
        }
    }
}

/// The questions this chat was sent, for [`target`].
///
/// The settings are what counts. The chat's log fills in what they lack about
/// the bound conversation: questions sent before the settings kept them, or
/// that they no longer hold. It may have rotated away, and then the question
/// counts as never sent.
pub fn delivered<T: Transport>(
    settings: &mut SettingsStore<T::Settings>,
    chats: &mut ChatStore<T>,
    bound: BoundChat<'_>,
    view: &ConversationView,
    quoted: Option<&str>,
) -> Result<Vec<DeliveredQuestion>> {
    let chat = settings.chat(bound.chat).unwrap_or_default();
    let mut known = chat.questions;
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
    let from_settings = known.len();
    for part in chats.sent_parts(bound.chat, bound.conversation) {
        if !questions(view).any(|(entry, _)| entry.id == part.entry) {
            continue;
        }
        let index = position(&known, &part.entry).unwrap_or_else(|| {
            known.push(DeliveredQuestion {
                entry: part.entry.clone(),
                owner: bound.owner.to_string(),
                conversation: bound.conversation.to_string(),
                messages: Vec::new(),
                complete_at: Some(i64::MIN),
            });
            known.len() - 1
        });
        let item = &mut known[index];
        if index >= from_settings {
            // Parts still to be sent are in the forward cursor.
            let partial = part.failed
                || chat
                    .forward_pending
                    .iter()
                    .any(|pending| pending.id == part.entry);
            item.complete_at = item
                .complete_at
                .filter(|_| !partial)
                .map(|at| at.max(part.at.saturating_add(LOCAL_CLOCK_MARGIN_SECS)));
        }
        if !part.failed && !item.messages.contains(&part.message) {
            item.messages.push(part.message);
        }
    }
    Ok(known)
}

/// The option an answer picks: by its number, or by being its text.
pub fn picked<'a>(text: &str, question: &'a QuestionView) -> Option<&'a str> {
    let options = &question.options;
    command::answer_option(text)
        .and_then(|position| options.get(position - 1))
        .or_else(|| options.iter().find(|option| option.trim() == text.trim()))
        .map(String::as_str)
}

/// For [`Target::Settled`].
pub const REPLY_SETTLED: &str =
    "That question is no longer waiting for an answer. Nothing was sent.";

/// For a cancel with [`Target::NoQuestion`].
pub const REPLY_NOTHING_TO_CANCEL: &str = "There is no question to cancel in this chat.";

/// Tell the sender which question was answered, and with what.
pub fn answered(question: &EntryView, answer: &str) -> String {
    format!(
        "Answered \"{}\" with: {}",
        title(question),
        one_line(answer, 200)
    )
}

/// Tell the sender which question was cancelled.
pub fn cancelled(question: &EntryView) -> String {
    format!("Cancelled \"{}\".", title(question))
}

fn title(question: &EntryView) -> String {
    let body = question.body.trim();
    one_line(body.lines().next().unwrap_or_default(), 120)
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
    use crate::settings::{ForwardPending, SettingsDoc};
    use crate::store::LogRecord;
    use crate::testing::{ChatStore, Settings, SettingsStore};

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

    fn sent(entry: &str, conversation: &str, complete_at: Option<i64>) -> DeliveredQuestion {
        DeliveredQuestion {
            entry: entry.into(),
            owner: "o".into(),
            conversation: conversation.into(),
            messages: vec![format!("{entry}-1"), format!("{entry}-2")],
            complete_at,
        }
    }

    fn chosen(
        view: &ConversationView,
        delivered: &[DeliveredQuestion],
        quoted: Option<&str>,
    ) -> String {
        match target(BOUND, view, delivered, quoted, 100) {
            Target::Question(entry, _) => entry.id.clone(),
            other => format!("{other:?}"),
        }
    }

    use QuestionStatus::{Answered, Pending};

    #[test]
    fn the_only_question_is_answered_if_it_was_there_first() {
        let one = view(&[("q0", Answered), ("q1", Pending)]);
        assert_eq!(chosen(&one, &[sent("q1", "c", Some(99))], None), "q1");
        for (delivered, expected) in [
            (vec![], "NoQuestion"),
            (vec![sent("q0", "c", Some(1))], "NoQuestion"),
            (vec![sent("q1", "elsewhere", Some(1))], "NoQuestion"),
            (vec![sent("q1", "c", None)], "Unclear"),
            // The same second could be either way round.
            (vec![sent("q1", "c", Some(100))], "Unclear"),
            (vec![sent("q1", "c", Some(101))], "Unclear"),
        ] {
            assert_eq!(chosen(&one, &delivered, None), expected, "{delivered:?}");
        }
        assert_eq!(chosen(&view(&[]), &[], None), "NoQuestion");
    }

    #[test]
    fn several_questions_need_a_reply() {
        let two = view(&[("q1", Pending), ("q2", Pending)]);
        let both = [sent("q1", "c", Some(1)), sent("q2", "c", Some(1))];
        assert_eq!(chosen(&two, &both, None), "Unclear");
        assert_eq!(chosen(&two, &both[..1], None), "Unclear");
        assert_eq!(chosen(&two, &both[1..], None), "Unclear");
        assert_eq!(chosen(&two, &[], None), "NoQuestion");
        assert_eq!(chosen(&two, &both, Some("q2-1")), "q2", "any part counts");
        assert_eq!(chosen(&two, &both, Some("q1-2")), "q1");
    }

    #[test]
    fn a_reply_means_its_question_or_nothing() {
        let view = view(&[("q0", Answered), ("q1", Pending)]);
        let known = [
            sent("q0", "c", Some(1)),
            sent("q1", "c", Some(500)),
            sent("q9", "c", Some(1)),
            sent("p1", "elsewhere", Some(1)),
        ];
        assert_eq!(
            chosen(&view, &known, Some("q1-1")),
            "q1",
            "seen, by the reply"
        );
        for quoted in ["q0-1", "q9-1", "p1-1"] {
            assert_eq!(chosen(&view, &known, Some(quoted)), "Settled", "{quoted}");
        }
        // The same entry id in another conversation is another question.
        let elsewhere = [sent("q1", "elsewhere", Some(1))];
        assert_eq!(chosen(&view, &elsewhere, Some("q1-1")), "Settled");
        let early = [sent("q1", "c", Some(1))];
        assert_eq!(chosen(&view, &early, Some("other")), "Unclear");
        let partial = [sent("q1", "c", None)];
        assert_eq!(chosen(&view, &partial, Some("q1-1")), "Unclear");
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
        let known = [sent("a", "c", Some(1)), sent("b", "c", Some(1))];
        assert_eq!(chosen(&view, &known, None), "NoQuestion");
        assert_eq!(chosen(&view, &known, Some("a-1")), "Settled");
        assert_eq!(chosen(&view, &known, Some("b-1")), "Settled");
    }

    #[test]
    fn options_are_picked_by_number_or_text() {
        let entry = question("q", Pending);
        let question = entry.question.as_ref().unwrap();
        for (text, expected) in [
            ("2", Some("No")),
            (" No ", Some("No")),
            ("3", None),
            ("0", None),
            ("no, wait", None),
        ] {
            assert_eq!(picked(text, question), expected, "{text}");
        }
        assert_eq!(
            answered(&entry, "a\nb"),
            "Answered \"Delete it?\" with: a b"
        );
        assert_eq!(cancelled(&entry), "Cancelled \"Delete it?\".");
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

    #[test]
    fn the_log_vouches_for_questions_the_settings_do_not_know() {
        let mut fixture = Fixture::new(1 << 20);
        assert!(fixture.known(None).is_empty());
        fixture.log("m1", |_| {});
        fixture.log("m2", |record| record.ts_unix = 60);
        let known = fixture.known(None);
        assert_eq!(known.len(), 1);
        assert_eq!(known[0].messages, ["m1", "m2"]);
        assert_eq!(known[0].complete_at, Some(60 + LOCAL_CLOCK_MARGIN_SECS));

        // Partly sent before, the rest after: all parts can be replied to.
        fixture
            .settings
            .note_question("chat", "o", "c", "q1", "m3", Some(70))
            .unwrap();
        let known = fixture.known(Some("m1"));
        assert_eq!(known[0].messages, ["m3", "m1", "m2"]);
        assert_eq!(known[0].complete_at, Some(70));
    }

    #[test]
    fn a_question_that_did_not_fully_arrive_is_not_complete() {
        let mut fixture = Fixture::new(1 << 20);
        fixture.log("m1", |_| {});
        fixture
            .settings
            .update(|settings: &mut Settings| {
                let chat = settings.chats_mut().get_mut("chat").unwrap();
                chat.forward_pending.push(ForwardPending {
                    id: "q1".into(),
                    ..ForwardPending::default()
                });
                true
            })
            .unwrap();
        assert_eq!(fixture.known(None)[0].complete_at, None);

        let mut fixture = Fixture::new(1 << 20);
        fixture.log("m1", |_| {});
        fixture.log("m2", |record| record.origin = Some("forward_failed".into()));
        let known = fixture.known(None);
        assert_eq!(known[0].complete_at, None);
        assert_eq!(known[0].messages, ["m1"]);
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
            .note_question("chat", "o", "c", "q1", "m1", Some(50))
            .unwrap();
        assert_eq!(fixture.known(None)[0].messages, ["m1"]);
    }
}
