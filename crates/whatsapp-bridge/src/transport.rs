//! WhatsApp as a [`bridge_core::transport::Transport`]: its names, its settings
//! document, and how an entry is rendered for it. The aliases name the core's
//! generic types for this transport.

use bridge_core::host::EntryView;
use bridge_core::transport::{Rendered, Transport, ends_with_instructions};

pub use bridge_core::route_out::{primed_cursor, primed_cursor_with_questions};
pub use bridge_core::store::ChatMeta;

use crate::settings::Settings;
use crate::whatsapp_text::{self, CHUNK_MAX_CHARS};

/// The marker type for WhatsApp.
pub struct WhatsApp;

pub type ChatStore = bridge_core::store::ChatStore<WhatsApp>;
pub type Forwarder<S> = bridge_core::route_out::Forwarder<WhatsApp, S>;
pub type ForwarderSet<S> = bridge_core::route_out::ForwarderSet<WhatsApp, S>;

impl Transport for WhatsApp {
    const NAME: &'static str = "WhatsApp";
    const LOG_TAG: &'static str = "whatsapp";
    const ID_PREFIX: &'static str = "wa";
    type Settings = Settings;

    fn render(entry: &EntryView) -> Rendered {
        let text = match entry.kind.as_str() {
            "question" => render_question(entry),
            _ => whatsapp_text::render(&entry.body),
        };
        let chunks = whatsapp_text::chunk(&text, CHUNK_MAX_CHARS);
        Rendered { text, chunks }
    }

    fn ends_question(logged: &str) -> bool {
        ends_with_instructions(logged, CLOSING)
    }
}

/// How every question ends, also as earlier builds sent it.
const CLOSING: &str = "/agent <your answer>, or /agent cancel";

/// The question text, in exactly this shape:
///
/// ```text
/// *Question from claude*
/// Where should we run this?
///
/// 1. Local
/// 2. Remote
///
/// Reply to this message with /agent 1, or /agent <your answer>, or /agent cancel
/// ```
///
/// Without options, `/agent 1` is left out.
pub fn render_question(entry: &EntryView) -> String {
    let mut out = format!("*Question from {}*\n", entry.agent_name);
    out.push_str(&whatsapp_text::render(&entry.body));
    let mut by_number = "";
    if let Some(question) = &entry.question
        && !question.options.is_empty()
    {
        by_number = "/agent 1, or ";
        out.push_str("\n\n");
        for (index, option) in question.options.iter().enumerate() {
            out.push_str(&format!("{}. {}\n", index + 1, option));
        }
        out.pop();
    }
    out.push_str(&format!(
        "\n\nReply to this message with {by_number}{CLOSING}"
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::activity::{Activity, EventBody, Outcome};
    use crate::client::{ChatId, SendFailure, SendFailureKind, Sink};
    use crate::settings::SettingsStore;
    use anyhow::Result;
    use bridge_core::host::{
        ConversationView, Host, QuestionStatus, QuestionView, Resolved, SendRequest,
    };
    use bridge_core::route_out::{MAX_ENTRY_FAILURES, READY_NOTE_AFTER};
    use bridge_core::store::LogRecord;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::Duration;
    use tokio::sync::{Mutex, Notify, broadcast};

    const JID: &str = "5511987654321@s.whatsapp.net";
    const OWNER: &str = "owner:ws";
    const CONV: &str = "conv1";

    #[derive(Default)]
    struct RecordingSink {
        sent: StdMutex<Vec<String>>,
        /// Fail any send whose text contains this.
        fail_containing: StdMutex<Option<String>>,
        /// Report the transport as down.
        offline: StdMutex<bool>,
    }

    impl RecordingSink {
        fn fail_containing(&self, text: &str) {
            *self.fail_containing.lock().unwrap() = Some(text.to_string());
        }

        fn set_offline(&self, offline: bool) {
            *self.offline.lock().unwrap() = offline;
        }

        fn bodies(&self) -> Vec<String> {
            self.sent.lock().unwrap().clone()
        }
    }

    impl Sink for RecordingSink {
        async fn send_text(&self, _chat: &ChatId, text: &str) -> Result<String> {
            if *self.offline.lock().unwrap() {
                return Err(SendFailure::new(SendFailureKind::Unavailable, "offline").into());
            }
            if self
                .fail_containing
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|needle| text.contains(needle))
            {
                return Err(SendFailure::new(SendFailureKind::Rejected, "refused").into());
            }
            let mut sent = self.sent.lock().unwrap();
            sent.push(text.to_string());
            Ok(format!("wa-msg-{}", sent.len() - 1))
        }
    }

    /// One conversation that never notifies.
    struct FakeHost {
        view: StdMutex<ConversationView>,
        updates: broadcast::Sender<()>,
    }

    impl FakeHost {
        fn bind(&self, view: ConversationView) {
            *self.view.lock().unwrap() = view;
        }
    }

    impl Host for FakeHost {
        fn resolve<'a>(
            &'a self,
            _owner: &'a str,
            _conversation: &'a str,
        ) -> Pin<Box<dyn Future<Output = Resolved> + Send + 'a>> {
            Box::pin(async { Resolved::Found(self.view.lock().unwrap().clone()) })
        }

        fn send<'a>(
            &'a self,
            _owner: &'a str,
            _conversation: &'a str,
            _send: SendRequest,
        ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
            Box::pin(async { Ok(()) })
        }

        fn subscribe<'a>(
            &'a self,
            _owner: &'a str,
        ) -> Pin<Box<dyn Future<Output = Option<broadcast::Receiver<()>>> + Send + 'a>> {
            Box::pin(async { Some(self.updates.subscribe()) })
        }
    }

    struct Fixture {
        settings: Arc<Mutex<SettingsStore>>,
        chats: Arc<Mutex<ChatStore>>,
        sink: Arc<RecordingSink>,
        host: Arc<FakeHost>,
        root: tempfile::TempDir,
        reply_progress: bool,
    }

    /// A recorded chat bound to an empty conversation.
    fn fixture(reply_progress: bool) -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let mut chats = ChatStore::new(root.path(), 1024 * 1024, 10).unwrap();
        let mut settings = SettingsStore::new(root.path().join("settings.json")).unwrap();
        settings
            .set_binding_at(JID, CONV, OWNER, None, Vec::new())
            .unwrap();
        chats
            .ensure_chat(&mut settings, JID, "dm", "Alex", 1_700_000_000)
            .unwrap();
        Fixture {
            settings: Arc::new(Mutex::new(settings)),
            chats: Arc::new(Mutex::new(chats)),
            sink: Arc::new(RecordingSink::default()),
            host: Arc::new(FakeHost {
                view: StdMutex::default(),
                updates: broadcast::channel(1).0,
            }),
            root,
            reply_progress,
        }
    }

    impl Fixture {
        fn forwarder(&self) -> Forwarder<RecordingSink> {
            Forwarder::new(
                self.settings.clone(),
                self.chats.clone(),
                self.sink.clone(),
                self.host.clone(),
                self.reply_progress,
            )
        }

        fn saved(&self) -> crate::settings::ChatSettings {
            let path = self.root.path().join("settings.json");
            let settings: Settings = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
            settings.chats[JID].clone()
        }

        fn last_forwarded(&self) -> Option<String> {
            self.saved().last_forwarded_entry
        }

        /// The bridge-traffic log records.
        fn sent_records(&self) -> Vec<LogRecord> {
            let dir = self.saved().dir.expect("chat directory indexed");
            let log = self.root.path().join("chats").join(dir).join("log.jsonl");
            std::fs::read_to_string(log)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .filter(|record: &LogRecord| record.from_me)
                .collect()
        }
    }

    fn entry(id: &str, kind: &str, body: &str) -> EntryView {
        EntryView {
            id: id.to_string(),
            kind: kind.to_string(),
            body: body.to_string(),
            role: "assistant".to_string(),
            agent_name: "claude".to_string(),
            question: None,
        }
    }

    fn question(id: &str, body: &str, options: &[&str]) -> EntryView {
        EntryView {
            question: Some(QuestionView {
                options: options.iter().map(ToString::to_string).collect(),
                status: QuestionStatus::Pending,
            }),
            ..entry(id, "question", body)
        }
    }

    fn view(entries: Vec<EntryView>) -> ConversationView {
        ConversationView {
            entries,
            ..ConversationView::default()
        }
    }

    fn transcript() -> ConversationView {
        view(vec![
            EntryView {
                role: "user".to_string(),
                ..entry("u1", "message", "ignored: a user entry")
            },
            entry("m1", "message", "The build is **green**."),
            entry("p1", "progress", "Still testing..."),
            question("q1", "Where should we run this?", &["Local", "Remote"]),
        ])
    }

    fn outbound(activity: &Activity) -> Vec<(Outcome, Option<String>)> {
        activity
            .backfill(0, usize::MAX, usize::MAX)
            .events
            .iter()
            .filter_map(|event| match &event.body {
                EventBody::Outbound(outbound) => Some((outbound.outcome, outbound.entry.clone())),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn question_rendering_matches_the_plan_shape() {
        let rendered = render_question(&question(
            "q1",
            "Where should we run this?",
            &["Local", "Remote"],
        ));
        assert_eq!(
            rendered,
            "*Question from claude*\n\
            Where should we run this?\n\n\
            1. Local\n\
            2. Remote\n\n\
            Reply to this message with /agent 1, or /agent <your answer>, or /agent cancel"
        );
        let open = render_question(&question("q1", "What next?", &[]));
        assert_eq!(
            open,
            "*Question from claude*\nWhat next?\n\n\
            Reply to this message with /agent <your answer>, or /agent cancel"
        );
    }

    /// Only that message can be replied to with an answer.
    #[test]
    fn the_last_message_of_a_question_is_recognized() {
        for words in (0..1700).step_by(17) {
            let body = "word ".repeat(words) + "Reply with /agent <your answer>, or /agent cancel";
            let entry = question("q1", &body, &["Local", "Remote"]);
            let chunks = WhatsApp::render(&entry).chunks;
            let (last, earlier) = chunks.split_last().unwrap();
            assert!(WhatsApp::ends_question(last), "{last}");
            assert!(!earlier.iter().any(|chunk| WhatsApp::ends_question(chunk)));
        }
        let before = "Where?\n\nReply /agent 1, or /agent <your answer>, or /agent cancel";
        assert!(WhatsApp::ends_question(before));
        assert!(WhatsApp::ends_question(&format!("{before}\n(2/2)")));
        assert!(!WhatsApp::ends_question("Where?\n(1/2)"));
    }

    #[tokio::test]
    async fn forwards_message_progress_and_question_and_logs_sends() {
        let fixture = fixture(true);
        fixture.host.bind(transcript());
        let forwarded = fixture
            .forwarder()
            .forward_once(JID, OWNER, CONV)
            .await
            .unwrap();
        assert_eq!(forwarded, 3, "message, progress and question all forward");

        let bodies = fixture.sink.bodies();
        assert_eq!(bodies[0], "The build is *green*.");
        assert_eq!(bodies[1], "Still testing...");
        assert_eq!(
            bodies[2],
            "*Question from claude*\nWhere should we run this?\n\n1. Local\n2. Remote\n\nReply to this message with /agent 1, or /agent <your answer>, or /agent cancel"
        );
        // The user entry never forwards.
        assert!(!bodies.iter().any(|body| body.contains("ignored")));

        // The watermark advanced past the last assistant entry.
        assert_eq!(fixture.last_forwarded().as_deref(), Some("q1"));

        // Every send is logged as bridge traffic with conversation and entry.
        let records = fixture.sent_records();
        assert_eq!(records.len(), 3);
        assert!(
            records
                .iter()
                .all(|record| record.origin.as_deref() == Some("agent"))
        );
        assert!(
            records
                .iter()
                .all(|record| record.conversation.as_deref() == Some(CONV))
        );
        let entry_ids: Vec<_> = records
            .iter()
            .map(|record| record.entry.as_deref().unwrap())
            .collect();
        assert_eq!(entry_ids, vec!["m1", "p1", "q1"]);
    }

    #[tokio::test]
    async fn long_bodies_chunk_with_markers() {
        let fixture = fixture(true);
        let long = "word ".repeat(2000);
        fixture.host.bind(ConversationView {
            entries: vec![entry("m1", "message", &long)],
            ..ConversationView::default()
        });
        assert_eq!(
            fixture
                .forwarder()
                .forward_once(JID, OWNER, CONV)
                .await
                .unwrap(),
            1
        );
        let bodies = fixture.sink.bodies();
        assert!(
            bodies.len() > 1,
            "the body must chunk: {} chunks",
            bodies.len()
        );
        assert!(bodies[0].ends_with("(1/2)") || bodies[0].contains("(1/"));
        let total: usize = bodies.iter().map(|body| body.chars().count()).sum();
        assert!(total > 2000 * 5, "no chunk lost: {total}");
    }

    #[tokio::test]
    async fn a_forwarded_entry_is_reported_with_its_message_id() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("e1", "reply", "the answer")]));
        let activity = Arc::new(Activity::default());
        let forwarder = fixture.forwarder().with_observer(activity.clone());
        forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
        assert_eq!(
            outbound(&activity),
            [(Outcome::Forwarded, Some("e1".to_string()))]
        );
        let held = activity.chat_events(JID, 1, usize::MAX);
        let EventBody::Outbound(sent) = &held.events[0].body else {
            panic!("an outbound event");
        };
        assert_eq!(sent.id.as_deref(), Some("wa-msg-0"));
    }

    #[tokio::test]
    async fn a_failing_send_shows_the_chat_blocked_until_it_clears() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("e1", "reply", "the answer")]));
        fixture.sink.set_offline(true);
        let activity = Arc::new(Activity::default());
        let forwarder = fixture.forwarder().with_observer(activity.clone());
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        assert!(forwarder.forward_once(JID, OWNER, CONV).await.is_err());
        let blocked = activity.overview().chats[0].blocked.clone().unwrap();
        assert_eq!((blocked.entry.as_str(), blocked.attempts), ("e1", 2));
        assert!(blocked.detail.unwrap().contains("offline"));

        fixture.sink.set_offline(false);
        forwarder.forward_once(JID, OWNER, CONV).await.unwrap();
        assert_eq!(activity.overview().chats[0].blocked, None);
        assert_eq!(outbound(&activity).last().unwrap().0, Outcome::Forwarded);
    }

    #[tokio::test(start_paused = true)]
    async fn a_skipped_entry_is_reported_and_stops_blocking() {
        let fixture = fixture(true);
        fixture.host.bind(view(vec![
            entry("bad", "reply", "POISON"),
            entry("good", "reply", "the next answer"),
        ]));
        fixture.sink.fail_containing("POISON");
        let activity = Arc::new(Activity::default());
        let forwarder = fixture.forwarder().with_observer(activity.clone());
        for _ in 0..MAX_ENTRY_FAILURES {
            let _ = forwarder.forward_once(JID, OWNER, CONV).await;
        }
        let events = outbound(&activity);
        assert!(events.contains(&(Outcome::Skipped, Some("bad".to_string()))));
        assert_eq!(
            events.last(),
            Some(&(Outcome::Forwarded, Some("good".to_string())))
        );
        assert_eq!(activity.overview().chats[0].blocked, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_send_parked_on_an_outage_shows_the_chat_blocked() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("e1", "reply", "the answer")]));
        let sink = Arc::new(OutageSink::default());
        let activity = Arc::new(Activity::default());
        let forwarder = Arc::new(
            Forwarder::new(
                fixture.settings.clone(),
                fixture.chats.clone(),
                sink.clone(),
                fixture.host.clone(),
                true,
            )
            .with_observer(activity.clone()),
        );
        let task = tokio::spawn({
            let forwarder = forwarder.clone();
            async move { forwarder.forward_once(JID, OWNER, CONV).await }
        });
        tokio::time::sleep(READY_NOTE_AFTER + Duration::from_millis(10)).await;
        let blocked = activity.overview().chats[0].blocked.clone().unwrap();
        assert_eq!(blocked.attempts, 0, "waiting for a connection is not a try");
        assert!(blocked.detail.unwrap().contains("reconnect"));

        sink.release.notify_one();
        task.await.unwrap().unwrap();
        assert_eq!(activity.overview().chats[0].blocked, None);
        assert_eq!(sink.sent.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn unbinding_a_blocked_chat_clears_its_blocked_state() {
        let fixture = fixture(true);
        fixture
            .host
            .bind(view(vec![entry("e1", "reply", "the answer")]));
        fixture.sink.set_offline(true);
        let activity = Arc::new(Activity::default());
        let mut set = ForwarderSet::new(
            fixture.settings.clone(),
            fixture.chats.clone(),
            fixture.sink.clone(),
            fixture.host.clone(),
            true,
        )
        .with_observer(activity.clone());
        set.sync().await.unwrap();
        let shown = activity.clone();
        wait_for(move || {
            shown
                .overview()
                .chats
                .first()
                .is_some_and(|chat| chat.blocked.is_some())
        })
        .await;
        fixture.settings.lock().await.clear_binding(JID).unwrap();
        set.sync().await.unwrap();
        assert_eq!(activity.overview().chats[0].blocked, None);
    }

    /// Parks in `ready` until released, as a client that is down does.
    #[derive(Default)]
    struct OutageSink {
        release: Notify,
        sent: StdMutex<Vec<String>>,
    }

    impl Sink for OutageSink {
        async fn ready(&self) -> Result<bool> {
            self.release.notified().await;
            Ok(true)
        }

        async fn send_text(&self, _chat: &ChatId, text: &str) -> Result<String> {
            self.sent.lock().unwrap().push(text.to_string());
            Ok("wa-parked".to_string())
        }
    }

    async fn wait_for(condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !condition() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("condition timed out");
    }
}
