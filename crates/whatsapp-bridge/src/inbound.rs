//! The hand-off from the WhatsApp client to the router.
//!
//! [`InboundGate::admit`] runs inline on the client's event dispatch, so it
//! never waits: it notes the message in the bounded chat registry and queues
//! it only for a chat being recorded. The queue is bounded by count and bytes.
//! When routing falls behind, new messages are dropped and counted rather than
//! held in memory or allowed to back up into the client. The same point feeds
//! the [`Activity`] record, so unrecorded chats can be watched without entering
//! the queue.

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::mpsc;

use crate::activity::{Activity, Outcome};
use crate::client::Inbound;
use crate::command::{self, Identity};
use crate::discovery::ChatRegistry;
use crate::route_in::lid_counterpart;
use crate::settings::RecordedChats;

/// Most messages waiting for the router.
pub const INBOUND_QUEUE_MESSAGES: usize = 1024;

/// Most bytes of message content waiting for the router.
pub const INBOUND_QUEUE_BYTES: usize = 64 * 1024 * 1024;

/// Bookkeeping charged per queued message on top of its variable fields.
const MESSAGE_OVERHEAD_BYTES: usize = 512;

/// The producer side of the inbound queue.
pub struct InboundGate {
    seen: Arc<Mutex<ChatRegistry>>,
    recorded: RecordedChats,
    tx: mpsc::Sender<(Inbound, usize)>,
    bytes: Arc<AtomicUsize>,
    max_bytes: usize,
    dropped: AtomicU64,
    activity: Arc<Activity>,
}

/// The router's side of the inbound queue.
pub struct InboundQueue {
    rx: mpsc::Receiver<(Inbound, usize)>,
    bytes: Arc<AtomicUsize>,
}

impl InboundQueue {
    pub async fn recv(&mut self) -> Option<Inbound> {
        let (inbound, weight) = self.rx.recv().await?;
        self.bytes.fetch_sub(weight, Ordering::AcqRel);
        Some(inbound)
    }
}

impl InboundGate {
    pub fn new(seen: Arc<Mutex<ChatRegistry>>, recorded: RecordedChats) -> (Self, InboundQueue) {
        Self::bounded(seen, recorded, INBOUND_QUEUE_MESSAGES, INBOUND_QUEUE_BYTES)
    }

    fn bounded(
        seen: Arc<Mutex<ChatRegistry>>,
        recorded: RecordedChats,
        max_messages: usize,
        max_bytes: usize,
    ) -> (Self, InboundQueue) {
        let (tx, rx) = mpsc::channel(max_messages);
        let bytes = Arc::new(AtomicUsize::new(0));
        let gate = InboundGate {
            seen,
            recorded,
            tx,
            bytes: bytes.clone(),
            max_bytes,
            dropped: AtomicU64::new(0),
            activity: Arc::new(Activity::default()),
        };
        (gate, InboundQueue { rx, bytes })
    }

    /// Report into a shared activity record.
    pub fn with_activity(mut self, activity: Arc<Activity>) -> Self {
        self.activity = activity;
        self
    }

    /// How many recorded-chat messages were dropped because the queue was full.
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Take one message off the client. Never blocks.
    pub fn admit(&self, mut inbound: Inbound) {
        inbound.activity_seq = Some(self.observe(&inbound));
        if !self.recorded.contains(&inbound.chat.0) {
            self.note_unrecorded_sender(&inbound);
            self.note(&inbound, Outcome::Ignored, None);
            return;
        }
        let weight = weight(&inbound);
        let reserved = self
            .bytes
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(weight)
                    .filter(|total| *total <= self.max_bytes)
            })
            .is_ok();
        if !reserved {
            self.note_dropped(&inbound);
            return;
        }
        if let Err(error) = self.tx.try_send((inbound, weight)) {
            self.bytes.fetch_sub(weight, Ordering::AcqRel);
            self.note_dropped(&error.into_inner().0);
        }
    }

    fn note(&self, inbound: &Inbound, outcome: Outcome, detail: Option<&str>) {
        self.activity.outcome(
            &inbound.chat.0,
            &inbound.id,
            inbound.activity_seq,
            outcome,
            detail,
        );
    }

    fn note_dropped(&self, inbound: &Inbound) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
        self.note(inbound, Outcome::QueueDropped, None);
    }

    /// Show a message whose content the bridge does not extract. It reaches
    /// neither the registry nor the router, so it can never act.
    pub fn watch_only(&self, inbound: &Inbound, kind: &'static str) {
        let seq = self.activity.message_as(inbound, kind);
        self.activity.outcome(
            &inbound.chat.0,
            &inbound.id,
            Some(seq),
            Outcome::Ignored,
            Some("content type not handled by the bridge"),
        );
    }

    /// The one point every inbound message passes, recorded or not, before
    /// anything decides whether to keep it. In-memory and bounded. Returns the
    /// message's sequence number in the activity record.
    fn observe(&self, inbound: &Inbound) -> u64 {
        let seq = self.activity.message(inbound);
        // On the account's own messages the push name is the account's.
        let name = (!inbound.from_me).then_some(inbound.push_name.as_str());
        let now = chrono::Utc::now().timestamp().max(0);
        let at = inbound.timestamp_unix.clamp(0, now) as u64;
        self.seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .observe(&inbound.chat.0, inbound.is_group, name, at);
        seq
    }

    /// Mark a LID sender in a chat the router will not see. Only a counterpart
    /// stated by the message counts here: the library lookup runs in the
    /// router, once the chat is recorded.
    fn note_unrecorded_sender(&self, inbound: &Inbound) {
        if inbound.from_me {
            return;
        }
        if let Some(Identity::Lid(lid)) = command::identity(&inbound.sender) {
            // Only a live statement could pin this sender once the chat is recorded.
            let stated = !inbound.is_offline
                && lid_counterpart(&inbound.sender, inbound.sender_alt.as_deref()).is_some();
            let jid = format!("{lid}@lid");
            let mut seen = self
                .seen
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if stated {
                seen.note_lid_sender(&inbound.chat.0, &jid, true);
            } else {
                seen.flag_sender(&inbound.chat.0, &jid, Some(&inbound.push_name), false);
            }
        }
    }
}

/// What a queued message holds in memory.
fn weight(inbound: &Inbound) -> usize {
    let media = inbound.media.as_ref().map_or(0, |media| {
        media.download.retained_bytes()
            + media.mime.as_ref().map_or(0, String::len)
            + media.file_name.as_ref().map_or(0, String::len)
            + media.caption.as_ref().map_or(0, String::len)
    });
    MESSAGE_OVERHEAD_BYTES
        + inbound.id.len()
        + inbound.chat.0.len()
        + inbound.sender.len()
        + inbound.sender_alt.as_ref().map_or(0, String::len)
        + inbound.push_name.len()
        + inbound.timestamp.len()
        + inbound.text.len()
        + inbound
            .quoted_id
            .as_ref()
            .map_or(0, |quoted| quoted.id.len())
        + media
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::{ChatId, InboundKind};
    use crate::settings::SettingsStore;

    const RECORDED: &str = "5511987654321@s.whatsapp.net";
    const STRANGER: &str = "120363999999999999@g.us";

    fn message(chat: &str, id: usize, text: &str) -> Inbound {
        Inbound {
            id: format!("id-{id}"),
            chat: ChatId(chat.to_string()),
            sender: "447700900123@s.whatsapp.net".to_string(),
            sender_alt: None,
            push_name: "Alex".to_string(),
            timestamp: "2026-09-07T12:34:56Z".to_string(),
            timestamp_unix: 1_757_248_496,
            from_me: false,
            is_group: chat.ends_with("@g.us"),
            kind: InboundKind::Text,
            text: text.to_string(),
            media: None,
            quoted_id: None,
            activity_seq: None,
            is_offline: false,
        }
    }

    /// The next queued message, failing rather than hanging when there is none.
    async fn next(queue: &mut InboundQueue) -> Inbound {
        tokio::time::timeout(std::time::Duration::from_secs(5), queue.recv())
            .await
            .expect("a message is queued")
            .expect("the queue is open")
    }

    fn store(dir: &tempfile::TempDir) -> SettingsStore {
        let mut store = SettingsStore::new(dir.path().join("settings.json")).unwrap();
        store.set_record(RECORDED, true).unwrap();
        store
    }

    fn gate(
        store: &SettingsStore,
        messages: usize,
        bytes: usize,
    ) -> (InboundGate, InboundQueue, Arc<Mutex<ChatRegistry>>) {
        let seen = Arc::new(Mutex::new(ChatRegistry::new()));
        let (gate, queue) = InboundGate::bounded(seen.clone(), store.recorded(), messages, bytes);
        (gate, queue, seen)
    }

    #[tokio::test]
    async fn an_unrecorded_chat_is_observed_but_never_queued() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, queue, seen) = gate(&store, 8, 1024 * 1024);
        let body = "x".repeat(4096);
        for n in 0..10_000 {
            gate.admit(message(STRANGER, n, &body));
        }
        assert_eq!(queue.rx.len(), 0, "nothing queued for an unrecorded chat");
        assert_eq!(gate.dropped(), 0, "and nothing counted as lost");
        let chats = seen.lock().unwrap().list();
        assert_eq!(chats.len(), 1);
        assert_eq!(chats[0].jid, STRANGER);
    }

    #[tokio::test]
    async fn a_recorded_chat_is_queued_in_order() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, mut queue, seen) = gate(&store, 8, 1024 * 1024);
        for n in 0..3 {
            gate.admit(message(RECORDED, n, "hello"));
        }
        for n in 0..3 {
            assert_eq!(next(&mut queue).await.id, format!("id-{n}"));
        }
        assert_eq!(seen.lock().unwrap().list().len(), 1);
        assert_eq!(queue.bytes.load(Ordering::Acquire), 0, "bytes are released");
    }

    #[tokio::test]
    async fn the_queue_drops_and_counts_past_its_message_bound() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, mut queue, _seen) = gate(&store, 4, 1024 * 1024);
        for n in 0..10 {
            gate.admit(message(RECORDED, n, "hello"));
        }
        assert_eq!(queue.rx.len(), 4);
        assert_eq!(gate.dropped(), 6);
        assert_eq!(next(&mut queue).await.id, "id-0", "the oldest stay");
        gate.admit(message(RECORDED, 10, "hello"));
        assert_eq!(queue.rx.len(), 4, "room frees as the router reads");
        assert_eq!(gate.dropped(), 6);
    }

    #[tokio::test]
    async fn the_queue_drops_and_counts_past_its_byte_bound() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let body = "x".repeat(4096);
        let one = weight(&message(RECORDED, 0, &body));
        let (gate, mut queue, _seen) = gate(&store, 100, one * 2 + one / 2);
        for n in 0..5 {
            gate.admit(message(RECORDED, n, &body));
        }
        assert_eq!(queue.rx.len(), 2);
        assert_eq!(gate.dropped(), 3);
        next(&mut queue).await;
        gate.admit(message(RECORDED, 5, &body));
        assert_eq!(queue.rx.len(), 2, "reading releases the bytes");
        assert_eq!(gate.dropped(), 3);
    }

    #[tokio::test]
    async fn enabling_and_disabling_a_chat_moves_the_gate_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store(&dir);
        let (gate, queue, _seen) = gate(&store, 8, 1024 * 1024);
        gate.admit(message(STRANGER, 0, "before"));
        assert_eq!(queue.rx.len(), 0);
        store.set_record(STRANGER, true).unwrap();
        gate.admit(message(STRANGER, 1, "after"));
        assert_eq!(queue.rx.len(), 1);
        store.set_record(STRANGER, false).unwrap();
        gate.admit(message(STRANGER, 2, "off again"));
        assert_eq!(queue.rx.len(), 1);
    }

    #[tokio::test]
    async fn a_hand_edit_reaches_the_gate_on_reload() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = store(&dir);
        let (gate, queue, _seen) = gate(&store, 8, 1024 * 1024);
        let path = dir.path().join("settings.json");
        let mut settings: crate::settings::Settings =
            serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        settings
            .chats
            .entry(STRANGER.to_string())
            .or_default()
            .record = true;
        std::thread::sleep(std::time::Duration::from_millis(5));
        std::fs::write(&path, serde_json::to_vec(&settings).unwrap()).unwrap();
        store.get();
        gate.admit(message(STRANGER, 0, "hand enabled"));
        assert_eq!(queue.rx.len(), 1);
    }

    #[tokio::test]
    async fn an_unrecorded_lid_sender_is_marked_without_being_queued() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, queue, seen) = gate(&store, 8, 1024 * 1024);
        let lid_chat = "12345678901234@lid";
        let mut unresolved = message(lid_chat, 0, "hello");
        unresolved.sender = "12345678901234:7@lid".to_string();
        gate.admit(unresolved.clone());
        assert_eq!(queue.rx.len(), 0);
        let unresolved_lid = || seen.lock().unwrap().list()[0].unresolved_lid.clone();
        assert_eq!(unresolved_lid().as_deref(), Some(lid_chat));
        unresolved.sender_alt = Some("447700900123@s.whatsapp.net".to_string());
        gate.admit(unresolved);
        assert_eq!(unresolved_lid(), None);
    }

    /// The outcomes recorded for one message id, in order.
    fn outcomes(activity: &Activity, id: &str) -> Vec<Outcome> {
        activity
            .backfill(0, usize::MAX, usize::MAX)
            .events
            .iter()
            .filter_map(|event| match &event.body {
                crate::activity::EventBody::Outcome {
                    id: outcome_id,
                    outcome,
                    ..
                } if outcome_id == id => Some(*outcome),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn an_unrecorded_message_is_watchable_and_marked_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, queue, _seen) = gate(&store, 8, 1024 * 1024);
        let activity = Arc::new(Activity::default());
        let gate = gate.with_activity(activity.clone());
        gate.admit(message(STRANGER, 7, "psst"));
        assert_eq!(queue.rx.len(), 0);
        assert_eq!(outcomes(&activity, "id-7"), [Outcome::Ignored]);
        let overview = activity.overview();
        assert_eq!(overview.chats[0].jid, STRANGER);
        assert_eq!(overview.chats[0].preview, "psst");
    }

    #[tokio::test]
    async fn two_messages_with_one_id_keep_their_own_outcomes() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, mut queue, _seen) = gate(&store, 8, 1024 * 1024);
        let activity = Arc::new(Activity::default());
        let gate = gate.with_activity(activity.clone());
        gate.admit(message(RECORDED, 1, "first"));
        gate.admit(message(RECORDED, 1, "spoofed id"));
        let first = next(&mut queue).await;
        let second = next(&mut queue).await;
        assert_eq!(first.id, second.id);
        assert_ne!(first.activity_seq, second.activity_seq);
        assert!(first.activity_seq.is_some());
    }

    #[tokio::test]
    async fn an_offline_statement_does_not_clear_an_unrecorded_senders_marker() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, _queue, seen) = gate(&store, 8, 1024 * 1024);
        let lid_chat = "12345678901234@lid";
        let mut offline = message(lid_chat, 0, "hello");
        offline.sender = "12345678901234:7@lid".to_string();
        offline.sender_alt = Some("447700900123@s.whatsapp.net".to_string());
        offline.is_offline = true;
        gate.admit(offline.clone());
        let marker = || seen.lock().unwrap().list()[0].unresolved_lid.clone();
        assert_eq!(marker().as_deref(), Some(lid_chat));
        offline.is_offline = false;
        gate.admit(offline);
        assert_eq!(marker(), None);
    }

    #[tokio::test]
    async fn an_overflowing_queue_marks_the_message_dropped() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, _queue, _seen) = gate(&store, 1, 1024 * 1024);
        let activity = Arc::new(Activity::default());
        let gate = gate.with_activity(activity.clone());
        gate.admit(message(RECORDED, 0, "kept"));
        gate.admit(message(RECORDED, 1, "over the count"));
        assert_eq!(outcomes(&activity, "id-0"), []);
        assert_eq!(outcomes(&activity, "id-1"), [Outcome::QueueDropped]);
        assert_eq!(gate.dropped(), 1);

        let (gate, _queue, _seen) = self::tests::gate(&store, 8, 1);
        let gate = gate.with_activity(activity.clone());
        gate.admit(message(RECORDED, 2, "over the bytes"));
        assert_eq!(outcomes(&activity, "id-2"), [Outcome::QueueDropped]);
    }

    #[tokio::test]
    async fn a_message_without_handled_content_is_shown_and_never_queued() {
        let dir = tempfile::tempdir().unwrap();
        let store = store(&dir);
        let (gate, queue, seen) = gate(&store, 8, 1024 * 1024);
        let activity = Arc::new(Activity::default());
        let gate = gate.with_activity(activity.clone());
        gate.watch_only(&message(RECORDED, 3, ""), "location");
        assert_eq!(queue.rx.len(), 0);
        assert!(seen.lock().unwrap().list().is_empty());
        assert_eq!(outcomes(&activity, "id-3"), [Outcome::Ignored]);
        assert_eq!(activity.overview().chats[0].preview, "[location]");
    }
}
