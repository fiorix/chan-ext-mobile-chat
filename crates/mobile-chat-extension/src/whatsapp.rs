//! The WhatsApp bridge integration: the [`Host`] implementation over
//! [`AppState`], process-wide startup wiring, the status payload pushed to
//! control sockets, and the control-socket actions (`whatsapp_*`).
//!
//! The bridge is constructed once next to [`AppState`], not per tenant, but
//! bindings name an `(owner, conversation)` pair, so a chat bound in one
//! workspace does not resolve from another. WhatsApp state is process-wide and
//! reaches every control socket through a dedicated watch channel, per the
//! design's control protocol section.
//!
//! Bridge API gaps worked around here (to fix in the bridge crate later):
//!
//! - `Supervisor::start` hides the connections it builds (and rebuilds on
//!   every reconnect), so the embedding binary cannot construct the bridge's
//!   `WaClient` sink. [`drive_connection`] mirrors `Supervisor::start` and
//!   publishes each new client into a watch that [`SharedSink`] reads.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify, broadcast, mpsc, watch};
use tokio::task::JoinHandle;
use whatsapp_bridge::activity::Activity;
use whatsapp_bridge::client::{
    self, ConnEvent, LidMapping, MediaRef, SendFailure, SendFailureKind, WaSink,
};
use whatsapp_bridge::command::{AutoReplyGate, REPLY_NO_AGENT};
use whatsapp_bridge::discovery::ChatRegistry;
use whatsapp_bridge::inbound::InboundGate;
use whatsapp_bridge::pairing::{Effect, Pairing, Phase as PairPhase, Snapshot};
use whatsapp_bridge::route_in::Router;
use whatsapp_bridge::route_out::{ForwarderSet, primed_cursor};
use whatsapp_bridge::settings::SettingsStore;
use whatsapp_bridge::store::{ChatMeta, ChatStore};
#[cfg(unix)]
use whatsapp_bridge::watch::WatchServer;
use whatsapp_bridge::{
    Bridge, BridgeConfig, ConversationView, EntryView, Host, QuestionStatus, QuestionView,
    Resolved, SendRequest, State,
};
use whatsapp_rust::prelude::*;

use crate::model::{Conversation, Delivery, Entry, Phase, QuestionStatus as ModelQuestionStatus};
use crate::{AppState, Tenant};

/// How long to wait before reconnecting after a transport end, so a refusing
/// server cannot hot-loop the bridge. Mirrors the bridge's reconnect backoff.
const RECONNECT_BACKOFF: Duration = Duration::from_secs(5);

/// How often the forwarder set reconciles its running tasks against
/// `settings.json`, picking up new bindings within one interval.
const FORWARDER_SYNC_INTERVAL: Duration = Duration::from_secs(5);

/// How long `whatsapp_unpair` waits for the connection driver to release the
/// session. Longer than the client's own shutdown bounds combined.
const DRIVER_STOP_GRACE: Duration = Duration::from_secs(7);

/// How often the status picks up a changed count of dropped messages.
const DROP_COUNT_INTERVAL: Duration = Duration::from_secs(5);

/// How often a parked send re-checks whether the client came back up.
const SINK_READY_POLL: Duration = Duration::from_secs(1);

/// How long the one group-name query may take.
const GROUP_NAMES_TIMEOUT: Duration = Duration::from_secs(20);

/// Most events and bytes one Activity backfill returns.
const WATCH_BACKFILL_EVENTS: usize = 1000;
const WATCH_BACKFILL_BYTES: usize = 2 * 1024 * 1024;

impl Host for AppState {
    fn resolve<'a>(
        &'a self,
        owner: &'a str,
        conversation: &'a str,
    ) -> Pin<Box<dyn Future<Output = Resolved> + Send + 'a>> {
        Box::pin(async move {
            let (tenant, chat) = {
                let tenants = self.tenants.lock().expect("tenants lock");
                let Some(tenant) = tenants.get(owner) else {
                    return Resolved::NotLoaded;
                };
                let Ok(chat) = tenant.get(conversation) else {
                    return Resolved::Missing;
                };
                (Arc::clone(tenant), chat)
            };
            let data = chat.data();
            if !tenant.runtime.active.load(Ordering::Acquire)
                || data.run.phase.ended()
                || data.run.phase == Phase::Stopping
            {
                return Resolved::Stopped;
            }
            Resolved::Found(ConversationView {
                title: data.title.clone(),
                phase: phase_label(&data.run.phase),
                queue_depth: data
                    .entries
                    .iter()
                    .filter(|entry| entry.role == "user" && entry.delivery != Some(Delivery::Read))
                    .count(),
                pending_questions: data.pending_questions(),
                streaming: data.entries.iter().any(|entry| entry.kind == "stream"),
                entries: data
                    .entries
                    .iter()
                    // A streamed entry is mutable. Do not advance the outbound
                    // watermark beyond it until the provider commits its text.
                    .take_while(|entry| entry.kind != "stream")
                    .map(|entry| entry_view(&data, entry))
                    .collect(),
            })
        })
    }

    fn send<'a>(
        &'a self,
        owner: &'a str,
        conversation: &'a str,
        send: SendRequest,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(async move {
            let chat = {
                let tenants = self.tenants.lock().expect("tenants lock");
                // Never create a tenant from WhatsApp: a binding whose tenant
                // was never loaded is the same honest "no agent running" the
                // bridge auto-replies for a stopped agent.
                let tenant = tenants.get(owner).with_context(|| REPLY_NO_AGENT)?;
                tenant.get(conversation)?
            };
            // Chat::send enforces the (id, fingerprint) idempotency receipts,
            // so WhatsApp retries dedupe exactly like control-socket retries.
            chat.send(
                send.id,
                send.fingerprint,
                send.body,
                send.question,
                send.cancel,
            )
            .await?;
            Ok(())
        })
    }

    fn subscribe<'a>(
        &'a self,
        owner: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<broadcast::Receiver<()>>> + Send + 'a>> {
        Box::pin(async move {
            self.tenants
                .lock()
                .expect("tenants lock")
                .get(owner)
                .map(|tenant| tenant.updates.subscribe())
        })
    }
}

/// Human-readable run phase for status replies, the words the UI shows:
/// `Booting`, `Running`, `Waiting`, ...
fn phase_label(phase: &Phase) -> String {
    match phase {
        Phase::Starting | Phase::Connecting => "Booting",
        Phase::Ready | Phase::Working => "Running",
        Phase::Waiting => "Waiting",
        Phase::Stopping => "Stopping",
        Phase::Stopped => "Stopped",
        Phase::Failed => "Failed",
    }
    .to_string()
}

fn entry_view(data: &Conversation, entry: &Entry) -> EntryView {
    let approval = entry.question.as_ref().is_some_and(|question| {
        question
            .native
            .as_ref()
            .is_some_and(|native| native.approval)
    });
    EntryView {
        id: entry.id.clone(),
        kind: if approval {
            "reply".into()
        } else {
            entry.kind.clone()
        },
        body: if approval {
            format!(
                "{}\n\nOpen Mobile Chat to approve or deny this request.",
                entry.body
            )
        } else {
            entry.body.clone()
        },
        role: entry.role.clone(),
        agent_name: data.agent.name.clone(),
        question: entry
            .question
            .as_ref()
            .filter(|_| !approval)
            .map(|question| QuestionView {
                options: question.options.clone(),
                status: question_status(&question.status),
            }),
    }
}

fn question_status(status: &ModelQuestionStatus) -> QuestionStatus {
    match status {
        ModelQuestionStatus::Pending => QuestionStatus::Pending,
        ModelQuestionStatus::Answered => QuestionStatus::Answered,
        // A stopped run deactivates its pending questions; the bridge has no
        // Inactive, and Cancelled is the honest "will never be answered".
        ModelQuestionStatus::Cancelled | ModelQuestionStatus::Inactive => QuestionStatus::Cancelled,
    }
}

/// The `whatsapp_status` payload, keyed exactly as the design's response
/// table: `{state, jid, push_name, qr_svg, qr_raw, qr_deep_link,
/// qr_expires_at, error, inbound_dropped}`. `state` is one of `disabled`, `locked`,
/// `unpaired`, `unlinked`, `pairing`, `connected`, `reconnecting`, `error`.
/// `unlinked` means no session and nothing running until `whatsapp_pair`.
fn status_payload(state: &State, snapshot: Option<&Snapshot>) -> Value {
    let mut error = None;
    let phase_state = match snapshot {
        Some(snapshot) => {
            error = snapshot.error.clone();
            match snapshot.phase {
                PairPhase::Pairing => "pairing",
                PairPhase::Connected => "connected",
                PairPhase::Reconnecting => "reconnecting",
                PairPhase::Error => "error",
                PairPhase::Idle | PairPhase::LoggedOut => "unpaired",
            }
        }
        None => "unpaired",
    };
    let state = match state {
        State::Disabled => "disabled",
        State::Locked => "locked",
        State::Error { detail } => {
            error = Some(detail.clone());
            "error"
        }
        _ => phase_state,
    };
    let qr = snapshot.and_then(|snapshot| snapshot.qr.clone());
    json!({
        "state": state,
        "jid": snapshot.and_then(|snapshot| snapshot.jid.clone()),
        "push_name": snapshot.and_then(|snapshot| snapshot.push_name.clone()),
        "qr_svg": qr.as_ref().map(|qr| qr.svg.clone()),
        "qr_raw": qr.as_ref().map(|qr| qr.raw.clone()),
        "qr_deep_link": qr.as_ref().map(|qr| qr.deep_link.clone()),
        "qr_expires_at": snapshot.and_then(|snapshot| snapshot.qr_expires_at),
        "error": error,
        "inbound_dropped": 0,
    })
}

/// A status payload with the gate's current count of dropped messages.
fn with_drops(mut payload: Value, gate: &InboundGate) -> Value {
    payload["inbound_dropped"] = json!(gate.dropped());
    payload
}

/// The live sink handed to the bridge's router and forwarders. The connection
/// driver publishes each new client into the watch as it connects and clears
/// it on teardown, so a send waits out a reconnect instead of racing a
/// half-torn-down client.
#[derive(Clone)]
struct SharedSink {
    client: watch::Receiver<Option<Arc<Client>>>,
    media_max_bytes: u64,
}

impl SharedSink {
    /// The current client, without waiting for one.
    fn current(&self) -> Result<Arc<Client>> {
        self.client.borrow().clone().ok_or_else(|| {
            SendFailure::new(SendFailureKind::Unavailable, "WhatsApp is not connected.").into()
        })
    }
}

impl WaSink for SharedSink {
    async fn ready(&self) -> Result<bool> {
        let mut watch = self.client.clone();
        let mut waited = false;
        loop {
            let usable = watch
                .borrow_and_update()
                .as_ref()
                .is_some_and(|client| client::client_usable(client));
            if usable {
                return Ok(waited);
            }
            waited = true;
            tokio::select! {
                changed = watch.changed() => changed.context("WhatsApp is not connected.")?,
                () = tokio::time::sleep(SINK_READY_POLL) => {}
            }
        }
    }

    async fn send_text(&self, chat: &client::ChatId, text: &str) -> Result<String> {
        let client = self.current()?;
        client::send_text_via(&client, chat, text).await
    }

    async fn lid_mapping(&self, jid: &str) -> Result<Option<LidMapping>> {
        let client = self.current()?;
        client::lid_mapping_via(&client, jid).await
    }

    async fn download(&self, media: &MediaRef, to: &Path) -> Result<u64> {
        let client = self.current()?;
        client::download_via(&client, media, to, self.media_max_bytes).await
    }
}

/// Connect and pump events into the pairing state machine until the client
/// stops for good or `stop` fires; rebuilds the client against the same
/// `session.db` when the server runs out of QR refs. Mirrors
/// `Supervisor::start`, plus publishing each connection's client for the
/// [`SharedSink`], reporting the stored account, and releasing the session
/// before returning. A server logout sets `session_ended`: the credentials are
/// dead, and the next `whatsapp_pair` deletes them before pairing again.
async fn drive_connection(
    root: PathBuf,
    mut pairing: Pairing,
    gate: Arc<InboundGate>,
    client_tx: watch::Sender<Option<Arc<Client>>>,
    mut stop: watch::Receiver<bool>,
    session_ended: Arc<AtomicBool>,
    watching: Watching,
) -> Result<()> {
    let session_db = root.join("session.db");
    loop {
        let (conn_tx, mut conn_rx) = mpsc::unbounded_channel();
        let connection = client::connect(&session_db, conn_tx, gate.clone()).await?;
        if let Some(account) = connection.account() {
            pairing.restore(&account);
        }
        let _ = client_tx.send(Some(connection.client()));

        let mut reconnect = false;
        let mut halted = false;
        let mut group_query = None;
        loop {
            tokio::select! {
                _ = stop.changed() => {
                    halted = true;
                    break;
                }
                event = conn_rx.recv() => {
                    let Some(event) = event else { break };
                    watching.activity.connection(&event);
                    let effect = pairing.apply(&event);
                    if event == ConnEvent::Connected {
                        if let Some(account) = connection.account() {
                            pairing.set_account(&account);
                        }
                        if let Some(task) = watching.label_groups_once(&connection.client()) {
                            group_query = Some(task);
                        }
                    }
                    match effect {
                        Some(Effect::Reconnect) => {
                            reconnect = true;
                            break;
                        }
                        Some(Effect::Stop) => {
                            halted = true;
                            break;
                        }
                        None => {}
                    }
                }
            }
        }
        drop(conn_rx);
        let _ = client_tx.send(None);
        if let Some(task) = group_query {
            task.abort();
            let _ = task.await;
        }
        if !connection.shutdown().await {
            eprintln!("mobile-chat: whatsapp client still held after shutdown");
        }

        if pairing.snapshot().phase == PairPhase::LoggedOut {
            session_ended.store(true, Ordering::SeqCst);
        }
        if halted || pairing.snapshot().phase == PairPhase::Error {
            // Persistent errors (ban, outdated client, pair failure) need a
            // human; do not respawn against a refusing server.
            return Ok(());
        }
        if !reconnect {
            tokio::select! {
                _ = stop.changed() => return Ok(()),
                () = tokio::time::sleep(RECONNECT_BACKOFF) => {}
            }
        }
    }
}

/// What the connection driver reports to the Activity record.
#[derive(Clone)]
struct Watching {
    activity: Arc<Activity>,
    /// Set once this linked session has asked for its group names.
    group_names_asked: Arc<AtomicBool>,
}

impl Watching {
    /// Ask once for the groups this account is in, to label them. One query
    /// per linked session, never retried: querying per group or per message is
    /// the pattern that gets accounts banned. Names stay in memory, and a
    /// failure just leaves groups labeled by jid.
    ///
    /// The task holds a client reference, so its owner must end it before
    /// releasing the session.
    fn label_groups_once(&self, client: &Arc<Client>) -> Option<JoinHandle<()>> {
        if self.group_names_asked.swap(true, Ordering::SeqCst) {
            return None;
        }
        let client = client.clone();
        let activity = self.activity.clone();
        Some(tokio::spawn(async move {
            let groups = client.groups();
            let query = groups.get_participating();
            if let Ok(Ok(groups)) = tokio::time::timeout(GROUP_NAMES_TIMEOUT, query).await {
                activity.set_group_names(
                    groups
                        .into_iter()
                        .map(|(jid, group)| (jid.to_string(), group.subject)),
                );
            }
        }))
    }
}

/// Process-wide WhatsApp state: the bridge (held for its lock), the latest
/// status payload, and the live runtime pieces when the bridge is enabled.
pub(crate) struct Whatsapp {
    status: watch::Sender<Value>,
    bridge: Bridge,
    inner: Option<Inner>,
}

struct Inner {
    root: PathBuf,
    settings: Arc<Mutex<SettingsStore>>,
    seen: Arc<StdMutex<ChatRegistry>>,
    gate: Arc<InboundGate>,
    watching: Watching,
    client_tx: watch::Sender<Option<Arc<Client>>>,
    /// Makes the forwarder set reconcile now, after a binding change.
    forwarders_wake: Arc<Notify>,
    /// The server logged this session out; its credentials await deletion.
    session_ended: Arc<AtomicBool>,
    slot: Mutex<Slot>,
}

#[derive(Default)]
struct Slot {
    connection: Option<JoinHandle<()>>,
    pump: Option<JoinHandle<()>>,
    stop: Option<watch::Sender<bool>>,
}

impl Inner {
    /// The linked account is gone: what it could see must not outlive it, and
    /// the next account gets its own group-name query.
    fn forget_account_activity(&self) {
        self.watching.activity.clear();
        self.watching
            .group_names_asked
            .store(false, Ordering::SeqCst);
    }
}

/// Construct the bridge next to `AppState` and spawn its tasks. Returns
/// `Ok(None)` only when the feature is compiled out (the caller cfg-gates this
/// whole module, so this always returns `Some`); a disabled or locked bridge
/// still reports its state but spawns nothing.
pub(crate) async fn start(state: Arc<AppState>) -> Result<Option<Arc<Whatsapp>>> {
    let config = &state.config.whatsapp;
    let root = config.resolved_root();
    let bridge_config = BridgeConfig {
        log_max_bytes: config.log_max_bytes,
        log_keep: config.log_keep,
        media_max_bytes: config.media_max_bytes,
        media: config.media.clone(),
        reply_progress: config.reply_progress,
        command_max_age_secs: config.command_max_age_secs,
    };
    let bridge = Bridge::new(config.enabled, bridge_config.clone(), &root)?;
    let (status_tx, _) = watch::channel(Value::Null);
    let inner = match bridge.state() {
        State::Disabled | State::Locked => None,
        _ => {
            let settings_store = SettingsStore::new(root.join("settings.json"))?;
            let recorded = settings_store.recorded();
            let settings = Arc::new(Mutex::new(settings_store));
            let chats = Arc::new(Mutex::new(ChatStore::new(
                &root,
                config.log_max_bytes,
                config.log_keep,
            )?));
            let seen = Arc::new(StdMutex::new(ChatRegistry::new()));
            let activity = Arc::new(Activity::new(config.watch_events_per_chat));
            let (gate, mut queue) = InboundGate::new(seen.clone(), recorded);
            let gate = Arc::new(gate.with_activity(activity.clone()));
            let (client_tx, client_rx) = watch::channel(None);
            let host: Arc<dyn Host> = state.clone();
            let sink = Arc::new(SharedSink {
                client: client_rx,
                media_max_bytes: config.media_max_bytes,
            });
            let router = Arc::new(
                Router::new(
                    settings.clone(),
                    chats.clone(),
                    bridge_config.clone(),
                    sink.clone(),
                    AutoReplyGate::new(),
                    host.clone(),
                )
                .with_seen(seen.clone())
                .with_activity(activity.clone()),
            );
            tokio::spawn(async move {
                while let Some(inbound) = queue.recv().await {
                    if let Err(error) = router.handle(&inbound).await {
                        eprintln!("mobile-chat: whatsapp routing: {error:#}");
                    }
                }
            });
            let forwarders = ForwarderSet::new(
                settings.clone(),
                chats.clone(),
                sink,
                host,
                config.reply_progress,
            )
            .with_activity(activity.clone());
            let forwarders_wake = forwarders.waker();
            tokio::spawn(async move {
                forwarders.supervise(FORWARDER_SYNC_INTERVAL).await;
            });
            Some(Inner {
                root,
                settings,
                seen,
                gate,
                watching: Watching {
                    activity,
                    group_names_asked: Arc::new(AtomicBool::new(false)),
                },
                client_tx,
                forwarders_wake,
                session_ended: Arc::new(AtomicBool::new(false)),
                slot: Mutex::new(Slot::default()),
            })
        }
    };
    let whatsapp = Arc::new(Whatsapp {
        status: status_tx,
        bridge,
        inner,
    });
    match &whatsapp.inner {
        Some(inner) => {
            serve_watch(&whatsapp, inner);
            whatsapp.ensure_pairing(inner).await?;
            let status = whatsapp.status.clone();
            let gate = inner.gate.clone();
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(DROP_COUNT_INTERVAL).await;
                    let dropped = json!(gate.dropped());
                    let stale = {
                        let current = status.borrow();
                        current.is_object() && current["inbound_dropped"] != dropped
                    };
                    if stale {
                        status.send_modify(|payload| payload["inbound_dropped"] = dropped);
                    }
                }
            });
        }
        None => {
            whatsapp
                .status
                .send_replace(status_payload(whatsapp.bridge.state(), None));
        }
    }
    Ok(Some(whatsapp))
}

/// Start the `whatsapp watch` socket. It is an optional view, so failing to
/// bind (an over-long root path, say) is reported and the bridge carries on.
#[cfg(unix)]
fn serve_watch(whatsapp: &Whatsapp, inner: &Inner) {
    let listener = match whatsapp.bridge.bind_watch() {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("mobile-chat: whatsapp watch socket: {error:#}");
            return;
        }
    };
    let server = WatchServer::new(inner.watching.activity.clone(), whatsapp.status.subscribe());
    tokio::spawn(async move {
        if let Err(error) = server.serve(listener).await {
            eprintln!("mobile-chat: whatsapp watch socket: {error:#}");
        }
    });
}

#[cfg(not(unix))]
fn serve_watch(_whatsapp: &Whatsapp, _inner: &Inner) {}

impl Whatsapp {
    fn inner(&self) -> Result<&Inner> {
        self.inner.as_ref().context("WhatsApp is disabled.")
    }

    /// The current status payload, for `whatsapp_status` and control-socket
    /// pushes.
    pub(crate) fn status(&self) -> Value {
        self.status.borrow().clone()
    }

    /// Subscribe to status changes; the receiver starts holding the current
    /// payload, so a late subscriber never misses the state.
    pub(crate) fn subscribe(&self) -> watch::Receiver<Value> {
        self.status.subscribe()
    }

    /// Start or restart pairing: spawn the connection driver and the status
    /// pump unless a live connection already runs. After `unpair`, or once a
    /// persistent error ended the driver, the slot is finished and this
    /// respawns it, first deleting a session the server logged out.
    async fn ensure_pairing(&self, inner: &Inner) -> Result<()> {
        let mut slot = inner.slot.lock().await;
        if slot
            .connection
            .as_ref()
            .is_some_and(|task| !task.is_finished())
        {
            return Ok(());
        }
        if let Some(task) = slot.connection.take() {
            task.abort();
        }
        if let Some(pump) = slot.pump.take() {
            pump.abort();
        }
        if inner.session_ended.load(Ordering::SeqCst) {
            client::remove_session(&inner.root.join("session.db"))?;
            inner.session_ended.store(false, Ordering::SeqCst);
            inner.forget_account_activity();
        }
        let pairing = Pairing::new();
        let mut snapshots = pairing.subscribe();
        let status = self.status.clone();
        let gate = inner.gate.clone();
        slot.pump = Some(tokio::spawn(async move {
            loop {
                let payload =
                    status_payload(&State::Unpaired, Some(&snapshots.borrow_and_update()));
                status.send_replace(with_drops(payload, &gate));
                if snapshots.changed().await.is_err() {
                    break;
                }
            }
        }));
        let (stop_tx, stop_rx) = watch::channel(false);
        let connection = tokio::spawn({
            let root = inner.root.clone();
            let gate = inner.gate.clone();
            let client_tx = inner.client_tx.clone();
            let session_ended = inner.session_ended.clone();
            let watching = inner.watching.clone();
            async move {
                if let Err(error) = drive_connection(
                    root,
                    pairing,
                    gate,
                    client_tx,
                    stop_rx,
                    session_ended,
                    watching,
                )
                .await
                {
                    eprintln!("mobile-chat: whatsapp connection: {error:#}");
                }
            }
        });
        slot.connection = Some(connection);
        slot.stop = Some(stop_tx);
        Ok(())
    }

    /// `whatsapp_pair`: (re)start pairing.
    pub(crate) async fn pair(&self) -> Result<Value> {
        let inner = self.inner()?;
        self.ensure_pairing(inner).await?;
        Ok(self.status())
    }

    /// `whatsapp_unpair`: stop the connection, delete the linked-device
    /// session with its SQLite sidecars, and report `unlinked`.
    /// `Client::disconnect` is final for an instance, so unpair drops the whole
    /// connection and rebuilds from a clean `session.db` on the next pair. The
    /// slot stays locked throughout so a concurrent pair cannot open the
    /// database while it is being deleted.
    pub(crate) async fn unpair(&self) -> Result<Value> {
        let inner = self.inner()?;
        let mut slot = inner.slot.lock().await;
        if let Some(stop) = slot.stop.take() {
            let _ = stop.send(true);
        }
        if let Some(mut task) = slot.connection.take()
            && tokio::time::timeout(DRIVER_STOP_GRACE, &mut task)
                .await
                .is_err()
        {
            task.abort();
            let _ = task.await;
        }
        if let Some(pump) = slot.pump.take() {
            pump.abort();
        }
        let _ = inner.client_tx.send(None);
        client::remove_session(&inner.root.join("session.db"))?;
        inner.session_ended.store(false, Ordering::SeqCst);
        inner.forget_account_activity();
        drop(slot);
        let mut payload = with_drops(status_payload(&State::Unpaired, None), &inner.gate);
        payload["state"] = json!("unlinked");
        self.status.send_replace(payload.clone());
        Ok(payload)
    }

    /// The Activity view's opening state: counters, chats, and the sequence
    /// number to backfill up to.
    pub(crate) fn watch_overview(&self) -> Result<Value> {
        let inner = self.inner()?;
        Ok(serde_json::to_value(inner.watching.activity.overview())?)
    }

    /// Start a control socket's live feed. Subscribed before the overview is
    /// read, so an event cannot fall between the two.
    pub(crate) fn watch_subscribe(
        &self,
    ) -> Result<(
        Value,
        broadcast::Receiver<Arc<whatsapp_bridge::activity::Event>>,
    )> {
        let inner = self.inner()?;
        let live = inner.watching.activity.subscribe();
        Ok((self.watch_overview()?, live))
    }

    /// Events after `after`, for catching up after a lag or reconnect; or the
    /// held history of one chat or of the connection.
    pub(crate) fn watch_backfill(
        &self,
        after: u64,
        limit: Option<usize>,
        chat: Option<&str>,
        system: bool,
    ) -> Result<Value> {
        let inner = self.inner()?;
        let limit = limit
            .unwrap_or(WATCH_BACKFILL_EVENTS)
            .min(WATCH_BACKFILL_EVENTS);
        let activity = &inner.watching.activity;
        let backfill = match chat {
            Some(chat) => activity.chat_events(chat, limit, WATCH_BACKFILL_BYTES),
            None if system => activity.system_events(limit, WATCH_BACKFILL_BYTES),
            None => activity.backfill(after, limit, WATCH_BACKFILL_BYTES),
        };
        let events: Vec<&whatsapp_bridge::activity::Event> =
            backfill.events.iter().map(|event| &**event).collect();
        Ok(json!({
            "events": events,
            "head_seq": backfill.head_seq,
            "gap": backfill.gap,
        }))
    }

    /// `whatsapp_chats`: the chats the bridge knows, from `settings.json` and
    /// the in-memory registry of chats seen but not enabled, with their
    /// recording and binding state plus display metadata, most recently seen
    /// first.
    pub(crate) async fn chats(&self) -> Result<Value> {
        let inner = self.inner()?;
        let mut seen: std::collections::HashMap<String, _> = inner
            .seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .list()
            .into_iter()
            .map(|chat| (chat.jid.clone(), chat))
            .collect();
        let mut settings = inner.settings.lock().await;
        let mut chats: Vec<Value> = Vec::new();
        for (jid, chat) in &settings.get().chats {
            let observed = seen.remove(jid);
            let meta = chat.dir.as_ref().and_then(|dir| {
                let path = inner.root.join("chats").join(dir).join("meta.json");
                let bytes = std::fs::read(path).ok()?;
                serde_json::from_slice::<ChatMeta>(&bytes).ok()
            });
            let name = meta
                .as_ref()
                .map(|meta| meta.display_name.clone())
                .or_else(|| observed.as_ref().and_then(|chat| chat.name.clone()));
            let kind = meta
                .as_ref()
                .map(|meta| meta.kind.clone())
                .or_else(|| observed.as_ref().map(|chat| chat.kind.to_string()));
            let last_seen = meta
                .as_ref()
                .map(|meta| meta.last_seen)
                .max(observed.as_ref().map(|chat| chat.last_seen));
            let identity_changed = observed.as_ref().is_some_and(|chat| chat.identity_changed);
            let sender_name = observed.as_ref().and_then(|chat| chat.sender_name.clone());
            let unresolved_lid = observed.and_then(|chat| chat.unresolved_lid);
            chats.push(json!({
                "jid": jid,
                "dir": chat.dir,
                "record": chat.record,
                "conversation": chat.conversation,
                "owner": chat.owner,
                "name": name,
                "kind": kind,
                "last_seen": last_seen,
                "unresolved_lid": unresolved_lid,
                "identity_changed": identity_changed,
                "sender_name": sender_name,
            }));
        }
        for chat in seen.into_values() {
            chats.push(json!({
                "jid": chat.jid,
                "dir": null,
                "record": false,
                "conversation": null,
                "owner": null,
                "name": chat.name,
                "kind": chat.kind,
                "last_seen": chat.last_seen,
                "unresolved_lid": chat.unresolved_lid,
                "identity_changed": chat.identity_changed,
                "sender_name": chat.sender_name,
            }));
        }
        // The jid breaks ties so a poll cannot swap rows under the pointer.
        chats.sort_by_cached_key(|chat| {
            (
                std::cmp::Reverse(chat["last_seen"].as_u64().unwrap_or(0)),
                chat["jid"].as_str().unwrap_or_default().to_string(),
            )
        });
        Ok(json!({"chats": chats}))
    }

    /// `whatsapp_set_chat`: recording enablement and conversation binding.
    /// Binding requires the conversation to exist in the requesting tenant and
    /// records that tenant's owner key. An absent conversation id leaves the
    /// binding unchanged — the Record toggle sends only `{jid, record}` and
    /// must not disturb a binding; an empty id clears it, which is what the
    /// bind `<select>` sends for "Not bound". A newly created or changed
    /// binding replaces the forward cursor with one at the conversation's
    /// current end, cleared when it has no assistant entries yet, so binding a
    /// chat does not replay the transcript into WhatsApp and the previous
    /// conversation's watermark cannot mute this one. The forwarder set's
    /// periodic `sync` picks a new binding up within one interval.
    pub(crate) async fn set_chat(
        &self,
        tenant: &Tenant,
        jid: &str,
        record: Option<bool>,
        conversation_id: Option<String>,
    ) -> Result<Value> {
        let inner = self.inner()?;
        if jid.is_empty() {
            bail!("A chat jid is required.");
        }
        let mut settings = inner.settings.lock().await;
        if let Some(record) = record {
            settings.set_record(jid, record)?;
        }
        match conversation_id.as_deref().map(str::trim) {
            None => {}
            Some("") => settings.clear_binding(jid)?,
            Some(id) => {
                let chat = tenant.get(id)?;
                // Re-asserting the same binding leaves the cursor untouched.
                let rebinding = settings.chat(jid).is_none_or(|chat| {
                    chat.conversation.as_deref() != Some(id)
                        || chat.owner.as_deref() != Some(&tenant.runtime.owner)
                });
                if rebinding {
                    let data = chat.data();
                    // Stop at a streaming text: it is still being written and
                    // its final form is what this binding should deliver.
                    let (entry, open) = primed_cursor(
                        data.entries
                            .iter()
                            .take_while(|entry| entry.kind != "stream")
                            .filter(|entry| entry.role == "assistant")
                            .map(|entry| (entry.id.as_str(), entry.kind.as_str())),
                    );
                    settings.set_binding_at(
                        jid,
                        id,
                        &tenant.runtime.owner,
                        entry.as_deref(),
                        open,
                    )?;
                }
            }
        }
        let chat = settings.chat(jid);
        drop(settings);
        if conversation_id.is_some() {
            inner.forwarders_wake.notify_one();
        }
        Ok(json!({
            "jid": jid,
            "record": chat.as_ref().is_some_and(|chat| chat.record),
            "conversation": chat.and_then(|chat| chat.conversation),
        }))
    }

    /// `whatsapp_trust_sender`: the operator vouches that a LID is a number.
    /// Lists the number and pins exactly that LID to it. The pair comes from
    /// the authenticated control socket and is never taken from a message. A
    /// current contradiction from the library comes back as `warning`.
    pub(crate) async fn trust_sender(&self, lid: &str, number: &str) -> Result<Value> {
        let inner = self.inner()?;
        let (phone, lid) =
            whatsapp_bridge::command::trust_target(lid, number).map_err(anyhow::Error::msg)?;
        let allow = {
            let mut settings = inner.settings.lock().await;
            settings.trust_sender(&phone, &lid)?;
            settings.get().allow.clone()
        };
        inner
            .seen
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear_sender(&lid);
        inner.watching.activity.system(
            "sender_trusted",
            Some(&format!("The operator pinned {lid} to +{phone}.")),
        );
        let sink = SharedSink {
            client: inner.client_tx.subscribe(),
            media_max_bytes: 0,
        };
        let bare = lid.trim_end_matches("@lid");
        let warning = whatsapp_bridge::route_in::library_disagreement(&sink, &phone, bare).await;
        Ok(json!({"allow": allow, "lid": lid, "number": phone, "warning": warning}))
    }

    /// `whatsapp_allowlist`: the allowed numbers. Reads only.
    pub(crate) async fn allowlist(&self) -> Result<Value> {
        let inner = self.inner()?;
        let allow = inner.settings.lock().await.get().allow.clone();
        Ok(json!({"allow": allow}))
    }

    /// `whatsapp_allow`: add or remove a number from the default-deny
    /// allowlist, normalized to digits without a plus. The first mutation on
    /// a fresh install creates `settings.json`. Either change clears the
    /// number's identity pin, which is how a new LID gets accepted.
    pub(crate) async fn set_allow(&self, number: &str, allow: bool) -> Result<Value> {
        let inner = self.inner()?;
        let phone: String = number.chars().filter(|ch| ch.is_ascii_digit()).collect();
        if phone.is_empty() {
            bail!("A phone number is required.");
        }
        let mut settings = inner.settings.lock().await;
        settings.set_allow(&phone, allow)?;
        let allow = settings.get().allow.clone();
        drop(settings);
        Ok(json!({"allow": allow}))
    }
}

/// Test support: build a loaded tenant with one created conversation.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::Cs;
    use crate::helper::{Operation, Request};
    use crate::model::digest;
    use crate::{BrowserContext, owner_key};
    use std::collections::HashMap;
    use std::sync::Mutex;
    use whatsapp_bridge::client::Inbound;
    use whatsapp_bridge::pairing::{LinkedAccount, Pairing};

    struct Fixture {
        _dir: tempfile::TempDir,
        state: Arc<AppState>,
        tenant: Arc<Tenant>,
        chat: Arc<crate::session::Chat>,
        owner: String,
    }

    async fn fixture() -> Fixture {
        let dir = tempfile::tempdir().unwrap();
        let state = Arc::new(AppState {
            token: "token".into(),
            config: toml::from_str(
                "[agent.claude]\ntransport = 'terminal'\n[agent.codex]\ntransport = 'terminal'\n",
            )
            .unwrap(),
            cs: Arc::new(Cs::for_test(dir.path().join("cs"))),
            store: crate::store::Store::new(dir.path().join("data")).unwrap(),
            address: "127.0.0.1:1234".parse().unwrap(),
            executable: PathBuf::from("/helper"),
            tenants: Mutex::new(HashMap::new()),
            whatsapp: std::sync::OnceLock::new(),
        });
        let tenant = state
            .tenant("scope".into(), Some("workspace".into()))
            .await
            .unwrap();
        let chat = tenant
            .create(
                "conversation".into(),
                "create".into(),
                "codex".into(),
                "Fix the build".into(),
                None,
                BrowserContext {
                    window_id: Some("window".into()),
                    tab_id: None,
                    pane_id: None,
                },
            )
            .await
            .unwrap();
        let owner = owner_key("scope", Some("workspace"));
        assert_eq!(owner, tenant.runtime.owner);
        Fixture {
            _dir: dir,
            state,
            tenant,
            chat,
            owner,
        }
    }

    fn send_request(id: &str, body: &str) -> SendRequest {
        SendRequest {
            id: id.to_string(),
            fingerprint: digest(body.as_bytes()),
            body: body.to_string(),
            question: None,
            cancel: false,
        }
    }

    async fn ask_question(chat: &Arc<crate::session::Chat>) {
        let token = chat.data().run.token;
        chat.agent(
            token.clone(),
            Request {
                id: "ready".into(),
                action: Operation::Ready,
            },
        )
        .await
        .unwrap();
        let message = chat.data().entries[0].id.clone();
        chat.agent(
            token.clone(),
            Request {
                id: "read".into(),
                action: Operation::Read {
                    message: message.clone(),
                },
            },
        )
        .await
        .unwrap();
        chat.agent(
            token,
            Request {
                id: "ask".into(),
                action: Operation::Ask {
                    to: message,
                    body: "Where should we run this?".into(),
                    options: vec!["Local".into(), "Remote".into()],
                },
            },
        )
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn resolve_reports_title_phase_queue_and_pending_counts() {
        let fixture = fixture().await;
        let Resolved::Found(view) = fixture.state.resolve(&fixture.owner, "conversation").await
        else {
            panic!("a loaded conversation must resolve");
        };
        assert_eq!(view.title, "Fix the build");
        assert_eq!(view.phase, "Booting", "a fresh run is starting");
        assert_eq!(view.queue_depth, 1, "the opening user entry is unread");
        assert_eq!(view.pending_questions, 0);
        assert_eq!(view.entries.len(), 1);
        assert_eq!(view.entries[0].role, "user");
        assert_eq!(view.entries[0].kind, "message");
        assert_eq!(view.entries[0].agent_name, "codex");

        ask_question(&fixture.chat).await;
        let Resolved::Found(view) = fixture.state.resolve(&fixture.owner, "conversation").await
        else {
            panic!("a waiting conversation must resolve");
        };
        assert_eq!(view.phase, "Waiting");
        assert_eq!(view.queue_depth, 0, "the user entry was read");
        assert_eq!(view.pending_questions, 1);
        let question = view
            .entries
            .iter()
            .find(|entry| entry.kind == "question")
            .expect("a question entry");
        assert_eq!(question.agent_name, "codex");
        let question = question.question.as_ref().expect("the question payload");
        assert_eq!(question.options, ["Local", "Remote"]);
        assert_eq!(question.status, QuestionStatus::Pending);
    }

    #[tokio::test]
    async fn resolve_distinguishes_not_loaded_missing_and_stopped() {
        let fixture = fixture().await;
        assert_eq!(
            fixture.state.resolve("never-loaded", "conversation").await,
            Resolved::NotLoaded
        );
        assert_eq!(
            fixture.state.resolve(&fixture.owner, "unknown").await,
            Resolved::Missing
        );
        fixture
            .chat
            .stop("stop-1".into(), "stop".into())
            .await
            .expect_err("the fake cs cannot confirm the close");
        assert_eq!(
            fixture.state.resolve(&fixture.owner, "conversation").await,
            Resolved::Stopped
        );
    }

    #[tokio::test]
    async fn send_records_entries_and_dedupes_idempotency_pairs() {
        let fixture = fixture().await;
        let entries = || fixture.chat.data().entries.len();
        let before = entries();

        let send = send_request("wa-1", "fix it");
        fixture
            .state
            .send(&fixture.owner, "conversation", send.clone())
            .await
            .unwrap();
        assert_eq!(entries(), before + 1);

        // The same (id, fingerprint) pair is a silent retry: the recorded
        // receipt returns and no new entry appears.
        fixture
            .state
            .send(&fixture.owner, "conversation", send.clone())
            .await
            .unwrap();
        assert_eq!(entries(), before + 1);

        // The same id with different content is rejected.
        let mismatched = SendRequest {
            fingerprint: digest(b"other"),
            ..send.clone()
        };
        fixture
            .state
            .send(&fixture.owner, "conversation", mismatched)
            .await
            .expect_err("a reused id with new content must fail");
        assert_eq!(entries(), before + 1);
    }

    #[tokio::test]
    async fn send_to_a_never_loaded_tenant_is_a_no_agent_error() {
        let fixture = fixture().await;
        let error = fixture
            .state
            .send("never-loaded", "conversation", send_request("wa-1", "hi"))
            .await
            .expect_err("a missing tenant must not be created");
        assert_eq!(format!("{error:#}"), REPLY_NO_AGENT);
    }

    #[tokio::test]
    async fn subscribe_fires_on_tenant_updates() {
        let fixture = fixture().await;
        assert!(fixture.state.subscribe("never-loaded").await.is_none());
        let mut updates = fixture
            .state
            .subscribe(&fixture.owner)
            .await
            .expect("a loaded tenant has a channel");
        fixture.tenant.updates.send(()).unwrap();
        updates
            .recv()
            .await
            .expect("the subscription observes the tenant update");
    }

    #[tokio::test]
    async fn disabled_status_is_available_before_the_first_browser_subscribes() {
        let fixture = fixture().await;
        let whatsapp = start(fixture.state).await.unwrap().unwrap();
        let expected = status_payload(&State::Disabled, None);
        assert_eq!(whatsapp.status(), expected);
        assert_eq!(*whatsapp.subscribe().borrow(), expected);
    }

    #[test]
    fn status_payload_has_exactly_the_plans_keys() {
        let mut pairing = Pairing::new();
        pairing.apply(&ConnEvent::PairingQrCode {
            code: "ref,noise,identity,adv,web".to_string(),
            timeout: Duration::from_secs(60),
        });
        let payload = status_payload(&State::Unpaired, Some(pairing.snapshot()));
        let mut keys: Vec<_> = payload.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys,
            [
                "error",
                "inbound_dropped",
                "jid",
                "push_name",
                "qr_deep_link",
                "qr_expires_at",
                "qr_raw",
                "qr_svg",
                "state",
            ]
        );
        assert_eq!(payload["state"], "pairing");
        assert!(
            payload["qr_svg"]
                .as_str()
                .is_some_and(|svg| svg.contains("<svg"))
        );
        assert_eq!(
            payload["qr_raw"].as_str(),
            Some("ref,noise,identity,adv,web")
        );
        assert!(
            payload["qr_deep_link"]
                .as_str()
                .is_some_and(|link| link.starts_with("https://wa.me/"))
        );
        assert!(payload["qr_expires_at"].as_i64().is_some());
        assert!(payload["jid"].is_null());
        assert!(payload["push_name"].is_null());
        assert!(payload["error"].is_null());

        // Disabled and locked report themselves with everything else null.
        for state in [State::Disabled, State::Locked] {
            let payload = status_payload(&state, None);
            assert_eq!(
                payload["state"],
                if state == State::Disabled {
                    "disabled"
                } else {
                    "locked"
                }
            );
            for key in [
                "jid",
                "push_name",
                "qr_svg",
                "qr_raw",
                "qr_deep_link",
                "error",
            ] {
                assert!(payload[key].is_null(), "{key} must be null for {state:?}");
            }
            assert!(payload["qr_expires_at"].is_null());
        }

        // A pairing error surfaces as the error state with the reason.
        let mut pairing = Pairing::new();
        pairing.apply(&ConnEvent::PairingQrCodesExhausted { disconnected: true });
        pairing.apply(&ConnEvent::TemporaryBan {
            detail: "sent to too many people".to_string(),
            expire: Duration::from_secs(3600),
        });
        let payload = status_payload(&State::Unpaired, Some(pairing.snapshot()));
        assert_eq!(payload["state"], "error");
        assert!(
            payload["error"]
                .as_str()
                .is_some_and(|error| error.contains("temporary ban"))
        );
    }

    #[test]
    fn inactive_questions_map_to_cancelled() {
        assert_eq!(
            question_status(&ModelQuestionStatus::Inactive),
            QuestionStatus::Cancelled
        );
        assert_eq!(
            question_status(&ModelQuestionStatus::Answered),
            QuestionStatus::Answered
        );
    }

    /// A `Whatsapp` with a live settings store but no connection machinery,
    /// for `set_chat`/`set_allow` tests. The store starts without a
    /// `settings.json`, like a fresh install.
    async fn whatsapp_only() -> (Arc<Whatsapp>, tempfile::TempDir) {
        let root = tempfile::tempdir().unwrap();
        let wa_root = root.path().join("wa");
        std::fs::create_dir_all(&wa_root).unwrap();
        let seen = Arc::new(StdMutex::new(ChatRegistry::new()));
        let (gate, _queue) = InboundGate::new(seen.clone(), Default::default());
        let gate = Arc::new(gate);
        let bridge = whatsapp_bridge::Bridge::new(
            false,
            BridgeConfig {
                log_max_bytes: 1024 * 1024,
                log_keep: 10,
                media_max_bytes: 1000,
                media: Vec::new(),
                reply_progress: true,
                command_max_age_secs: 300,
            },
            &wa_root,
        )
        .unwrap();
        let whatsapp = Arc::new(Whatsapp {
            status: watch::channel(Value::Null).0,
            bridge,
            inner: Some(Inner {
                root: wa_root.clone(),
                settings: Arc::new(tokio::sync::Mutex::new(
                    SettingsStore::new(wa_root.join("settings.json")).unwrap(),
                )),
                seen,
                gate,
                watching: Watching {
                    activity: Arc::new(Activity::default()),
                    group_names_asked: Arc::new(AtomicBool::new(false)),
                },
                client_tx: watch::channel(None).0,
                forwarders_wake: Arc::new(Notify::new()),
                session_ended: Arc::new(AtomicBool::new(false)),
                slot: tokio::sync::Mutex::new(Slot::default()),
            }),
        });
        (whatsapp, root)
    }

    async fn jid_chat(whatsapp: &Whatsapp, jid: &str) -> whatsapp_bridge::settings::ChatSettings {
        whatsapp
            .inner()
            .unwrap()
            .settings
            .lock()
            .await
            .chat(jid)
            .unwrap()
    }

    #[tokio::test]
    async fn a_lookup_with_the_client_down_is_a_failure_not_an_empty_answer() {
        let (_tx, rx) = watch::channel(None);
        let sink = SharedSink {
            client: rx,
            media_max_bytes: 1024,
        };
        assert!(sink.lid_mapping("12345678901234@lid").await.is_err());
    }

    #[tokio::test]
    async fn a_control_socket_gets_the_feed_only_while_subscribed() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        let activity = whatsapp.inner().unwrap().watching.activity.clone();
        let mut context = crate::BrowserContext::default();
        let mut active = None;
        let mut feed: crate::WatchFeed = None;
        let request = |action: crate::ClientAction| crate::ClientRequest {
            id: "request-1".into(),
            action,
        };
        activity.system("connected", None);
        assert!(feed.is_none(), "nothing is delivered until asked for");

        let overview = crate::handle_client(
            &fixture.tenant,
            &mut context,
            &mut active,
            Some(&*whatsapp),
            &mut feed,
            request(crate::ClientAction::WhatsappWatch { subscribe: true }),
        )
        .await
        .unwrap();
        assert_eq!(overview["head_seq"], 1);
        assert!(overview["boot"].is_i64());
        activity.system("disconnected", None);
        let event = feed.as_mut().unwrap().recv().await.unwrap();
        assert_eq!(event.seq, 2);

        let backfill = crate::handle_client(
            &fixture.tenant,
            &mut context,
            &mut active,
            Some(&*whatsapp),
            &mut feed,
            request(crate::ClientAction::WhatsappWatchBackfill {
                after: 1,
                limit: None,
                chat: None,
                system: false,
            }),
        )
        .await
        .unwrap();
        assert_eq!(backfill["events"].as_array().unwrap().len(), 1);
        assert_eq!(backfill["events"][0]["event"], "disconnected");
        assert_eq!(backfill["gap"], false);

        crate::handle_client(
            &fixture.tenant,
            &mut context,
            &mut active,
            Some(&*whatsapp),
            &mut feed,
            request(crate::ClientAction::WhatsappWatch { subscribe: false }),
        )
        .await
        .unwrap();
        assert!(feed.is_none(), "closing the view ends the feed");
    }

    #[tokio::test]
    async fn unlinking_forgets_what_the_account_could_see() {
        let (whatsapp, _root) = whatsapp_only().await;
        let inner = whatsapp.inner().unwrap();
        inner
            .watching
            .activity
            .set_group_names([("1@g.us".to_string(), "Family".to_string())]);
        inner.watching.activity.outcome(
            "1@g.us",
            "m",
            None,
            whatsapp_bridge::activity::Outcome::Ignored,
            None,
        );
        inner
            .watching
            .group_names_asked
            .store(true, Ordering::SeqCst);
        whatsapp.unpair().await.unwrap();
        assert!(inner.watching.activity.overview().chats.is_empty());
        assert!(!inner.watching.group_names_asked.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn set_chat_record_toggle_leaves_the_binding_and_empty_id_clears_it() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        let jid = "5511987654321@s.whatsapp.net";

        // Bind, then toggle Record the way the Record button does — with no
        // conversation id at all. The binding must hold.
        whatsapp
            .set_chat(
                &fixture.tenant,
                jid,
                Some(true),
                Some("conversation".into()),
            )
            .await
            .unwrap();
        whatsapp
            .set_chat(&fixture.tenant, jid, Some(false), None)
            .await
            .unwrap();
        let chat = jid_chat(&whatsapp, jid).await;
        assert!(!chat.record);
        assert_eq!(chat.conversation.as_deref(), Some("conversation"));

        // Toggling back on still leaves the binding alone.
        whatsapp
            .set_chat(&fixture.tenant, jid, Some(true), None)
            .await
            .unwrap();
        assert!(jid_chat(&whatsapp, jid).await.record);

        // "Not bound" sends an empty id; that clears, keeping recording.
        let payload = whatsapp
            .set_chat(&fixture.tenant, jid, None, Some(String::new()))
            .await
            .unwrap();
        assert!(payload["conversation"].is_null());
        let chat = jid_chat(&whatsapp, jid).await;
        assert!(chat.conversation.is_none());
        assert!(chat.record, "clearing the binding keeps recording");
    }

    #[tokio::test]
    async fn set_chat_primes_the_forward_watermark_only_for_a_fresh_binding() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        let jid = "5511987654321@s.whatsapp.net";
        ask_question(&fixture.chat).await;
        let latest = fixture
            .chat
            .data()
            .entries
            .iter()
            .rev()
            .find(|entry| entry.role == "assistant")
            .expect("the question is an assistant entry")
            .id
            .clone();

        // A new binding primes the watermark at the conversation's current
        // latest assistant entry, so the forwarder's first pass is a no-op
        // and the backlog does not replay into WhatsApp.
        whatsapp
            .set_chat(
                &fixture.tenant,
                jid,
                Some(true),
                Some("conversation".into()),
            )
            .await
            .unwrap();
        assert_eq!(
            jid_chat(&whatsapp, jid)
                .await
                .last_forwarded_entry
                .as_deref(),
            Some(latest.as_str())
        );

        // Re-binding to the same conversation leaves the watermark untouched.
        whatsapp
            .inner()
            .unwrap()
            .settings
            .lock()
            .await
            .set_last_forwarded_entry(jid, "custom")
            .unwrap();
        whatsapp
            .set_chat(
                &fixture.tenant,
                jid,
                Some(true),
                Some("conversation".into()),
            )
            .await
            .unwrap();
        assert_eq!(
            jid_chat(&whatsapp, jid)
                .await
                .last_forwarded_entry
                .as_deref(),
            Some("custom")
        );

        // Binding a jid that has no settings entry at all (record untouched)
        // primes too.
        let fresh = "447700900124@s.whatsapp.net";
        whatsapp
            .set_chat(&fixture.tenant, fresh, None, Some("conversation".into()))
            .await
            .unwrap();
        assert_eq!(
            jid_chat(&whatsapp, fresh)
                .await
                .last_forwarded_entry
                .as_deref(),
            Some(latest.as_str())
        );
    }

    const FORWARD_JID: &str = "447700900123@s.whatsapp.net";

    #[derive(Default)]
    struct RecordingSink {
        sent: Mutex<Vec<String>>,
    }

    impl WaSink for RecordingSink {
        async fn send_text(&self, _chat: &client::ChatId, text: &str) -> Result<String> {
            let mut sent = self.sent.lock().unwrap();
            sent.push(text.to_string());
            Ok(format!("sent-{}", sent.len()))
        }

        async fn download(&self, _media: &MediaRef, _to: &Path) -> Result<u64> {
            Ok(0)
        }
    }

    fn forwarder(
        state: &Arc<AppState>,
        whatsapp: &Whatsapp,
        reply_progress: bool,
    ) -> (
        whatsapp_bridge::route_out::Forwarder<RecordingSink>,
        Arc<RecordingSink>,
    ) {
        let inner = whatsapp.inner().unwrap();
        let chats = Arc::new(tokio::sync::Mutex::new(
            ChatStore::new(&inner.root, 1024 * 1024, 3).unwrap(),
        ));
        let sink = Arc::new(RecordingSink::default());
        let host: Arc<dyn Host> = state.clone();
        (
            whatsapp_bridge::route_out::Forwarder::new(
                inner.settings.clone(),
                chats,
                sink.clone(),
                host,
                reply_progress,
            ),
            sink,
        )
    }

    async fn emit_text(chat: &Arc<crate::session::Chat>, id: &str, kind: &str, text: &str) {
        let message = chat.data().entries[0].id.clone();
        let event = json!({"type":"text","id":id,"message_id":message,"kind":kind,"text":text});
        chat.change(move |data| crate::structured::apply_event(data, event))
            .await
            .unwrap();
    }

    async fn second_conversation(fixture: &Fixture) -> Arc<crate::session::Chat> {
        fixture
            .tenant
            .create(
                "conversation2".into(),
                "create2".into(),
                "codex".into(),
                "Second".into(),
                None,
                BrowserContext {
                    window_id: Some("window".into()),
                    tab_id: None,
                    pane_id: None,
                },
            )
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_structured_final_reply_and_an_approval_notice_are_forwarded() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                None,
                Some("conversation".into()),
            )
            .await
            .unwrap();
        let (forwarder, sink) = forwarder(&fixture.state, &whatsapp, false);
        emit_text(&fixture.chat, "r1", "reply", "THE FINAL ANSWER").await;
        let event = json!({"type":"question","request_id":"req","questions":[
            {"id":"q","title":"Run this command?","options":["Approve once","Deny"],"approval":true}
        ]});
        fixture
            .chat
            .change(move |data| crate::structured::apply_event(data, event))
            .await
            .unwrap();
        assert_eq!(
            forwarder
                .forward_once(FORWARD_JID, &fixture.owner, "conversation")
                .await
                .unwrap(),
            2
        );
        let sent = sink.sent.lock().unwrap().clone();
        assert_eq!(sent[0], "THE FINAL ANSWER");
        assert!(sent[1].contains("Open Mobile Chat to approve"));
    }

    /// The Claude adapter's turn: one id streams, is committed as progress,
    /// and is re-emitted as the final reply at turn end.
    async fn claude_turn_through_one_id(reply_progress: bool) -> Vec<String> {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                None,
                Some("conversation".into()),
            )
            .await
            .unwrap();
        let (forwarder, sink) = forwarder(&fixture.state, &whatsapp, reply_progress);
        let pass = || forwarder.forward_once(FORWARD_JID, &fixture.owner, "conversation");

        emit_text(&fixture.chat, "t1", "stream", "THE ANS").await;
        assert_eq!(pass().await.unwrap(), 0, "streamed text is withheld");
        emit_text(&fixture.chat, "t1", "progress", "THE ANSWER").await;
        pass().await.unwrap();
        emit_text(&fixture.chat, "t1", "reply", "THE ANSWER").await;
        pass().await.unwrap();
        pass().await.unwrap();
        sink.sent.lock().unwrap().clone()
    }

    #[tokio::test]
    async fn one_id_through_stream_progress_reply_arrives_once_either_way() {
        for reply_progress in [false, true] {
            assert_eq!(
                claude_turn_through_one_id(reply_progress).await,
                ["THE ANSWER"],
                "reply_progress = {reply_progress}"
            );
        }
    }

    /// The Claude adapter can commit a text as progress, stream the same id
    /// again, and only then finish it, hiding the watermark entry meanwhile.
    #[tokio::test]
    async fn an_entry_returning_to_stream_is_neither_lost_nor_repeated() {
        for reply_progress in [false, true] {
            let fixture = fixture().await;
            let (whatsapp, _root) = whatsapp_only().await;
            whatsapp
                .set_chat(
                    &fixture.tenant,
                    FORWARD_JID,
                    None,
                    Some("conversation".into()),
                )
                .await
                .unwrap();
            let (forwarder, sink) = forwarder(&fixture.state, &whatsapp, reply_progress);
            let pass = || forwarder.forward_once(FORWARD_JID, &fixture.owner, "conversation");

            emit_text(&fixture.chat, "t1", "progress", "THE ANSWER").await;
            pass().await.unwrap();
            let mark = jid_chat(&whatsapp, FORWARD_JID).await.last_forwarded_entry;
            assert!(mark.is_some());

            emit_text(&fixture.chat, "t1", "stream", "THE ANSWER").await;
            assert_eq!(pass().await.unwrap(), 0);
            assert_eq!(
                jid_chat(&whatsapp, FORWARD_JID).await.last_forwarded_entry,
                mark,
                "a mark hidden by a stream is not an unmatched mark"
            );

            emit_text(&fixture.chat, "t1", "reply", "THE ANSWER").await;
            pass().await.unwrap();
            assert_eq!(
                *sink.sent.lock().unwrap(),
                ["THE ANSWER"],
                "reply_progress = {reply_progress}"
            );
        }
    }

    #[tokio::test]
    async fn rebinding_to_a_fresh_conversation_forwards_without_replaying() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        emit_text(&fixture.chat, "a1", "reply", "from A").await;
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                Some(true),
                Some("conversation".into()),
            )
            .await
            .unwrap();
        let second = second_conversation(&fixture).await;
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                None,
                Some("conversation2".into()),
            )
            .await
            .unwrap();
        assert_eq!(
            jid_chat(&whatsapp, FORWARD_JID).await.last_forwarded_entry,
            None,
            "the previous conversation's watermark is gone"
        );
        let (forwarder, sink) = forwarder(&fixture.state, &whatsapp, true);
        emit_text(&second, "b1", "reply", "from B").await;
        assert_eq!(
            forwarder
                .forward_once(FORWARD_JID, &fixture.owner, "conversation2")
                .await
                .unwrap(),
            1
        );
        assert_eq!(*sink.sent.lock().unwrap(), ["from B"]);
    }

    #[tokio::test]
    async fn rebinding_onto_a_transcript_skips_its_backlog() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        let second = second_conversation(&fixture).await;
        emit_text(&second, "old", "reply", "backlog").await;
        emit_text(&fixture.chat, "a1", "reply", "from A").await;
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                None,
                Some("conversation".into()),
            )
            .await
            .unwrap();
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                None,
                Some("conversation2".into()),
            )
            .await
            .unwrap();
        let (forwarder, sink) = forwarder(&fixture.state, &whatsapp, true);
        assert_eq!(
            forwarder
                .forward_once(FORWARD_JID, &fixture.owner, "conversation2")
                .await
                .unwrap(),
            0
        );
        emit_text(&second, "new", "reply", "fresh").await;
        forwarder
            .forward_once(FORWARD_JID, &fixture.owner, "conversation2")
            .await
            .unwrap();
        assert_eq!(*sink.sent.lock().unwrap(), ["fresh"]);
    }

    #[tokio::test]
    async fn a_turn_running_at_bind_time_still_delivers_its_final_answer() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        emit_text(&fixture.chat, "t1", "progress", "THE ANSWER").await;
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                None,
                Some("conversation".into()),
            )
            .await
            .unwrap();
        let (forwarder, sink) = forwarder(&fixture.state, &whatsapp, false);
        let pass = || forwarder.forward_once(FORWARD_JID, &fixture.owner, "conversation");
        assert_eq!(pass().await.unwrap(), 0, "the backlog stays put");
        emit_text(&fixture.chat, "t1", "reply", "THE ANSWER").await;
        assert_eq!(pass().await.unwrap(), 1);
        assert_eq!(*sink.sent.lock().unwrap(), ["THE ANSWER"]);
    }

    #[tokio::test]
    async fn a_stream_at_bind_time_is_not_primed_past() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        emit_text(&fixture.chat, "t1", "stream", "partial").await;
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                None,
                Some("conversation".into()),
            )
            .await
            .unwrap();
        assert_eq!(
            jid_chat(&whatsapp, FORWARD_JID).await.last_forwarded_entry,
            None
        );
        let (forwarder, sink) = forwarder(&fixture.state, &whatsapp, false);
        emit_text(&fixture.chat, "t1", "reply", "complete").await;
        forwarder
            .forward_once(FORWARD_JID, &fixture.owner, "conversation")
            .await
            .unwrap();
        assert_eq!(*sink.sent.lock().unwrap(), ["complete"]);
    }

    #[test]
    fn a_restored_session_reports_its_account_and_a_drop_reads_as_reconnecting() {
        let mut pairing = Pairing::new();
        pairing.restore(&LinkedAccount {
            jid: "5511987654321@s.whatsapp.net".to_string(),
            push_name: Some("Alex".to_string()),
        });
        let payload = status_payload(&State::Unpaired, Some(pairing.snapshot()));
        assert_eq!(payload["state"], "reconnecting");
        assert_eq!(payload["jid"], "5511987654321@s.whatsapp.net");
        assert_eq!(payload["push_name"], "Alex");

        pairing.apply(&ConnEvent::Connected);
        let payload = status_payload(&State::Unpaired, Some(pairing.snapshot()));
        assert_eq!(payload["state"], "connected");
        assert_eq!(payload["jid"], "5511987654321@s.whatsapp.net");

        pairing.apply(&ConnEvent::Disconnected {
            reason: "network".into(),
        });
        let payload = status_payload(&State::Unpaired, Some(pairing.snapshot()));
        assert_eq!(payload["state"], "reconnecting");
        assert_eq!(payload["jid"], "5511987654321@s.whatsapp.net");
    }

    #[test]
    fn a_server_logout_reads_as_unpaired_with_a_reason() {
        let mut pairing = Pairing::new();
        pairing.apply(&ConnEvent::Connected);
        pairing.apply(&ConnEvent::LoggedOut {
            on_connect: false,
            reason: "LoggedOut".into(),
        });
        let payload = status_payload(&State::Unpaired, Some(pairing.snapshot()));
        assert_eq!(payload["state"], "unpaired");
        assert!(payload["jid"].is_null());
        assert!(
            payload["error"]
                .as_str()
                .is_some_and(|error| error.contains("pair again"))
        );
    }

    #[tokio::test]
    async fn unpair_removes_the_session_and_its_sqlite_sidecars() {
        let (whatsapp, root) = whatsapp_only().await;
        let wa = root.path().join("wa");
        for name in ["session.db", "session.db-wal", "session.db-shm"] {
            std::fs::write(wa.join(name), b"stale").unwrap();
        }
        let payload = whatsapp.unpair().await.unwrap();
        assert_eq!(payload["state"], "unlinked", "nothing runs until a pair");
        assert_eq!(whatsapp.status(), payload);
        for name in ["session.db", "session.db-wal", "session.db-shm"] {
            assert!(!wa.join(name).exists(), "{name} must be gone");
        }
    }

    #[tokio::test]
    async fn unpair_stops_a_running_driver_before_deleting_the_session() {
        let (whatsapp, root) = whatsapp_only().await;
        let wa = root.path().join("wa");
        std::fs::write(wa.join("session.db"), b"stale").unwrap();
        let inner = whatsapp.inner().unwrap();
        let (stop_tx, mut stop_rx) = watch::channel(false);
        let session = wa.join("session.db");
        let driver = tokio::spawn(async move {
            let _ = stop_rx.changed().await;
            assert!(session.exists(), "the session outlives its driver");
        });
        {
            let mut slot = inner.slot.lock().await;
            slot.connection = Some(driver);
            slot.stop = Some(stop_tx);
        }
        whatsapp.unpair().await.unwrap();
        assert!(!wa.join("session.db").exists());
        assert!(inner.slot.lock().await.connection.is_none());
    }

    #[tokio::test]
    async fn chats_lists_seen_chats_that_were_never_enabled() {
        let fixture = fixture().await;
        let (whatsapp, root) = whatsapp_only().await;
        let inner = whatsapp.inner().unwrap();
        let group = "12036300001@g.us";
        {
            let mut seen = inner.seen.lock().unwrap();
            seen.observe(FORWARD_JID, false, Some("Alex"), 200);
            seen.observe(group, true, None, 300);
        }
        let chats = whatsapp.chats().await.unwrap();
        let chats = chats["chats"].as_array().unwrap();
        assert_eq!(chats.len(), 2);
        assert_eq!(chats[0]["jid"], group, "most recently seen first");
        assert_eq!(chats[0]["kind"], "group");
        assert_eq!(chats[0]["record"], false);
        assert!(chats[0]["conversation"].is_null());
        assert_eq!(chats[1]["jid"], FORWARD_JID);
        assert_eq!(chats[1]["name"], "Alex");
        assert_eq!(chats[1]["kind"], "dm");
        assert_eq!(chats[1]["last_seen"], 200);
        assert!(
            !root.path().join("wa/settings.json").exists(),
            "listing a discovered chat writes nothing"
        );

        // Enabling it merges the settings entry with what was observed.
        whatsapp
            .set_chat(&fixture.tenant, FORWARD_JID, Some(true), None)
            .await
            .unwrap();
        let chats = whatsapp.chats().await.unwrap();
        let chats = chats["chats"].as_array().unwrap();
        assert_eq!(chats.len(), 2, "no duplicate row");
        let enabled = chats
            .iter()
            .find(|chat| chat["jid"] == FORWARD_JID)
            .unwrap();
        assert_eq!(enabled["record"], true);
        assert_eq!(enabled["name"], "Alex");
        assert_eq!(enabled["kind"], "dm");
        assert_eq!(enabled["last_seen"], 200);
    }

    #[tokio::test]
    async fn chat_listing_order_is_stable_between_polls() {
        let (whatsapp, _root) = whatsapp_only().await;
        let inner = whatsapp.inner().unwrap();
        {
            let mut seen = inner.seen.lock().unwrap();
            for n in 0..12 {
                // Twelve chats whose last message fell in the same second.
                seen.observe(&format!("1203630000{n:02}@g.us"), true, None, 1_757_248_500);
            }
            seen.observe("120363000099@g.us", true, None, 1_757_248_501);
        }
        let order = |value: Value| -> Vec<String> {
            value["chats"]
                .as_array()
                .unwrap()
                .iter()
                .map(|chat| chat["jid"].as_str().unwrap().to_string())
                .collect()
        };
        let first = order(whatsapp.chats().await.unwrap());
        assert_eq!(first[0], "120363000099@g.us", "most recent first");
        let mut ties = first[1..].to_vec();
        ties.sort();
        assert_eq!(first[1..], ties, "ties order by jid");
        for _ in 0..20 {
            assert_eq!(order(whatsapp.chats().await.unwrap()), first);
        }
    }

    #[tokio::test]
    async fn chats_marks_an_unresolved_lid_sender() {
        let (whatsapp, _root) = whatsapp_only().await;
        let lid_chat = "12345678901234@lid";
        {
            let inner = whatsapp.inner().unwrap();
            let mut seen = inner.seen.lock().unwrap();
            seen.observe(lid_chat, false, Some("Alex"), 200);
            seen.note_lid_sender(lid_chat, lid_chat, false);
        }
        let chats = whatsapp.chats().await.unwrap();
        assert_eq!(chats["chats"][0]["unresolved_lid"], lid_chat);
        assert_eq!(chats["chats"][0]["record"], false);
    }

    #[tokio::test]
    async fn a_binding_change_wakes_the_forwarder_set() {
        let fixture = fixture().await;
        let (whatsapp, _root) = whatsapp_only().await;
        let wake = whatsapp.inner().unwrap().forwarders_wake.clone();
        whatsapp
            .set_chat(
                &fixture.tenant,
                FORWARD_JID,
                None,
                Some("conversation".into()),
            )
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), wake.notified())
            .await
            .expect("binding wakes the set");
        whatsapp
            .set_chat(&fixture.tenant, FORWARD_JID, Some(true), None)
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), wake.notified())
                .await
                .is_err(),
            "the Record toggle changes no binding"
        );
    }

    /// Claude: text committed as progress, approval asked, turn ends with no
    /// further text so the adapter re-emits the same id as the reply.
    #[tokio::test]
    async fn the_last_text_before_an_approval_becomes_the_reply_once() {
        for reply_progress in [false, true] {
            let fixture = fixture().await;
            let (whatsapp, _root) = whatsapp_only().await;
            whatsapp
                .set_chat(
                    &fixture.tenant,
                    FORWARD_JID,
                    None,
                    Some("conversation".into()),
                )
                .await
                .unwrap();
            let (forwarder, sink) = forwarder(&fixture.state, &whatsapp, reply_progress);
            let pass = || forwarder.forward_once(FORWARD_JID, &fixture.owner, "conversation");
            emit_text(&fixture.chat, "t1", "stream", "I will run it").await;
            pass().await.unwrap();
            emit_text(&fixture.chat, "t1", "progress", "I will run it").await;
            pass().await.unwrap();
            let event = json!({"type":"question","request_id":"req","questions":[
                {"id":"q","title":"Run this command?","options":["Approve once","Deny"],"approval":true}
            ]});
            fixture
                .chat
                .change(move |data| crate::structured::apply_event(data, event))
                .await
                .unwrap();
            pass().await.unwrap();
            emit_text(&fixture.chat, "t1", "reply", "I will run it").await;
            pass().await.unwrap();
            pass().await.unwrap();
            let sent = sink.sent.lock().unwrap().clone();
            assert_eq!(
                sent.iter()
                    .filter(|text| text.as_str() == "I will run it")
                    .count(),
                1,
                "reply_progress = {reply_progress}"
            );
            assert_eq!(sent.len(), 2);
        }
    }

    #[tokio::test]
    async fn the_status_reports_dropped_messages() {
        let root = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(root.path().join("settings.json")).unwrap();
        store.set_record("12036300001@g.us", true).unwrap();
        let (gate, _queue) = InboundGate::new(
            Arc::new(StdMutex::new(ChatRegistry::new())),
            store.recorded(),
        );
        let payload = status_payload(&State::Unpaired, None);
        assert_eq!(payload["inbound_dropped"], 0);
        for n in 0..whatsapp_bridge::inbound::INBOUND_QUEUE_MESSAGES + 3 {
            gate.admit(Inbound {
                id: format!("id-{n}"),
                chat: client::ChatId("12036300001@g.us".to_string()),
                sender: "447700900123@s.whatsapp.net".to_string(),
                sender_alt: None,
                push_name: String::new(),
                timestamp: "2026-09-07T12:34:56Z".to_string(),
                timestamp_unix: 1_757_248_496,
                from_me: false,
                is_group: true,
                kind: client::InboundKind::Text,
                text: "hello".to_string(),
                media: None,
                quoted_id: None,
                activity_seq: None,
                is_offline: false,
            });
        }
        assert_eq!(with_drops(payload, &gate)["inbound_dropped"], 3);
    }

    #[tokio::test]
    async fn trusting_a_sender_over_the_control_socket_pins_it() {
        let fixture = fixture().await;
        let (whatsapp, root) = whatsapp_only().await;
        let lid = "12345678901234@lid";
        {
            let inner = whatsapp.inner().unwrap();
            let mut seen = inner.seen.lock().unwrap();
            seen.observe(lid, false, Some("Claims To Be Alex"), 1);
            seen.flag_sender(lid, lid, Some("Claims To Be Alex"), false);
        }
        let chats = whatsapp.chats().await.unwrap();
        assert_eq!(chats["chats"][0]["unresolved_lid"], lid);
        assert_eq!(chats["chats"][0]["sender_name"], "Claims To Be Alex");
        assert_eq!(chats["chats"][0]["identity_changed"], false);

        let request: crate::ClientRequest = serde_json::from_str(
            r#"{"id":"request-1","op":"whatsapp_trust_sender","lid":"12345678901234:7@lid","number":"+447700900123"}"#,
        )
        .unwrap();
        let mut context = crate::BrowserContext::default();
        let mut active = None;
        let mut feed: crate::WatchFeed = None;
        let result = crate::handle_client(
            &fixture.tenant,
            &mut context,
            &mut active,
            Some(&*whatsapp),
            &mut feed,
            request,
        )
        .await
        .unwrap();
        assert_eq!(result["allow"], json!(["447700900123"]));
        assert_eq!(result["lid"], lid);
        assert_eq!(result["number"], "447700900123");
        assert!(
            result["warning"].is_null(),
            "the client is down: nothing to report"
        );

        let saved: whatsapp_bridge::settings::Settings =
            serde_json::from_slice(&std::fs::read(root.path().join("wa/settings.json")).unwrap())
                .unwrap();
        assert_eq!(saved.lids["447700900123"], lid);
        let chats = whatsapp.chats().await.unwrap();
        assert!(
            chats["chats"][0]["unresolved_lid"].is_null(),
            "the marker cleared"
        );
    }

    #[tokio::test]
    async fn trusting_a_sender_refuses_anything_the_parser_does_not() {
        let (whatsapp, root) = whatsapp_only().await;
        for (lid, number) in [
            ("12345678901234@lid", "not a number"),
            ("12345678901234@lid", "123"),
            ("447700900123@s.whatsapp.net", "447700900123"),
            ("garbage", "447700900123"),
        ] {
            assert!(
                whatsapp.trust_sender(lid, number).await.is_err(),
                "{lid} {number}"
            );
        }
        assert!(!root.path().join("wa/settings.json").exists());
    }

    #[tokio::test]
    async fn the_allowlist_read_is_a_control_socket_op() {
        let fixture = fixture().await;
        let (whatsapp, root) = whatsapp_only().await;
        whatsapp.set_allow("447700900123", true).await.unwrap();
        let path = root.path().join("wa/settings.json");
        let before = std::fs::read(&path).unwrap();
        let request: crate::ClientRequest =
            serde_json::from_str(r#"{"id":"request-1","op":"whatsapp_allowlist"}"#).unwrap();
        let mut context = crate::BrowserContext::default();
        let mut active = None;
        let mut feed: crate::WatchFeed = None;
        let result = crate::handle_client(
            &fixture.tenant,
            &mut context,
            &mut active,
            Some(&*whatsapp),
            &mut feed,
            request,
        )
        .await
        .unwrap();
        assert_eq!(result["allow"], json!(["447700900123"]));
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[tokio::test]
    async fn reading_the_allowlist_touches_nothing() {
        let (whatsapp, root) = whatsapp_only().await;
        let path = root.path().join("wa/settings.json");
        assert_eq!(whatsapp.allowlist().await.unwrap()["allow"], json!([]));
        assert!(!path.exists(), "a read creates no file");

        whatsapp.set_allow("447700900123", true).await.unwrap();
        whatsapp
            .inner()
            .unwrap()
            .settings
            .lock()
            .await
            .record_lid("447700900123", "12345678901234@lid")
            .unwrap();
        let before = std::fs::read(&path).unwrap();
        assert_eq!(
            whatsapp.allowlist().await.unwrap()["allow"],
            json!(["447700900123"])
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "the pin survives a read"
        );
    }

    #[tokio::test]
    async fn set_allow_creates_settings_json_on_a_fresh_install() {
        let (whatsapp, root) = whatsapp_only().await;
        let path = root.path().join("wa/settings.json");
        assert!(!path.exists(), "a fresh install has no settings.json");

        let payload = whatsapp.set_allow("+55 11 98765-4321", true).await.unwrap();
        assert!(path.is_file(), "the first mutation creates the file");
        assert_eq!(payload["allow"], json!(["5511987654321"]));

        let payload = whatsapp.set_allow("5511987654321", false).await.unwrap();
        assert_eq!(payload["allow"], json!([]));
    }
}
