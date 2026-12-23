//! The bot's lifecycle, its status, and what the operator can do with it.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use bridge_core::host::{Host, Resolved};
use bridge_core::root::RootLock;
use bridge_core::route_out::{ForwarderSet, primed_cursor_with_questions};
use bridge_core::settings::DeliveredQuestion;
use bridge_core::store::{ChatDir, ChatMeta};
use bridge_core::transport::Transport;
use serde::Serialize;
use tokio::sync::{Mutex, Notify, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::MissedTickBehavior;

use crate::api::{ApiClient, ApiConfig, ApiError, BotCommand, BotToken, PollConfig, Poller, User};
use crate::enroll::{CODE_LIFETIME_SECS, Enrollment, Now};
use crate::names;
use crate::outbound::{TelegramSink, detached, is_key_of};
use crate::route_in::Router;
use crate::seen::SeenGroups;
use crate::settings::{AllowedUser, Settings, SettingsStore};
use crate::token::load_token;
use crate::transport::{ChatStore, Telegram};

/// How often forwarders are reconciled with hand-edited settings. Changes made
/// through [`Bot`] take effect at once.
const FORWARDER_SYNC_INTERVAL: Duration = Duration::from_secs(5);

/// How often the status checks that `settings.json` can still be read.
const SETTINGS_CHECK_INTERVAL: Duration = Duration::from_secs(1);

/// How long an unreadable `settings.json` may be an editor caught mid-write.
/// Past that it may hide a revocation, so nobody commands anything.
const UNREADABLE_GRACE: Duration = Duration::from_secs(3);

/// How long shutdown lets the update being handled finish. Cutting it off
/// loses it, since it is already logged.
const HANDLER_GRACE: Duration = Duration::from_secs(2);

/// Startup values, the `[telegram]` section of the configuration.
#[derive(Debug, Clone)]
pub struct BotConfig {
    /// When false nothing is read, written, or connected to.
    pub enabled: bool,
    /// Rotate a chat log when appending would take it past this size.
    pub log_max_bytes: u64,
    /// Rotated logs kept per chat; at least 1 is used, because redelivered
    /// messages are recognized by the log.
    pub log_keep: u32,
    /// Forward progress updates, not just final replies.
    pub reply_progress: bool,
    /// Refuse a message older than this many seconds.
    pub command_max_age_secs: u64,
    pub api: ApiConfig,
    pub poll: PollConfig,
}

impl Default for BotConfig {
    fn default() -> Self {
        BotConfig {
            enabled: false,
            log_max_bytes: 1024 * 1024,
            log_keep: 10,
            reply_progress: true,
            command_max_age_secs: 300,
            api: ApiConfig::default(),
            poll: PollConfig::default(),
        }
    }
}

/// Where the bot is in its life. No variant can contain the token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Status {
    /// Turned off in the configuration.
    Disabled,
    /// Another process holds the data directory.
    Locked,
    NoToken,
    Connecting,
    Connected {
        bot_id: i64,
        /// Without the `@`.
        username: String,
        /// Set when the allowlist and bindings in use were made with another
        /// bot, until [`Bot::acknowledge_bot_change`].
        previous_bot_id: Option<i64>,
        /// Why `settings.json` cannot be used, while it cannot. Commands and
        /// button taps are refused and nothing is saved or sent until then.
        settings_error: Option<String>,
    },
    Error {
        detail: String,
        /// Whether the bot keeps trying. If not it stays off until restarted.
        retrying: bool,
    },
    /// Shut down.
    Stopped,
}

/// A link that enrolls the first person to open it and press Start.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct EnrollmentLink {
    pub url: String,
    /// Unix time.
    pub expires_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AllowedUserInfo {
    pub id: i64,
    /// The name at enrollment. Chosen by the user, and proves nothing.
    pub label: String,
    /// Unix time.
    pub added: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ChatInfo {
    pub id: i64,
    /// `dm` or `group`.
    pub kind: &'static str,
    /// Chosen by the user or the group's admins.
    pub name: Option<String>,
    /// False for a group that was only seen, or a chat that was disabled.
    pub enabled: bool,
    pub owner: Option<String>,
    pub conversation: Option<String>,
    /// Unix time.
    pub last_seen: Option<i64>,
    /// For a group that is not enabled: the latest allowed user who wrote there
    /// since the start. Anyone can add the bot to a group and name it after
    /// another, so one without this may not be what it seems.
    pub allowed_speaker: Option<AllowedUserInfo>,
}

#[derive(Debug, Clone)]
pub(crate) struct BotIdentity {
    pub id: i64,
    pub username: String,
}

/// A chat's binding as it was when a message arrived.
#[derive(Debug, Clone)]
pub(crate) struct Binding {
    pub owner: String,
    pub conversation: String,
    epoch: u64,
}

pub(crate) type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

/// What the router, the sink and the operator's actions work on. Where both
/// stores are locked, settings come first.
pub(crate) struct Shared {
    root: PathBuf,
    pub config: BotConfig,
    pub settings: Arc<Mutex<SettingsStore>>,
    pub chats: Arc<Mutex<ChatStore>>,
    pub host: Arc<dyn Host>,
    clock: Clock,
    enrollment: StdMutex<Enrollment>,
    seen: StdMutex<SeenGroups>,
    /// Wakes the forwarders, while they run.
    forwarders: StdMutex<Option<Arc<Notify>>>,
    /// Counts changes to users and chats.
    changes: watch::Sender<u64>,
}

fn lock<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Shared {
    pub(crate) fn new(
        root: &Path,
        config: BotConfig,
        host: Arc<dyn Host>,
        clock: Clock,
    ) -> Result<Self> {
        let settings = SettingsStore::new(root.join("settings.json"))?;
        let chats = ChatStore::new(root, config.log_max_bytes, config.log_keep.max(1))?;
        Ok(Shared {
            root: root.to_path_buf(),
            config,
            settings: Arc::new(Mutex::new(settings)),
            chats: Arc::new(Mutex::new(chats)),
            host,
            clock,
            enrollment: StdMutex::default(),
            seen: StdMutex::default(),
            forwarders: StdMutex::default(),
            changes: watch::Sender::new(0),
        })
    }

    pub(crate) fn now(&self) -> i64 {
        (self.clock)()
    }

    /// Announce a change to users or chats, and apply it to the forwarders.
    fn changed(&self) {
        self.changes.send_modify(|count| *count += 1);
        if let Some(forwarders) = &*lock(&self.forwarders) {
            forwarders.notify_one();
        }
    }

    /// Use up the current enrollment code if it is anywhere in `text`.
    pub(crate) fn take_code<'a>(&self, text: &'a str) -> Option<&'a str> {
        lock(&self.enrollment).take(text, self.both_clocks())
    }

    fn both_clocks(&self) -> Now {
        Now {
            unix: self.now(),
            monotonic: Instant::now(),
        }
    }

    /// Why the settings cannot be relied on, if they cannot.
    pub(crate) async fn settings_error(&self) -> Option<String> {
        settings_error(&mut *self.settings.lock().await)
    }

    pub(crate) async fn enroll(&self, user: &User) -> Result<()> {
        let (id, label, now) = (user.id, names::label(user), self.now());
        let mut settings = self.settings.lock().await;
        let before = settings.get().clone();
        let saved = settings.update(|doc| {
            doc.enroll(id, label, now);
            true
        });
        if saved.is_err() {
            // Access that would vanish at a restart was not granted.
            settings.restore(before);
        }
        drop(settings);
        self.changed();
        saved.context("saving an enrollment")
    }

    pub(crate) fn observe_group(&self, chat_id: i64, title: String, allowed_user: Option<i64>) {
        let new = lock(&self.seen).observe(chat_id, title, self.now(), allowed_user);
        if new {
            self.changes.send_modify(|count| *count += 1);
        }
    }

    /// The binding of an enabled chat.
    pub(crate) async fn binding(&self, chat_id: i64) -> Option<Binding> {
        let chat = self.settings.lock().await.chat(&chat_id.to_string())?;
        Some(Binding {
            owner: chat.owner.filter(|_| chat.record)?,
            conversation: chat.conversation?,
            epoch: chat.binding_epoch,
        })
    }

    /// Whether the sender may still act on this binding, for right before
    /// something irreversible.
    pub(crate) async fn still_permits(&self, user: &User, chat_id: i64, binding: &Binding) -> bool {
        let mut settings = self.settings.lock().await;
        if settings_error(&mut settings).is_some() {
            return false;
        }
        let document = settings.get();
        document.allows(user)
            && document.is_enabled(chat_id)
            && settings.is_bound_to(
                &chat_id.to_string(),
                &binding.owner,
                &binding.conversation,
                binding.epoch,
            )
    }

    pub(crate) async fn open_chat(
        &self,
        chat_id: i64,
        kind: &str,
        name: &str,
        at: i64,
    ) -> Result<ChatDir> {
        let mut settings = self.settings.lock().await;
        let mut chats = self.chats.lock().await;
        chats
            .ensure_chat(
                &mut settings,
                &chat_id.to_string(),
                kind,
                name,
                at.max(0) as u64,
            )
            .with_context(|| format!("opening the log of chat {chat_id}"))
    }

    /// Follow a group to the supergroup it became.
    pub(crate) async fn migrate_chat(&self, old: i64, new: i64) -> Result<()> {
        let mut moved = false;
        let saved = self.settings.lock().await.update(|doc| {
            moved = doc.migrate_chat(old, new);
            moved
        });
        lock(&self.seen).remove(old);
        if moved {
            lock(&self.seen).remove(new);
            self.changed();
        }
        saved
    }

    fn read_meta(&self, dir: Option<&str>) -> Option<ChatMeta> {
        let path = self.root.join("chats").join(dir?).join("meta.json");
        serde_json::from_slice(&std::fs::read(path).ok()?).ok()
    }
}

/// One Telegram bot. Construct it once per process; it works in the background
/// until [`shutdown`](Self::shutdown) or drop.
pub struct Bot {
    /// `None` when there is nothing to work on: disabled or locked.
    shared: Option<Arc<Shared>>,
    lock: StdMutex<Option<RootLock>>,
    status: Arc<watch::Sender<Status>>,
    /// Who the bot is, once Telegram said so.
    me: Arc<StdMutex<Option<BotIdentity>>>,
    stop: watch::Sender<bool>,
    task: Mutex<Option<JoinHandle<()>>>,
}

impl Bot {
    /// Start with the token from [`load_token`]. A token that cannot be used
    /// shows in the status rather than failing.
    ///
    /// Must be called within a Tokio runtime. Fails if the data directory or
    /// `settings.json` in it is unusable.
    pub fn launch(config: BotConfig, root: &Path, host: Arc<dyn Host>) -> Result<Self> {
        let token = match config.enabled {
            true => load_token(root),
            false => Ok(None),
        };
        Self::open(config, root, token, host, system_clock())
    }

    /// Start with a given token; without one the status is
    /// [`Status::NoToken`]. See [`launch`](Self::launch).
    pub fn start(
        config: BotConfig,
        root: &Path,
        token: Option<BotToken>,
        host: Arc<dyn Host>,
    ) -> Result<Self> {
        Self::open(config, root, Ok(token), host, system_clock())
    }

    pub(crate) fn open(
        config: BotConfig,
        root: &Path,
        token: Result<Option<BotToken>>,
        host: Arc<dyn Host>,
        clock: Clock,
    ) -> Result<Self> {
        let bot = |shared, lock, status| Bot {
            shared,
            lock: StdMutex::new(lock),
            status: Arc::new(watch::Sender::new(status)),
            me: Arc::default(),
            stop: watch::Sender::new(false),
            task: Mutex::new(None),
        };
        if !config.enabled {
            return Ok(bot(None, None, Status::Disabled));
        }
        let Some(root_lock) = RootLock::acquire(root, Telegram::NAME)? else {
            return Ok(bot(None, None, Status::Locked));
        };
        let shared = Arc::new(Shared::new(root, config, host, clock)?);
        let (status, token) = match token {
            Ok(Some(token)) => (Status::Connecting, Some(token)),
            Ok(None) => (Status::NoToken, None),
            Err(error) => (
                Status::Error {
                    detail: format!("{error:#}"),
                    retrying: false,
                },
                None,
            ),
        };
        let mut bot = bot(Some(shared.clone()), Some(root_lock), status);
        if let Some(token) = token {
            let runner = Runner {
                client: ApiClient::new(token, shared.config.api.clone()),
                shared,
                status: bot.status.clone(),
                me: bot.me.clone(),
                stop: bot.stop.subscribe(),
            };
            *bot.task.get_mut() = Some(tokio::spawn(runner.run()));
        }
        Ok(bot)
    }

    pub fn status(&self) -> Status {
        self.status.borrow().clone()
    }

    pub fn subscribe(&self) -> watch::Receiver<Status> {
        self.status.subscribe()
    }

    /// Changes whenever [`users`](Self::users) or [`chats`](Self::chats) would
    /// answer differently, except for `last_seen` and names. `None` when
    /// disabled or locked.
    pub fn changes(&self) -> Option<watch::Receiver<u64>> {
        Some(self.shared.as_ref()?.changes.subscribe())
    }

    /// Stop and release the data directory. Returns within a few seconds: an
    /// update being handled gets a moment to finish, and requests still in
    /// flight are left to end on their own threads.
    pub async fn shutdown(&self) {
        self.stop.send_replace(true);
        if let Some(mut task) = self.task.lock().await.take()
            && tokio::time::timeout(HANDLER_GRACE * 2, &mut task)
                .await
                .is_err()
        {
            task.abort();
            let _ = task.await;
        }
        if let Some(shared) = &self.shared {
            lock(&shared.enrollment).cancel();
            // Whoever is writing gets to finish before another process may.
            let mut settings = shared.settings.lock().await;
            let mut chats = shared.chats.lock().await;
            settings.close();
            chats.close();
            lock(&self.lock).take();
        }
        *lock(&self.me) = None;
        self.status.send_replace(Status::Stopped);
    }

    /// The state behind the operator's actions, while this process owns it.
    fn shared(&self) -> Result<&Arc<Shared>> {
        match &self.shared {
            Some(shared) if lock(&self.lock).is_some() => Ok(shared),
            _ => bail!("The Telegram bridge is not running."),
        }
    }

    /// Make an enrollment link, which replaces any earlier one. It works once,
    /// for [`CODE_LIFETIME_SECS`]. Treat it as a password: whoever opens it
    /// first can command the agent.
    pub async fn new_enrollment_link(&self) -> Result<EnrollmentLink> {
        let shared = self.shared()?;
        let Some(me) = lock(&self.me).clone() else {
            bail!("The Telegram bot is not connected.");
        };
        let now = shared.both_clocks();
        let code = lock(&shared.enrollment).issue(now)?;
        Ok(EnrollmentLink {
            url: format!("https://t.me/{}?start={code}", me.username),
            expires_at: now.unix + CODE_LIFETIME_SECS,
        })
    }

    /// End the current enrollment link. Returns whether there was one.
    pub async fn cancel_enrollment(&self) -> Result<bool> {
        Ok(lock(&self.shared()?.enrollment).cancel())
    }

    /// The allowlist.
    pub async fn users(&self) -> Result<Vec<AllowedUserInfo>> {
        let mut settings = self.shared()?.settings.lock().await;
        let allow = &settings.get().allow;
        Ok(allow
            .keys()
            .filter_map(|id| user_info(allow, *id))
            .collect())
    }

    /// Take a user off the allowlist and disable and unbind their private
    /// chat. Effective at once, button taps included. Returns whether anything
    /// changed. On an error the user is out all the same, but the file may still
    /// list them; it is corrected as soon as it can be, or a restart lets them
    /// back in.
    pub async fn remove_user(&self, user_id: i64) -> Result<bool> {
        let shared = self.shared()?;
        let mut settings = shared.settings.lock().await;
        let changed = settings.get().clone().revoke(user_id);
        let saved = settings.update_regardless(move |doc| doc.revoke(user_id));
        drop(settings);
        lock(&shared.seen).forget_user(user_id);
        shared.changed();
        saved.map(|()| changed)
    }

    /// Chats in the settings and groups seen since the start, most recently
    /// seen first, except that groups where no allowed user wrote come last.
    pub async fn chats(&self) -> Result<Vec<ChatInfo>> {
        let shared = self.shared()?;
        let document = shared.settings.lock().await.get().clone();
        let (known, allow) = (document.chats, document.allow);
        let chats: Vec<ChatInfo> = lock(&shared.seen)
            .iter()
            .filter(|(id, _)| !known.contains_key(&id.to_string()))
            .map(|(id, group)| ChatInfo {
                id,
                kind: "group",
                name: Some(group.title.clone()).filter(|title| !title.is_empty()),
                enabled: false,
                owner: None,
                conversation: None,
                last_seen: Some(group.last_seen),
                allowed_speaker: group.allowed_user.and_then(|id| user_info(&allow, id)),
            })
            .collect();
        let (mut chats, mut strangers): (Vec<_>, Vec<_>) = chats
            .into_iter()
            .partition(|chat| chat.allowed_speaker.is_some());
        let recency = |chat: &ChatInfo| (std::cmp::Reverse(chat.last_seen), chat.id);
        for (key, chat) in known {
            let Ok(id) = key.parse() else {
                continue;
            };
            let meta = shared.read_meta(chat.dir.as_deref());
            chats.push(ChatInfo {
                id,
                kind: if id > 0 { "dm" } else { "group" },
                last_seen: meta.as_ref().map(|meta| meta.last_seen as i64),
                name: meta
                    .map(|meta| meta.display_name)
                    .filter(|name| *name != key),
                enabled: chat.record,
                owner: chat.owner,
                conversation: chat.conversation,
                allowed_speaker: lock(&shared.seen)
                    .get(id)
                    .and_then(|group| user_info(&allow, group.allowed_user?)),
            });
        }
        chats.sort_by_key(recency);
        strangers.sort_by_key(recency);
        chats.append(&mut strangers);
        Ok(chats)
    }

    /// Enable a chat, which starts its log and lets allowed users command from
    /// it, or disable it, which also unbinds it. A private chat can only be
    /// enabled for an allowlisted user.
    pub async fn set_chat_enabled(&self, chat_id: i64, enabled: bool) -> Result<()> {
        let shared = self.shared()?;
        if !enabled {
            return self.disable_chat(chat_id, None).await;
        }
        let allowed = |doc: &Settings| chat_id < 0 || doc.allows_id(chat_id);
        let refusal = "This is not an allowed user. Enroll them with a link first.";
        if !allowed(shared.settings.lock().await.get()) {
            bail!(refusal);
        }
        let kind = if chat_id > 0 { "dm" } else { "group" };
        let seen = lock(&shared.seen).get(chat_id).cloned();
        let name = seen.map(|group| group.title).unwrap_or_default();
        // First, since an enabled chat without a log could not be used.
        shared.open_chat(chat_id, kind, &name, shared.now()).await?;
        {
            let mut settings = shared.settings.lock().await;
            let before = settings.get().clone();
            if !allowed(&before) {
                bail!(refusal);
            }
            // Access that would vanish at a restart was not granted.
            if let Err(error) = settings.set_record(&chat_id.to_string(), true) {
                settings.restore(before);
                return Err(error);
            }
        }
        lock(&shared.seen).remove(chat_id);
        shared.changed();
        Ok(())
    }

    /// Disable and unbind a chat, unless an owner other than `owner` bound it.
    /// The check and the change are one step, which a group moving to a new id
    /// in the meantime cannot get between.
    pub async fn disable_chat_unless_taken(&self, chat_id: i64, owner: &str) -> Result<()> {
        self.disable_chat(chat_id, Some(owner)).await
    }

    async fn disable_chat(&self, chat_id: i64, only_for: Option<&str>) -> Result<()> {
        let shared = self.shared()?;
        let mut settings = shared.settings.lock().await;
        refuse_taken(settings.get(), chat_id, only_for)?;
        let saved = settings.update_regardless(move |doc| doc.close_chat(chat_id));
        drop(settings);
        shared.changed();
        saved
    }

    /// Send a conversation's output to an enabled chat and that chat's
    /// commands to the conversation, starting from now: of what the agent said
    /// before, only questions that still wait for an answer are sent. In a
    /// group everyone sees the output. Replaces any other binding.
    pub async fn bind_chat(&self, chat_id: i64, owner: &str, conversation: &str) -> Result<()> {
        self.bind(chat_id, owner, conversation, None).await
    }

    /// [`bind_chat`](Self::bind_chat), unless another owner bound the chat; see
    /// [`disable_chat_unless_taken`](Self::disable_chat_unless_taken).
    pub async fn bind_chat_unless_taken(
        &self,
        chat_id: i64,
        owner: &str,
        conversation: &str,
    ) -> Result<()> {
        self.bind(chat_id, owner, conversation, Some(owner)).await
    }

    async fn bind(
        &self,
        chat_id: i64,
        owner: &str,
        conversation: &str,
        only_for: Option<&str>,
    ) -> Result<()> {
        let shared = self.shared()?;
        let cursor = match shared.host.resolve(owner, conversation).await {
            Resolved::Found(view) => Some(primed_cursor_with_questions(view.entries.iter())),
            // Its transcript is out of sight, so the forwarder skips the
            // backlog when it first sees it.
            Resolved::Stopped => None,
            Resolved::Missing => bail!("This conversation does not exist."),
            Resolved::NotLoaded => bail!("This conversation's workspace is not open."),
        };
        let key = chat_id.to_string();
        let mut settings = shared.settings.lock().await;
        refuse_taken(settings.get(), chat_id, only_for)?;
        if !settings.get().is_enabled(chat_id) {
            bail!("Enable this chat before binding it.");
        }
        if settings.bound_epoch(&key, owner, conversation).is_some() {
            return Ok(());
        }
        let before = settings.get().clone();
        let saved = match cursor {
            Some((entry, open)) => {
                settings.set_binding_at(&key, conversation, owner, entry.as_deref(), open)
            }
            None => settings.update(|doc| doc.bind_unprimed(chat_id, owner, conversation)),
        };
        if let Err(error) = saved {
            settings.restore(before);
            return Err(error);
        }
        drop(settings);
        shared.changed();
        Ok(())
    }

    /// Undo [`bind_chat`](Self::bind_chat). The chat stays enabled.
    pub async fn unbind_chat(&self, chat_id: i64) -> Result<()> {
        self.unbind(chat_id, None).await
    }

    /// [`unbind_chat`](Self::unbind_chat), unless another owner bound the chat;
    /// see [`disable_chat_unless_taken`](Self::disable_chat_unless_taken).
    pub async fn unbind_chat_unless_taken(&self, chat_id: i64, owner: &str) -> Result<()> {
        self.unbind(chat_id, Some(owner)).await
    }

    async fn unbind(&self, chat_id: i64, only_for: Option<&str>) -> Result<()> {
        let shared = self.shared()?;
        let mut settings = shared.settings.lock().await;
        refuse_taken(settings.get(), chat_id, only_for)?;
        let saved = settings.clear_binding(&chat_id.to_string());
        drop(settings);
        shared.changed();
        saved
    }

    /// Accept that the current users and bindings, made with another bot, are
    /// used with this one. Clears `previous_bot_id` in [`Status::Connected`].
    pub async fn acknowledge_bot_change(&self) -> Result<()> {
        let shared = self.shared()?;
        let Some(me) = lock(&self.me).clone() else {
            bail!("The Telegram bot is not connected.");
        };
        shared.settings.lock().await.update(|doc| {
            doc.bot_id = Some(me.id);
            true
        })?;
        self.status.send_if_modified(|status| match status {
            Status::Connected {
                previous_bot_id, ..
            } => previous_bot_id.take().is_some(),
            _ => false,
        });
        Ok(())
    }
}

impl Drop for Bot {
    fn drop(&mut self) {
        if let Some(task) = self.task.get_mut() {
            task.abort();
        }
    }
}

/// With an owner, an error if a different one bound the chat.
fn refuse_taken(settings: &Settings, chat_id: i64, only_for: Option<&str>) -> Result<()> {
    if only_for.is_some_and(|owner| settings.is_taken(chat_id, owner)) {
        bail!("This chat is bound in another workspace.");
    }
    Ok(())
}

/// Whether this bot sent any of a question here.
pub(crate) fn is_asked_by(bot_id: i64, question: &DeliveredQuestion) -> bool {
    question.messages.iter().any(|key| is_key_of(bot_id, key))
}

fn user_info(allow: &BTreeMap<i64, AllowedUser>, id: i64) -> Option<AllowedUserInfo> {
    allow.get(&id).map(|user| AllowedUserInfo {
        id,
        label: user.label.clone(),
        added: user.added,
    })
}

fn settings_error(settings: &mut SettingsStore) -> Option<String> {
    settings
        .unreadable()
        .filter(|unreadable| unreadable.age() >= UNREADABLE_GRACE)
        .map(|unreadable| unreadable.error.clone())
}

fn system_clock() -> Clock {
    Arc::new(|| chrono::Utc::now().timestamp())
}

/// The background task: connect, then poll and forward until told to stop or
/// refused for good.
struct Runner {
    client: ApiClient,
    shared: Arc<Shared>,
    status: Arc<watch::Sender<Status>>,
    me: Arc<StdMutex<Option<BotIdentity>>>,
    stop: watch::Receiver<bool>,
}

async fn stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|stop| *stop).await;
}

impl Runner {
    async fn run(self) {
        let mut stop = self.stop.clone();
        let connected = tokio::select! {
            () = stopped(&mut stop) => return,
            connected = self.connect() => connected,
        };
        if let Some(me) = connected {
            self.serve(me, &mut stop).await;
        }
        *lock(&self.shared.forwarders) = None;
        *lock(&self.me) = None;
        lock(&self.shared.enrollment).cancel();
    }

    fn fail(&self, error: &ApiError) {
        let status = Status::Error {
            detail: error.to_string(),
            retrying: *error != ApiError::Unauthorized,
        };
        self.status.send_if_modified(|current| {
            let changed = *current != status;
            *current = status;
            changed
        });
    }

    /// Get the bot ready to poll. `None` if Telegram refuses the token.
    async fn connect(&self) -> Option<BotIdentity> {
        let poll = &self.shared.config.poll;
        let mut delay = poll.retry_min;
        loop {
            let error = match self.introduce().await {
                Ok(me) => return Some(me),
                Err(error) => error,
            };
            self.fail(&error);
            let wait = match error {
                ApiError::Unauthorized => return None,
                ApiError::RateLimited {
                    retry_after: Some(asked),
                } => asked.max(delay),
                _ => delay,
            };
            tokio::time::sleep(wait).await;
            delay = (delay * 2).min(poll.retry_max);
        }
    }

    async fn introduce(&self) -> Result<BotIdentity, ApiError> {
        let me = detached(&self.client, ApiClient::get_me).await?;
        detached(&self.client, ApiClient::delete_webhook).await?;
        let commands = [
            ("agent", "Prompt the agent or answer its question"),
            ("status", "Show what the agent is doing (private chats)"),
            ("cancel", "Dismiss the agent's question (private chats)"),
        ]
        .map(|(command, description)| BotCommand {
            command: command.to_string(),
            description: description.to_string(),
        });
        // Only a menu, so the bot works without it.
        match detached(&self.client, move |client| {
            client.set_my_commands(&commands)
        })
        .await
        {
            Err(ApiError::Unauthorized) => return Err(ApiError::Unauthorized),
            Err(error) => eprintln!("mobile-chat: telegram command menu: {error}"),
            Ok(()) => {}
        }
        Ok(BotIdentity {
            id: me.id,
            username: me.username.unwrap_or_default(),
        })
    }

    /// The connected status, noting whose enrollments are in use.
    async fn connected(&self, me: &BotIdentity) -> Status {
        let mut previous_bot_id = None;
        let saved = self.shared.settings.lock().await.update(|doc| {
            let in_use = !doc.allow.is_empty() || !doc.chats.is_empty();
            previous_bot_id = doc.bot_id.filter(|id| *id != me.id && in_use);
            let adopt = previous_bot_id.is_none() && doc.bot_id != Some(me.id);
            if adopt {
                doc.bot_id = Some(me.id);
            }
            // What another bot asked was not seen here, and would hide that
            // this bot has yet to ask it.
            let mut forgot = false;
            for chat in doc.chats.values_mut() {
                let count = chat.questions.len();
                chat.questions
                    .retain(|question| is_asked_by(me.id, question));
                forgot |= chat.questions.len() != count;
            }
            adopt || forgot
        });
        if let Err(error) = saved {
            eprintln!("mobile-chat: telegram settings: {error:#}");
        }
        let settings_error = self.shared.settings_error().await;
        Status::Connected {
            bot_id: me.id,
            username: me.username.clone(),
            previous_bot_id,
            settings_error,
        }
    }

    /// Show in the status whether the settings can be read.
    async fn check_settings(&self) {
        let error = self.shared.settings_error().await;
        self.status.send_if_modified(|status| match status {
            Status::Connected { settings_error, .. } if *settings_error != error => {
                *settings_error = error;
                true
            }
            _ => false,
        });
    }

    async fn serve(&self, me: BotIdentity, stop: &mut watch::Receiver<bool>) {
        let config = &self.shared.config;
        let sink = Arc::new(TelegramSink::new(
            self.shared.clone(),
            self.client.clone(),
            me.id,
        ));
        let forwarders = ForwarderSet::<Telegram, _>::new(
            self.shared.settings.clone(),
            self.shared.chats.clone(),
            sink.clone(),
            self.shared.host.clone(),
            config.reply_progress,
        );
        *lock(&self.shared.forwarders) = Some(forwarders.waker());
        let mut background = JoinSet::new();
        background.spawn(forwarders.supervise(FORWARDER_SYNC_INTERVAL));

        let router = Arc::new(Router::new(self.shared.clone(), sink, me.clone()));
        let mut poller = match Poller::spawn(self.client.clone(), config.poll.clone()) {
            Ok(poller) => poller,
            Err(error) => {
                self.status.send_replace(Status::Error {
                    detail: format!("cannot start polling: {error}"),
                    retrying: false,
                });
                return;
            }
        };
        *lock(&self.me) = Some(me.clone());
        self.status.send_replace(self.connected(&me).await);

        let mut healthy = poller.healthy();
        let mut failing = false;
        let mut check = tokio::time::interval(SETTINGS_CHECK_INTERVAL);
        check.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            let received = tokio::select! {
                biased;
                () = stopped(stop) => return,
                // Before `recv`, which a busy chat could keep ready.
                _ = check.tick() => {
                    self.check_settings().await;
                    continue;
                }
                received = poller.recv() => received,
                // After `recv`, so that a failure still queued is shown first.
                true = async { healthy.wait_for(|healthy| *healthy).await.is_ok() }, if failing => {
                    failing = false;
                    self.status.send_replace(self.connected(&me).await);
                    continue;
                }
            };
            match received {
                Some(Ok(update)) => {
                    if std::mem::take(&mut failing) {
                        self.status.send_replace(self.connected(&me).await);
                    }
                    let update_id = update.update_id;
                    // Its own task, so that a panic costs one update and not
                    // the bot. The set aborts it if this function is dropped.
                    let mut handler = JoinSet::new();
                    let router = router.clone();
                    handler.spawn(async move { router.handle(&update).await });
                    let cut_off = async {
                        stopped(stop).await;
                        tokio::time::sleep(HANDLER_GRACE).await;
                    };
                    let handled = tokio::select! {
                        handled = handler.join_next() => handled,
                        () = cut_off => return,
                    };
                    match handled {
                        Some(Ok(Err(error))) => {
                            eprintln!("mobile-chat: telegram routing: {error:#}");
                        }
                        Some(Err(error)) => {
                            eprintln!("mobile-chat: telegram routing failed: {error}");
                        }
                        _ => {}
                    }
                    // Whatever came of it: polling waits for this.
                    poller.confirm(update_id);
                }
                Some(Err(error)) => {
                    self.fail(&error);
                    if error == ApiError::Unauthorized {
                        return;
                    }
                    failing = true;
                }
                None => return,
            }
        }
    }
}

#[cfg(test)]
#[path = "bot_tests.rs"]
mod tests;
