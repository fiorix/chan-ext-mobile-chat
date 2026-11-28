//! WhatsApp bridge for the Mobile Chat extension.
//!
//! Constructed once in `main`, next to `AppState`, not per tenant. It holds
//! the WhatsApp client, the on-disk chat store, the settings and the routing
//! tables. Everything except the socket is testable through the `WaSink` seam
//! in [`client`], so routing, allowlist, rotation and chunking logic run under
//! unit test without a network or a WhatsApp account.
//!
//! | Module | Responsibility |
//! |---|---|
//! | [`client`] | whatsapp-rust wiring, `WaSink` implementation, event to internal type conversion |
//! | [`pairing`] | Pairing state machine, QR SVG rendering, reconnect after ref exhaustion |
//! | [`store`] | Chat directories, jid index, `meta.json`, JSONL append, rotation |
//! | [`discovery`] | Bounded in-memory registry of chats the account has seen |
//! | [`inbound`] | Non-blocking, bounded hand-off from the client to the router |
//! | [`activity`] | Bounded in-memory event record behind the Activity view and `whatsapp watch` |
//! | `watch` | Read-only Unix socket serving that record, and its client (Unix only) |
//! | [`media`] | Type and size gating, destination paths, streaming download |
//! | [`settings`] | `settings.json` schema, atomic load/save, live reload |
//! | [`command`] | `/agent` grammar, allowlist decisions, auto-reply debounce |
//! | [`route_in`] | Binding resolution, envelope construction, `Chat::send` |
//! | [`route_out`] | Per-conversation forwarder, entry diffing, question rendering |
//! | [`whatsapp_text`] | Markdown to WhatsApp formatting, chunking |

pub mod activity;
pub mod client;
pub mod command;
pub mod discovery;
pub mod inbound;
pub mod media;
pub mod pairing;
pub mod route_in;
pub mod route_out;
pub mod settings;
pub mod store;
#[cfg(unix)]
pub mod watch;
pub mod whatsapp_text;

use std::fs;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;

use anyhow::{Context, Result, bail};
use fs2::FileExt;
use serde::Serialize;
use tokio::sync::broadcast;

/// A user-to-agent message assembled by the routing layer and handed to the
/// host for delivery into a conversation. `id` and `fingerprint` follow the
/// control socket's idempotency scheme: the bridge generates a fresh id per
/// send and the fingerprint is the sha256 hex of `body`, and the host impl
/// rejects a duplicate (id, fingerprint) pair it has already accepted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SendRequest {
    /// Fresh message id, unique per send attempt.
    pub id: String,
    /// sha256 hex of `body`; the content fingerprint of the idempotency pair.
    pub fingerprint: String,
    /// The envelope text for a prompt, or the answer text for an answer.
    pub body: String,
    /// Entry id of the question being answered or cancelled.
    pub question: Option<String>,
    /// True for `/agent cancel`.
    pub cancel: bool,
}

/// The state of a bound conversation as the host sees it. `Missing` and
/// `NotLoaded`/`Stopped` are distinct so routing can tell "the binding names
/// nothing" apart from "the tenant is not loaded" and "the agent stopped";
/// the latter two share the same honest auto-reply by design.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resolved {
    /// The conversation does not exist in the tenant's store.
    Missing,
    /// The owning tenant has never been loaded (no browser has connected).
    NotLoaded,
    /// The tenant is loaded but no agent is running for this conversation.
    Stopped,
    Found(ConversationView),
}

/// A read-only snapshot of a conversation, enough for status replies, the
/// question-pending decision, and outbound entry diffing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConversationView {
    /// The conversation title, as shown in the UI.
    pub title: String,
    /// The run phase (`"Booting"`, `"Running"`, `"Waiting"`, ...), human-readable.
    pub phase: String,
    /// User entries queued but not yet delivered to or read by the agent.
    pub queue_depth: usize,
    /// How many questions are pending an answer.
    pub pending_questions: usize,
    /// True when `entries` stops short of a text the provider is still
    /// streaming, so an id missing from it may simply not be visible yet.
    pub streaming: bool,
    pub entries: Vec<EntryView>,
}

/// One entry of a conversation snapshot. Only assistant entries are
/// considered for forwarding; `role` says which.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryView {
    pub id: String,
    /// One of `message`, `reply`, `progress`, `question`.
    pub kind: String,
    pub body: String,
    /// One of `user`, `assistant`, ...
    pub role: String,
    /// Agent display name, used to attribute forwarded questions.
    pub agent_name: String,
    /// Present on `question` entries.
    pub question: Option<QuestionView>,
}

/// The question payload of a `question` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuestionView {
    pub options: Vec<String>,
    pub status: QuestionStatus,
}

/// Lifecycle of a question entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuestionStatus {
    Pending,
    Answered,
    Cancelled,
}

/// The narrow seam the routing layer needs over the Mobile Chat host: resolve
/// a binding, send into a conversation, and subscribe to a tenant's change
/// notifications. The binary implements this trait; the bridge never sees the
/// host's `AppState`/`Tenant`/`Chat` types, which would be a circular
/// dependency. Object-safe: futures are boxed, following the
/// `async_trait`-style pattern, so `Arc<dyn Host>` serves as the seam.
pub trait Host: Send + Sync {
    /// Resolve a binding to its current state; cheap enough to call per
    /// inbound command and per forwarder pass.
    fn resolve<'a>(
        &'a self,
        owner: &'a str,
        conversation: &'a str,
    ) -> Pin<Box<dyn Future<Output = Resolved> + Send + 'a>>;
    /// Deliver one user message. A rejected send (duplicate idempotency pair,
    /// stopped agent, failed validation) is an `Err` whose text is already
    /// written for a human; routing replies it unchanged.
    fn send<'a>(
        &'a self,
        owner: &'a str,
        conversation: &'a str,
        send: SendRequest,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
    /// Subscribe to a tenant's change notifications; `None` when the tenant is
    /// not loaded. The channel carries no payload: consumers re-read through
    /// [`Host::resolve`], so a lagged receiver loses nothing.
    fn subscribe<'a>(
        &'a self,
        owner: &'a str,
    ) -> Pin<Box<dyn Future<Output = Option<broadcast::Receiver<()>>> + Send + 'a>>;
}

/// Startup values of the `[whatsapp]` config section that the bridge needs at
/// construction time. `root` is resolved by the caller (config override or
/// `<chan-home>/mobile-chat/whatsapp`) and passed separately to [`Bridge::new`].
#[derive(Debug, Clone)]
pub struct BridgeConfig {
    pub log_max_bytes: u64,
    pub log_keep: u32,
    pub media_max_bytes: u64,
    pub media: Vec<String>,
    pub reply_progress: bool,
    /// Refuse a command older than this many seconds.
    pub command_max_age_secs: u64,
}

/// Process-wide lifecycle state, surfaced to the UI through the control
/// protocol. Serialized as `snake_case` because these reach the browser.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    /// The `[whatsapp]` section has `enabled = false`; no disk or network use.
    Disabled,
    /// Another process holds the lock file; this instance stays inert.
    Locked,
    /// Enabled and locked, but no linked device session exists yet.
    Unpaired,
    /// A pairing QR code is outstanding, waiting to be scanned.
    Pairing,
    /// Linked and connected.
    Connected,
    /// Something went wrong; `detail` is the human-readable reason.
    Error { detail: String },
}

/// The bridge: construction, lock, lifecycle, event loop. Later steps add the
/// client, store and routing tables; step 1 only constructs and locks.
pub struct Bridge {
    state: State,
    #[expect(dead_code, reason = "step 2+ hands it to the store")]
    config: BridgeConfig,
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "only the watch socket reads it")
    )]
    root: Option<PathBuf>,
    // Held for the lifetime of the Bridge; dropping it releases the lock.
    lock: Option<fs::File>,
}

impl Bridge {
    /// Construct the bridge. When `enabled` is false this reports
    /// [`State::Disabled`] without touching disk or network. Otherwise it
    /// creates `root` at mode 0700 (refusing a symlinked root, following the
    /// conversation store's conventions), opens the `lock` file, and takes an
    /// exclusive non-blocking lock; a contended lock reports [`State::Locked`]
    /// rather than failing, so the second Chan home fails visibly but the
    /// process keeps running.
    pub fn new(enabled: bool, config: BridgeConfig, root: &Path) -> Result<Self> {
        if !enabled {
            return Ok(Self {
                state: State::Disabled,
                config,
                root: None,
                lock: None,
            });
        }
        create_root(root)?;
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(root.join("lock"))
            .with_context(|| format!("opening {}", root.join("lock").display()))?;
        if let Err(error) = lock.try_lock_exclusive() {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return Ok(Self {
                    state: State::Locked,
                    config,
                    root: Some(root.to_path_buf()),
                    lock: Some(lock),
                });
            }
            return Err(error).context("locking the WhatsApp bridge lock file");
        }
        Ok(Self {
            state: State::Unpaired,
            config,
            root: Some(root.to_path_buf()),
            lock: Some(lock),
        })
    }

    /// The current lifecycle state, as reported by `whatsapp_status`.
    pub fn state(&self) -> &State {
        &self.state
    }

    /// Bind the `whatsapp watch` socket. Refused unless this instance holds
    /// the bridge lock, which is also what makes replacing a socket left by a
    /// dead process safe.
    #[cfg(unix)]
    pub fn bind_watch(&self) -> Result<watch::WatchListener> {
        match (&self.state, &self.root, &self.lock) {
            (State::Disabled | State::Locked, ..) | (_, None, _) | (_, _, None) => {
                bail!("The WhatsApp bridge lock is not held.")
            }
            (_, Some(root), Some(_)) => watch::bind(root),
        }
    }
}

impl Drop for Bridge {
    fn drop(&mut self) {
        if let Some(lock) = &self.lock {
            let _ = lock.unlock();
        }
    }
}

/// Create `root` at mode 0700, refusing a symlinked root, following
/// `Store::new` in the extension's conversation store.
fn create_root(root: &Path) -> Result<()> {
    fs::create_dir_all(root).with_context(|| format!("creating {}", root.display()))?;
    if fs::symlink_metadata(root)?.file_type().is_symlink() {
        bail!("WhatsApp bridge directory cannot be a symlink.");
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(root, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> BridgeConfig {
        BridgeConfig {
            log_max_bytes: 1024 * 1024,
            log_keep: 10,
            media_max_bytes: 16 * 1024 * 1024,
            media: vec!["image".to_string()],
            reply_progress: true,
            command_max_age_secs: 300,
        }
    }

    #[test]
    fn disabled_bridge_touches_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("whatsapp");
        let bridge = Bridge::new(false, config(), &root).unwrap();
        assert_eq!(bridge.state(), &State::Disabled);
        assert!(!root.exists(), "a disabled bridge must not create its root");
    }

    #[test]
    fn enabled_bridge_creates_root_locks_and_reports_unpaired() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("whatsapp");
        let bridge = Bridge::new(true, config(), &root).unwrap();
        assert_eq!(bridge.state(), &State::Unpaired);
        assert!(root.join("lock").is_file());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&root).unwrap().permissions().mode() & 0o777,
                0o700
            );
        }
    }

    #[test]
    fn a_second_bridge_in_one_process_reports_locked() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("whatsapp");
        let first = Bridge::new(true, config(), &root).unwrap();
        assert_eq!(first.state(), &State::Unpaired);
        let second = Bridge::new(true, config(), &root).unwrap();
        assert_eq!(second.state(), &State::Locked);
        // Once the first releases, the same root locks again.
        drop(first);
        let third = Bridge::new(true, config(), &root).unwrap();
        assert_eq!(third.state(), &State::Unpaired);
    }

    #[cfg(unix)]
    #[test]
    fn only_the_lock_holder_can_bind_the_watch_socket() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("whatsapp");
        let holder = Bridge::new(true, config(), &root).unwrap();
        let second = Bridge::new(true, config(), &root).unwrap();
        assert!(second.bind_watch().is_err());
        assert!(!root.join(watch::SOCKET_NAME).exists());
        let disabled = Bridge::new(false, config(), &root).unwrap();
        assert!(disabled.bind_watch().is_err());
        holder.bind_watch().expect("the holder binds");
        assert!(root.join(watch::SOCKET_NAME).exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_root_is_refused() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("target");
        fs::create_dir(&target).unwrap();
        let link = dir.path().join("whatsapp");
        symlink(&target, &link).unwrap();
        let result = Bridge::new(true, config(), &link);
        assert!(result.is_err(), "a symlinked root must be refused");
    }
}
