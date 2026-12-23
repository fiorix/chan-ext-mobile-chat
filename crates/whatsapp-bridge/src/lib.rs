//! WhatsApp bridge for the Mobile Chat extension.
//!
//! Constructed once in `main`, next to `AppState`, not per tenant. It holds
//! the WhatsApp client, the on-disk chat store, the settings and the routing
//! tables. Everything except the socket is testable through the `Sink` and
//! `WaSink` seams in [`client`], so routing, allowlist and chunking logic run
//! under unit test without a network or a WhatsApp account.
//!
//! Delivery, bindings, chat logs and the `/agent` grammar are the
//! transport-neutral [`bridge_core`]; this crate holds what is WhatsApp's own.
//!
//! | Module | Responsibility |
//! |---|---|
//! | [`client`] | whatsapp-rust wiring, sink implementation, event to internal type conversion |
//! | [`pairing`] | Pairing state machine, QR SVG rendering, reconnect after ref exhaustion |
//! | [`transport`] | WhatsApp as a core transport: names, question and entry rendering |
//! | [`discovery`] | Bounded in-memory registry of chats the account has seen |
//! | [`inbound`] | Non-blocking, bounded hand-off from the client to the router |
//! | [`activity`] | Bounded in-memory event record behind the Activity view and `whatsapp watch` |
//! | `watch` | Read-only Unix socket serving that record, and its client (Unix only) |
//! | [`media`] | Type and size gating, destination paths, streaming download |
//! | [`settings`] | `settings.json` schema, allowlist and identity pin changes |
//! | [`command`] | Allowlist decisions on sender jids |
//! | [`route_in`] | Binding resolution, envelope construction, `Chat::send` |
//! | [`whatsapp_text`] | Markdown to WhatsApp formatting, chunking |

pub mod activity;
pub mod client;
pub mod command;
pub mod discovery;
pub mod inbound;
pub mod media;
pub mod pairing;
pub mod route_in;
pub mod settings;
pub mod transport;
#[cfg(unix)]
pub mod watch;
pub mod whatsapp_text;

use std::path::{Path, PathBuf};

use anyhow::Result;
#[cfg(unix)]
use anyhow::bail;
use serde::Serialize;

use bridge_core::root::RootLock;
use bridge_core::transport::Transport;

pub use bridge_core::host::{
    ConversationView, EntryView, Host, QuestionStatus, QuestionView, Resolved, SendRequest,
};
pub use transport::WhatsApp;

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
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "only the watch socket reads it")
    )]
    lock: Option<RootLock>,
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
        let lock = RootLock::acquire(root, WhatsApp::NAME)?;
        Ok(Self {
            state: match lock {
                Some(_) => State::Unpaired,
                None => State::Locked,
            },
            config,
            root: Some(root.to_path_buf()),
            lock,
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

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
