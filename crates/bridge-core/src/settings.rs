//! `settings.json` access: chat bindings and forward cursors, atomic
//! load/save, live reload.
//!
//! Everything a person changes from the phone lives here rather than in
//! `mobile-chat.toml`, because the config file needs a Chan restart and an
//! allowlist that cannot be edited from the phone is useless. The file is
//! process-wide while conversations are per workspace: bindings name a
//! specific `(owner, conversation)` pair. The document's own type belongs to
//! the transport, behind [`SettingsDoc`].
//!
//! The file is this process's own record plus an external edit surface (it is
//! rewritten by control-socket actions and can be hand-edited), so reads
//! reload whenever the file's mtime changes. A file that momentarily cannot
//! be parsed, for example caught mid-rename by a naive editor, never fails
//! a read: the in-memory copy keeps serving until the file parses again.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

use anyhow::{Context, Result, bail};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::store::atomic_json;

/// An assistant entry the forward watermark has passed but which can still
/// change: adapters may re-emit a `progress` entry as the turn's final `reply`
/// under the same id.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardOpen {
    pub id: String,
    /// Fingerprint of the body already delivered; `None` when it was withheld.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sent: Option<String>,
}

/// Delivery state of the entry being forwarded, so a retry resumes at the
/// first undelivered chunk.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForwardPending {
    pub id: String,
    /// Fingerprint of the rendered text `chunks_sent` counts into. A different
    /// text chunks differently, so its position starts over.
    pub rendered: String,
    pub chunks_sent: usize,
    /// Failed sends in a row while the client was connected.
    pub failures: u32,
}

/// A forwarder's position in its conversation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ForwardCursor {
    pub entry: Option<String>,
    pub open: Vec<ForwardOpen>,
    pub pending: Vec<ForwardPending>,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// Per-chat enablement and binding, keyed by chat id in
/// [`SettingsDoc::chats`]. The chat to directory index (`dir`) is authoritative for the on-disk layout.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ChatSettings {
    /// Directory name under `chats/`, the authoritative jid index target.
    pub dir: Option<String>,
    /// Record this chat's messages to its log.
    pub record: bool,
    /// Bound Mobile Chat conversation id, if any.
    pub conversation: Option<String>,
    /// Owning tenant key (`owner_key(scope, workspace)`) of the binding.
    pub owner: Option<String>,
    /// Last assistant entry forwarded back, so a restart does not replay.
    pub last_forwarded_entry: Option<String>,
    /// Entries at or before the watermark that may still become a final reply.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub forward_open: Vec<ForwardOpen>,
    /// Entries partway through delivery after a failed send.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub forward_pending: Vec<ForwardPending>,
    /// True once a forward position was set for this binding. An empty
    /// watermark then means the conversation had nothing to skip; without this
    /// it may be a hand-edited binding whose history must not be sent.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub forward_primed: bool,
    /// Bumped on every bind and unbind, so a forwarder from before an unbind
    /// cannot act on a later binding to the same conversation.
    #[serde(skip_serializing_if = "is_zero")]
    pub binding_epoch: u64,
}

/// A transport's `settings.json`: per-chat settings the core works on, plus
/// whatever the transport keeps beside them, such as its access control.
pub trait SettingsDoc: Serialize + DeserializeOwned + Send {
    /// The only version this build reads and writes.
    const VERSION: u32;

    /// The document used while no file exists, at [`SettingsDoc::VERSION`].
    fn empty() -> Self;
    fn version(&self) -> u32;
    fn chats(&self) -> &BTreeMap<String, ChatSettings>;
    fn chats_mut(&mut self) -> &mut BTreeMap<String, ChatSettings>;
    /// Canonicalize a document just read from disk. The file itself changes
    /// only at the next save.
    fn normalize(&mut self) {}
}

/// A shared snapshot of which chats are being recorded, readable without the
/// settings lock from code that must not wait. The store republishes it on
/// every change, including a hand edit once a reload picks it up.
#[derive(Debug, Clone, Default)]
pub struct RecordedChats(Arc<RwLock<Arc<HashSet<String>>>>);

impl RecordedChats {
    pub fn contains(&self, jid: &str) -> bool {
        let current = self
            .0
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        current.contains(jid)
    }

    fn publish(&self, settings: &impl SettingsDoc) {
        let recorded: HashSet<String> = settings
            .chats()
            .iter()
            .filter(|(_, chat)| chat.record)
            .map(|(jid, _)| jid.clone())
            .collect();
        *self
            .0
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Arc::new(recorded);
    }
}

/// Live-reloading access to `settings.json`. Every accessor reloads first
/// when the file's mtime changes; a missing or momentarily unparsable file
/// falls back to the in-memory copy. Mutations save atomically (temp file in
/// the same directory, then rename) and update the cached copy.
pub struct SettingsStore<D> {
    path: PathBuf,
    settings: D,
    mtime: Option<SystemTime>,
    recorded: RecordedChats,
}

impl<D: SettingsDoc> SettingsStore<D> {
    /// Load the file when it exists, else start from defaults. A file with an
    /// unsupported version is an error at construction, not a silent reset.
    pub fn new(path: PathBuf) -> Result<Self> {
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self {
                path,
                settings: D::empty(),
                mtime: None,
                recorded: RecordedChats::default(),
            }),
            Err(error) => Err(error).with_context(|| format!("reading {}", path.display())),
            Ok(metadata) => {
                if !metadata.is_file() {
                    bail!("Expected a regular file: {}", path.display());
                }
                let mut settings: D = serde_json::from_slice(&fs::read(&path)?)
                    .with_context(|| format!("parsing {}", path.display()))?;
                settings.normalize();
                if settings.version() != D::VERSION {
                    bail!(
                        "Unsupported settings.json version {} (want {}).",
                        settings.version(),
                        D::VERSION
                    );
                }
                let recorded = RecordedChats::default();
                recorded.publish(&settings);
                Ok(Self {
                    path,
                    settings,
                    mtime: metadata.modified().ok(),
                    recorded,
                })
            }
        }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The live snapshot of recorded chats.
    pub fn recorded(&self) -> RecordedChats {
        self.recorded.clone()
    }

    /// The current settings, reloading from disk first when the file changed.
    pub fn get(&mut self) -> &D {
        self.refresh();
        &self.settings
    }

    /// Change the document and save it when `change` returns true.
    pub fn update(&mut self, change: impl FnOnce(&mut D) -> bool) -> Result<()> {
        self.refresh();
        if change(&mut self.settings) {
            self.save()?;
        }
        Ok(())
    }

    /// A copy of one chat's settings, if the jid is known.
    pub fn chat(&mut self, jid: &str) -> Option<ChatSettings> {
        self.refresh();
        self.settings.chats().get(jid).cloned()
    }

    /// Enable or disable recording for a chat.
    pub fn set_record(&mut self, jid: &str, record: bool) -> Result<()> {
        self.refresh();
        self.settings
            .chats_mut()
            .entry(jid.to_string())
            .or_default()
            .record = record;
        self.save()
    }

    /// Bind with a cursor at the start of the conversation.
    #[cfg(test)]
    pub fn set_binding(&mut self, jid: &str, conversation: &str, owner: &str) -> Result<()> {
        self.set_binding_at(jid, conversation, owner, None, Vec::new())
    }

    /// Bind a chat to a Mobile Chat conversation and its owning tenant, with
    /// its forward cursor, in one write: a crash cannot leave the new binding
    /// holding the previous conversation's cursor.
    pub fn set_binding_at(
        &mut self,
        jid: &str,
        conversation: &str,
        owner: &str,
        entry: Option<&str>,
        open: Vec<ForwardOpen>,
    ) -> Result<()> {
        self.refresh();
        let chat = self
            .settings
            .chats_mut()
            .entry(jid.to_string())
            .or_default();
        chat.conversation = Some(conversation.to_string());
        chat.owner = Some(owner.to_string());
        chat.last_forwarded_entry = entry.map(ToString::to_string);
        chat.forward_open = open;
        chat.forward_pending.clear();
        chat.forward_primed = true;
        chat.binding_epoch = chat.binding_epoch.wrapping_add(1);
        self.save()
    }

    /// Remove a binding and its forward cursor, if any; recording is untouched.
    pub fn clear_binding(&mut self, jid: &str) -> Result<()> {
        self.refresh();
        let Some(chat) = self.settings.chats_mut().get_mut(jid) else {
            return Ok(());
        };
        chat.conversation = None;
        chat.owner = None;
        chat.last_forwarded_entry = None;
        chat.forward_open.clear();
        chat.forward_pending.clear();
        chat.forward_primed = false;
        chat.binding_epoch = chat.binding_epoch.wrapping_add(1);
        self.save()
    }

    /// Persist the last forwarded entry so a restart does not replay the
    /// transcript.
    pub fn set_last_forwarded_entry(&mut self, jid: &str, entry: &str) -> Result<()> {
        self.refresh();
        self.settings
            .chats_mut()
            .entry(jid.to_string())
            .or_default()
            .last_forwarded_entry = Some(entry.to_string());
        self.save()
    }

    /// The epoch of the chat's binding, when it is bound to this conversation.
    pub fn bound_epoch(&mut self, jid: &str, owner: &str, conversation: &str) -> Option<u64> {
        self.refresh();
        self.settings
            .chats()
            .get(jid)
            .filter(|chat| {
                chat.owner.as_deref() == Some(owner)
                    && chat.conversation.as_deref() == Some(conversation)
            })
            .map(|chat| chat.binding_epoch)
    }

    /// Whether a chat is still under the binding captured as `epoch`.
    pub fn is_bound_to(&mut self, jid: &str, owner: &str, conversation: &str, epoch: u64) -> bool {
        self.bound_epoch(jid, owner, conversation) == Some(epoch)
    }

    /// Persist a forwarder's cursor, but only while the chat is still under
    /// the binding that forwarder captured: a task outliving a rebind or an
    /// unbind must not write onto the new binding. Returns whether it was
    /// written.
    pub fn advance_forward(
        &mut self,
        jid: &str,
        owner: &str,
        conversation: &str,
        epoch: u64,
        cursor: &ForwardCursor,
    ) -> Result<bool> {
        if !self.is_bound_to(jid, owner, conversation, epoch) {
            return Ok(false);
        }
        let chat = self
            .settings
            .chats_mut()
            .get_mut(jid)
            .expect("bound chat exists");
        chat.last_forwarded_entry = cursor.entry.clone();
        chat.forward_open = cursor.open.clone();
        chat.forward_pending = cursor.pending.clone();
        chat.forward_primed = true;
        self.save()?;
        Ok(true)
    }

    /// Record the chat's directory name in the jid index.
    pub fn set_dir(&mut self, jid: &str, dir: &str) -> Result<()> {
        self.refresh();
        self.settings
            .chats_mut()
            .entry(jid.to_string())
            .or_default()
            .dir = Some(dir.to_string());
        self.save()
    }

    /// Reload from disk when the file's mtime changed. Any read or parse
    /// failure keeps the in-memory copy and leaves the mtime cache untouched,
    /// so the next read retries.
    fn refresh(&mut self) {
        let Ok(metadata) = fs::symlink_metadata(&self.path) else {
            return;
        };
        if !metadata.is_file() {
            return;
        }
        let Ok(mtime) = metadata.modified() else {
            return;
        };
        if self.mtime == Some(mtime) {
            return;
        }
        let Ok(bytes) = fs::read(&self.path) else {
            return;
        };
        let Ok(mut settings) = serde_json::from_slice::<D>(&bytes) else {
            return;
        };
        settings.normalize();
        if settings.version() != D::VERSION {
            return;
        }
        self.settings = settings;
        self.mtime = Some(mtime);
        self.recorded.publish(&self.settings);
    }

    fn save(&mut self) -> Result<()> {
        // Before the write: the in-memory copy is what serves if it fails.
        self.recorded.publish(&self.settings);
        atomic_json(&self.path, &self.settings)?;
        self.mtime = fs::symlink_metadata(&self.path)
            .and_then(|metadata| metadata.modified())
            .ok();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{Settings, SettingsStore};

    fn path(dir: &tempfile::TempDir) -> PathBuf {
        dir.path().join("settings.json")
    }

    #[test]
    fn an_unparsable_file_falls_back_to_memory() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record("5511@s.whatsapp.net", true).unwrap();

        // Caught mid-write: truncated JSON on disk.
        std::thread::sleep(std::time::Duration::from_millis(5));
        fs::write(path(&dir), "{\"version\": 1, \"chats\": {").unwrap();

        let chat = store.chat("5511@s.whatsapp.net").unwrap();
        assert!(chat.record, "the in-memory copy keeps serving");
        // And the next mutation repairs the file.
        store
            .set_last_forwarded_entry("5511@s.whatsapp.net", "e7")
            .unwrap();
        let settings: Settings = serde_json::from_slice(&fs::read(path(&dir)).unwrap()).unwrap();
        assert_eq!(
            settings.chats["5511@s.whatsapp.net"]
                .last_forwarded_entry
                .as_deref(),
            Some("e7")
        );
    }

    #[test]
    fn clear_binding_keeps_recording_and_dir() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record("5511@s.whatsapp.net", true).unwrap();
        store
            .set_binding("5511@s.whatsapp.net", "a1b2c3", "owner:ws")
            .unwrap();
        store.clear_binding("5511@s.whatsapp.net").unwrap();
        let chat = store.chat("5511@s.whatsapp.net").unwrap();
        assert!(chat.record);
        assert!(chat.conversation.is_none());
        assert!(chat.owner.is_none());
        // Clearing an unknown jid is a no-op, not an error.
        store.clear_binding("unknown@s.whatsapp.net").unwrap();
    }

    #[test]
    fn the_recorded_snapshot_follows_every_change() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        let recorded = store.recorded();
        assert!(!recorded.contains("5511@s.whatsapp.net"));
        store.set_record("5511@s.whatsapp.net", true).unwrap();
        assert!(recorded.contains("5511@s.whatsapp.net"));
        store.set_record("5511@s.whatsapp.net", false).unwrap();
        assert!(!recorded.contains("5511@s.whatsapp.net"));

        let reopened = SettingsStore::new(path(&dir)).unwrap();
        assert!(!reopened.recorded().contains("5511@s.whatsapp.net"));
        store.set_record("5511@s.whatsapp.net", true).unwrap();
        let reopened = SettingsStore::new(path(&dir)).unwrap();
        assert!(
            reopened.recorded().contains("5511@s.whatsapp.net"),
            "a loaded file seeds the snapshot"
        );
    }

    fn cursor(entry: &str, open: &[ForwardOpen]) -> ForwardCursor {
        ForwardCursor {
            entry: Some(entry.to_string()),
            open: open.to_vec(),
            pending: vec![ForwardPending {
                id: "m1".to_string(),
                rendered: "digest".to_string(),
                chunks_sent: 1,
                failures: 2,
            }],
        }
    }

    #[test]
    fn a_new_binding_replaces_the_whole_forward_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        let jid = "5511@s.whatsapp.net";
        store.set_binding(jid, "a", "owner").unwrap();
        let epoch = store.bound_epoch(jid, "owner", "a").unwrap();
        let open = [ForwardOpen {
            id: "p1".to_string(),
            sent: None,
        }];
        assert!(
            store
                .advance_forward(jid, "owner", "a", epoch, &cursor("e1", &open))
                .unwrap()
        );
        let chat = store.chat(jid).unwrap();
        assert_eq!(chat.last_forwarded_entry.as_deref(), Some("e1"));
        assert_eq!(chat.forward_open, open);
        assert_eq!(chat.forward_pending[0].chunks_sent, 1);

        store
            .set_binding_at(jid, "b", "owner", Some("b1"), Vec::new())
            .unwrap();
        let chat = store.chat(jid).unwrap();
        assert_eq!(chat.last_forwarded_entry.as_deref(), Some("b1"));
        assert!(chat.forward_open.is_empty());
        assert!(chat.forward_pending.is_empty());
        assert!(chat.forward_primed);
    }

    #[test]
    fn a_forward_cursor_cannot_be_written_onto_another_binding() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        let jid = "5511@s.whatsapp.net";
        store.set_binding(jid, "new", "owner").unwrap();
        let epoch = store.bound_epoch(jid, "owner", "new").unwrap();
        let stale = cursor("stale", &[]);
        assert!(
            !store
                .advance_forward(jid, "owner", "old", epoch, &stale)
                .unwrap()
        );
        assert!(
            !store
                .advance_forward(jid, "other", "new", epoch, &stale)
                .unwrap()
        );
        assert!(
            !store
                .advance_forward("unknown@s.whatsapp.net", "owner", "new", epoch, &stale)
                .unwrap()
        );
        assert_eq!(store.chat(jid).unwrap().last_forwarded_entry, None);
    }

    #[test]
    fn unbinding_and_rebinding_the_same_conversation_retires_the_old_epoch() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        let jid = "5511@s.whatsapp.net";
        store.set_binding(jid, "a", "owner").unwrap();
        let epoch = store.bound_epoch(jid, "owner", "a").unwrap();
        store.clear_binding(jid).unwrap();
        assert!(!store.is_bound_to(jid, "owner", "a", epoch));
        store
            .set_binding_at(jid, "a", "owner", Some("m3"), Vec::new())
            .unwrap();
        assert!(!store.is_bound_to(jid, "owner", "a", epoch));
        assert!(
            !store
                .advance_forward(jid, "owner", "a", epoch, &cursor("stale", &[]))
                .unwrap()
        );
        assert_eq!(
            store.chat(jid).unwrap().last_forwarded_entry.as_deref(),
            Some("m3")
        );
        let current = store.bound_epoch(jid, "owner", "a").unwrap();
        assert!(store.is_bound_to(jid, "owner", "a", current));
    }

    #[test]
    fn a_settings_file_without_the_cursor_fields_still_loads() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            path(&dir),
            r#"{"version":1,"chats":{"5511@s.whatsapp.net":{"record":true,"last_forwarded_entry":"e1"}}}"#,
        )
        .unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        let chat = store.chat("5511@s.whatsapp.net").unwrap();
        assert_eq!(chat.last_forwarded_entry.as_deref(), Some("e1"));
        assert!(chat.forward_open.is_empty());
        assert!(chat.forward_pending.is_empty());
        assert!(!chat.forward_primed);
        assert_eq!(chat.binding_epoch, 0);
    }

    #[test]
    fn an_unsupported_version_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(path(&dir), "{\"version\": 99}").unwrap();
        assert!(SettingsStore::new(path(&dir)).is_err());
    }
}
