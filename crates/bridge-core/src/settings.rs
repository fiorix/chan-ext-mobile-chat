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
//! a read: the in-memory copy keeps serving until the file parses again. It is
//! never written over either, because it may hold a hand-made revocation; until
//! it is readable, changes fail and [`SettingsStore::unreadable`] says why.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime};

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

/// A question that went out to a chat, so that an answer can be matched to
/// what its sender has seen.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(from = "StoredQuestion")]
pub struct DeliveredQuestion {
    pub entry: String,
    pub owner: String,
    pub conversation: String,
    /// The service's ids of the messages it went out as.
    pub messages: Vec<String>,
    /// Which of them end it, with the options and how to answer. Empty while
    /// parts are missing; more than one if it was sent again.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub last: Vec<String>,
}

/// What a [`DeliveredQuestion`] is read from.
#[derive(Deserialize)]
struct StoredQuestion {
    entry: String,
    owner: String,
    conversation: String,
    messages: Vec<String>,
    #[serde(default)]
    last: Vec<String>,
    /// Written instead of `last` by earlier builds, once all parts were sent.
    #[serde(default)]
    complete_at: Option<i64>,
}

impl From<StoredQuestion> for DeliveredQuestion {
    fn from(stored: StoredQuestion) -> Self {
        let mut last = stored.last;
        if last.is_empty() && stored.complete_at.is_some() {
            last.extend(stored.messages.last().cloned());
        }
        DeliveredQuestion {
            entry: stored.entry,
            owner: stored.owner,
            conversation: stored.conversation,
            messages: stored.messages,
            last,
        }
    }
}

impl DeliveredQuestion {
    pub fn is_from(&self, owner: &str, conversation: &str) -> bool {
        self.owner == owner && self.conversation == conversation
    }

    /// Whether all of it was sent.
    pub fn is_complete(&self) -> bool {
        !self.last.is_empty()
    }
}

/// How long an unreadable settings file is overlooked. Editors that do not
/// replace a file whole leave it cut short for a moment.
const UNREADABLE_GRACE: Duration = Duration::from_secs(3);

/// How many delivered questions a chat remembers.
const MAX_QUESTIONS: usize = 64;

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
    /// Questions sent here, oldest first. Kept over an unbind, since each
    /// names its conversation.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub questions: Vec<DeliveredQuestion>,
    /// Send the questions that still wait for an answer again, though the
    /// watermark has passed them. The next forwarding pass takes them up.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub resend_questions: bool,
    /// The log holds messages that cannot be replied to any more, so it does
    /// not say what was asked here.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub ignore_log: bool,
}

impl ChatSettings {
    /// What was sent here is out of reach for its readers now: the chat got a
    /// new id, or another account writes to it. Forget what was asked, and ask
    /// again what still waits. Nothing else is repeated.
    pub fn questions_out_of_reach(&mut self) {
        let asked = std::mem::take(&mut self.questions);
        self.forward_pending
            .retain(|pending| !asked.iter().any(|question| question.entry == pending.id));
        self.ignore_log = true;
        if self.conversation.is_some() {
            self.resend_questions = true;
            // A forwarder that started before must not finish on this.
            self.binding_epoch = self.binding_epoch.wrapping_add(1);
        }
    }
}

/// A transport's `settings.json`: per-chat settings the core works on, plus
/// whatever the transport keeps beside them, such as its access control.
pub trait SettingsDoc: Clone + Serialize + DeserializeOwned + Send + 'static {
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
    unreadable: Option<Unreadable>,
    /// Changes in memory that could not be saved, to repeat on whatever is
    /// loaded next.
    unsaved: Vec<Change<D>>,
    /// The last save failed for another reason than an unreadable file.
    save_failed: bool,
    closed: bool,
}

type Change<D> = Box<dyn Fn(&mut D) -> bool + Send>;

/// The settings file as it is now cannot be used.
#[derive(Debug, Clone)]
pub struct Unreadable {
    pub error: String,
    /// The version of the file this is about, when it has one.
    mtime: Option<SystemTime>,
    noticed: Instant,
}

impl Unreadable {
    /// For how long, at least. An editor caught mid-write is through in a
    /// moment. Going by the file's age too, a file that broke while nobody
    /// looked does not get to count as new.
    pub fn age(&self) -> Duration {
        let written = self
            .mtime
            .and_then(|mtime| SystemTime::now().duration_since(mtime).ok());
        self.noticed.elapsed().max(written.unwrap_or_default())
    }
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
                unreadable: None,
                unsaved: Vec::new(),
                save_failed: false,
                closed: false,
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
                    unreadable: None,
                    unsaved: Vec::new(),
                    save_failed: false,
                    closed: false,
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

    /// Why the settings file is not in use, if it is not.
    pub fn unreadable(&mut self) -> Option<&Unreadable> {
        self.refresh();
        self.unreadable.as_ref()
    }

    /// Why the settings cannot be relied on, if they cannot. The file may hold a
    /// hand-made revocation that is not in force, so no command should run.
    pub fn fault(&mut self) -> Option<String> {
        self.unreadable()
            .filter(|unreadable| unreadable.age() >= UNREADABLE_GRACE)
            .map(|unreadable| unreadable.error.clone())
    }

    /// Whether a change could be saved now. Check it before doing something
    /// that repeats if its outcome cannot be saved. After a failed save this
    /// tries again, which is the only way to know.
    pub fn ensure_writable(&mut self) -> Result<()> {
        self.refresh();
        self.ensure_readable()?;
        if self.save_failed {
            self.save()?;
        }
        Ok(())
    }

    /// Save nothing from now on, because the directory may get another owner.
    /// It covers tasks that are still being stopped, forwarders included.
    pub fn close(&mut self) {
        self.closed = true;
    }

    fn ensure_readable(&self) -> Result<()> {
        if self.closed {
            bail!("The bridge has shut down, so nothing was saved.");
        }
        if let Some(unreadable) = &self.unreadable {
            bail!(
                "{} cannot be used, so nothing was saved: {}",
                self.path.display(),
                unreadable.error
            );
        }
        Ok(())
    }

    /// Like [`update`](Self::update), for a change that has to hold even if it
    /// cannot be saved, such as withdrawing access. It then stays in memory,
    /// is repeated on every reload until a save succeeds, and is an error.
    pub fn update_regardless(
        &mut self,
        change: impl Fn(&mut D) -> bool + Send + 'static,
    ) -> Result<()> {
        self.refresh();
        if !change(&mut self.settings) {
            return Ok(());
        }
        let saved = self.save();
        if saved.is_err() {
            self.unsaved.push(Box::new(change));
        }
        saved
    }

    /// Change the document and save it when `change` returns true. If it cannot
    /// be saved it is not made at all: access that would vanish at a restart
    /// was not granted.
    pub fn update(&mut self, change: impl FnOnce(&mut D) -> bool) -> Result<()> {
        self.refresh();
        self.ensure_readable()?;
        let before = self.settings.clone();
        if !change(&mut self.settings) {
            return Ok(());
        }
        let saved = self.save();
        if saved.is_err() {
            self.settings = before;
            self.recorded.publish(&self.settings);
        }
        saved
    }

    /// A copy of one chat's settings, if the jid is known.
    pub fn chat(&mut self, jid: &str) -> Option<ChatSettings> {
        self.refresh();
        self.settings.chats().get(jid).cloned()
    }

    /// Enable or disable recording for a chat.
    pub fn set_record(&mut self, jid: &str, record: bool) -> Result<()> {
        let jid = jid.to_string();
        let change = move |settings: &mut D| {
            settings.chats_mut().entry(jid.clone()).or_default().record = record;
            true
        };
        if record {
            self.update(change)
        } else {
            self.update_regardless(change)
        }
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
        self.update(|settings| {
            let chat = settings.chats_mut().entry(jid.to_string()).or_default();
            chat.conversation = Some(conversation.to_string());
            chat.owner = Some(owner.to_string());
            chat.last_forwarded_entry = entry.map(ToString::to_string);
            chat.forward_open = open;
            chat.forward_pending.clear();
            chat.forward_primed = true;
            chat.resend_questions = false;
            chat.binding_epoch = chat.binding_epoch.wrapping_add(1);
            true
        })
    }

    /// Remove a binding and its forward cursor, if any; recording is untouched.
    pub fn clear_binding(&mut self, jid: &str) -> Result<()> {
        let jid = jid.to_string();
        self.update_regardless(move |settings| {
            let Some(chat) = settings.chats_mut().get_mut(&jid) else {
                return false;
            };
            chat.conversation = None;
            chat.owner = None;
            chat.last_forwarded_entry = None;
            chat.forward_open.clear();
            chat.forward_pending.clear();
            chat.forward_primed = false;
            chat.resend_questions = false;
            chat.binding_epoch = chat.binding_epoch.wrapping_add(1);
            true
        })
    }

    /// Remember that a message of a question went out, and whether it is the
    /// `last` one.
    pub fn note_question(
        &mut self,
        jid: &str,
        owner: &str,
        conversation: &str,
        entry: &str,
        message: &str,
        last: bool,
    ) -> Result<()> {
        let jid = jid.to_string();
        let part = DeliveredQuestion {
            entry: entry.to_string(),
            owner: owner.to_string(),
            conversation: conversation.to_string(),
            messages: vec![message.to_string()],
            last: last.then(|| message.to_string()).into_iter().collect(),
        };
        self.update_regardless(move |settings| {
            let Some(chat) = settings.chats_mut().get_mut(&jid) else {
                return false;
            };
            let known = chat.questions.iter_mut().find(|known| {
                known.entry == part.entry && known.is_from(&part.owner, &part.conversation)
            });
            match known {
                Some(known) => {
                    if !known.messages.contains(&part.messages[0]) {
                        known.messages.extend(part.messages.iter().cloned());
                        known.last.extend(part.last.iter().cloned());
                    }
                }
                None => chat.questions.push(part.clone()),
            }
            let extra = chat.questions.len().saturating_sub(MAX_QUESTIONS);
            chat.questions.drain(..extra);
            true
        })
    }

    /// Persist the last forwarded entry so a restart does not replay the
    /// transcript.
    pub fn set_last_forwarded_entry(&mut self, jid: &str, entry: &str) -> Result<()> {
        self.update(|settings| {
            let chat = settings.chats_mut().entry(jid.to_string()).or_default();
            chat.last_forwarded_entry = Some(entry.to_string());
            true
        })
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
        let (jid, owner) = (jid.to_string(), owner.to_string());
        let conversation = conversation.to_string();
        let cursor = cursor.clone();
        // The messages behind this position went out, so it holds even if it
        // cannot be saved, or they would go out again.
        self.update_regardless(move |settings| {
            let Some(chat) = settings.chats_mut().get_mut(&jid) else {
                return false;
            };
            if chat.owner.as_ref() != Some(&owner)
                || chat.conversation.as_ref() != Some(&conversation)
                || chat.binding_epoch != epoch
            {
                return false;
            }
            chat.last_forwarded_entry = cursor.entry.clone();
            chat.forward_open = cursor.open.clone();
            chat.forward_pending = cursor.pending.clone();
            chat.forward_primed = true;
            // It was set with a new epoch, so this pass has seen it.
            chat.resend_questions = false;
            true
        })?;
        Ok(true)
    }

    /// Record the chat's directory name in the jid index.
    pub fn set_dir(&mut self, jid: &str, dir: &str) -> Result<()> {
        self.update(|settings| {
            let chat = settings.chats_mut().entry(jid.to_string()).or_default();
            chat.dir = Some(dir.to_string());
            true
        })
    }

    /// Reload from disk when the file's mtime changed. On a failure the
    /// in-memory copy stays, the mtime cache is left alone so the next read
    /// tries again, and the failure is recorded and logged once per version
    /// of the file. A missing file is not a failure: the next save creates it.
    fn refresh(&mut self) {
        let mtime = match self.modified() {
            Ok(None) => {
                self.unreadable = None;
                return;
            }
            // With changes left to save it is read again even so: it may have
            // been put back with the time it had before it broke.
            Ok(Some(mtime)) if self.mtime == Some(mtime) && self.unsaved.is_empty() => {
                self.unreadable = None;
                return;
            }
            Ok(Some(mtime)) => mtime,
            Err(error) => return self.note_unreadable(None, &error),
        };
        match self.load() {
            Ok(settings) => {
                self.settings = settings;
                self.mtime = Some(mtime);
                self.unreadable = None;
                self.save_failed = false;
                let mut changed = false;
                for change in &self.unsaved {
                    changed |= change(&mut self.settings);
                }
                self.recorded.publish(&self.settings);
                if changed {
                    // A failure keeps the changes for the next reload.
                    let _ = self.save();
                } else {
                    self.unsaved.clear();
                }
            }
            Err(error) => self.note_unreadable(Some(mtime), &error),
        }
    }

    /// The file's mtime, or `None` without a file.
    fn modified(&self) -> Result<Option<SystemTime>> {
        let metadata = match fs::symlink_metadata(&self.path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error.into()),
        };
        if !metadata.is_file() {
            bail!("not a regular file");
        }
        Ok(Some(metadata.modified()?))
    }

    fn load(&self) -> Result<D> {
        let mut settings: D = serde_json::from_slice(&fs::read(&self.path)?)?;
        settings.normalize();
        if settings.version() != D::VERSION {
            bail!(
                "unsupported version {} (want {})",
                settings.version(),
                D::VERSION
            );
        }
        Ok(settings)
    }

    fn note_unreadable(&mut self, mtime: Option<SystemTime>, error: &anyhow::Error) {
        let error = format!("{error:#}");
        let known = self.unreadable.as_ref();
        if known.is_some_and(|known| known.mtime == mtime && known.error == error) {
            return;
        }
        eprintln!(
            "mobile-chat: {} cannot be used. Nothing is saved until it is fixed: {error}",
            self.path.display()
        );
        let noticed = known.map_or_else(Instant::now, |known| known.noticed);
        self.unreadable = Some(Unreadable {
            error,
            mtime,
            noticed,
        });
    }

    fn save(&mut self) -> Result<()> {
        // Before the write: the in-memory copy is what serves if it fails.
        self.recorded.publish(&self.settings);
        self.ensure_readable()?;
        if let Err(error) = atomic_json(&self.path, &self.settings) {
            self.save_failed = true;
            return Err(error);
        }
        self.save_failed = false;
        self.unsaved.clear();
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
    }

    const JID: &str = "5511@s.whatsapp.net";

    fn on_disk(dir: &tempfile::TempDir) -> Settings {
        serde_json::from_slice(&fs::read(path(dir)).unwrap()).unwrap()
    }

    #[test]
    fn an_unreadable_file_is_reported_and_never_written_over() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_binding(JID, "c", "o").unwrap();
        let epoch = store.bound_epoch(JID, "o", "c").unwrap();
        assert!(store.unreadable().is_none());
        for bad in ["{\"chats\": {} // no access", "{\"version\": 99}"] {
            std::thread::sleep(Duration::from_millis(5));
            fs::write(path(&dir), bad).unwrap();
            let unreadable = store.unreadable().unwrap();
            assert!(unreadable.age() < Duration::from_secs(5));
            assert!(store.ensure_writable().is_err());
            assert!(store.set_record("other", true).is_err());
            assert!(store.set_dir(JID, "d").is_err());
            assert!(store.set_binding(JID, "c2", "o").is_err());
            assert!(store.update(|_| panic!("not run")).is_err());
            assert!(store.set_last_forwarded_entry(JID, "e").is_err());
            assert!(
                store
                    .advance_forward(JID, "o", "c", epoch, &cursor("e5", &[]))
                    .is_err()
            );
            assert_eq!(fs::read_to_string(path(&dir)).unwrap(), bad);
            let chat = store.chat(JID).unwrap();
            assert_eq!(chat.conversation.as_deref(), Some("c"));
            assert_eq!(chat.dir, None, "a refused change is not made at all");
            assert!(store.chat("other").is_none());
        }

        // Bad for a while before anyone looked is not new.
        let old = SystemTime::now() - Duration::from_secs(60);
        let file = fs::File::options().write(true).open(path(&dir)).unwrap();
        file.set_modified(old).unwrap();
        assert!(store.unreadable().unwrap().age() >= Duration::from_secs(59));

        // Fixed by hand: that version counts, plus what already happened.
        let mut fixed = Settings::empty();
        let chat = fixed.chats.entry(JID.to_string()).or_default();
        chat.conversation = Some("c".into());
        chat.owner = Some("o".into());
        chat.binding_epoch = epoch;
        fs::write(path(&dir), serde_json::to_vec(&fixed).unwrap()).unwrap();
        assert!(store.unreadable().is_none());
        store.ensure_writable().unwrap();
        let chat = on_disk(&dir).chats[JID].clone();
        assert_eq!(chat.last_forwarded_entry.as_deref(), Some("e5"));
        assert!(!chat.record, "not brought back from memory");
    }

    #[test]
    fn a_withdrawal_holds_while_it_cannot_be_saved() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record(JID, true).unwrap();
        store.set_binding(JID, "c", "o").unwrap();
        let good = fs::read(path(&dir)).unwrap();
        std::thread::sleep(Duration::from_millis(5));
        fs::write(path(&dir), "{").unwrap();
        assert!(store.clear_binding(JID).is_err());
        assert!(store.set_record(JID, false).is_err());
        assert!(!store.recorded().contains(JID));
        std::thread::sleep(Duration::from_millis(5));
        fs::write(path(&dir), good).unwrap();
        for chat in [store.chat(JID).unwrap(), on_disk(&dir).chats[JID].clone()] {
            assert!(!chat.record && chat.conversation.is_none());
        }
        assert!(store.unsaved.is_empty());
    }

    #[test]
    fn a_withdrawal_is_saved_when_the_file_is_put_back_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record(JID, true).unwrap();
        let good = fs::read(path(&dir)).unwrap();
        let mtime = fs::metadata(path(&dir)).unwrap().modified().unwrap();
        std::thread::sleep(Duration::from_millis(5));
        fs::write(path(&dir), "{").unwrap();
        assert!(store.set_record(JID, false).is_err());
        fs::write(path(&dir), good).unwrap();
        let file = fs::File::options().write(true).open(path(&dir)).unwrap();
        file.set_modified(mtime).unwrap();
        assert!(!store.chat(JID).unwrap().record);
        assert!(!on_disk(&dir).chats[JID].record, "a restart keeps it");
        assert!(store.unsaved.is_empty());
    }

    #[test]
    fn a_closed_store_saves_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record(JID, true).unwrap();
        let before = fs::read(path(&dir)).unwrap();
        store.close();
        assert!(store.ensure_writable().is_err());
        assert!(store.set_binding(JID, "c", "o").is_err());
        assert!(store.clear_binding(JID).is_err());
        assert_eq!(fs::read(path(&dir)).unwrap(), before);
    }

    #[test]
    fn a_failed_save_is_tried_again_before_going_on() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record(JID, true).unwrap();
        // The temporary file cannot be created where a directory has its name.
        let blocker = dir
            .path()
            .join(format!(".settings.json.tmp-{}", std::process::id()));
        fs::create_dir(&blocker).unwrap();
        store.ensure_writable().unwrap();
        assert!(store.set_binding(JID, "c", "o").is_err());
        assert!(store.chat(JID).unwrap().conversation.is_none());
        assert!(store.set_record("other", true).is_err());
        assert!(!store.recorded().contains("other"));
        assert!(store.set_dir(JID, "d").is_err());
        assert!(store.set_last_forwarded_entry(JID, "e").is_err());
        let chat = store.chat(JID).unwrap();
        assert!(chat.dir.is_none() && chat.last_forwarded_entry.is_none());
        let grant = |doc: &mut Settings| {
            doc.chats.entry("new".into()).or_default().record = true;
            true
        };
        assert!(store.update(grant).is_err());
        assert!(store.chat("new").is_none());
        assert!(store.set_record(JID, false).is_err());
        assert!(!store.chat(JID).unwrap().record, "a withdrawal holds");
        assert!(store.clear_binding(JID).is_err());
        assert!(store.ensure_writable().is_err());
        fs::remove_dir(&blocker).unwrap();
        store.ensure_writable().unwrap();
        let saved = on_disk(&dir);
        assert!(!saved.chats[JID].record);
        assert_eq!(saved.chats.len(), 1, "no refused grant comes back");
    }

    #[test]
    fn delivered_questions_are_kept_per_conversation_and_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record(JID, true).unwrap();
        store
            .note_question(JID, "o", "c", "q", "m1", false)
            .unwrap();
        store.note_question(JID, "o", "c", "q", "m2", true).unwrap();
        store
            .note_question(JID, "o", "c", "q", "m3", false)
            .unwrap();
        store.note_question(JID, "o", "d", "q", "m4", true).unwrap();
        store.clear_binding(JID).unwrap();
        let questions = SettingsStore::new(path(&dir))
            .unwrap()
            .chat(JID)
            .unwrap()
            .questions;
        assert_eq!(questions.len(), 2);
        assert_eq!(questions[0].messages, ["m1", "m2", "m3"]);
        assert_eq!(questions[0].last, ["m2"]);
        assert!(!questions[0].is_from("o", "d") && questions[1].is_from("o", "d"));
        for n in 0..MAX_QUESTIONS {
            let entry = format!("n{n}");
            store
                .note_question(JID, "o", "c", &entry, "m", false)
                .unwrap();
        }
        let questions = store.chat(JID).unwrap().questions;
        assert_eq!(questions.len(), MAX_QUESTIONS);
        assert_eq!(questions[0].entry, "n0");
        store
            .note_question("gone", "o", "c", "q", "m", false)
            .unwrap();
        assert!(store.chat("gone").is_none());
    }

    #[test]
    fn questions_written_by_earlier_builds_still_load() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            path(&dir),
            r#"{"version":1,"chats":{"5511@s.whatsapp.net":{"questions":[
                {"entry":"q1","owner":"o","conversation":"c","messages":["m1","m2"],"complete_at":7},
                {"entry":"q2","owner":"o","conversation":"c","messages":["m3"]}
            ]}}}"#,
        )
        .unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        for _ in 0..2 {
            let questions = store.chat(JID).unwrap().questions;
            assert_eq!(questions[0].last, ["m2"]);
            assert_eq!(questions[1].messages, ["m3"]);
            assert!(!questions[1].is_complete());
            store.set_record(JID, true).unwrap();
            store = SettingsStore::new(path(&dir)).unwrap();
        }
        assert!(
            !fs::read_to_string(path(&dir))
                .unwrap()
                .contains("complete_at")
        );
    }

    #[test]
    fn a_broken_file_is_a_fault_unless_it_only_just_broke() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record(JID, true).unwrap();
        assert_eq!(store.fault(), None);
        fs::write(path(&dir), "{").unwrap();
        let written = |ago: Duration| {
            let file = fs::File::options().write(true).open(path(&dir)).unwrap();
            file.set_modified(SystemTime::now() - ago).unwrap();
        };
        written(Duration::from_secs(1));
        assert_eq!(store.fault(), None);
        written(UNREADABLE_GRACE);
        assert!(store.fault().unwrap().contains("EOF"));
        fs::remove_file(path(&dir)).unwrap();
        assert_eq!(store.fault(), None);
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
