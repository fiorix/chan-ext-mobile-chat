//! `settings.json` schema, atomic load/save, live reload.
//!
//! Everything a person changes from the phone lives here rather than in
//! `mobile-chat.toml`, because the config file needs a Chan restart and an
//! allowlist that cannot be edited from the phone is useless. The file is
//! process-wide while conversations are per workspace: bindings name a
//! specific `(owner, conversation)` pair.
//!
//! The file is this process's own record plus an external edit surface (it is
//! rewritten by control-socket actions and can be hand-edited), so reads
//! reload whenever the file's mtime changes. A file that momentarily cannot
//! be parsed — for example caught mid-rename by a naive editor — never fails
//! a read: the in-memory copy keeps serving until the file parses again.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

use crate::command::{Identity, identity};
use crate::store::atomic_json;

const SETTINGS_VERSION: u32 = 1;

fn default_version() -> u32 {
    SETTINGS_VERSION
}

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

/// Per-chat enablement and binding, keyed by jid in [`Settings::chats`]. The
/// jid to directory index (`dir`) is authoritative for the on-disk layout.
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

/// Process-wide settings: chat enablement and bindings, the default-deny
/// allowlist keyed on E.164 without a plus, and identity pins (`phone -> lid
/// jid`). A pin is set the first time a number's LID is established and only
/// the operator clears it, by removing the number from the allowlist.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    #[serde(default = "default_version")]
    pub version: u32,
    pub chats: BTreeMap<String, ChatSettings>,
    pub allow: Vec<String>,
    pub lids: BTreeMap<String, String>,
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

    fn publish(&self, settings: &Settings) {
        let recorded: HashSet<String> = settings
            .chats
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
pub struct SettingsStore {
    path: PathBuf,
    settings: Settings,
    mtime: Option<SystemTime>,
    recorded: RecordedChats,
}

impl SettingsStore {
    /// Load the file when it exists, else start from defaults. A file with an
    /// unsupported version is an error at construction, not a silent reset.
    pub fn new(path: PathBuf) -> Result<Self> {
        match fs::symlink_metadata(&path) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self {
                path,
                settings: Settings {
                    version: SETTINGS_VERSION,
                    ..Settings::default()
                },
                mtime: None,
                recorded: RecordedChats::default(),
            }),
            Err(error) => Err(error).with_context(|| format!("reading {}", path.display())),
            Ok(metadata) => {
                if !metadata.is_file() {
                    bail!("Expected a regular file: {}", path.display());
                }
                let mut settings: Settings = serde_json::from_slice(&fs::read(&path)?)
                    .with_context(|| format!("parsing {}", path.display()))?;
                normalize_lid_keys(&mut settings);
                if settings.version != SETTINGS_VERSION {
                    bail!(
                        "Unsupported settings.json version {} (want {}).",
                        settings.version,
                        SETTINGS_VERSION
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
    pub fn get(&mut self) -> &Settings {
        self.refresh();
        &self.settings
    }

    /// A copy of one chat's settings, if the jid is known.
    pub fn chat(&mut self, jid: &str) -> Option<ChatSettings> {
        self.refresh();
        self.settings.chats.get(jid).cloned()
    }

    /// Enable or disable recording for a chat.
    pub fn set_record(&mut self, jid: &str, record: bool) -> Result<()> {
        self.refresh();
        self.settings
            .chats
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
        let chat = self.settings.chats.entry(jid.to_string()).or_default();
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
        let Some(chat) = self.settings.chats.get_mut(jid) else {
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
            .chats
            .entry(jid.to_string())
            .or_default()
            .last_forwarded_entry = Some(entry.to_string());
        self.save()
    }

    /// The epoch of the chat's binding, when it is bound to this conversation.
    pub fn bound_epoch(&mut self, jid: &str, owner: &str, conversation: &str) -> Option<u64> {
        self.refresh();
        self.settings
            .chats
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
        let chat = self.settings.chats.get_mut(jid).expect("bound chat exists");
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
        self.settings.chats.entry(jid.to_string()).or_default().dir = Some(dir.to_string());
        self.save()
    }

    /// Default-deny allowlist check on a phone number in E.164 without `+`.
    pub fn allows_phone(&mut self, phone: &str) -> bool {
        self.refresh();
        self.settings
            .allow
            .contains(&phone.trim_start_matches('+').to_string())
    }

    /// Add or remove a phone number (E.164, optional `+`) on the default-deny
    /// allowlist. The first mutation on a fresh install creates
    /// `settings.json`, and a call that changes nothing does not write it.
    ///
    /// Both directions clear the number's pin, and nothing keeps it as a
    /// candidate: removal because the operator is withdrawing the identity, and
    /// adding because a pin set while the number was not listed was never
    /// approved by anyone.
    pub fn set_allow(&mut self, phone: &str, allow: bool) -> Result<()> {
        self.refresh();
        let phone = phone.trim_start_matches('+');
        let listed = self.settings.allow.iter().any(|known| known == phone);
        let pinned = self.settings.lids.contains_key(phone);
        if allow == listed && (allow || !pinned) {
            return Ok(());
        }
        if allow {
            self.settings.allow.push(phone.to_string());
        } else {
            self.settings.allow.retain(|known| known != phone);
        }
        self.settings.lids.remove(phone);
        self.save()
    }

    /// Pin a number to the LID just established for it. A pin on a listed
    /// number is immovable from here: this does nothing when the number is
    /// listed and pinned to another LID, or the LID is pinned to another listed
    /// number. A pin on an unlisted number was never approved, so it gives way.
    /// No rewrite when nothing changes.
    pub fn record_lid(&mut self, phone: &str, lid: &str) -> Result<()> {
        self.refresh();
        let phone = phone.trim_start_matches('+');
        let listed = |number: &str| self.settings.allow.iter().any(|known| known == number);
        let current = self.settings.lids.get(phone);
        if listed(phone) && current.is_some_and(|known| !same_lid(known, lid)) {
            return Ok(());
        }
        let others = || {
            self.settings
                .lids
                .iter()
                .filter(|(owner, known)| owner.as_str() != phone && same_lid(known, lid))
        };
        if others().any(|(owner, _)| listed(owner)) {
            return Ok(());
        }
        if current.is_some_and(|known| same_lid(known, lid)) && others().next().is_none() {
            return Ok(());
        }
        self.pin(phone, lid);
        self.save()
    }

    /// The operator vouches that `lid` is `phone`: list the number and pin
    /// exactly this LID to it, replacing the number's pin and taking the LID
    /// from any other number. Only the authenticated control socket reaches
    /// this. No rewrite when nothing changes.
    pub fn trust_sender(&mut self, phone: &str, lid: &str) -> Result<()> {
        self.refresh();
        let phone = phone.trim_start_matches('+');
        let listed = self.settings.allow.iter().any(|known| known == phone);
        let settled = self
            .settings
            .lids
            .iter()
            .filter(|(_, known)| same_lid(known, lid))
            .all(|(owner, _)| owner == phone)
            && self
                .settings
                .lids
                .get(phone)
                .is_some_and(|known| same_lid(known, lid));
        if listed && settled {
            return Ok(());
        }
        if !listed {
            self.settings.allow.push(phone.to_string());
        }
        self.pin(phone, lid);
        self.save()
    }

    fn pin(&mut self, phone: &str, lid: &str) {
        self.settings
            .lids
            .retain(|owner, known| owner == phone || !same_lid(known, lid));
        self.settings
            .lids
            .insert(phone.to_string(), lid.to_string());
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
        let Ok(mut settings) = serde_json::from_slice::<Settings>(&bytes) else {
            return;
        };
        normalize_lid_keys(&mut settings);
        if settings.version != SETTINGS_VERSION {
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

/// Read a hand-edited `+number` key as the number, so that the allowlist can
/// match and clear it. The file itself changes only at the next save. A key
/// already in canonical form wins: the prefixed one never granted anything.
fn normalize_lid_keys(settings: &mut Settings) {
    let prefixed: Vec<String> = settings
        .lids
        .keys()
        .filter(|key| key.starts_with('+'))
        .cloned()
        .collect();
    for key in prefixed {
        if let Some(lid) = settings.lids.remove(&key) {
            settings
                .lids
                .entry(key.trim_start_matches('+').to_string())
                .or_insert(lid);
        }
    }
}

/// Whether two stored jids are the same LID, on any device.
fn same_lid(a: &str, b: &str) -> bool {
    matches!(
        (identity(a), identity(b)),
        (Some(Identity::Lid(a)), Some(Identity::Lid(b))) if a == b
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(dir: &tempfile::TempDir) -> PathBuf {
        dir.path().join("settings.json")
    }

    #[test]
    fn defaults_when_missing_and_round_trip_when_saved() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        assert_eq!(store.get().version, 1);
        assert!(!path(&dir).exists(), "nothing is written until a mutation");

        store.set_record("5511@s.whatsapp.net", true).unwrap();
        store
            .set_binding("5511@s.whatsapp.net", "a1b2c3", "owner:ws")
            .unwrap();
        store
            .set_last_forwarded_entry("5511@s.whatsapp.net", "d4e5f6")
            .unwrap();
        store
            .set_dir("5511@s.whatsapp.net", "alex-0123abcd")
            .unwrap();
        store
            .record_lid("447700900123", "12345678901234@lid")
            .unwrap();
        // Record the allowlist by editing the file directly, as a human would.
        let mut settings: Settings =
            serde_json::from_slice(&fs::read(path(&dir)).unwrap()).unwrap();
        settings.allow.push("447700900123".to_string());
        fs::write(path(&dir), serde_json::to_vec(&settings).unwrap()).unwrap();

        // A fresh store over the same file sees everything.
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        let chat = store.chat("5511@s.whatsapp.net").unwrap();
        assert!(chat.record);
        assert_eq!(chat.conversation.as_deref(), Some("a1b2c3"));
        assert_eq!(chat.owner.as_deref(), Some("owner:ws"));
        assert_eq!(chat.last_forwarded_entry.as_deref(), Some("d4e5f6"));
        assert_eq!(chat.dir.as_deref(), Some("alex-0123abcd"));
        assert!(store.allows_phone("447700900123"));
        assert!(!store.allows_phone("5511987654321"), "default deny");
        assert_eq!(
            store.get().lids.get("447700900123").map(String::as_str),
            Some("12345678901234@lid")
        );
    }

    #[test]
    fn mutations_survive_a_reload_and_external_edits_win() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record("5511@s.whatsapp.net", true).unwrap();

        // External edit (as if written by a control-socket action in another
        // process): a live read must pick it up without a new store.
        std::thread::sleep(std::time::Duration::from_millis(5));
        let mut settings: Settings =
            serde_json::from_slice(&fs::read(path(&dir)).unwrap()).unwrap();
        settings.allow.push("5511987654321".to_string());
        fs::write(path(&dir), serde_json::to_vec(&settings).unwrap()).unwrap();

        assert!(store.allows_phone("5511987654321"), "live reload on mtime");
        assert!(store.chat("5511@s.whatsapp.net").unwrap().record);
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
    fn set_allow_adds_removes_and_creates_the_file_on_first_use() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        // Fresh install: no settings.json yet; the first allowlist mutation
        // creates it.
        assert!(!path(&dir).exists());
        store.set_allow("+447700900123", true).unwrap();
        assert!(path(&dir).is_file());
        assert!(store.allows_phone("447700900123"));
        assert!(store.allows_phone("+447700900123"));

        // Adding twice does not duplicate; removal is a no-op when absent.
        store.set_allow("447700900123", true).unwrap();
        assert_eq!(store.get().allow.len(), 1);
        store.set_allow("5511987654321", false).unwrap();
        assert_eq!(store.get().allow.len(), 1);

        store.set_allow("447700900123", false).unwrap();
        assert!(!store.allows_phone("447700900123"));
    }

    #[test]
    fn set_allow_does_not_write_when_nothing_changes() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_allow("447700900123", false).unwrap();
        assert!(!path(&dir).exists(), "removing nothing creates nothing");
        store.set_allow("447700900123", true).unwrap();
        store.record_lid("447700900123", "111@lid").unwrap();
        // Saving replaces the file, so an unchanged modification time and
        // contents alone would not prove it was left alone.
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            fs::metadata(path(&dir)).unwrap().ino()
        };
        let before = fs::read(path(&dir)).unwrap();
        store.set_allow("447700900123", true).unwrap();
        store.set_allow("5511987654321", false).unwrap();
        store.set_allow("0", false).unwrap();
        assert_eq!(fs::read(path(&dir)).unwrap(), before);
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            assert_eq!(fs::metadata(path(&dir)).unwrap().ino(), inode);
        }
        assert_eq!(store.get().lids["447700900123"], "111@lid");
    }

    #[test]
    fn removing_a_number_clears_its_pin_and_only_its_pin() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        for (phone, lid) in [("447700900123", "111@lid"), ("5511987654321", "222@lid")] {
            store.set_allow(phone, true).unwrap();
            store.record_lid(phone, lid).unwrap();
        }
        store.set_allow("447700900123", false).unwrap();
        let lids = &store.get().lids;
        assert!(!lids.contains_key("447700900123"));
        assert_eq!(lids["5511987654321"], "222@lid");
    }

    #[test]
    fn adding_a_number_discards_a_pin_set_while_it_was_not_listed() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.record_lid("447700900123", "111@lid").unwrap();
        store.set_allow("447700900123", true).unwrap();
        assert!(store.get().lids.is_empty());
    }

    #[test]
    fn existing_entries_are_pins() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            path(&dir),
            r#"{"version":1,"allow":["447700900123"],"lids":{"447700900123":"111@lid"}}"#,
        )
        .unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.record_lid("447700900123", "222@lid").unwrap();
        store.record_lid("5511987654321", "111@lid").unwrap();
        let lids = &store.get().lids;
        assert_eq!(lids.len(), 1);
        assert_eq!(lids["447700900123"], "111@lid");
    }

    #[test]
    fn record_lid_is_idempotent() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.record_lid("+447700900123", "1234@lid").unwrap();
        let before = fs::read(path(&dir)).unwrap();
        store.record_lid("447700900123", "1234@lid").unwrap();
        let after = fs::read(path(&dir)).unwrap();
        assert_eq!(before, after, "an unchanged counterpart is not rewritten");
    }

    #[test]
    fn an_observation_never_moves_a_listed_pin() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_allow("447700900123", true).unwrap();
        store.record_lid("447700900123", "111@lid").unwrap();
        // The same LID claimed for another number.
        store.record_lid("5511987654321", "111:4@lid").unwrap();
        // Another LID claimed for the same number.
        store.record_lid("447700900123", "222@lid").unwrap();
        let lids = &store.get().lids;
        assert_eq!(lids.len(), 1);
        assert_eq!(lids["447700900123"], "111@lid");
    }

    #[test]
    fn a_pin_on_an_unlisted_number_gives_way() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.record_lid("15550003333", "111@lid").unwrap();
        store.set_allow("447700900123", true).unwrap();
        store.record_lid("447700900123", "111@lid").unwrap();
        let lids = &store.get().lids;
        assert_eq!(lids.len(), 1, "the LID left the unlisted number");
        assert_eq!(lids["447700900123"], "111@lid");

        store.record_lid("5511987654321", "222@lid").unwrap();
        store.record_lid("5511987654321", "333@lid").unwrap();
        assert_eq!(store.get().lids["5511987654321"], "333@lid");
    }

    #[test]
    fn trusting_a_sender_lists_the_number_and_pins_exactly_that_lid() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_allow("447700900123", true).unwrap();
        store.record_lid("447700900123", "111@lid").unwrap();
        store.set_allow("5511987654321", true).unwrap();
        store.record_lid("5511987654321", "222@lid").unwrap();

        // Replaces this number's pin and takes the LID from the other number.
        store.trust_sender("+447700900123", "222@lid").unwrap();
        let settings = store.get();
        assert_eq!(settings.lids.len(), 1);
        assert_eq!(settings.lids["447700900123"], "222@lid");
        assert_eq!(settings.allow.len(), 2, "no number leaves the allowlist");

        store.trust_sender("15550003333", "333@lid").unwrap();
        assert!(store.allows_phone("15550003333"));
        let before = fs::read(path(&dir)).unwrap();
        store.trust_sender("15550003333", "333@lid").unwrap();
        assert_eq!(fs::read(path(&dir)).unwrap(), before);
    }

    #[test]
    fn a_hand_edited_plus_key_is_read_as_the_number_and_can_be_cleared() {
        let dir = tempfile::tempdir().unwrap();
        let raw = r#"{"version":1,"allow":["447700900123"],"lids":{"+447700900123":"111@lid","+5511987654321":"222@lid","5511987654321":"333@lid"}}"#;
        fs::write(path(&dir), raw).unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        assert_eq!(
            fs::read_to_string(path(&dir)).unwrap(),
            raw,
            "loading writes nothing"
        );
        let lids = &store.get().lids;
        assert_eq!(lids["447700900123"], "111@lid");
        assert_eq!(lids["5511987654321"], "333@lid", "the canonical key wins");
        assert_eq!(lids.len(), 2);

        store.set_allow("447700900123", false).unwrap();
        assert!(!store.get().lids.contains_key("447700900123"));
        let saved = fs::read_to_string(path(&dir)).unwrap();
        assert!(!saved.contains("+447700900123"), "{saved}");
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
