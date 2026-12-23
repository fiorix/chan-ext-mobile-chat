//! WhatsApp's `settings.json` document: chat settings plus the allowlist and
//! identity pins, and the rules for changing those two.
//!
//! Loading, saving, live reload and the bindings are
//! [`bridge_core::settings`].

use std::collections::BTreeMap;

use anyhow::Result;
use bridge_core::settings::SettingsDoc;
use serde::{Deserialize, Serialize};

pub use bridge_core::settings::{ChatSettings, RecordedChats};

use crate::command::{Identity, identity};

fn default_version() -> u32 {
    Settings::VERSION
}

/// Live-reloading access to [`Settings`].
pub type SettingsStore = bridge_core::settings::SettingsStore<Settings>;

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
    /// The linked account by phone jid, once one was seen.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub account: Option<String>,
}

impl SettingsDoc for Settings {
    const VERSION: u32 = 1;

    fn empty() -> Self {
        Settings {
            version: Self::VERSION,
            ..Settings::default()
        }
    }

    fn version(&self) -> u32 {
        self.version
    }

    fn chats(&self) -> &BTreeMap<String, ChatSettings> {
        &self.chats
    }

    fn chats_mut(&mut self) -> &mut BTreeMap<String, ChatSettings> {
        &mut self.chats
    }

    fn normalize(&mut self) {
        normalize_lid_keys(self);
    }
}

/// Changes to who may drive an agent, on [`SettingsStore`].
pub trait SenderSettings {
    /// Default-deny allowlist check on a phone number in E.164 without `+`.
    fn allows_phone(&mut self, phone: &str) -> bool;

    /// Add or remove a phone number (E.164, optional `+`) on the default-deny
    /// allowlist. The first mutation on a fresh install creates
    /// `settings.json`, and a call that changes nothing does not write it.
    ///
    /// Both directions clear the number's pin, and nothing keeps it as a
    /// candidate: removal because the operator is withdrawing the identity, and
    /// adding because a pin set while the number was not listed was never
    /// approved by anyone.
    fn set_allow(&mut self, phone: &str, allow: bool) -> Result<()>;

    /// Pin a number to the LID just established for it. A pin on a listed
    /// number is immovable from here: this does nothing when the number is
    /// listed and pinned to another LID, or the LID is pinned to another listed
    /// number. A pin on an unlisted number was never approved, so it gives way.
    /// No rewrite when nothing changes.
    fn record_lid(&mut self, phone: &str, lid: &str) -> Result<()>;

    /// The operator vouches that `lid` is `phone`: list the number and pin
    /// exactly this LID to it, replacing the number's pin and taking the LID
    /// from any other number. Only the authenticated control socket reaches
    /// this. No rewrite when nothing changes.
    fn trust_sender(&mut self, phone: &str, lid: &str) -> Result<()>;
}

/// Which account is linked, on [`SettingsStore`].
pub trait AccountSettings {
    /// Note the linked account's phone jid, without a device. If another one
    /// was linked before, nobody can reply to what that one sent, so questions
    /// still waiting are asked again. Returns whether that is so. An account
    /// that was never noted may be the same one, and changes nothing.
    fn note_account(&mut self, jid: &str) -> Result<bool>;
}

impl AccountSettings for SettingsStore {
    fn note_account(&mut self, jid: &str) -> Result<bool> {
        let known = self.get().account.clone();
        let changed = known.is_some_and(|known| known != jid);
        let jid = jid.to_string();
        // It holds even if it cannot be saved: the account is what it is.
        self.update_regardless(move |settings| {
            if settings.account.as_ref() == Some(&jid) {
                return false;
            }
            if settings.account.replace(jid.clone()).is_some() {
                for chat in settings.chats.values_mut() {
                    chat.questions_out_of_reach();
                }
            }
            true
        })?;
        Ok(changed)
    }
}

impl SenderSettings for SettingsStore {
    fn allows_phone(&mut self, phone: &str) -> bool {
        self.get()
            .allow
            .contains(&phone.trim_start_matches('+').to_string())
    }

    fn set_allow(&mut self, phone: &str, allow: bool) -> Result<()> {
        let phone = phone.trim_start_matches('+').to_string();
        let change = move |settings: &mut Settings| {
            let listed = settings.allow.contains(&phone);
            let pinned = settings.lids.contains_key(&phone);
            if allow == listed && (allow || !pinned) {
                return false;
            }
            if allow {
                settings.allow.push(phone.clone());
            } else {
                settings.allow.retain(|known| *known != phone);
            }
            settings.lids.remove(&phone);
            true
        };
        // Taking someone off the list holds even if it cannot be saved.
        match allow {
            true => self.update(change),
            false => self.update_regardless(change),
        }
    }

    fn record_lid(&mut self, phone: &str, lid: &str) -> Result<()> {
        let phone = phone.trim_start_matches('+');
        self.update(|settings| {
            let listed = |number: &str| settings.allow.iter().any(|known| known == number);
            let current = settings.lids.get(phone);
            if listed(phone) && current.is_some_and(|known| !same_lid(known, lid)) {
                return false;
            }
            let others = || {
                settings
                    .lids
                    .iter()
                    .filter(|(owner, known)| owner.as_str() != phone && same_lid(known, lid))
            };
            if others().any(|(owner, _)| listed(owner)) {
                return false;
            }
            if current.is_some_and(|known| same_lid(known, lid)) && others().next().is_none() {
                return false;
            }
            pin(settings, phone, lid);
            true
        })
    }

    fn trust_sender(&mut self, phone: &str, lid: &str) -> Result<()> {
        let phone = phone.trim_start_matches('+');
        self.update(|settings| {
            let listed = settings.allow.iter().any(|known| known == phone);
            let settled = settings
                .lids
                .iter()
                .filter(|(_, known)| same_lid(known, lid))
                .all(|(owner, _)| owner == phone)
                && settings
                    .lids
                    .get(phone)
                    .is_some_and(|known| same_lid(known, lid));
            if listed && settled {
                return false;
            }
            if !listed {
                settings.allow.push(phone.to_string());
            }
            pin(settings, phone, lid);
            true
        })
    }
}

fn pin(settings: &mut Settings, phone: &str, lid: &str) {
    settings
        .lids
        .retain(|owner, known| owner == phone || !same_lid(known, lid));
    settings.lids.insert(phone.to_string(), lid.to_string());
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
    use std::fs;
    use std::path::PathBuf;

    fn path(dir: &tempfile::TempDir) -> PathBuf {
        dir.path().join("settings.json")
    }

    #[test]
    fn taking_someone_off_the_list_holds_while_it_cannot_be_saved() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_allow("447700900123", true).unwrap();
        std::thread::sleep(std::time::Duration::from_millis(5));
        fs::write(path(&dir), "{").unwrap();
        assert!(store.set_allow("447700900123", false).is_err());
        assert!(!store.allows_phone("447700900123"));
        assert!(store.set_allow("447700900124", true).is_err());
        assert!(!store.allows_phone("447700900124"));
        assert_eq!(fs::read_to_string(path(&dir)).unwrap(), "{");
    }

    #[test]
    fn a_grant_that_cannot_be_saved_is_taken_back() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_allow("447700900123", true).unwrap();
        // A save goes through a temporary file, which cannot be created over a
        // directory.
        let blocker = format!(".settings.json.tmp-{}", std::process::id());
        let blocker = dir.path().join(blocker);
        fs::create_dir(&blocker).unwrap();
        assert!(store.set_allow("447700900124", true).is_err());
        assert!(store.trust_sender("447700900125", "125@lid").is_err());
        assert!(store.record_lid("447700900123", "123@lid").is_err());
        assert!(store.set_record("5511@s.whatsapp.net", true).is_err());
        assert!(!store.recorded().contains("5511@s.whatsapp.net"));
        let settings = store.get();
        assert_eq!(settings.allow, ["447700900123"]);
        assert!(settings.lids.is_empty() && settings.chats.is_empty());
        assert!(store.set_allow("447700900123", false).is_err());
        assert!(!store.allows_phone("447700900123"), "a withdrawal holds");
        fs::remove_dir(&blocker).unwrap();
        store.ensure_writable().unwrap();
        let mut reopened = SettingsStore::new(path(&dir)).unwrap();
        assert!(reopened.get().allow.is_empty());
    }

    #[test]
    fn only_another_account_puts_questions_out_of_reach() {
        const CHAT: &str = "5511@s.whatsapp.net";
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            path(&dir),
            r#"{"version":1,"chats":{"5511@s.whatsapp.net":{"record":true,
                "owner":"o","conversation":"c","last_forwarded_entry":"e1"}}}"#,
        )
        .unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store
            .note_question(CHAT, "o", "c", "q1", "m1", true)
            .unwrap();
        // The first after an upgrade, a reconnect, and pairing it again.
        for _ in 0..3 {
            assert!(!store.note_account("1555@s.whatsapp.net").unwrap());
            store = SettingsStore::new(path(&dir)).unwrap();
            let chat = store.chat(CHAT).unwrap();
            assert_eq!(chat.questions.len(), 1);
            assert!(!chat.resend_questions && !chat.ignore_log);
        }
        assert!(store.note_account("1666@s.whatsapp.net").unwrap());
        assert!(!store.note_account("1666@s.whatsapp.net").unwrap());
        let chat = SettingsStore::new(path(&dir)).unwrap().chat(CHAT).unwrap();
        assert!(chat.questions.is_empty());
        assert!(chat.resend_questions && chat.ignore_log);
        assert_eq!(chat.last_forwarded_entry.as_deref(), Some("e1"));
    }

    #[test]
    fn defaults_when_missing_and_round_trip_when_saved() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        assert_eq!(store.get().version, 1);
        assert!(!path(&dir).exists(), "nothing is written until a mutation");

        store.set_record("5511@s.whatsapp.net", true).unwrap();
        store
            .set_binding_at(
                "5511@s.whatsapp.net",
                "a1b2c3",
                "owner:ws",
                None,
                Vec::new(),
            )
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
    fn every_field_is_saved_as_it_was_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let raw = r#"{"version":1,"chats":{"12036300001@g.us":{"dir":null,"record":false,"conversation":null,"owner":null,"last_forwarded_entry":null},"5511@s.whatsapp.net":{"dir":"alex-0123abcd","record":true,"conversation":"a1b2c3","owner":"owner:ws","last_forwarded_entry":"e1","forward_open":[{"id":"p1","sent":"digest"},{"id":"p2"}],"forward_pending":[{"id":"m1","rendered":"digest","chunks_sent":1,"failures":2}],"forward_primed":true,"binding_epoch":7}},"allow":["447700900123"],"lids":{"447700900123":"111@lid"}}"#;
        fs::write(path(&dir), raw).unwrap();
        let mut store = SettingsStore::new(path(&dir)).unwrap();
        store.set_record("5511@s.whatsapp.net", true).unwrap();
        assert_eq!(fs::read_to_string(path(&dir)).unwrap(), raw);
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
}
