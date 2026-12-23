//! The Telegram settings document: enabled chats, bindings, and the allowlist.
//!
//! A private chat's id is its user's id, which ties the two maps together:
//! revoking a user also closes their private chat.

use std::collections::BTreeMap;

use bridge_core::settings::{ChatSettings, SettingsDoc};
use serde::{Deserialize, Serialize};

use crate::api::User;

/// Accounts Telegram puts in `from` when nobody in particular sent something.
/// Many people share each, so none may ever be allowed.
/// See `UserManager::get_*_user_id` in tdlib.
const SHARED_ACCOUNTS: &[i64] = &[
    777_000,       // service notifications, and posts of a linked channel
    1_087_968_824, // GroupAnonymousBot
    136_817_688,   // Channel_Bot
    1_271_266_957, // Replies
    489_000,       // verification codes
];

/// Who an allowlisted id belonged to when it was enrolled. Display only: names
/// and usernames can change hands.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct AllowedUser {
    pub label: String,
    /// Unix time.
    pub added: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Settings {
    pub version: u32,
    /// The bot these enrollments were made with.
    pub bot_id: Option<i64>,
    /// Who may command, by user id.
    pub allow: BTreeMap<i64, AllowedUser>,
    /// By decimal chat id. `record` is what enables a chat.
    pub chats: BTreeMap<String, ChatSettings>,
}

pub type SettingsStore = bridge_core::settings::SettingsStore<Settings>;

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

    /// Forwarding follows bindings alone, so a hand edit that disables a chat
    /// or removes a user has to take the binding with it.
    fn normalize(&mut self) {
        let allow = &self.allow;
        for (key, chat) in &mut self.chats {
            // Only the canonical spelling is ever looked up, so another one,
            // such as "+5", would escape a revocation.
            let open = key
                .parse::<i64>()
                .is_ok_and(|id| id.to_string() == *key && (id < 0 || is_allowed_id(allow, id)));
            if !open {
                chat.record = false;
            }
            if !chat.record {
                unbind(chat);
            }
        }
    }
}

impl Settings {
    /// Whether this sender may command. The one allowlist check there is.
    pub fn allows(&self, user: &User) -> bool {
        is_real_user(user) && is_allowed_id(&self.allow, user.id)
    }

    /// Whether this id is allowlisted and may be.
    pub fn allows_id(&self, user_id: i64) -> bool {
        is_allowed_id(&self.allow, user_id)
    }

    pub fn is_enabled(&self, chat_id: i64) -> bool {
        self.chats
            .get(&chat_id.to_string())
            .is_some_and(|chat| chat.record)
    }

    /// Whether a chat is bound by another owner than this one.
    pub fn is_taken(&self, chat_id: i64, owner: &str) -> bool {
        self.chats
            .get(&chat_id.to_string())
            .is_some_and(|chat| chat.conversation.is_some() && chat.owner.as_deref() != Some(owner))
    }

    /// Allow a user and enable their private chat.
    pub fn enroll(&mut self, user_id: i64, label: String, now: i64) {
        self.allow
            .insert(user_id, AllowedUser { label, added: now });
        self.chats.entry(user_id.to_string()).or_default().record = true;
    }

    /// Remove a user and close their private chat, which would otherwise keep
    /// receiving the agent's output. Returns whether anything changed.
    pub fn revoke(&mut self, user_id: i64) -> bool {
        let listed = self.allow.remove(&user_id).is_some();
        self.close_chat(user_id) || listed
    }

    /// Disable and unbind a chat. Returns whether the chat is known.
    pub fn close_chat(&mut self, chat_id: i64) -> bool {
        let Some(chat) = self.chats.get_mut(&chat_id.to_string()) else {
            return false;
        };
        chat.record = false;
        unbind(chat);
        true
    }

    /// Bind a chat to a conversation whose transcript is out of sight. Without a
    /// position the forwarder skips the backlog when it first sees it.
    pub fn bind_unprimed(&mut self, chat_id: i64, owner: &str, conversation: &str) -> bool {
        let Some(chat) = self.chats.get_mut(&chat_id.to_string()) else {
            return false;
        };
        unbind(chat);
        chat.owner = Some(owner.to_string());
        chat.conversation = Some(conversation.to_string());
        true
    }

    /// Move a group's settings to the supergroup it became. An entry already
    /// at the new id wins, and the old one, a chat that no longer exists, is
    /// closed. The questions asked before are asked again, since only messages
    /// of the new chat can be replied to. Returns whether anything changed.
    pub fn migrate_chat(&mut self, old: i64, new: i64) -> bool {
        // Only groups migrate, and only a private chat has a positive id.
        if old >= 0 || new >= 0 || old == new {
            return false;
        }
        if self.chats.contains_key(&new.to_string()) {
            return self.close_chat(old);
        }
        let Some(mut chat) = self.chats.remove(&old.to_string()) else {
            return false;
        };
        // A chat directory names the id it belongs to.
        chat.dir = None;
        chat.questions_out_of_reach();
        self.chats.insert(new.to_string(), chat);
        true
    }
}

/// Whether one person is behind this account.
pub fn is_real_user(user: &User) -> bool {
    !user.is_bot && is_personal_id(user.id)
}

fn is_personal_id(user_id: i64) -> bool {
    user_id > 0 && !SHARED_ACCOUNTS.contains(&user_id)
}

fn is_allowed_id(allow: &BTreeMap<i64, AllowedUser>, user_id: i64) -> bool {
    is_personal_id(user_id) && allow.contains_key(&user_id)
}

/// Drop a binding and its forward cursor, retiring its epoch.
fn unbind(chat: &mut ChatSettings) {
    if chat.conversation.is_none() && chat.owner.is_none() {
        return;
    }
    *chat = ChatSettings {
        dir: chat.dir.take(),
        record: chat.record,
        binding_epoch: chat.binding_epoch.wrapping_add(1),
        questions: std::mem::take(&mut chat.questions),
        ignore_log: chat.ignore_log,
        ..ChatSettings::default()
    };
}

#[cfg(test)]
mod tests {
    use super::*;

    fn user(id: i64, is_bot: bool) -> User {
        User {
            id,
            is_bot,
            first_name: "Ana".into(),
            last_name: None,
            username: Some("ana".into()),
        }
    }

    fn bound() -> ChatSettings {
        ChatSettings {
            dir: Some("ops-1".into()),
            record: true,
            conversation: Some("c".into()),
            owner: Some("o".into()),
            last_forwarded_entry: Some("e1".into()),
            forward_primed: true,
            binding_epoch: 3,
            ..ChatSettings::default()
        }
    }

    #[test]
    fn only_a_listed_person_is_allowed() {
        let mut settings = Settings::empty();
        assert!(!settings.allows(&user(5, false)), "default deny");
        settings.enroll(5, "Ana".into(), 0);
        assert!(settings.allows(&user(5, false)));
        assert!(!settings.allows(&user(6, false)), "same name, other id");
        assert!(!settings.allows(&user(5, true)), "a bot");
    }

    #[test]
    fn shared_accounts_are_refused_even_when_listed() {
        let mut settings = Settings::empty();
        for id in SHARED_ACCOUNTS.iter().copied().chain([0, -5]) {
            settings.enroll(id, "x".into(), 0);
            assert!(!settings.allows(&user(id, false)), "{id}");
            assert!(!settings.allows_id(id), "{id}");
        }
    }

    #[test]
    fn a_hand_edit_cannot_leave_a_closed_chat_bound() {
        let mut settings = Settings::empty();
        settings.enroll(5, "Ana".into(), 0);
        settings.chats.insert("5".into(), bound());
        settings.chats.insert("-7".into(), bound());
        settings.normalize();
        assert!(settings.chats["5"].conversation.is_some());
        assert!(settings.chats["-7"].conversation.is_some());

        for key in ["+5", "05", "-07", " 5", "0"] {
            settings.chats.insert(key.into(), bound());
        }
        settings.normalize();
        assert_eq!(
            settings.chats.values().filter(|chat| chat.record).count(),
            2
        );
        settings
            .chats
            .retain(|key, _| ["5", "-7"].contains(&key.as_str()));

        settings.allow.clear();
        settings.chats.get_mut("-7").unwrap().record = false;
        settings.chats.insert("junk".into(), bound());
        settings.normalize();
        for (key, chat) in &settings.chats {
            assert!(!chat.record && chat.conversation.is_none(), "{key}");
            assert_eq!(chat.binding_epoch, 4, "{key}");
        }
    }

    #[test]
    fn revoking_closes_the_private_chat() {
        let mut settings = Settings::empty();
        settings.enroll(5, "Ana".into(), 0);
        settings.chats.insert("5".into(), bound());
        assert!(settings.revoke(5));
        assert!(!settings.allows_id(5));
        assert!(!settings.is_enabled(5));
        assert_eq!(settings.chats["5"].owner, None);
        assert_eq!(settings.chats["5"].dir.as_deref(), Some("ops-1"));
        assert!(!settings.revoke(6));
    }

    #[test]
    fn migration_moves_the_binding_and_never_overwrites() {
        let mut settings = Settings::empty();
        settings.chats.insert("-7".into(), bound());
        assert!(settings.migrate_chat(-7, -1007));
        assert!(!settings.chats.contains_key("-7"));
        let moved = &settings.chats["-1007"];
        assert_eq!(moved.conversation.as_deref(), Some("c"));
        assert_eq!(moved.last_forwarded_entry.as_deref(), Some("e1"));
        assert_eq!(moved.dir, None);
        assert!(moved.resend_questions && moved.questions.is_empty());

        let mut other = bound();
        other.conversation = Some("other".into());
        settings.chats.insert("-8".into(), other);
        assert!(settings.migrate_chat(-8, -1007));
        assert_eq!(
            settings.chats["-1007"].conversation.as_deref(),
            Some("c"),
            "the existing entry wins"
        );
        assert!(!settings.is_enabled(-8));
        assert_eq!(settings.chats["-8"].conversation, None);

        assert!(!settings.migrate_chat(-9, -1009), "unknown");
        settings.enroll(5, "Ana".into(), 0);
        assert!(!settings.migrate_chat(5, -1010), "not a group");
        assert!(!settings.migrate_chat(-1007, 5), "not a group");
        assert!(settings.is_enabled(5) && settings.is_enabled(-1007));
    }

    #[test]
    fn the_document_round_trips_with_ids_as_keys() {
        let mut settings = Settings::empty();
        settings.enroll(5_000_000_000, "Ana".into(), 9);
        let json = serde_json::to_string(&settings).unwrap();
        assert!(json.contains(r#""5000000000":{"label":"Ana","added":9}"#));
        let read: Settings = serde_json::from_str(&json).unwrap();
        assert!(read.allows_id(5_000_000_000));
    }
}
