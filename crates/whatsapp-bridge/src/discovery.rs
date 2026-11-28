//! In-memory registry of chats the linked account has seen.
//!
//! A chat must be visible before anyone can decide to record it, yet only
//! recording may add it to `settings.json` or `chats/`. This registry bridges
//! the two: it lives and dies with the process, and it is bounded because any
//! stranger can make the account see a new chat.

use std::collections::HashMap;

use whatsapp_rust::{Jid, Server};

/// How many chats are remembered; the least recently seen is evicted.
pub const MAX_SEEN_CHATS: usize = 256;

/// Longest display name kept. Push names are chosen by the sender.
const MAX_NAME_CHARS: usize = 64;

/// Longest jid accepted, so a hostile value cannot pin memory.
const MAX_JID_BYTES: usize = 128;

/// One chat as observed on the wire.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeenChat {
    pub jid: String,
    /// `dm` or `group`.
    pub kind: &'static str,
    /// The peer's push name for a DM. Groups have none: their subject is not
    /// on the inbound event and a member's name would mislabel them.
    pub name: Option<String>,
    pub last_seen: u64,
    /// The latest LID sender here with no known phone number. Display only:
    /// the allowlist cannot match it, so it grants nothing.
    pub unresolved_lid: Option<String>,
    /// That sender was denied because a number's pinned identity changed,
    /// rather than for having no known number.
    pub identity_changed: bool,
    /// That sender's push name. Chosen by the sender and proves nothing.
    pub sender_name: Option<String>,
}

#[derive(Debug, Default)]
pub struct ChatRegistry {
    chats: HashMap<String, (SeenChat, u64)>,
    tick: u64,
}

impl ChatRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Note a message in `jid`. `name` is ignored for groups, and an absent
    /// name keeps the one already known. Only person and group chats register:
    /// status, broadcast lists and newsletters cannot be driven from a chat.
    pub fn observe(&mut self, jid: &str, is_group: bool, name: Option<&str>, at: u64) {
        let Some(kind) = chat_kind(jid, is_group) else {
            return;
        };
        self.tick += 1;
        let tick = self.tick;
        let name = name
            .filter(|_| kind == "dm")
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| name.chars().take(MAX_NAME_CHARS).collect::<String>());
        if let Some((chat, seen_at)) = self.chats.get_mut(jid) {
            chat.last_seen = chat.last_seen.max(at);
            if name.is_some() {
                chat.name = name;
            }
            *seen_at = tick;
            return;
        }
        if self.chats.len() >= MAX_SEEN_CHATS
            && let Some(oldest) = self
                .chats
                .iter()
                .min_by_key(|(_, (_, seen_at))| *seen_at)
                .map(|(jid, _)| jid.clone())
        {
            self.chats.remove(&oldest);
        }
        self.chats.insert(
            jid.to_string(),
            (
                SeenChat {
                    jid: jid.to_string(),
                    kind,
                    name,
                    last_seen: at,
                    unresolved_lid: None,
                    identity_changed: false,
                    sender_name: None,
                },
                tick,
            ),
        );
    }

    /// Note whether a LID sender in a known chat maps to a phone number. A
    /// resolved sender clears the marker only if it was that sender's.
    pub fn note_lid_sender(&mut self, jid: &str, lid: &str, resolved: bool) {
        if !resolved {
            self.flag_sender(jid, lid, None, false);
            return;
        }
        if let Some((chat, _)) = self.chats.get_mut(jid)
            && chat.unresolved_lid.as_deref() == Some(lid)
        {
            clear_marker(chat);
        }
    }

    /// Mark the LID sender this chat is waiting on an operator for.
    pub fn flag_sender(&mut self, jid: &str, lid: &str, name: Option<&str>, changed: bool) {
        if lid.len() > MAX_JID_BYTES {
            return;
        }
        let Some((chat, _)) = self.chats.get_mut(jid) else {
            return;
        };
        chat.unresolved_lid = Some(lid.to_string());
        chat.identity_changed = changed;
        chat.sender_name = name
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .map(|name| name.chars().take(MAX_NAME_CHARS).collect());
    }

    /// Drop the marker for this LID from every chat, once it has been trusted.
    pub fn clear_sender(&mut self, lid: &str) {
        for (chat, _) in self.chats.values_mut() {
            if chat.unresolved_lid.as_deref() == Some(lid) {
                clear_marker(chat);
            }
        }
    }

    /// Every remembered chat, in no particular order.
    pub fn list(&self) -> Vec<SeenChat> {
        self.chats.values().map(|(chat, _)| chat.clone()).collect()
    }
}

fn clear_marker(chat: &mut SeenChat) {
    chat.unresolved_lid = None;
    chat.identity_changed = false;
    chat.sender_name = None;
}

/// `dm` or `group` for a chat jid worth listing, `None` for everything else.
fn chat_kind(jid: &str, is_group: bool) -> Option<&'static str> {
    if jid.len() > MAX_JID_BYTES {
        return None;
    }
    let parsed: Jid = jid.parse().ok()?;
    if parsed.user.is_empty() || parsed.device != 0 || parsed.to_string() != jid {
        return None;
    }
    match parsed.server {
        Server::Group => Some("group"),
        Server::Pn | Server::Lid if !is_group => Some("dm"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DM: &str = "447700900123@s.whatsapp.net";
    const LID_DM: &str = "12345678901234@lid";
    const GROUP: &str = "12036300001@g.us";

    fn seen(registry: &ChatRegistry, jid: &str) -> Option<SeenChat> {
        registry.list().into_iter().find(|chat| chat.jid == jid)
    }

    #[test]
    fn dms_and_groups_register_with_their_kind() {
        let mut registry = ChatRegistry::new();
        registry.observe(DM, false, Some("Alex"), 10);
        registry.observe(LID_DM, false, Some("Sam"), 11);
        registry.observe(GROUP, true, Some("A member"), 12);
        let dm = seen(&registry, DM).unwrap();
        assert_eq!(
            (dm.kind, dm.name.as_deref(), dm.last_seen),
            ("dm", Some("Alex"), 10)
        );
        assert_eq!(seen(&registry, LID_DM).unwrap().kind, "dm");
        let group = seen(&registry, GROUP).unwrap();
        assert_eq!(group.kind, "group");
        assert_eq!(group.name, None, "a member's name must not label the group");
    }

    #[test]
    fn status_broadcasts_and_other_servers_do_not_register() {
        let mut registry = ChatRegistry::new();
        registry.observe("status@broadcast", true, Some("Alex"), 1);
        registry.observe("1234@broadcast", true, Some("Alex"), 1);
        registry.observe("1234@newsletter", false, None, 1);
        registry.observe("1234@bot", false, None, 1);
        registry.observe("1234@hosted", false, None, 1);
        registry.observe("not a jid", false, None, 1);
        registry.observe("447700900123:12@s.whatsapp.net", false, None, 1);
        registry.observe(&format!("{}@g.us", "1".repeat(200)), true, None, 1);
        assert!(registry.list().is_empty());
    }

    #[test]
    fn a_later_sighting_refreshes_without_losing_the_name() {
        let mut registry = ChatRegistry::new();
        registry.observe(DM, false, Some("Alex"), 10);
        registry.observe(DM, false, None, 20);
        registry.observe(DM, false, Some("  "), 15);
        let chat = seen(&registry, DM).unwrap();
        assert_eq!(chat.name.as_deref(), Some("Alex"));
        assert_eq!(chat.last_seen, 20, "an older stamp does not move it back");
        registry.observe(DM, false, Some("Alexander"), 21);
        assert_eq!(
            seen(&registry, DM).unwrap().name.as_deref(),
            Some("Alexander")
        );
    }

    #[test]
    fn an_unresolved_lid_marker_clears_only_for_the_same_sender() {
        let mut registry = ChatRegistry::new();
        registry.observe(GROUP, true, None, 1);
        registry.note_lid_sender(GROUP, "111@lid", false);
        registry.note_lid_sender(GROUP, "222@lid", true);
        assert_eq!(
            seen(&registry, GROUP).unwrap().unresolved_lid.as_deref(),
            Some("111@lid")
        );
        registry.note_lid_sender(GROUP, "111@lid", true);
        assert_eq!(seen(&registry, GROUP).unwrap().unresolved_lid, None);
        registry.note_lid_sender("unknown@g.us", "111@lid", false);
        assert_eq!(registry.list().len(), 1);
    }

    #[test]
    fn a_changed_identity_is_told_apart_and_cleared_by_trusting_it() {
        let mut registry = ChatRegistry::new();
        registry.observe(GROUP, true, None, 1);
        registry.observe(DM, false, None, 1);
        registry.flag_sender(GROUP, "111@lid", Some(" Mallory "), true);
        registry.flag_sender(DM, "111@lid", Some(&"n".repeat(500)), false);
        let group = seen(&registry, GROUP).unwrap();
        assert!(group.identity_changed);
        assert_eq!(group.sender_name.as_deref(), Some("Mallory"));
        let dm = seen(&registry, DM).unwrap();
        assert!(!dm.identity_changed);
        assert_eq!(dm.sender_name.unwrap().len(), MAX_NAME_CHARS);

        registry.clear_sender("222@lid");
        assert!(seen(&registry, GROUP).unwrap().unresolved_lid.is_some());
        registry.clear_sender("111@lid");
        for jid in [GROUP, DM] {
            let chat = seen(&registry, jid).unwrap();
            assert_eq!(chat.unresolved_lid, None);
            assert!(!chat.identity_changed);
            assert_eq!(chat.sender_name, None);
        }
    }

    #[test]
    fn names_are_capped_on_a_character_boundary() {
        let mut registry = ChatRegistry::new();
        registry.observe(DM, false, Some(&"\u{e9}".repeat(500)), 1);
        let name = seen(&registry, DM).unwrap().name.unwrap();
        assert_eq!(name.chars().count(), MAX_NAME_CHARS);
    }

    #[test]
    fn the_registry_is_bounded_and_evicts_the_least_recently_seen() {
        let mut registry = ChatRegistry::new();
        let jid = |n: usize| format!("120363{n:05}@g.us");
        for n in 0..MAX_SEEN_CHATS {
            registry.observe(&jid(n), true, None, 100);
        }
        // Recency follows arrival, not the claimed timestamp.
        registry.observe(&jid(0), true, None, 1);
        registry.observe(&jid(MAX_SEEN_CHATS), true, None, 100);
        assert_eq!(registry.list().len(), MAX_SEEN_CHATS);
        assert!(
            seen(&registry, &jid(0)).is_some(),
            "refreshed entry survives"
        );
        assert!(seen(&registry, &jid(1)).is_none(), "oldest is evicted");
        assert!(seen(&registry, &jid(MAX_SEEN_CHATS)).is_some());
    }
}
