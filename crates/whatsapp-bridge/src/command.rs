//! Allowlist decisions: which person a sender jid names, and whether they may
//! drive an agent.
//!
//! Commands are parsed only for an allowlisted sender in a recorded chat;
//! everything else is logged only, so the bridge never announces itself to
//! strangers. The `/agent` grammar itself is [`bridge_core::command`].

use whatsapp_rust::{Jid, Server};

pub use bridge_core::command::{
    AutoReplyGate, COMMAND_FUTURE_SKEW_SECS, Command, REPLY_FUTURE, REPLY_NO_AGENT, REPLY_REBOUND,
    REPLY_SETTINGS, REPLY_STALE, REPLY_UNBOUND, answer_option, command_refusal, parse,
};

use crate::settings::Settings;

/// The person a jid names, with the device stripped. Only the phone-number
/// and LID servers name a person: bot, hosted, broadcast, group, newsletter
/// and every other server resolve to nobody.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Identity {
    /// Digits of an `@s.whatsapp.net` user, E.164 without `+`.
    Phone(String),
    /// User part of an `@lid` jid.
    Lid(String),
}

/// Reduce a jid string to its [`Identity`]. Access decisions hang off this, so
/// it is strict: `Jid` parsing forgives a malformed device by dropping it, and
/// only a jid that renders back byte for byte is the jid it claims to be.
pub(crate) fn identity(jid: &str) -> Option<Identity> {
    let (bare, plus) = match jid.strip_prefix('+') {
        Some(bare) => (bare, true),
        None => (jid, false),
    };
    let parsed: Jid = bare.parse().ok()?;
    if parsed.user.is_empty() || parsed.to_string() != bare {
        return None;
    }
    match parsed.server {
        Server::Pn if parsed.user.bytes().all(|byte| byte.is_ascii_digit()) => {
            Some(Identity::Phone(parsed.user.to_string()))
        }
        Server::Lid if !plus && !parsed.user.contains(':') => {
            Some(Identity::Lid(parsed.user.to_string()))
        }
        _ => None,
    }
}

/// Default-deny allowlist decision for a sender jid. Phone-addressed senders
/// key on the jid's user part in E.164 without `+`; a LID-addressed sender
/// resolves through the recorded `lids` counterparts to the same person.
pub fn sender_allowed(settings: &Settings, sender: &str) -> bool {
    resolve_phone(settings, sender).is_some_and(|phone| settings.allow.contains(&phone))
}

/// The allowlist phone number a sender jid resolves to, on any of the
/// person's linked devices. A jid on a server that does not name a person, a
/// LID with no recorded counterpart, or a LID recorded under two numbers
/// resolves to nothing.
pub fn resolve_phone(settings: &Settings, sender: &str) -> Option<String> {
    match identity(sender)? {
        Identity::Phone(phone) => Some(phone),
        Identity::Lid(_) => {
            let mut owners = settings.lids.iter().filter(|(phone, lid)| {
                !phone.is_empty()
                    && phone.bytes().all(|byte| byte.is_ascii_digit())
                    && jid_eq(lid, sender)
            });
            let (phone, _) = owners.next()?;
            owners.next().is_none().then(|| phone.clone())
        }
    }
}

/// The numbers a bare LID is pinned to. More than one means the table is
/// inconsistent, and the LID resolves to nobody.
pub(crate) fn lid_owners(settings: &Settings, lid: &str) -> Vec<String> {
    let jid = format!("{lid}@lid");
    settings
        .lids
        .iter()
        .filter(|(phone, known)| {
            !phone.is_empty()
                && phone.bytes().all(|byte| byte.is_ascii_digit())
                && jid_eq(known, &jid)
        })
        .map(|(phone, _)| phone.clone())
        .collect()
}

/// The bare LID a number is pinned to. An entry that does not read as a LID
/// comes back as written, so it matches no sender and still counts as a pin.
pub(crate) fn pinned_lid(settings: &Settings, phone: &str) -> Option<String> {
    let stored = settings.lids.get(phone)?;
    Some(match identity(stored) {
        Some(Identity::Lid(lid)) => lid,
        _ => stored.clone(),
    })
}

/// The longest LID user accepted from an operator. Real ones are about 15
/// digits. The library's parser sets no limit of its own, and this stays well
/// inside its 127-byte packed string and the chat registry's jid bound.
const MAX_LID_DIGITS: usize = 32;

/// The canonical `(number, lid jid)` an operator named when trusting a sender,
/// through the same strict parser as the allowlist. The number is E.164 with an
/// optional `+`, and the LID a full `@lid` jid.
pub fn trust_target(lid: &str, number: &str) -> Result<(String, String), &'static str> {
    let digits = number.strip_prefix('+').unwrap_or(number);
    let plausible = (7..=15).contains(&digits.len())
        && !digits.starts_with('0')
        && digits.bytes().all(|byte| byte.is_ascii_digit());
    let phone = match identity(&format!("{digits}@s.whatsapp.net")) {
        Some(Identity::Phone(phone)) if plausible => phone,
        _ => return Err("Enter the full international phone number, digits only."),
    };
    match identity(lid) {
        Some(Identity::Lid(user))
            if user.len() <= MAX_LID_DIGITS && user.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            Ok((phone, format!("{user}@lid")))
        }
        _ => Err("That is not a WhatsApp LID."),
    }
}

/// Whether two jids name the same person, on any device. Jids that do not
/// name a person never compare equal, not even to themselves.
fn jid_eq(a: &str, b: &str) -> bool {
    matches!((identity(a), identity(b)), (Some(a), Some(b)) if a == b)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings_with_allow(phone: &str) -> Settings {
        Settings {
            version: 1,
            chats: Default::default(),
            allow: vec![phone.to_string()],
            lids: Default::default(),
            account: None,
        }
    }

    #[test]
    fn allowlist_is_default_deny_for_phone_addressed_senders() {
        let settings = settings_with_allow("447700900123");
        assert!(sender_allowed(&settings, "447700900123@s.whatsapp.net"));
        assert!(sender_allowed(&settings, "+447700900123@s.whatsapp.net"));
        assert!(!sender_allowed(&settings, "5511987654321@s.whatsapp.net"));
        // An empty allowlist denies everything.
        let settings = settings_with_allow("447700900123");
        let mut empty = settings.clone();
        empty.allow.clear();
        assert!(!sender_allowed(&empty, "447700900123@s.whatsapp.net"));
    }

    #[test]
    fn lid_addressed_senders_resolve_through_recorded_counterparts() {
        let mut settings = settings_with_allow("447700900123");
        assert!(
            !sender_allowed(&settings, "12345678901234@lid"),
            "an unrecorded LID resolves to nobody"
        );
        settings
            .lids
            .insert("447700900123".to_string(), "12345678901234@lid".to_string());
        assert!(sender_allowed(&settings, "12345678901234@lid"));
        assert!(
            sender_allowed(&settings, "12345678901234@lid"),
            "the counterpart resolves to the same person"
        );
        assert!(!sender_allowed(&settings, "99999999999999@lid"));
    }

    #[test]
    fn allowlist_matches_every_linked_device_of_a_person() {
        let mut settings = settings_with_allow("447700900123");
        assert!(sender_allowed(&settings, "447700900123:12@s.whatsapp.net"));
        assert_eq!(
            resolve_phone(&settings, "447700900123:12@s.whatsapp.net").as_deref(),
            Some("447700900123")
        );
        settings
            .lids
            .insert("447700900123".to_string(), "12345678901234@lid".to_string());
        assert!(sender_allowed(&settings, "12345678901234:7@lid"));
        // A counterpart recorded with a device still names the same person.
        settings.lids.insert(
            "447700900123".to_string(),
            "12345678901234:3@lid".to_string(),
        );
        assert!(sender_allowed(&settings, "12345678901234@lid"));
        assert!(sender_allowed(&settings, "12345678901234:7@lid"));
        assert!(!sender_allowed(&settings, "12345678901235:7@lid"));
    }

    #[test]
    fn only_a_phone_number_server_resolves_to_a_phone() {
        let mut settings = settings_with_allow("447700900123");
        settings
            .lids
            .insert("447700900123".to_string(), "12345678901234@lid".to_string());
        for jid in [
            "447700900123@bot",
            "447700900123@hosted",
            "447700900123:1@hosted",
            "447700900123@hosted.lid",
            "12345678901234@hosted.lid",
            "447700900123@broadcast",
            "status@broadcast",
            "447700900123@g.us",
            "447700900123@c.us",
            "447700900123@newsletter",
            "447700900123@msgr",
            "447700900123@interop",
            "447700900123@call",
            "447700900123@evil.example",
            "447700900123",
            "s.whatsapp.net",
            "@s.whatsapp.net",
        ] {
            assert_eq!(resolve_phone(&settings, jid), None, "{jid}");
            assert!(!sender_allowed(&settings, jid), "{jid}");
        }
    }

    #[test]
    fn a_malformed_device_or_user_is_denied() {
        let settings = settings_with_allow("447700900123");
        for jid in [
            "447700900123:evil@s.whatsapp.net",
            "447700900123:@s.whatsapp.net",
            "447700900123:0@s.whatsapp.net",
            "447700900123:1:2@s.whatsapp.net",
            "447700900123.5@s.whatsapp.net",
            "447700900123x@s.whatsapp.net",
            "++447700900123@s.whatsapp.net",
            "+12345678901234@lid",
        ] {
            assert!(!sender_allowed(&settings, jid), "{jid}");
        }
    }

    #[test]
    fn a_trust_target_goes_through_the_strict_parser() {
        let expected = ("447700900123".to_string(), "12345678901234@lid".to_string());
        for (lid, number) in [
            ("12345678901234@lid", "447700900123"),
            ("12345678901234@lid", "+447700900123"),
            ("12345678901234:7@lid", "447700900123"),
        ] {
            assert_eq!(trust_target(lid, number).as_ref(), Ok(&expected), "{lid}");
        }
        for number in [
            "",
            "+",
            "123",
            "0447700900123",
            "44 7700 900123",
            "447700900123@s.whatsapp.net",
            "++447700900123",
            "4477009001234567",
            "44770090012x",
            "\u{0664}47700900123",
        ] {
            assert!(
                trust_target("12345678901234@lid", number).is_err(),
                "{number}"
            );
        }
        for lid in [
            "",
            "12345678901234",
            "12345678901234@s.whatsapp.net",
            "12345678901234@hosted.lid",
            "+12345678901234@lid",
            "abc@lid",
            "12345678901234:x@lid",
            "1234@g.us",
        ] {
            assert!(trust_target(lid, "447700900123").is_err(), "{lid}");
        }
        let longest = format!("{}@lid", "1".repeat(MAX_LID_DIGITS));
        assert!(trust_target(&longest, "447700900123").is_ok());
        let over = format!("{}@lid", "1".repeat(MAX_LID_DIGITS + 1));
        assert!(trust_target(&over, "447700900123").is_err());
    }

    #[test]
    fn a_lid_recorded_under_two_numbers_grants_nothing() {
        let mut settings = settings_with_allow("447700900123");
        settings
            .lids
            .insert("447700900123".to_string(), "12345678901234@lid".to_string());
        settings.lids.insert(
            "5511987654321".to_string(),
            "12345678901234:2@lid".to_string(),
        );
        assert_eq!(resolve_phone(&settings, "12345678901234@lid"), None);
        assert!(!sender_allowed(&settings, "12345678901234@lid"));
    }

    #[test]
    fn a_lid_counterpart_under_a_non_numeric_key_grants_nothing() {
        let mut settings = settings_with_allow("bot-user");
        settings
            .lids
            .insert("bot-user".to_string(), "12345678901234@lid".to_string());
        assert!(!sender_allowed(&settings, "12345678901234@lid"));
    }
}
