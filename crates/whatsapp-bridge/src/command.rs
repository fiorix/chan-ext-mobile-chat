//! The `/agent` command grammar, allowlist decisions, and auto-reply debounce.
//!
//! Commands are parsed only for an allowlisted sender in a recorded chat;
//! everything else is logged only, so the bridge never announces itself to
//! strangers. Auto-replies are debounced to one per chat per 60 seconds so a
//! loop cannot form.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use whatsapp_rust::{Jid, Server};

use crate::settings::Settings;

/// One parsed `/agent` invocation. Argument-bearing input parses as
/// [`Command::Answer`]; whether it is an answer or a prompt depends on
/// whether a question is pending, which only the caller knows — see
/// [`resolve`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// `/agent` or `/agent status`: report the bound conversation's state.
    Status,
    /// `/agent <prompt>`: send `text` to the bound conversation.
    Prompt { text: String },
    /// `/agent <answer>` where a bare integer selects an option by position.
    Answer { text: String },
    /// `/agent cancel`: cancel the oldest pending question.
    Cancel,
}

/// Debounce window for auto-replies, one per chat.
pub const AUTO_REPLY_DEBOUNCE_SECS: u64 = 60;

/// Auto-reply for an unbound chat (debounced).
pub const REPLY_UNBOUND: &str = "This chat is not bound to a Mobile Chat conversation.";

/// Auto-reply when the bound conversation has no running agent (debounced).
pub const REPLY_NO_AGENT: &str = "No agent is running for this conversation.";

/// Auto-reply for a command older than `command_max_age_secs` (debounced).
pub const REPLY_STALE: &str =
    "That command is too old to run, so it was ignored. Send it again if you still want it.";

/// Auto-reply for a command stamped ahead of this host's clock (debounced).
pub const REPLY_FUTURE: &str = "That command's timestamp is ahead of this computer's clock, so it was ignored. Check the clock and send it again.";

/// How far ahead of this host's clock a command may be stamped. Absorbs clock
/// skew; anything further ahead has no trustworthy age and is refused.
pub const COMMAND_FUTURE_SKEW_SECS: i64 = 60;

const PREFIX: &str = "/agent";

/// Parse a message body. The prefix match is case-insensitive on `/agent`,
/// requires it at the start (leading whitespace is tolerated), and a mere
/// mention mid-sentence does not match. Argument-bearing input is returned as
/// [`Command::Answer`]; [`resolve`] reclassifies it as a prompt when no
/// question is pending. Returns `None` for non-commands.
pub fn parse(body: &str) -> Option<Command> {
    let body = body.trim_start();
    let head = body.get(..PREFIX.len())?;
    if !head.eq_ignore_ascii_case(PREFIX) {
        return None;
    }
    let rest = &body[PREFIX.len()..];
    if !rest.is_empty() && !rest.starts_with(char::is_whitespace) {
        return None;
    }
    let arg = rest.trim();
    match arg.to_ascii_lowercase().as_str() {
        "" | "status" => Some(Command::Status),
        "cancel" => Some(Command::Cancel),
        _ => Some(Command::Answer {
            text: arg.to_string(),
        }),
    }
}

/// Answer routing, decided by whether a question is pending: with one
/// pending, argument text answers it (a bare integer selects the option by
/// position, anything else is free text — see [`answer_option`]); with none,
/// the same text is a prompt for the bound conversation.
pub fn resolve(command: Command, question_pending: bool) -> Command {
    match (command, question_pending) {
        (Command::Answer { text }, false) => Command::Prompt { text },
        (command, _) => command,
    }
}

/// A bare 1-based integer selects the pending question's option by position;
/// anything else is a free-text answer.
pub fn answer_option(text: &str) -> Option<usize> {
    let n: usize = text.parse().ok()?;
    (n > 0).then_some(n)
}

/// The auto-reply refusing a command stamped `sent_unix` at `now_unix`, or
/// `None` when it is fresh enough to run.
pub fn command_refusal(sent_unix: i64, now_unix: i64, max_age_secs: u64) -> Option<&'static str> {
    let age = now_unix.saturating_sub(sent_unix);
    if age < -COMMAND_FUTURE_SKEW_SECS {
        Some(REPLY_FUTURE)
    } else if age > i64::try_from(max_age_secs).unwrap_or(i64::MAX) {
        Some(REPLY_STALE)
    } else {
        None
    }
}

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

/// One auto-reply per chat per [`AUTO_REPLY_DEBOUNCE_SECS`], so a reply loop
/// between the bridge and an agent cannot form. The routing agent calls
/// [`AutoReplyGate::may_send`] before sending an auto-reply.
#[derive(Debug, Default)]
pub struct AutoReplyGate {
    last: HashMap<String, Instant>,
}

impl AutoReplyGate {
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether an auto-reply may be sent to `chat` at `now`; on `true` the
    /// debounce window restarts.
    pub fn may_send(&mut self, chat: &str, now: Instant) -> bool {
        let allowed = self.last.get(chat).is_none_or(|last| {
            now.duration_since(*last) >= Duration::from_secs(AUTO_REPLY_DEBOUNCE_SECS)
        });
        if allowed {
            self.last.insert(chat.to_string(), now);
        }
        allowed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_argument_and_status_are_status() {
        assert_eq!(parse("/agent"), Some(Command::Status));
        assert_eq!(parse("/agent status"), Some(Command::Status));
        assert_eq!(parse("/agent STATUS"), Some(Command::Status));
    }

    #[test]
    fn cancel_is_case_insensitive() {
        assert_eq!(parse("/agent cancel"), Some(Command::Cancel));
        assert_eq!(parse("/AGENT Cancel"), Some(Command::Cancel));
        assert_eq!(
            parse("  \t/Agent   CANCEL  "),
            Some(Command::Cancel),
            "leading whitespace and mixed case are tolerated"
        );
    }

    #[test]
    fn arguments_parse_as_answers_pending_resolves_them() {
        let answer = parse("/agent 1").unwrap();
        assert_eq!(answer, Command::Answer { text: "1".into() });
        assert_eq!(
            resolve(answer.clone(), true),
            Command::Answer { text: "1".into() },
            "with a question pending, 1 is an answer"
        );
        assert_eq!(
            resolve(answer, false),
            Command::Prompt { text: "1".into() },
            "without a pending question, 1 is a prompt"
        );
        assert_eq!(
            resolve(parse("/agent fix the build").unwrap(), true),
            Command::Answer {
                text: "fix the build".into()
            }
        );
    }

    #[test]
    fn a_mention_mid_sentence_does_not_match() {
        assert_eq!(parse("can you /agent do this"), None);
        assert_eq!(parse("hey /agent"), None);
        assert_eq!(
            parse("/agents hello"),
            None,
            "a longer word is not the prefix"
        );
        assert_eq!(parse("/agency"), None);
    }

    #[test]
    fn answer_options_are_1_based_integers_only() {
        assert_eq!(answer_option("1"), Some(1));
        assert_eq!(answer_option("12"), Some(12));
        assert_eq!(answer_option("one"), None);
        assert_eq!(answer_option("0"), None);
        assert_eq!(answer_option("-1"), None);
        assert_eq!(answer_option("1.5"), None);
    }

    fn settings_with_allow(phone: &str) -> Settings {
        Settings {
            version: 1,
            chats: Default::default(),
            allow: vec![phone.to_string()],
            lids: Default::default(),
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

    #[test]
    fn command_age_bounds_cover_old_fresh_and_future_stamps() {
        let now = 1_757_248_500;
        assert_eq!(command_refusal(now, now, 300), None);
        assert_eq!(command_refusal(now - 300, now, 300), None, "inclusive");
        assert_eq!(command_refusal(now - 301, now, 300), Some(REPLY_STALE));
        assert_eq!(command_refusal(0, now, 300), Some(REPLY_STALE));
        assert_eq!(command_refusal(i64::MIN, now, 300), Some(REPLY_STALE));
        assert_eq!(
            command_refusal(now + COMMAND_FUTURE_SKEW_SECS, now, 300),
            None,
            "small clock skew is tolerated"
        );
        assert_eq!(
            command_refusal(now + COMMAND_FUTURE_SKEW_SECS + 1, now, 300),
            Some(REPLY_FUTURE)
        );
        assert_eq!(command_refusal(i64::MAX, now, 300), Some(REPLY_FUTURE));
        assert_eq!(command_refusal(now - 1000, now, u64::MAX), None);
        assert!(!REPLY_FUTURE.contains("old"));
    }

    #[test]
    fn auto_reply_debounce_is_one_per_chat_per_window() {
        let mut gate = AutoReplyGate::new();
        let t0 = Instant::now();
        assert!(gate.may_send("chat-a", t0));
        assert!(
            !gate.may_send("chat-a", t0 + Duration::from_secs(59)),
            "within the window the reply is suppressed"
        );
        assert!(gate.may_send("chat-a", t0 + Duration::from_secs(60)));
        // The debounce is per chat, not global.
        assert!(gate.may_send("chat-b", t0 + Duration::from_secs(60)));
        assert!(!gate.may_send("chat-b", t0 + Duration::from_secs(61)));
    }
}
