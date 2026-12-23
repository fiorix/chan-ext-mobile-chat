//! The `/agent` command grammar, command age, and auto-reply debounce.
//!
//! A transport parses commands only for a sender it allows; everything else is
//! logged only, so a bridge never announces itself to strangers. Auto-replies
//! are debounced to one per chat per 60 seconds so a loop cannot form.

use std::collections::HashMap;
use std::time::{Duration, Instant};

/// One parsed `/agent` invocation. Argument-bearing input parses as
/// [`Command::Answer`]; whether it is an answer or a prompt depends on
/// whether a question is pending, which only the caller knows; see
/// [`resolve`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// `/agent` or `/agent status`: report the bound conversation's state.
    Status,
    /// `/agent <prompt>`: send `text` to the bound conversation.
    Prompt { text: String },
    /// `/agent <answer>` where a bare integer selects an option by position.
    Answer { text: String },
    /// `/agent cancel`: cancel a pending question; [`crate::answer`] decides
    /// which.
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
/// position, anything else is free text; see [`answer_option`]); with none,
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
