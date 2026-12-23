//! One-time enrollment codes.
//!
//! A code travels in a `t.me` link to the person being enrolled, and whoever
//! sends it to the bot first gets in. So there is one at a time, it lives in
//! memory only, it works once and briefly, and it stops working as soon as it
//! turns up anywhere else.

use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

/// How long a code works.
pub const CODE_LIFETIME_SECS: i64 = 600;

/// 192 bits, which as hex fits the 64 characters a `start` parameter allows.
const CODE_BYTES: usize = 24;
const CODE_CHARS: usize = CODE_BYTES * 2;

struct Pending {
    /// Hashed so a comparison's timing says nothing about the code.
    digest: [u8; 32],
    issued: Now,
}

/// The time by both clocks. The wall clock can be set back and the other one
/// may stand still while the computer sleeps, so a code has to be fresh by
/// each.
#[derive(Debug, Clone, Copy)]
pub struct Now {
    pub unix: i64,
    pub monotonic: Instant,
}

#[derive(Default)]
pub struct Enrollment(Option<Pending>);

impl Enrollment {
    /// Issue a code, which replaces any earlier one.
    pub fn issue(&mut self, now: Now) -> anyhow::Result<String> {
        // First, so that a failure does not leave the old code working.
        self.0 = None;
        let mut bytes = [0; CODE_BYTES];
        getrandom::fill(&mut bytes)
            .map_err(|error| anyhow::anyhow!("No randomness for an enrollment code: {error}"))?;
        let code: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        self.0 = Some(Pending {
            digest: digest(code.as_bytes()),
            issued: now,
        });
        Ok(code)
    }

    /// Returns whether there was a code to cancel.
    pub fn cancel(&mut self) -> bool {
        self.0.take().is_some()
    }

    /// Find the current code anywhere in `text` and use it up. `None` if it is
    /// not there or past its lifetime. Wrong guesses leave it alone, or anyone
    /// could cancel an enrollment.
    pub fn take<'a>(&mut self, text: &'a str, now: Now) -> Option<&'a str> {
        let pending = self.0.as_ref()?;
        let lifetime = Duration::from_secs(CODE_LIFETIME_SECS as u64);
        // A clock set back makes the age meaningless, which ends the code too.
        let live = (0..CODE_LIFETIME_SECS).contains(&now.unix.saturating_sub(pending.issued.unix))
            && now
                .monotonic
                .saturating_duration_since(pending.issued.monotonic)
                < lifetime;
        if !live {
            self.0 = None;
            return None;
        }
        let start = text.as_bytes().windows(CODE_CHARS).position(|window| {
            window.iter().all(u8::is_ascii_hexdigit) && digest(window) == pending.digest
        })?;
        self.0 = None;
        text.get(start..start + CODE_CHARS)
    }
}

fn digest(code: &[u8]) -> [u8; 32] {
    Sha256::digest(code).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(unix: i64) -> Now {
        thread_local!(static START: Instant = Instant::now());
        Now {
            unix,
            monotonic: START.with(|start| *start),
        }
    }

    #[test]
    fn a_code_works_once() {
        let mut enrollment = Enrollment::default();
        assert_eq!(enrollment.take("", at(0)), None);
        let code = enrollment.issue(at(1000)).unwrap();
        assert_eq!(code.len(), CODE_CHARS);
        for wrong in ["", &code[1..], &"0".repeat(48), "\u{e9}\u{20ac}"] {
            assert_eq!(enrollment.take(wrong, at(1000)), None);
        }
        let found = enrollment.take(&code, at(1000));
        assert_eq!(found, Some(code.as_str()), "a wrong guess costs nothing");
        assert_eq!(enrollment.take(&code, at(1000)), None);
    }

    #[test]
    fn a_code_is_found_inside_other_text() {
        let mut enrollment = Enrollment::default();
        for (before, after) in [("https://t.me/b?start=", ""), ("\u{e9}ab", "cd \u{20ac}")] {
            let code = enrollment.issue(at(0)).unwrap();
            let text = format!("{before}{code}{after}");
            assert_eq!(enrollment.take(&text, at(0)), Some(code.as_str()));
            assert!(!enrollment.cancel());
        }
    }

    #[test]
    fn a_code_expires_by_either_clock() {
        let mut enrollment = Enrollment::default();
        let code = enrollment.issue(at(1000)).unwrap();
        assert!(enrollment.take(&code, at(1599)).is_some());
        let code = enrollment.issue(at(1000)).unwrap();
        assert!(enrollment.take(&code, at(1600)).is_none());
        assert!(
            enrollment.take(&code, at(1000)).is_none(),
            "expiry is final"
        );
        let code = enrollment.issue(at(1000)).unwrap();
        assert!(enrollment.take(&code, at(999)).is_none(), "clock set back");
        let code = enrollment.issue(at(1000)).unwrap();
        let later = Now {
            monotonic: at(0).monotonic + Duration::from_secs(600),
            ..at(1000)
        };
        assert!(enrollment.take(&code, later).is_none(), "clock held back");
    }

    #[test]
    fn a_new_code_replaces_the_old_and_cancel_ends_it() {
        let mut enrollment = Enrollment::default();
        let old = enrollment.issue(at(0)).unwrap();
        let new = enrollment.issue(at(0)).unwrap();
        assert_ne!(old, new);
        assert!(enrollment.take(&old, at(0)).is_none());
        assert!(enrollment.cancel());
        assert!(!enrollment.cancel());
        assert!(enrollment.take(&new, at(0)).is_none());
    }
}
