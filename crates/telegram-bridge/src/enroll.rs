//! One-time enrollment codes.
//!
//! A code travels in a `t.me` link to the person being enrolled, and whoever
//! sends it to the bot first gets in. So there is one at a time, it lives in
//! memory only, and it works once and briefly.

use sha2::{Digest, Sha256};

/// How long a code works.
pub const CODE_LIFETIME_SECS: i64 = 600;

/// 192 bits, which as hex fits the 64 characters a `start` parameter allows.
const CODE_BYTES: usize = 24;

struct Pending {
    /// Hashed so a comparison's timing says nothing about the code.
    digest: [u8; 32],
    issued: i64,
}

#[derive(Default)]
pub struct Enrollment(Option<Pending>);

impl Enrollment {
    /// Issue a code, which replaces any earlier one.
    pub fn issue(&mut self, now: i64) -> anyhow::Result<String> {
        // First, so that a failure does not leave the old code working.
        self.0 = None;
        let mut bytes = [0; CODE_BYTES];
        getrandom::fill(&mut bytes)
            .map_err(|error| anyhow::anyhow!("No randomness for an enrollment code: {error}"))?;
        let code: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
        self.0 = Some(Pending {
            digest: digest(&code),
            issued: now,
        });
        Ok(code)
    }

    /// Returns whether there was a code to cancel.
    pub fn cancel(&mut self) -> bool {
        self.0.take().is_some()
    }

    /// Use up the code. True once, for the current code within its lifetime.
    /// Wrong guesses leave it alone, or anyone could cancel an enrollment.
    pub fn claim(&mut self, code: &str, now: i64) -> bool {
        let Some(pending) = &self.0 else {
            return false;
        };
        // A clock set back makes the age meaningless, which ends the code too.
        let live = (0..CODE_LIFETIME_SECS).contains(&now.saturating_sub(pending.issued));
        let matches = digest(code) == pending.digest;
        if matches || !live {
            self.0 = None;
        }
        matches && live
    }
}

fn digest(code: &str) -> [u8; 32] {
    Sha256::digest(code.as_bytes()).into()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_code_works_once() {
        let mut enrollment = Enrollment::default();
        assert!(!enrollment.claim("", 0));
        let code = enrollment.issue(1000).unwrap();
        assert_eq!(code.len(), 48);
        assert!(!enrollment.claim("", 1000));
        assert!(!enrollment.claim(&code[1..], 1000));
        assert!(enrollment.claim(&code, 1000), "a wrong guess costs nothing");
        assert!(!enrollment.claim(&code, 1000));
    }

    #[test]
    fn a_code_expires() {
        let mut enrollment = Enrollment::default();
        let code = enrollment.issue(1000).unwrap();
        assert!(enrollment.claim(&code, 1599));
        let code = enrollment.issue(1000).unwrap();
        assert!(!enrollment.claim(&code, 1600));
        assert!(!enrollment.claim(&code, 1000), "expiry is final");
        let code = enrollment.issue(1000).unwrap();
        assert!(!enrollment.claim(&code, 999), "clock set back");
    }

    #[test]
    fn a_new_code_replaces_the_old_and_cancel_ends_it() {
        let mut enrollment = Enrollment::default();
        let old = enrollment.issue(0).unwrap();
        let new = enrollment.issue(0).unwrap();
        assert_ne!(old, new);
        assert!(!enrollment.claim(&old, 0));
        assert!(enrollment.cancel());
        assert!(!enrollment.cancel());
        assert!(!enrollment.claim(&new, 0));
    }
}
