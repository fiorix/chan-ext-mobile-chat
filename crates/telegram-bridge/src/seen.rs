//! Groups the bot is in that are not enabled, so the operator can enable one.
//!
//! In memory and bounded, because anyone can add the bot to a group. Private
//! chats are left out: enrollment is what opens those, and listing them would
//! let strangers push real groups off the list.

use std::collections::HashMap;

/// The least recently seen group makes room for a new one.
const MAX_GROUPS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeenGroup {
    pub title: String,
    /// Unix time.
    pub last_seen: i64,
    tick: u64,
}

#[derive(Debug, Default)]
pub struct SeenGroups {
    groups: HashMap<i64, SeenGroup>,
    tick: u64,
}

impl SeenGroups {
    /// Returns whether the group is new to the list.
    pub fn observe(&mut self, chat_id: i64, title: String, at: i64) -> bool {
        self.tick += 1;
        let seen = SeenGroup {
            title,
            last_seen: at,
            tick: self.tick,
        };
        let new = self.groups.insert(chat_id, seen).is_none();
        if self.groups.len() > MAX_GROUPS
            && let Some(oldest) = self
                .groups
                .iter()
                .min_by_key(|(_, group)| group.tick)
                .map(|(id, _)| *id)
        {
            self.groups.remove(&oldest);
        }
        new
    }

    pub fn remove(&mut self, chat_id: i64) -> Option<SeenGroup> {
        self.groups.remove(&chat_id)
    }

    pub fn iter(&self) -> impl Iterator<Item = (i64, &SeenGroup)> {
        self.groups.iter().map(|(id, group)| (*id, group))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_list_is_bounded_and_keeps_the_most_recent() {
        let mut seen = SeenGroups::default();
        for id in 0..MAX_GROUPS as i64 {
            assert!(seen.observe(-1 - id, "g".into(), 0));
        }
        assert!(!seen.observe(-1, "renamed".into(), 1));
        seen.observe(-9999, "new".into(), 2);
        assert_eq!(seen.iter().count(), MAX_GROUPS);
        assert_eq!(seen.remove(-1).unwrap().title, "renamed");
        assert_eq!(seen.remove(-2), None);
        assert!(seen.remove(-9999).is_some());
    }
}
