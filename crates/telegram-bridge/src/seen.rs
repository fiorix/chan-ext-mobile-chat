//! Groups the bot is in that are not enabled, so the operator can enable one.
//!
//! In memory and bounded, because anyone can add the bot to a group. Private
//! chats are left out: enrollment is what opens those, and listing them would
//! let strangers push real groups off the list.

use std::collections::HashMap;

/// The least recently seen group makes room for a new one, one where no allowed
/// user was active first.
const MAX_GROUPS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SeenGroup {
    pub title: String,
    /// Unix time.
    pub last_seen: i64,
    /// The latest allowed user who was active there. A group without one may
    /// be anybody's.
    pub allowed_user: Option<i64>,
    tick: u64,
}

#[derive(Debug, Default)]
pub struct SeenGroups {
    groups: HashMap<i64, SeenGroup>,
    tick: u64,
}

impl SeenGroups {
    /// Returns whether the group, or that an allowed user is there, is new.
    pub fn observe(
        &mut self,
        chat_id: i64,
        title: String,
        at: i64,
        allowed_user: Option<i64>,
    ) -> bool {
        self.tick += 1;
        let known = self.groups.get(&chat_id);
        let allowed_user = allowed_user.or(known.and_then(|group| group.allowed_user));
        let seen = SeenGroup {
            title,
            last_seen: at,
            allowed_user,
            tick: self.tick,
        };
        let before = self.groups.insert(chat_id, seen);
        let new = before.is_none_or(|before| before.allowed_user != allowed_user);
        if self.groups.len() > MAX_GROUPS
            && let Some(oldest) = self
                .groups
                .iter()
                .min_by_key(|(_, group)| (group.allowed_user.is_some(), group.tick))
                .map(|(id, _)| *id)
        {
            self.groups.remove(&oldest);
        }
        new
    }

    /// Whether a group is worth the operator's trust does not outlast the user
    /// who vouched for it.
    pub fn forget_user(&mut self, user_id: i64) {
        for group in self.groups.values_mut() {
            group.allowed_user = group.allowed_user.filter(|id| *id != user_id);
        }
    }

    pub fn get(&self, chat_id: i64) -> Option<&SeenGroup> {
        self.groups.get(&chat_id)
    }

    pub fn remove(&mut self, chat_id: i64) {
        self.groups.remove(&chat_id);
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
            assert!(seen.observe(-1 - id, "g".into(), 0, None));
        }
        assert!(!seen.observe(-1, "renamed".into(), 1, None));
        seen.observe(-9999, "new".into(), 2, None);
        assert_eq!(seen.iter().count(), MAX_GROUPS);
        assert_eq!(seen.get(-1).unwrap().title, "renamed");
        assert_eq!(seen.get(-2), None);
        assert!(seen.get(-9999).is_some());
    }

    #[test]
    fn strangers_groups_cannot_push_out_an_allowed_users() {
        let mut seen = SeenGroups::default();
        seen.observe(-1, "ours".into(), 0, Some(5));
        seen.observe(-1, "ours".into(), 0, None);
        for id in 0..2 * MAX_GROUPS as i64 {
            seen.observe(-10 - id, "g".into(), 0, None);
        }
        assert_eq!(seen.get(-1).unwrap().allowed_user, Some(5));
        seen.forget_user(6);
        assert_eq!(seen.get(-1).unwrap().allowed_user, Some(5));
        seen.forget_user(5);
        assert_eq!(seen.get(-1).unwrap().allowed_user, None);
    }
}
