//! The closures the hub applied recently, remembered by target for the streams that register
//! after them (D10).
//!
//! A mark folds every closure of its target in two parts that expire on their own. The version
//! part holds the highest policy version and ends at `applied + lookback`. The time part holds the
//! latest `E' + grace`, up to which a stream without a version counts as opened before the
//! closure, and ends at `max(applied, E') + grace`. The version part ends nothing at its expiry
//! and after it; the time part still ends a stream registered at its expiry, like
//! `Closure::applies_to`, which matches up to `E' + grace` inclusively, and ends nothing after it.
//! This holds whether or not the mark was dropped yet.

use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, SystemTime};

use event_stream_domain::{
    CloseWindow, Closure, ClosureTarget, PolicyVersion, PrincipalText, ScopeId, StreamIdentity,
};

/// The most keyed marks (users and sessions together) the hub remembers.
pub(super) const MAX_MARKS: usize = 1024;

/// A user or a session: the key of a mark, ordered for the expiry index.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum MarkKey {
    User(String),
    Session(String),
}

/// What the closures of one target left behind: see the module documentation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RecentMark {
    max_policy_version: PolicyVersion,
    version_until: SystemTime,
    max_match_until: SystemTime,
    time_until: SystemTime,
}

impl RecentMark {
    /// The mark of `closure` applied at `applied`; `None` for a closure without a policy version
    /// (the gap closure), which is never remembered. Every closure the mapping of story 3.1 yields
    /// from an IAM event carries a version, so "no version" means "gap closure" only here; a
    /// closure of another origin without a version would not be remembered either.
    #[must_use]
    pub(super) fn of(closure: &Closure, applied: SystemTime, window: CloseWindow) -> Option<Self> {
        let version = closure.policy_version?;
        let version_until = after(applied, window.lookback);
        // `E'` may lie far after the apply time (a clock error upstream); a mark must not block
        // every new stream without a version for as long. `E'` is clamped to the horizon of the
        // window, `applied + max(lookback, 360 s)`, the same bound the tail applies (D10), so no
        // expiry of the mark lies beyond that horizon plus the grace.
        let effective = closure.effective.min(window.effective_horizon(applied));
        Some(Self {
            max_policy_version: version,
            version_until,
            max_match_until: after(effective, window.grace),
            time_until: after(applied.max(effective), window.grace),
        })
    }

    /// Folds `other` in: the highest version, the latest match edge and the latest of each expiry.
    fn fold(&mut self, other: &Self) {
        self.max_policy_version = self.max_policy_version.max(other.max_policy_version);
        self.version_until = self.version_until.max(other.version_until);
        self.max_match_until = self.max_match_until.max(other.max_match_until);
        self.time_until = self.time_until.max(other.time_until);
    }

    /// When the later of the two parts ends.
    fn expires_at(&self) -> SystemTime {
        self.version_until.max(self.time_until)
    }

    /// True when a stream registered at `opened_at` with `version` was decided before a folded
    /// closure was enforced: its version is below the highest one while that part holds, or it has
    /// no version and opened at or before the latest `E' + grace`, which is also at or before the
    /// expiry of that part (both edges are inclusive, so the two orderings of D10 agree at the
    /// bound).
    fn ends(&self, version: Option<PolicyVersion>, opened_at: SystemTime) -> bool {
        version.map_or_else(
            || opened_at <= self.time_until && opened_at <= self.max_match_until,
            |version| opened_at < self.version_until && version < self.max_policy_version,
        )
    }
}

/// The marks of users and sessions, the slot of the global closures, the floor and the index that
/// orders the keyed marks by expiry.
#[derive(Debug, Default)]
pub(super) struct Marks {
    users: HashMap<String, RecentMark>,
    sessions: HashMap<String, RecentMark>,
    all: Option<RecentMark>,
    floor: Option<RecentMark>,
    by_expiry: BTreeSet<(SystemTime, MarkKey)>,
}

impl Marks {
    /// True when a mark of the stream's subject, `userId` scope or session, the global slot or
    /// the floor ends a stream registered at `opened_at`. Constant work: five lookups.
    #[must_use]
    pub(super) fn ends(
        &self,
        identity: &StreamIdentity,
        user_scope: Option<&ScopeId>,
        opened_at: SystemTime,
    ) -> bool {
        let subject = identity.subject.as_ref().map(PrincipalText::as_str);
        let scope = user_scope.map(ScopeId::as_str);
        let session = identity.session.as_ref().map(PrincipalText::as_str);
        [
            subject.and_then(|key| self.users.get(key)),
            scope.and_then(|key| self.users.get(key)),
            session.and_then(|key| self.sessions.get(key)),
            self.all.as_ref(),
            self.floor.as_ref(),
        ]
        .into_iter()
        .flatten()
        .any(|mark| mark.ends(identity.policy_version, opened_at))
    }

    /// The number of keyed marks held.
    #[must_use]
    pub(super) fn len(&self) -> usize {
        self.users.len().saturating_add(self.sessions.len())
    }

    /// Remembers `mark` of `target` at `now`; true when a mark was evicted into the floor to make
    /// room.
    pub(super) fn remember(
        &mut self,
        target: &ClosureTarget,
        mark: RecentMark,
        now: SystemTime,
    ) -> bool {
        let key = match target {
            ClosureTarget::All => {
                fold_into(&mut self.all, mark);
                return false;
            }
            ClosureTarget::User(user) => MarkKey::User(user.as_str().to_owned()),
            ClosureTarget::Session(session) => MarkKey::Session(session.as_str().to_owned()),
        };
        let evicted = !self.holds(&key) && self.make_room(now);
        self.fold_keyed(key, mark);
        evicted
    }

    fn holds(&self, key: &MarkKey) -> bool {
        match key {
            MarkKey::User(user) => self.users.contains_key(user),
            MarkKey::Session(session) => self.sessions.contains_key(session),
        }
    }

    /// Folds `mark` under `key` and moves the key in the expiry index.
    fn fold_keyed(&mut self, key: MarkKey, mark: RecentMark) {
        let map = match &key {
            MarkKey::User(_) => &mut self.users,
            MarkKey::Session(_) => &mut self.sessions,
        };
        let name = match &key {
            MarkKey::User(name) | MarkKey::Session(name) => name,
        };
        if let Some(held) = map.get_mut(name) {
            self.by_expiry.remove(&(held.expires_at(), key.clone()));
            held.fold(&mark);
            self.by_expiry.insert((held.expires_at(), key));
        } else {
            self.by_expiry.insert((mark.expires_at(), key.clone()));
            map.insert(name.clone(), mark);
        }
    }

    /// Drops the marks whose expiry is before `now`, from the front of the expiry index; when
    /// the maps are still full, evicts the mark that expires first into the floor. True when one
    /// was evicted.
    fn make_room(&mut self, now: SystemTime) -> bool {
        while self.take_expired(now).is_some() {}
        if self.len() < MAX_MARKS {
            return false;
        }
        self.take_first().is_some_and(|mark| {
            fold_into(&mut self.floor, mark);
            true
        })
    }

    /// Removes the first keyed mark when it expired before `now`.
    fn take_expired(&mut self, now: SystemTime) -> Option<RecentMark> {
        if self.first_expired(now) {
            self.take_first()
        } else {
            None
        }
    }

    fn first_expired(&self, now: SystemTime) -> bool {
        self.by_expiry
            .first()
            .is_some_and(|(expires_at, _key)| *expires_at < now)
    }

    /// Removes the keyed mark that expires first and returns it.
    fn take_first(&mut self) -> Option<RecentMark> {
        let (_expires_at, key) = self.by_expiry.pop_first()?;
        match key {
            MarkKey::User(user) => self.users.remove(&user),
            MarkKey::Session(session) => self.sessions.remove(&session),
        }
    }
}

/// `base + by`; `base` itself when the sum is not a time (an expiry that cannot be formed extends
/// nothing, so it never blocks a stream).
fn after(base: SystemTime, by: Duration) -> SystemTime {
    base.checked_add(by).unwrap_or(base)
}

/// Folds `mark` into the slot, or fills it.
fn fold_into(slot: &mut Option<RecentMark>, mark: RecentMark) {
    match slot {
        Some(held) => held.fold(&mark),
        None => *slot = Some(mark),
    }
}

#[cfg(test)]
mod tests;
