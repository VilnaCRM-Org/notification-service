use std::time::{Duration, SystemTime};

use event_stream_domain::{
    CloseWindow, Closure, ClosureTarget, PolicyVersion, PrincipalText, ScopeId, StreamIdentity,
};

use super::{MAX_MARKS, MarkKey, Marks, RecentMark, after};

const GRACE: u64 = 30;
const LOOKBACK: u64 = 600;

fn window() -> CloseWindow {
    CloseWindow::new(Duration::from_secs(GRACE), Duration::from_secs(LOOKBACK))
}

fn at(seconds: u64) -> SystemTime {
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(seconds))
        .unwrap()
}

fn text(value: &str) -> PrincipalText {
    PrincipalText::new(value.to_owned()).unwrap()
}

fn version(value: i64) -> PolicyVersion {
    PolicyVersion::from_i64(value).unwrap()
}

fn closure(target: ClosureTarget, effective: u64, policy_version: Option<i64>) -> Closure {
    Closure::new(target, at(effective), policy_version.map(version))
}

fn user(name: &str) -> ClosureTarget {
    ClosureTarget::User(text(name))
}

fn session(name: &str) -> ClosureTarget {
    ClosureTarget::Session(text(name))
}

/// The mark of a closure of `version` with the effective time `effective`, applied at `applied`.
fn mark(version: i64, effective: u64, applied: u64) -> RecentMark {
    RecentMark::of(
        &closure(ClosureTarget::All, effective, Some(version)),
        at(applied),
        window(),
    )
    .unwrap()
}

fn identity(subject: Option<&str>, session: Option<&str>, version: Option<i64>) -> StreamIdentity {
    StreamIdentity::new(
        subject.map(text),
        session.map(text),
        version.map(self::version),
    )
}

fn scope_id(value: &str) -> ScopeId {
    ScopeId::new(value.to_owned()).unwrap()
}

// ----- RecentMark::of ---------------------------------------------------------------------------

#[test]
fn a_closure_without_a_version_leaves_no_mark() {
    let gap = closure(ClosureTarget::All, 100, None);

    assert_eq!(RecentMark::of(&gap, at(100), window()), None);
}

#[test]
fn the_parts_of_a_mark_expire_at_their_own_instants() {
    let mark = mark(7, 100, 110);

    assert_eq!(mark.max_policy_version, version(7));
    assert_eq!(mark.version_until, at(110 + LOOKBACK));
    assert_eq!(mark.max_match_until, at(100 + GRACE));
    assert_eq!(mark.time_until, at(110 + GRACE));
    assert_eq!(mark.expires_at(), at(110 + LOOKBACK));
}

#[test]
fn an_effective_time_after_the_apply_time_extends_the_time_part() {
    let mark = mark(7, 102, 100);

    assert_eq!(mark.max_match_until, at(102 + GRACE));
    assert_eq!(mark.time_until, at(102 + GRACE));
}

#[test]
fn an_effective_time_far_in_the_future_is_clamped_to_the_lookback() {
    let mark = mark(7, 1_000_000_000, 100);

    assert_eq!(mark.max_match_until, at(100 + LOOKBACK + GRACE));
    assert_eq!(mark.time_until, at(100 + LOOKBACK + GRACE));
    assert_eq!(mark.expires_at(), at(100 + LOOKBACK + GRACE));
}

#[test]
fn an_effective_time_is_clamped_to_the_future_bound_when_the_lookback_is_shorter() {
    let short = CloseWindow::new(Duration::from_secs(GRACE), Duration::from_secs(GRACE));
    let of = |effective: u64| {
        RecentMark::of(
            &closure(ClosureTarget::All, effective, Some(7)),
            at(100),
            short,
        )
        .unwrap()
    };

    assert_eq!(of(100 + 300).max_match_until, at(100 + 300 + GRACE));
    assert_eq!(of(100 + 360).max_match_until, at(100 + 360 + GRACE));
    assert_eq!(of(100 + 361).max_match_until, at(100 + 360 + GRACE));
    assert_eq!(of(100 + 361).time_until, at(100 + 360 + GRACE));
    assert_eq!(of(100 + 361).version_until, at(100 + GRACE));
}

#[test]
fn an_effective_time_at_the_clamp_is_kept() {
    let mark = mark(7, 100 + LOOKBACK, 100);

    assert_eq!(mark.max_match_until, at(100 + LOOKBACK + GRACE));
}

#[test]
fn a_duration_that_overflows_extends_nothing() {
    assert_eq!(after(at(5), Duration::MAX), at(5));
    assert_eq!(after(at(5), Duration::from_secs(1)), at(6));
    let huge = CloseWindow::new(Duration::MAX, Duration::MAX);
    let mark = RecentMark::of(&closure(ClosureTarget::All, 100, Some(1)), at(100), huge).unwrap();

    assert_eq!(mark.version_until, at(100));
    assert_eq!(mark.time_until, at(100));
}

// ----- RecentMark::ends -------------------------------------------------------------------------

#[test]
fn the_version_part_ends_only_a_lower_version_while_it_holds() {
    let mark = mark(7, 100, 100);
    let ends = |v: i64, now: u64| mark.ends(Some(version(v)), at(now));

    assert!(ends(6, 101));
    assert!(!ends(7, 101));
    assert!(!ends(8, 101));
    assert!(ends(6, 100 + LOOKBACK - 1));
    assert!(!ends(6, 100 + LOOKBACK));
    assert!(!ends(6, 100 + LOOKBACK + 1));
}

#[test]
fn the_version_part_ignores_the_time_part() {
    let mark = mark(7, 100, 100);

    assert!(mark.ends(Some(version(6)), at(100 + GRACE + 1)));
    assert!(!mark.ends(Some(version(7)), at(50)));
}

#[test]
fn the_time_part_ends_a_stream_without_a_version_up_to_its_edge() {
    let mark = mark(7, 100, 100);
    let ends = |now: u64| mark.ends(None, at(now));

    assert!(ends(0));
    assert!(ends(100 + GRACE - 1));
    assert!(ends(100 + GRACE));
    assert!(!ends(100 + GRACE + 1));
}

#[test]
fn the_time_part_matches_up_to_the_effective_time_plus_grace_not_to_the_apply_time() {
    let mark = mark(7, 50, 100);
    let ends = |now: u64| mark.ends(None, at(now));

    assert!(ends(50 + GRACE));
    assert!(!ends(50 + GRACE + 1));
    assert!(!ends(100 + GRACE));
}

// ----- RecentMark::fold -------------------------------------------------------------------------

#[test]
fn folding_keeps_the_highest_version_and_the_latest_of_each_edge() {
    let mut held = mark(7, 100, 100);
    held.fold(&mark(5, 120, 90));
    assert_eq!(held.max_policy_version, version(7));
    assert_eq!(held.version_until, at(100 + LOOKBACK));
    assert_eq!(held.max_match_until, at(120 + GRACE));
    assert_eq!(held.time_until, at(120 + GRACE));

    held.fold(&mark(9, 80, 200));
    assert_eq!(held.max_policy_version, version(9));
    assert_eq!(held.version_until, at(200 + LOOKBACK));
    assert_eq!(held.max_match_until, at(120 + GRACE));
    assert_eq!(held.time_until, at(200 + GRACE));
}

// ----- Marks::ends ------------------------------------------------------------------------------

fn marks_with(target: &ClosureTarget) -> Marks {
    let mut marks = Marks::default();
    marks.remember(target, mark(7, 100, 100), at(100));
    marks
}

#[test]
fn a_mark_of_a_user_ends_the_streams_of_its_subject_and_of_its_scope() {
    let marks = marks_with(&user("u1"));
    let old = identity(None, None, Some(1));

    assert!(marks.ends(&identity(Some("u1"), None, Some(1)), None, at(101)));
    assert!(marks.ends(&old, Some(&scope_id("u1")), at(101)));
    assert!(!marks.ends(&old, None, at(101)));
    assert!(!marks.ends(
        &identity(Some("u2"), None, Some(1)),
        Some(&scope_id("u2")),
        at(101)
    ));
}

#[test]
fn a_mark_of_a_session_ends_only_the_streams_of_that_session() {
    let marks = marks_with(&session("s1"));

    assert!(marks.ends(&identity(None, Some("s1"), Some(1)), None, at(101)));
    assert!(!marks.ends(&identity(None, Some("s2"), Some(1)), None, at(101)));
    assert!(!marks.ends(&identity(Some("s1"), None, Some(1)), None, at(101)));
    assert!(!marks.ends(&identity(None, None, Some(1)), None, at(101)));
}

#[test]
fn a_user_mark_does_not_end_a_session_of_the_same_text() {
    let marks = marks_with(&user("x"));

    assert!(!marks.ends(&identity(None, Some("x"), Some(1)), None, at(101)));
}

#[test]
fn the_global_slot_ends_every_stream_the_rule_reaches() {
    let marks = marks_with(&ClosureTarget::All);

    assert!(marks.ends(&StreamIdentity::unknown(), None, at(101)));
    assert!(marks.ends(&identity(Some("u"), Some("s"), Some(1)), None, at(101)));
    assert!(!marks.ends(&identity(Some("u"), Some("s"), Some(7)), None, at(101)));
}

#[test]
fn nothing_ends_a_stream_when_no_mark_exists() {
    assert!(!Marks::default().ends(&StreamIdentity::unknown(), None, at(0)));
}

// ----- Marks::remember --------------------------------------------------------------------------

#[test]
fn a_global_closure_goes_to_the_slot_and_counts_no_key() {
    let mut marks = Marks::default();

    let evicted = marks.remember(&ClosureTarget::All, mark(7, 100, 100), at(100));
    let again = marks.remember(&ClosureTarget::All, mark(9, 100, 100), at(100));

    assert!(!evicted && !again);
    assert_eq!(marks.len(), 0);
    assert_eq!(marks.all.unwrap().max_policy_version, version(9));
    assert!(marks.by_expiry.is_empty());
}

#[test]
fn a_second_closure_of_a_target_folds_and_moves_its_key_in_the_expiry_index() {
    let mut marks = Marks::default();
    marks.remember(&user("u"), mark(7, 100, 100), at(100));

    marks.remember(&user("u"), mark(8, 100, 300), at(300));

    assert_eq!(marks.len(), 1);
    assert_eq!(marks.users["u"].max_policy_version, version(8));
    assert_eq!(
        marks.by_expiry.iter().cloned().collect::<Vec<_>>(),
        vec![(at(300 + LOOKBACK), MarkKey::User("u".to_owned()))]
    );
}

#[test]
fn users_and_sessions_count_together_and_are_indexed_by_kind() {
    let mut marks = Marks::default();
    marks.remember(&user("a"), mark(7, 100, 100), at(100));
    marks.remember(&session("a"), mark(7, 100, 100), at(100));

    assert_eq!(marks.len(), 2);
    assert_eq!(marks.by_expiry.len(), 2);
}

fn full(marks: &mut Marks, applied: u64, now: u64) {
    for index in 0..MAX_MARKS {
        let target = if index % 2 == 0 {
            user(&format!("u{index}"))
        } else {
            session(&format!("s{index}"))
        };
        let evicted = marks.remember(
            &target,
            mark(
                7,
                applied,
                applied.saturating_add(u64::try_from(index).unwrap()),
            ),
            at(now),
        );
        assert!(!evicted);
    }
    assert_eq!(marks.len(), MAX_MARKS);
}

#[test]
fn a_mark_beyond_the_cap_evicts_the_first_to_expire_into_the_floor() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);

    let evicted = marks.remember(&user("extra"), mark(7, 100, 5_000), at(100));

    assert!(evicted);
    assert_eq!(marks.len(), MAX_MARKS);
    assert!(!marks.users.contains_key("u0"));
    assert!(marks.users.contains_key("extra"));
    assert_eq!(marks.by_expiry.len(), MAX_MARKS);
    // The evicted target still ends a stream of a lower version, through the floor.
    assert!(marks.ends(&identity(Some("u0"), None, Some(1)), None, at(101)));
    assert!(marks.ends(&identity(Some("anyone"), None, Some(1)), None, at(101)));
    assert!(!marks.ends(&identity(Some("anyone"), None, Some(7)), None, at(101)));
}

#[test]
fn a_closure_of_a_held_target_at_the_cap_evicts_nothing() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);

    let evicted = marks.remember(&user("u0"), mark(9, 100, 100), at(100));

    assert!(!evicted);
    assert!(marks.floor.is_none());
    assert_eq!(marks.users["u0"].max_policy_version, version(9));
}

#[test]
fn expired_marks_are_dropped_before_anything_is_evicted() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);
    let now = 100 + LOOKBACK + u64::try_from(MAX_MARKS).unwrap() + 10;

    let evicted = marks.remember(&user("extra"), mark(7, now, now), at(now));

    assert!(!evicted);
    assert!(marks.floor.is_none());
    assert_eq!(marks.len(), 1);
    assert_eq!(marks.by_expiry.len(), 1);
}

#[test]
fn every_expired_mark_is_dropped_and_the_unexpired_ones_stay() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);
    // The first ten marks expire at 100 + LOOKBACK + 0..9; the 11th at + 10, exactly now.
    let now = 100 + LOOKBACK + 10;

    let evicted = marks.remember(&user("extra"), mark(7, now, now), at(now));

    assert!(!evicted);
    assert!(marks.floor.is_none());
    assert_eq!(marks.len(), MAX_MARKS - 10 + 1);
    assert_eq!(marks.by_expiry.len(), marks.len());
}

#[test]
fn a_mark_that_expires_exactly_now_is_not_dropped_as_expired() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);
    let now = 100 + LOOKBACK;

    let evicted = marks.remember(&user("extra"), mark(7, now, now), at(now));

    assert!(evicted);
    assert!(marks.floor.is_some());
}

#[test]
fn a_mark_that_expired_before_now_is_dropped() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);
    let now = 100 + LOOKBACK + 1;

    let evicted = marks.remember(&user("extra"), mark(7, now, now), at(now));

    assert!(!evicted);
    assert!(marks.floor.is_none());
}

#[test]
fn a_mark_that_expires_after_now_is_not_dropped_as_expired() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);
    let now = 100 + LOOKBACK - 1;

    let evicted = marks.remember(&user("extra"), mark(7, now, now), at(now));

    assert!(evicted);
    assert!(marks.floor.is_some());
}

#[test]
fn eviction_folds_into_an_existing_floor() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);
    marks.remember(&user("e1"), mark(7, 100, 5_000), at(100));
    marks.remember(&user("e2"), mark(9, 100, 5_001), at(100));

    assert_eq!(marks.floor.unwrap().max_policy_version, version(7));
    assert_eq!(marks.len(), MAX_MARKS);
}

#[test]
fn an_expired_part_of_the_floor_the_slot_or_a_mark_ends_nothing() {
    let mut marks = Marks::default();
    full(&mut marks, 100, 100);
    marks.remember(&user("extra"), mark(7, 100, 5_000), at(100));
    marks.remember(&ClosureTarget::All, mark(7, 100, 100), at(100));
    let late = at(5_000 + LOOKBACK + 1);

    assert!(!marks.ends(&identity(Some("u2"), None, Some(1)), None, late));
    assert!(!marks.ends(&identity(Some("nobody"), None, Some(1)), None, late));
}
