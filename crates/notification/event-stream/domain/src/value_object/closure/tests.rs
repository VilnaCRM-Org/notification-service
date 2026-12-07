use std::time::{Duration, SystemTime};

use proptest::prelude::any;
use rstest::rstest;

use super::{Closure, ClosureTarget};
use crate::value_object::close_window::CloseWindow;
use crate::value_object::policy_version::PolicyVersion;
use crate::value_object::principal_text::PrincipalText;
use crate::value_object::scope::Scope;
use crate::value_object::scope_id::ScopeId;
use crate::value_object::stream_identity::StreamIdentity;

const GRACE: Duration = Duration::from_secs(30);

fn window() -> CloseWindow {
    CloseWindow::new(GRACE, Duration::from_mins(15))
}

fn text(value: &str) -> PrincipalText {
    PrincipalText::new(value.to_owned()).unwrap()
}

fn version(value: i64) -> PolicyVersion {
    PolicyVersion::from_i64(value).unwrap()
}

fn at(seconds: u64) -> SystemTime {
    plus(SystemTime::UNIX_EPOCH, Duration::from_secs(seconds))
}

fn plus(base: SystemTime, by: Duration) -> SystemTime {
    base.checked_add(by).unwrap()
}

fn minus(base: SystemTime, by: Duration) -> SystemTime {
    base.checked_sub(by).unwrap()
}

fn identity(
    subject: Option<&str>,
    session: Option<&str>,
    policy_version: Option<i64>,
) -> StreamIdentity {
    StreamIdentity::new(
        subject.map(text),
        session.map(text),
        policy_version.map(version),
    )
}

fn closure(target: ClosureTarget, effective: u64, policy_version: Option<i64>) -> Closure {
    Closure::new(target, at(effective), policy_version.map(version))
}

fn scope(value: &str) -> ScopeId {
    ScopeId::new(value.to_owned()).unwrap()
}

#[test]
fn a_session_closure_matches_only_an_equal_session() {
    let closure = closure(ClosureTarget::Session(text("s1")), 100, None);
    let opened = at(100);
    let matches = |identity: &StreamIdentity| {
        closure.applies_to(identity, &Scope::default(), opened, window())
    };
    assert!(matches(&identity(None, Some("s1"), None)));
    assert!(matches(&identity(Some("u1"), Some("s1"), None)));
    assert!(!matches(&identity(None, Some("s2"), None)));
    assert!(!matches(&identity(None, Some("S1"), None)));
    assert!(!matches(&identity(Some("s1"), None, None)));
    assert!(!matches(&StreamIdentity::unknown()));
}

#[test]
fn a_user_closure_matches_an_equal_subject_or_an_equal_user_scope() {
    let closure = closure(ClosureTarget::User(text("u1")), 100, None);
    let opened = at(100);
    let matches = |identity: &StreamIdentity, user: Option<&ScopeId>| {
        let scope = Scope::new(user.cloned(), None);
        closure.applies_to(identity, &scope, opened, window())
    };
    assert!(matches(&identity(Some("u1"), None, None), None));
    assert!(matches(
        &identity(Some("u1"), None, None),
        Some(&scope("u2"))
    ));
    assert!(matches(&StreamIdentity::unknown(), Some(&scope("u1"))));
    assert!(matches(
        &identity(Some("u2"), None, None),
        Some(&scope("u1"))
    ));
    assert!(!matches(
        &identity(Some("u2"), None, None),
        Some(&scope("u2"))
    ));
    assert!(!matches(&identity(None, Some("u1"), None), None));
    assert!(!matches(&StreamIdentity::unknown(), None));
    assert!(!matches(&StreamIdentity::unknown(), Some(&scope("U1"))));
}

#[test]
fn a_stream_scoped_only_to_a_project_of_the_same_id_is_not_closed_by_a_user_closure() {
    let closure = closure(ClosureTarget::User(text("u1")), 100, None);
    let project_only = Scope::new(None, Some(scope("u1")));

    assert!(!closure.applies_to(&StreamIdentity::unknown(), &project_only, at(100), window()));
}

#[test]
fn an_all_closure_matches_every_identity() {
    let closure = closure(ClosureTarget::All, 100, None);
    let opened = at(100);
    assert!(closure.applies_to(
        &StreamIdentity::unknown(),
        &Scope::default(),
        opened,
        window()
    ));
    assert!(closure.applies_to(
        &identity(Some("u"), Some("s"), None),
        &Scope::default(),
        opened,
        window()
    ));
}

#[test]
fn a_target_outside_the_closure_is_never_closed_whatever_the_rule() {
    let closure = closure(ClosureTarget::Session(text("s1")), 100, Some(10));
    assert!(!closure.applies_to(
        &identity(None, Some("s2"), Some(1)),
        &Scope::default(),
        at(0),
        window()
    ));
    assert!(!closure.applies_to(
        &identity(None, Some("s2"), None),
        &Scope::default(),
        at(0),
        window()
    ));
}

#[rstest]
#[case(9, true)]
#[case(10, false)]
#[case(11, false)]
fn the_version_rule_closes_only_a_lower_version(#[case] stream: i64, #[case] ends: bool) {
    let closure = closure(ClosureTarget::All, 100, Some(10));
    let far_later = at(1_000_000);
    let far_earlier = at(0);
    for opened in [far_later, far_earlier] {
        assert_eq!(
            closure.applies_to(
                &identity(None, None, Some(stream)),
                &Scope::default(),
                opened,
                window()
            ),
            ends
        );
    }
}

#[test]
fn the_version_rule_decides_at_the_ends_of_the_range() {
    let top = closure(ClosureTarget::All, 100, Some(i64::MAX));
    assert!(top.applies_to(
        &identity(None, None, Some(i64::MAX - 1)),
        &Scope::default(),
        at(5),
        window()
    ));
    assert!(!top.applies_to(
        &identity(None, None, Some(i64::MAX)),
        &Scope::default(),
        at(5),
        window()
    ));
    let zero = closure(ClosureTarget::All, 100, Some(0));
    assert!(!zero.applies_to(
        &identity(None, None, Some(0)),
        &Scope::default(),
        at(5),
        window()
    ));
}

#[rstest]
#[case(129, true)]
#[case(130, true)]
#[case(131, false)]
fn the_time_rule_closes_up_to_the_grace(#[case] opened: u64, #[case] ends: bool) {
    let closure = closure(ClosureTarget::All, 100, None);
    assert_eq!(
        closure.applies_to(
            &StreamIdentity::unknown(),
            &Scope::default(),
            at(opened),
            window()
        ),
        ends
    );
}

#[test]
fn the_time_rule_has_its_bound_at_effective_plus_grace_to_the_millisecond() {
    let closure = closure(ClosureTarget::All, 100, None);
    let bound = plus(at(100), GRACE);
    let ms = Duration::from_millis(1);
    let check = |opened| {
        closure.applies_to(
            &StreamIdentity::unknown(),
            &Scope::default(),
            opened,
            window(),
        )
    };
    assert!(check(bound));
    assert!(check(minus(bound, ms)));
    assert!(!check(plus(bound, ms)));
}

#[test]
fn a_zero_grace_closes_streams_opened_at_or_before_the_effective_time_only() {
    let closure = closure(ClosureTarget::All, 100, None);
    let none = CloseWindow::new(Duration::ZERO, Duration::from_mins(15));
    let ms = Duration::from_millis(1);
    let check =
        |opened| closure.applies_to(&StreamIdentity::unknown(), &Scope::default(), opened, none);
    assert!(check(at(100)));
    assert!(check(minus(at(100), ms)));
    assert!(!check(plus(at(100), ms)));
}

#[test]
fn a_stream_opened_before_the_effective_time_is_always_closed() {
    let closure = closure(ClosureTarget::All, 100, None);
    let none = CloseWindow::new(Duration::ZERO, Duration::ZERO);
    assert!(closure.applies_to(&StreamIdentity::unknown(), &Scope::default(), at(0), none));
}

#[test]
fn a_closure_without_a_version_uses_the_time_rule_for_a_stream_with_one() {
    let gap = closure(ClosureTarget::All, 100, None);
    let versioned = identity(None, None, Some(1));
    assert!(gap.applies_to(&versioned, &Scope::default(), at(130), window()));
    assert!(!gap.applies_to(&versioned, &Scope::default(), at(131), window()));
}

#[test]
fn a_stream_without_a_version_uses_the_time_rule_for_a_closure_with_one() {
    let closure = closure(ClosureTarget::All, 100, Some(10));
    assert!(closure.applies_to(
        &StreamIdentity::unknown(),
        &Scope::default(),
        at(130),
        window()
    ));
    assert!(!closure.applies_to(
        &StreamIdentity::unknown(),
        &Scope::default(),
        at(131),
        window()
    ));
}

proptest::proptest! {
    #[test]
    fn an_all_closure_without_a_version_matches_every_stream_opened_before_its_time(
        opened in 0_u64..1_000_000,
        extra in 0_u64..1_000_000,
        subject in proptest::option::of("[a-z0-9]{1,8}"),
        session in proptest::option::of("[a-z0-9]{1,8}"),
    ) {
        let identity = StreamIdentity::new(
            subject.as_deref().map(text),
            session.as_deref().map(text),
            None,
        );
        let closure = closure(ClosureTarget::All, opened.saturating_add(extra), None);
        proptest::prop_assert!(closure.applies_to(&identity, &Scope::default(), at(opened), window()));
    }

    #[test]
    fn an_all_closure_at_the_top_version_matches_every_stream_of_a_lower_version(
        stream in 0_i64..i64::MAX,
        opened in any::<u32>(),
    ) {
        let closure = closure(ClosureTarget::All, 0, Some(i64::MAX));
        let identity = identity(None, None, Some(stream));
        proptest::prop_assert!(closure.applies_to(&identity, &Scope::default(), at(u64::from(opened)), window()));
    }
}
