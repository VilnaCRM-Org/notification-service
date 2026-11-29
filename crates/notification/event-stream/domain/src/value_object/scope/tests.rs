use rstest::rstest;

use super::Scope;
use crate::value_object::scope_id::ScopeId;

fn id(value: &str) -> ScopeId {
    ScopeId::new(value.to_owned()).unwrap()
}

fn scope(user: Option<&str>, project: Option<&str>) -> Scope {
    Scope::new(user.map(id), project.map(id))
}

#[test]
fn the_default_scope_has_no_member() {
    assert!(Scope::default().is_unscoped());
    assert_eq!(Scope::default(), scope(None, None));
}

#[rstest]
#[case(Some("u1"), None)]
#[case(None, Some("p1"))]
#[case(Some("u1"), Some("p1"))]
fn a_scope_with_a_member_is_not_unscoped(
    #[case] user: Option<&str>,
    #[case] project: Option<&str>,
) {
    assert!(!scope(user, project).is_unscoped());
}

// event user, event project, subscription user, subscription project, reaches
#[rstest]
// An event without a scope reaches every subscription.
#[case(None, None, None, None, true)]
#[case(None, None, Some("u1"), None, true)]
#[case(None, None, None, Some("p1"), true)]
#[case(None, None, Some("u1"), Some("p1"), true)]
// An event with a user id only.
#[case(Some("u1"), None, None, None, false)]
#[case(Some("u1"), None, Some("u1"), None, true)]
#[case(Some("u1"), None, Some("u2"), None, false)]
#[case(Some("u1"), None, Some("u1"), Some("p1"), true)]
#[case(Some("u1"), None, Some("u2"), Some("p1"), false)]
#[case(Some("u1"), None, None, Some("p1"), false)]
// An event with a project id only.
#[case(None, Some("p1"), None, None, false)]
#[case(None, Some("p1"), None, Some("p1"), true)]
#[case(None, Some("p1"), None, Some("p2"), false)]
#[case(None, Some("p1"), Some("u1"), Some("p1"), true)]
#[case(None, Some("p1"), Some("u1"), Some("p2"), false)]
#[case(None, Some("p1"), Some("u1"), None, false)]
// An event with both ids: both must match.
#[case(Some("u1"), Some("p1"), None, None, false)]
#[case(Some("u1"), Some("p1"), Some("u1"), None, false)]
#[case(Some("u1"), Some("p1"), None, Some("p1"), false)]
#[case(Some("u1"), Some("p1"), Some("u1"), Some("p1"), true)]
#[case(Some("u1"), Some("p1"), Some("u1"), Some("p2"), false)]
#[case(Some("u1"), Some("p1"), Some("u2"), Some("p1"), false)]
#[case(Some("u1"), Some("p1"), Some("u2"), Some("p2"), false)]
fn an_event_reaches_a_subscription_by_the_matching_rule(
    #[case] event_user: Option<&str>,
    #[case] event_project: Option<&str>,
    #[case] user: Option<&str>,
    #[case] project: Option<&str>,
    #[case] reaches: bool,
) {
    let event = scope(event_user, event_project);

    assert_eq!(event.reaches(&scope(user, project)), reaches);
}

#[test]
fn the_ids_are_compared_by_value_and_case() {
    assert!(!scope(Some("U1"), None).reaches(&scope(Some("u1"), None)));
}

#[rstest]
#[case(None, None, 0)]
#[case(Some("u1"), None, 2)]
#[case(None, Some("project"), 7)]
#[case(Some("u1"), Some("project"), 9)]
fn counts_the_bytes_of_its_ids(
    #[case] user: Option<&str>,
    #[case] project: Option<&str>,
    #[case] bytes: usize,
) {
    assert_eq!(scope(user, project).bytes(), bytes);
}
