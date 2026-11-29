use rstest::rstest;
use uuid::Uuid;

use super::Scope;

const USER: u128 = 0x0193_0000_0000_7000_8000_0000_0000_0001;
const OTHER_USER: u128 = 0x0193_0000_0000_7000_8000_0000_0000_0002;
const PROJECT: u128 = 0x0193_0000_0000_7000_8000_0000_0000_00a1;
const OTHER_PROJECT: u128 = 0x0193_0000_0000_7000_8000_0000_0000_00a2;

fn id(value: u128) -> Uuid {
    Uuid::from_u128(value)
}

fn scope(user: Option<u128>, project: Option<u128>) -> Scope {
    Scope::new(user.map(id), project.map(id))
}

#[test]
fn the_default_scope_is_global() {
    assert_eq!(Scope::default(), Scope::GLOBAL);
    assert!(Scope::GLOBAL.is_global());
    assert_eq!(Scope::GLOBAL.user_id(), None);
    assert_eq!(Scope::GLOBAL.project_id(), None);
}

#[rstest]
#[case(Some(USER), None)]
#[case(None, Some(PROJECT))]
#[case(Some(USER), Some(PROJECT))]
fn a_scope_with_a_member_is_not_global(#[case] user: Option<u128>, #[case] project: Option<u128>) {
    let held = scope(user, project);

    assert!(!held.is_global());
    assert_eq!(held.user_id(), user.map(id));
    assert_eq!(held.project_id(), project.map(id));
}

#[rstest]
// A global event reaches every subscription.
#[case(None, None, None, None, true)]
#[case(None, None, Some(USER), None, true)]
#[case(None, None, None, Some(PROJECT), true)]
#[case(None, None, Some(USER), Some(PROJECT), true)]
// An event of a user reaches the subscriptions of that user, whatever their project.
#[case(Some(USER), None, None, None, false)]
#[case(Some(USER), None, Some(USER), None, true)]
#[case(Some(USER), None, None, Some(PROJECT), false)]
#[case(Some(USER), None, Some(USER), Some(PROJECT), true)]
#[case(Some(USER), None, Some(OTHER_USER), None, false)]
#[case(Some(USER), None, Some(OTHER_USER), Some(PROJECT), false)]
// An event of a project reaches the subscriptions of that project, whatever their user.
#[case(None, Some(PROJECT), None, None, false)]
#[case(None, Some(PROJECT), Some(USER), None, false)]
#[case(None, Some(PROJECT), None, Some(PROJECT), true)]
#[case(None, Some(PROJECT), Some(USER), Some(PROJECT), true)]
#[case(None, Some(PROJECT), None, Some(OTHER_PROJECT), false)]
// An event of a user and a project needs both members.
#[case(Some(USER), Some(PROJECT), None, None, false)]
#[case(Some(USER), Some(PROJECT), Some(USER), None, false)]
#[case(Some(USER), Some(PROJECT), None, Some(PROJECT), false)]
#[case(Some(USER), Some(PROJECT), Some(USER), Some(PROJECT), true)]
#[case(Some(USER), Some(PROJECT), Some(OTHER_USER), Some(PROJECT), false)]
#[case(Some(USER), Some(PROJECT), Some(USER), Some(OTHER_PROJECT), false)]
fn admits_by_the_members_the_event_carries(
    #[case] event_user: Option<u128>,
    #[case] event_project: Option<u128>,
    #[case] subscription_user: Option<u128>,
    #[case] subscription_project: Option<u128>,
    #[case] admitted: bool,
) {
    let event = scope(event_user, event_project);
    let subscription = scope(subscription_user, subscription_project);

    assert_eq!(subscription.admits(&event), admitted);
}

#[rstest]
#[case("0193aaaa-0000-7000-8000-000000000001", true)]
#[case("00000000-0000-0000-0000-000000000000", true)]
#[case("0193AAAA-0000-7000-8000-000000000001", false)]
#[case("0193aaaa00007000800000000000000001", false)]
#[case("0193aaaa0000700080000000000000ab", false)]
#[case("{0193aaaa-0000-7000-8000-000000000001}", false)]
#[case("urn:uuid:0193aaaa-0000-7000-8000-000000000001", false)]
#[case("0193aaaa-0000-7000-8000-00000000000g", false)]
#[case(" 0193aaaa-0000-7000-8000-00000000001", false)]
#[case("", false)]
#[case("\u{e9}193aaaa-0000-7000-8000-000000000001", false)]
fn parses_only_the_lower_case_hyphenated_form(#[case] text: &str, #[case] valid: bool) {
    assert_eq!(Scope::parse_id(text).is_some(), valid);
}

#[test]
fn a_parsed_id_prints_back_as_it_was_written() {
    let text = "0193aaaa-0000-7000-8000-000000000001";

    assert_eq!(
        Scope::parse_id(text).map(|id| id.to_string()).as_deref(),
        Some(text)
    );
}
