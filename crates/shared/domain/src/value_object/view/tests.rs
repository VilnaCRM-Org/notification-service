use rstest::rstest;

use super::{ProjectScope, TypeFilter, View, matches};

const TYPES: &[&str] = &["order.created", "invoice.paid"];

fn stream(project: ProjectScope<'_>) -> View<'_> {
    View {
        types: TypeFilter::Only(TYPES),
        project,
    }
}

#[rstest]
#[case::listed_type_without_project("order.created", None, true)]
#[case::second_listed_type_without_project("invoice.paid", None, true)]
#[case::other_type_is_dropped("order.shipped", None, false)]
#[case::other_type_with_project_is_dropped("order.shipped", Some("p1"), false)]
#[case::type_is_compared_byte_for_byte("Order.created", None, false)]
#[case::type_is_no_prefix_match("order.create", None, false)]
#[case::project_event_dropped_for_user_only_view("order.created", Some("p1"), false)]
fn a_user_only_view(
    #[case] event_type: &str,
    #[case] event_project: Option<&str>,
    #[case] expected: bool,
) {
    assert_eq!(
        matches(&stream(ProjectScope::UserOnly), event_type, event_project),
        expected
    );
}

#[rstest]
#[case::same_project("order.created", Some("p1"), true)]
#[case::other_project("order.created", Some("p2"), false)]
#[case::project_is_case_sensitive("order.created", Some("P1"), false)]
#[case::project_is_no_prefix_match("order.created", Some("p10"), false)]
#[case::no_project_reaches_a_project_view("order.created", None, true)]
#[case::other_type_with_same_project("order.shipped", Some("p1"), false)]
fn a_project_view(
    #[case] event_type: &str,
    #[case] event_project: Option<&str>,
    #[case] expected: bool,
) {
    assert_eq!(
        matches(
            &stream(ProjectScope::Project("p1")),
            event_type,
            event_project
        ),
        expected
    );
}

#[rstest]
#[case::project_scoped_is_selected("order.created", Some("p1"), true)]
#[case::other_project_is_selected("order.created", Some("p9"), true)]
#[case::no_project_is_selected("order.created", None, true)]
#[case::other_type_is_dropped("order.shipped", Some("p1"), false)]
#[case::other_type_without_project_is_dropped("order.shipped", None, false)]
fn the_view_all_selects_every_project_of_its_types(
    #[case] event_type: &str,
    #[case] event_project: Option<&str>,
    #[case] expected: bool,
) {
    assert_eq!(
        matches(&stream(ProjectScope::All), event_type, event_project),
        expected
    );
}

#[rstest]
#[case::without_project(None)]
#[case::with_project(Some("p1"))]
fn rest_without_types_selects_every_type(#[case] event_project: Option<&str>) {
    let view = View {
        types: TypeFilter::Every,
        project: ProjectScope::All,
    };

    assert!(matches(&view, "order.created", event_project));
    assert!(matches(&view, "anything.else", event_project));
}

#[test]
fn every_type_still_applies_the_project_part() {
    let view = View {
        types: TypeFilter::Every,
        project: ProjectScope::UserOnly,
    };

    assert!(matches(&view, "order.created", None));
    assert!(!matches(&view, "order.created", Some("p1")));
}

#[rstest]
#[case(ProjectScope::All)]
#[case(ProjectScope::UserOnly)]
#[case(ProjectScope::Project("p1"))]
fn a_websocket_without_types_selects_nothing(#[case] project: ProjectScope<'_>) {
    let view = View {
        types: TypeFilter::Only(&[]),
        project,
    };

    assert!(!matches(&view, "order.created", None));
    assert!(!matches(&view, "order.created", Some("p1")));
}
