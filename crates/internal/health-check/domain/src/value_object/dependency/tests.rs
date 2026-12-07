use rstest::rstest;

use super::Dependency;

#[rstest]
#[case::cache(Dependency::Cache, "cache", "Cache is not working")]
#[case::event_stream(Dependency::EventStream, "event_stream", "Event stream is not ready")]
#[case::iam_events(Dependency::IamEvents, "iam_events", "IAM event stream is not ready")]
fn a_dependency_has_an_identifier_and_a_failure_message(
    #[case] dependency: Dependency,
    #[case] identifier: &str,
    #[case] message: &str,
) {
    assert_eq!(dependency.identifier(), identifier);
    assert_eq!(dependency.failure_message(), message);
}
