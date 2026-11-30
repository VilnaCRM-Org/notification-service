use std::error::Error as _;
use std::time::Duration;

use rstest::rstest;

use super::{FailureReason, HealthReport, ProbeFailure, ProbeFailureCause, ReasonedFailure};
use crate::value_object::dependency::Dependency;

#[derive(Debug, thiserror::Error)]
#[error("connection refused")]
struct Refused;

fn failure(dependency: Dependency) -> ProbeFailure {
    ProbeFailure {
        dependency,
        cause: ProbeFailureCause::TimedOut(Duration::from_secs(3)),
    }
}

#[test]
fn a_report_without_failures_is_healthy() {
    assert!(HealthReport::new(Vec::new()).is_healthy());
    assert!(HealthReport::default().is_healthy());
}

#[test]
fn a_report_with_a_failure_is_not_healthy() {
    assert!(!HealthReport::new(vec![failure(Dependency::Cache)]).is_healthy());
}

#[test]
fn a_report_keeps_the_failures_in_the_order_given() {
    let report = HealthReport::new(vec![
        failure(Dependency::EventStream),
        failure(Dependency::Cache),
    ]);

    let dependencies: Vec<_> = report
        .failures()
        .iter()
        .map(|failure| failure.dependency)
        .collect();
    assert_eq!(
        dependencies,
        vec![Dependency::EventStream, Dependency::Cache]
    );
}

#[test]
fn a_failed_cause_names_the_error_and_keeps_it_as_its_source() {
    let cause = ProbeFailureCause::Failed(Box::new(Refused));

    assert_eq!(cause.to_string(), "probe failed");
    assert_eq!(cause.source().unwrap().to_string(), "connection refused");
}

#[test]
fn a_timed_out_cause_names_the_deadline() {
    let cause = ProbeFailureCause::TimedOut(Duration::from_secs(3));

    assert_eq!(cause.to_string(), "probe timed out after 3s");
    assert!(cause.source().is_none());
}

#[derive(Debug, thiserror::Error)]
#[error("client failed")]
struct Client(#[source] Refused);

fn failed_with(dependency: Dependency, error: impl Into<shared_domain::BoxError>) -> ProbeFailure {
    ProbeFailure {
        dependency,
        cause: ProbeFailureCause::Failed(error.into()),
    }
}

#[rstest]
#[case::tls(FailureReason::TlsHandshake, "the TLS handshake failed")]
#[case::authentication(FailureReason::Authentication, "authentication failed")]
fn a_reason_has_a_fixed_text(#[case] reason: FailureReason, #[case] text: &str) {
    assert_eq!(reason.explanation(), text);
}

#[test]
fn a_reasoned_failure_keeps_the_text_and_the_chain_of_the_error_it_wraps() {
    let wrapped = ReasonedFailure::new(FailureReason::TlsHandshake, Box::new(Client(Refused)));

    assert_eq!(wrapped.reason(), FailureReason::TlsHandshake);
    assert_eq!(wrapped.to_string(), "client failed");
    assert_eq!(wrapped.source().unwrap().to_string(), "connection refused");
    assert!(wrapped.source().unwrap().source().is_none());
}

#[test]
fn a_reasoned_failure_around_an_error_without_a_source_has_no_source() {
    let wrapped = ReasonedFailure::new(FailureReason::Authentication, Box::new(Refused));

    assert_eq!(wrapped.to_string(), "connection refused");
    assert!(wrapped.source().is_none());
}

#[rstest]
#[case::tls(FailureReason::TlsHandshake)]
#[case::authentication(FailureReason::Authentication)]
fn a_cause_names_the_reason_of_the_failure_at_the_top_of_its_chain(#[case] reason: FailureReason) {
    let cause =
        ProbeFailureCause::Failed(Box::new(ReasonedFailure::new(reason, Box::new(Refused))));

    assert_eq!(cause.reason(), Some(reason));
}

#[test]
fn a_cause_names_the_reason_of_a_failure_deeper_in_its_chain() {
    #[derive(Debug, thiserror::Error)]
    #[error("outer")]
    struct Outer(#[source] ReasonedFailure);

    let cause = ProbeFailureCause::Failed(Box::new(Outer(ReasonedFailure::new(
        FailureReason::Authentication,
        Box::new(Refused),
    ))));

    assert_eq!(cause.reason(), Some(FailureReason::Authentication));
}

#[test]
fn a_cause_without_a_reasoned_failure_names_no_reason() {
    assert_eq!(ProbeFailureCause::Failed(Box::new(Refused)).reason(), None);
    assert_eq!(
        ProbeFailureCause::TimedOut(Duration::from_secs(3)).reason(),
        None
    );
}

#[rstest]
#[case::cache(Dependency::Cache, "Cache is not working")]
#[case::event_stream(Dependency::EventStream, "Event stream is not ready")]
fn a_failure_without_a_reason_has_the_message_of_its_dependency(
    #[case] dependency: Dependency,
    #[case] message: &str,
) {
    assert_eq!(failed_with(dependency, Refused).message(), message);
    assert_eq!(failure(dependency).message(), message);
}

#[rstest]
#[case::tls(
    FailureReason::TlsHandshake,
    "Event stream is not ready: the TLS handshake failed"
)]
#[case::authentication(
    FailureReason::Authentication,
    "Event stream is not ready: authentication failed"
)]
fn a_failure_with_a_reason_adds_its_fixed_text_to_the_message(
    #[case] reason: FailureReason,
    #[case] message: &str,
) {
    let failure = failed_with(
        Dependency::EventStream,
        ReasonedFailure::new(reason, Box::new(Client(Refused))),
    );

    assert_eq!(failure.message(), message);
    assert!(!failure.message().contains("connection refused"));
}
