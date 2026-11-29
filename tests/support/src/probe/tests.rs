use std::panic::{AssertUnwindSafe, catch_unwind};
use std::task::{Context, Poll, Waker};

use health_check_domain::{Dependency, FailureReason, HealthProbe as _, ProbeFailureCause};

use super::StubProbe;
use crate::block_on;

#[test]
fn a_probe_reports_its_dependency() {
    assert_eq!(
        StubProbe::healthy(Dependency::Cache).dependency(),
        Dependency::Cache
    );
    assert_eq!(
        StubProbe::failing(Dependency::EventStream).dependency(),
        Dependency::EventStream
    );
}

#[test]
fn the_healthy_probe_succeeds() {
    let probe = StubProbe::healthy(Dependency::Cache);

    assert!(block_on(probe.check()).is_ok());
}

#[test]
fn the_failing_probe_returns_an_error() {
    let probe = StubProbe::failing(Dependency::Cache);

    assert_eq!(
        block_on(probe.check()).unwrap_err().to_string(),
        "stub probe failure"
    );
}

#[test]
fn the_refused_probe_returns_an_error_that_names_its_reason() {
    let probe = StubProbe::refused(Dependency::EventStream, FailureReason::TlsHandshake);

    let error = block_on(probe.check()).unwrap_err();

    assert_eq!(error.to_string(), "stub probe refusal");
    assert_eq!(
        ProbeFailureCause::Failed(error).reason(),
        Some(FailureReason::TlsHandshake)
    );
}

#[test]
fn the_hanging_probe_never_completes() {
    let probe = StubProbe::hanging(Dependency::EventStream);
    let mut future = std::pin::pin!(probe.check());
    let mut context = Context::from_waker(Waker::noop());

    for _ in 0..3 {
        assert!(matches!(future.as_mut().poll(&mut context), Poll::Pending));
    }
}

#[test]
fn the_panicking_probe_panics() {
    let probe = StubProbe::panicking(Dependency::Cache);

    let outcome = catch_unwind(AssertUnwindSafe(|| block_on(probe.check())));

    assert!(outcome.is_err());
}
