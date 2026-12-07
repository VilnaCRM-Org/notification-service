use std::sync::Arc;
use std::time::{Duration, SystemTime};

use event_stream_application::{IamReason, IamState, IamTailState, TopicFault};
use event_stream_domain::Refusal;
use health_check_domain::{Dependency, HealthProbe as _};
use rstest::rstest;
use shared_domain::error_chain;
use test_support::clock::FixedClock;
use tokio::sync::watch;

use super::{IamEventsNotReady, IamEventsProbe};

/// `EVENT_TAIL_STALE_AFTER` of the tests.
const STALE_AFTER: Duration = Duration::from_secs(10);

/// The time of the clock of the tests.
fn now() -> SystemTime {
    SystemTime::UNIX_EPOCH
        .checked_add(Duration::from_secs(1_700_000_000))
        .unwrap()
}

/// `age` before [`now`].
fn ago(age: Duration) -> Option<SystemTime> {
    now().checked_sub(age)
}

/// A tail that runs and read the topic `age` ago.
fn running(age: Duration) -> IamTailState {
    IamTailState {
        state: IamState::Running,
        reason: None,
        observed_at: ago(age),
        ..IamTailState::default()
    }
}

fn probe(state: IamTailState) -> (IamEventsProbe, watch::Sender<IamTailState>) {
    let (sender, receiver) = watch::channel(state);
    let probe = IamEventsProbe::new(receiver, Arc::new(FixedClock::at(now())), STALE_AFTER);
    (probe, sender)
}

#[test]
fn the_probe_reports_the_iam_events() {
    let (probe, _sender) = probe(IamTailState::default());

    assert_eq!(probe.dependency(), Dependency::IamEvents);
}

#[rstest]
#[case::now(Duration::ZERO)]
#[case::half(Duration::from_secs(5))]
#[case::exactly_the_bound(STALE_AFTER)]
fn a_running_tail_with_a_fresh_read_passes(#[case] age: Duration) {
    let (probe, _sender) = probe(running(age));

    assert_eq!(probe.readiness(), Ok(()));
}

#[test]
fn a_read_in_the_future_counts_as_age_zero() {
    let (probe, _sender) = probe(IamTailState {
        observed_at: now().checked_add(Duration::from_secs(60)),
        ..running(Duration::ZERO)
    });

    assert_eq!(probe.readiness(), Ok(()));
}

#[test]
fn a_read_older_than_the_bound_or_missing_is_stale() {
    let (old, _first) = probe(running(
        STALE_AFTER.checked_add(Duration::from_millis(1)).unwrap(),
    ));
    let (never, _second) = probe(IamTailState {
        observed_at: None,
        ..running(Duration::ZERO)
    });

    assert_eq!(old.readiness(), Err(IamEventsNotReady::Stale));
    assert_eq!(never.readiness(), Err(IamEventsNotReady::Stale));
    assert_eq!(
        IamEventsNotReady::Stale.to_string(),
        "the IAM tail has not read the topic recently"
    );
}

#[rstest]
#[case::starting(
    IamState::Starting,
    Some(IamReason::Starting),
    "the IAM tail is starting"
)]
#[case::missing(
    IamState::Down,
    Some(IamReason::Fault(TopicFault::Missing)),
    "the topic does not exist"
)]
#[case::partitions(
    IamState::Down,
    Some(IamReason::Fault(TopicFault::Partitions(3))),
    "the topic must have exactly one partition, it has 3"
)]
#[case::refused(
    IamState::Down,
    Some(IamReason::Refused(Refusal::Tls)),
    "the TLS handshake failed"
)]
#[case::failed(IamState::Down, Some(IamReason::Failed), "the IAM tail task died")]
#[case::without_reason(IamState::Down, None, "the IAM tail is starting")]
fn a_tail_that_is_not_running_fails_with_its_reason_whatever_its_read(
    #[case] state: IamState,
    #[case] reason: Option<IamReason>,
    #[case] text: &str,
) {
    let (probe, _sender) = probe(IamTailState {
        state,
        reason,
        ..running(Duration::ZERO)
    });

    let failed = probe.readiness().unwrap_err();

    assert_eq!(failed.to_string(), text);
}

#[tokio::test]
async fn check_passes_for_a_running_tail_and_fails_with_the_reason_otherwise() {
    let (probe, sender) = probe(running(Duration::ZERO));

    let limit = Duration::from_secs(5);
    let passed = tokio::time::timeout(limit, probe.check()).await.unwrap();
    sender.send_replace(IamTailState::default());
    let failed = tokio::time::timeout(limit, probe.check())
        .await
        .unwrap()
        .unwrap_err();

    assert!(passed.is_ok());
    assert_eq!(failed.to_string(), "the IAM tail is starting");
    assert_eq!(error_chain(failed.as_ref()), "the IAM tail is starting");
}
