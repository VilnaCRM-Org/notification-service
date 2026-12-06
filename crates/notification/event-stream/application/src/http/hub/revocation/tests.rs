use std::future::{self, Future};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use tokio::time::timeout;

use super::{RevocationSignal, Revoked};

const WAIT: Duration = Duration::from_secs(5);

#[test]
fn a_new_signal_has_not_fired_and_a_fired_one_has() {
    assert!(!RevocationSignal::new().is_revoked());
    assert!(RevocationSignal::fired().is_revoked());
}

#[test]
fn revoke_sets_the_flag() {
    let signal = RevocationSignal::new();

    signal.revoke();

    assert!(signal.is_revoked());
}

#[tokio::test]
async fn an_await_of_a_live_signal_returns_its_value() {
    let signal = RevocationSignal::new();

    let answer = timeout(WAIT, signal.race(async { 7 })).await.unwrap();

    assert_eq!(answer, Ok(7));
}

#[tokio::test]
async fn a_signal_revoked_before_never_runs_the_await() {
    let signal = RevocationSignal::fired();

    let answer = timeout(WAIT, signal.race(async { 7 })).await.unwrap();

    assert_eq!(answer, Err(Revoked));
}

#[tokio::test]
async fn a_revocation_during_the_await_ends_it_at_once() {
    let signal = Arc::new(RevocationSignal::new());
    let waiting = {
        let signal = Arc::clone(&signal);
        tokio::spawn(async move { signal.race(future::pending::<u8>()).await })
    };
    tokio::task::yield_now().await;

    signal.revoke();

    assert_eq!(timeout(WAIT, waiting).await.unwrap().unwrap(), Err(Revoked));
}

/// A future that revokes the signal in its `poll` and then answers: the await completes after the
/// revocation, whatever branch the select polls first.
struct RevokesThenAnswers(Arc<RevocationSignal>);

impl Future for RevokesThenAnswers {
    type Output = u8;

    fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<u8> {
        self.0.revoke();
        Poll::Ready(9)
    }
}

#[tokio::test]
async fn a_value_returned_after_the_revocation_is_not_handed_on() {
    let signal = Arc::new(RevocationSignal::new());

    let answer = timeout(WAIT, signal.race(RevokesThenAnswers(Arc::clone(&signal))))
        .await
        .unwrap();

    assert_eq!(answer, Err(Revoked));
}

#[test]
fn a_signal_and_its_outcome_have_a_debug_form() {
    assert!(format!("{:?}", RevocationSignal::new()).starts_with("RevocationSignal"));
    assert_eq!(format!("{Revoked:?}"), "Revoked");
}

/// One await type for every way a race can end, so that a single instantiation of `race` runs
/// every line of it.
enum Probe {
    Answers,
    Waits,
    RevokesFirst(Arc<RevocationSignal>),
}

impl Future for Probe {
    type Output = u8;

    fn poll(self: Pin<&mut Self>, _context: &mut Context<'_>) -> Poll<u8> {
        match &*self {
            Self::Answers => Poll::Ready(1),
            Self::Waits => Poll::Pending,
            Self::RevokesFirst(signal) => {
                signal.revoke();
                Poll::Ready(9)
            }
        }
    }
}

#[tokio::test]
async fn one_instantiation_runs_every_way_a_race_can_end() {
    let live = RevocationSignal::new();
    assert_eq!(live.race(Probe::Answers).await, Ok(1));
    assert_eq!(
        RevocationSignal::fired().race(Probe::Answers).await,
        Err(Revoked)
    );

    let late = Arc::new(RevocationSignal::new());
    let raced = late.race(Probe::RevokesFirst(Arc::clone(&late))).await;
    assert_eq!(raced, Err(Revoked));

    let waiting = Arc::new(RevocationSignal::new());
    let task = {
        let waiting = Arc::clone(&waiting);
        tokio::spawn(async move { waiting.race(Probe::Waits).await })
    };
    tokio::task::yield_now().await;
    waiting.revoke();
    assert_eq!(timeout(WAIT, task).await.unwrap().unwrap(), Err(Revoked));
}
