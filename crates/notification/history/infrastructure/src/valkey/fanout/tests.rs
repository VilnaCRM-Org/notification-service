use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use history_domain::HistoryError;

use super::{lost, run};

/// What the jobs of a test share: how many run now and the most that ever ran together.
#[derive(Default)]
struct Gauge {
    now: AtomicUsize,
    most: AtomicUsize,
}

async fn job(gauge: Arc<Gauge>, number: u32) -> Result<u32, HistoryError> {
    let now = gauge.now.fetch_add(1, Ordering::SeqCst).saturating_add(1);
    gauge.most.fetch_max(now, Ordering::SeqCst);
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    gauge.now.fetch_sub(1, Ordering::SeqCst);
    Ok(number)
}

#[tokio::test]
async fn at_most_the_limit_of_jobs_run_at_once_and_every_job_runs() {
    let gauge = Arc::new(Gauge::default());
    let jobs: Vec<_> = (0..20).map(|n| job(Arc::clone(&gauge), n)).collect();

    let mut done = run(4, jobs).await.unwrap();

    done.sort_unstable();
    assert_eq!(done, (0..20).collect::<Vec<u32>>());
    assert_eq!(gauge.most.load(Ordering::SeqCst), 4);
    assert_eq!(gauge.now.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn fewer_jobs_than_the_limit_all_run_together() {
    let gauge = Arc::new(Gauge::default());
    let jobs: Vec<_> = (0..3).map(|n| job(Arc::clone(&gauge), n)).collect();

    let done = run(64, jobs).await.unwrap();

    assert_eq!(done.len(), 3);
    assert_eq!(gauge.most.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn no_job_is_an_empty_answer() {
    let done = run::<u32, _>(
        4,
        Vec::<std::future::Ready<Result<u32, HistoryError>>>::new(),
    )
    .await
    .unwrap();

    assert_eq!(done.len(), 0);
}

async fn failing(gauge: Arc<Gauge>, number: u32) -> Result<u32, HistoryError> {
    if number == 5 {
        return Err(HistoryError::Unavailable);
    }
    job(gauge, number).await
}

#[tokio::test]
async fn the_first_failure_fails_the_run() {
    let gauge = Arc::new(Gauge::default());
    let jobs: Vec<_> = (0..20).map(|n| failing(Arc::clone(&gauge), n)).collect();

    let outcome = run(4, jobs).await;

    assert_eq!(outcome, Err(HistoryError::Unavailable));
}

async fn panicking(number: u32) -> Result<u32, HistoryError> {
    assert_ne!(number, 1, "a job that panics");
    Ok(number)
}

#[tokio::test]
async fn a_job_that_panics_fails_the_run_as_unavailable() {
    let jobs: Vec<_> = (0..3).map(panicking).collect();

    let outcome = run(2, jobs).await;

    assert_eq!(outcome, Err(HistoryError::Unavailable));
}

#[tokio::test]
async fn a_lost_job_is_unavailable() {
    let handle = tokio::spawn(std::future::pending::<()>());
    handle.abort();
    let cause = handle.await.unwrap_err();

    assert_eq!(lost(cause), HistoryError::Unavailable);
}
