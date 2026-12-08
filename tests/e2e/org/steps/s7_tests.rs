//! Unit tests of the steps of scenario 7; only the target `org_harness` includes this file. The timeline runs on a
//! fake rig and fake streams under paused time, so the tests take no real seconds.

use std::future::{Future, ready};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use futures_util::FutureExt as _;
use tokio::time::Instant;

use crate::clients::{ClientError, Item};
use crate::report::failure_of;
use crate::steps::s7::timeline::*;
use crate::steps::s7::*;
use crate::steps::support::Watched;

const SERVICE: &str = include_str!("../compose/compose.service.yml");

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}

/// A rig whose broker is a flag and whose proof age follows the pause.
struct Fake {
    start: Instant,
    paused_at: Mutex<Option<Instant>>,
    unpaused_at: Mutex<Option<Instant>>,
    /// The time after the unpause at which the proof is current again.
    heals_after: Duration,
    gateway: u16,
    fail_unpause: bool,
    panic_on_proof: bool,
    recovered: AtomicU32,
}

impl Fake {
    fn new() -> Self {
        Self {
            start: Instant::now(),
            paused_at: Mutex::new(None),
            unpaused_at: Mutex::new(None),
            heals_after: secs(2),
            gateway: 200,
            fail_unpause: false,
            panic_on_proof: false,
            recovered: AtomicU32::new(0),
        }
    }

    fn paused(&self) -> bool {
        self.paused_at.lock().expect("lock").is_some()
            && self.unpaused_at.lock().expect("lock").is_none()
    }
}

fn later(at: Instant, by: Duration) -> Instant {
    at.checked_add(by).unwrap_or(at)
}

impl Rig for Fake {
    fn pause(&self) -> impl Future<Output = Result<(), ClientError>> + Send {
        *self.paused_at.lock().expect("lock") = Some(Instant::now());
        ready(Ok(()))
    }

    fn unpause(&self) -> impl Future<Output = Result<(), ClientError>> + Send {
        if self.fail_unpause {
            return ready(Err(ClientError {
                component: "kafka",
                what: "docker compose unpause failed".to_owned(),
            }));
        }
        *self.unpaused_at.lock().expect("lock") = Some(Instant::now());
        ready(Ok(()))
    }

    fn recover_now(&self) {
        self.recovered.fetch_add(1, Ordering::SeqCst);
    }

    fn health(&self) -> impl Future<Output = Result<(u16, String), ClientError>> + Send {
        ready(Ok(if self.paused() {
            (500, format!("{{\"detail\":\"{NOT_READY}\"}}"))
        } else {
            (204, String::new())
        }))
    }

    fn proof_age(&self) -> impl Future<Output = Result<Option<Duration>, ClientError>> + Send {
        assert!(!self.panic_on_proof, "the poll of the proof broke");
        let now = Instant::now();
        let paused = *self.paused_at.lock().expect("lock");
        let unpaused = *self.unpaused_at.lock().expect("lock");
        let age = match (paused, unpaused) {
            (Some(at), None) => now
                .saturating_duration_since(at)
                .saturating_add(Duration::from_millis(500)),
            (Some(at), Some(back)) if now.saturating_duration_since(back) < self.heals_after => {
                back.saturating_duration_since(at)
                    .saturating_add(now.saturating_duration_since(back))
            }
            _ => Duration::from_millis(300),
        };
        ready(Ok(Some(age)))
    }

    fn gateway_status(&self) -> impl Future<Output = Result<u16, ClientError>> + Send {
        ready(Ok(self.gateway))
    }
}

/// A stream that gives a keep-alive every `every` and, when `ends_at` is set, ends at that instant.
struct Stream {
    next: Instant,
    every: Duration,
    ends_at: Option<Instant>,
    code: Option<u16>,
}

impl Stream {
    fn open(start: Instant) -> Self {
        Self {
            next: later(start, secs(2)),
            every: secs(2),
            ends_at: None,
            code: None,
        }
    }

    fn ending_at(start: Instant, after: Duration, code: u16) -> Self {
        Self {
            ends_at: Some(later(start, after)),
            code: Some(code),
            ..Self::open(start)
        }
    }
}

impl Watched for Stream {
    async fn watch(&mut self, deadline: Duration) -> Result<Item, ClientError> {
        let limit = later(Instant::now(), deadline);
        let due = self.ends_at.map_or(self.next, |end| end.min(self.next));
        if due > limit {
            tokio::time::sleep_until(limit).await;
            return Err(ClientError {
                component: "notification-service",
                what: format!("no frame within {} ms", deadline.as_millis()),
            });
        }
        tokio::time::sleep_until(due).await;
        if self.ends_at == Some(due) {
            return Ok(Item::Ended {
                close_code: self.code,
                clean: true,
            });
        }
        self.next = later(self.next, self.every);
        Ok(Item::KeepAlive)
    }
}

async fn observe(rig: &Fake, streams: &mut [Stream], window: Duration) -> Observation {
    run(rig, streams, window).await.expect("a timeline")
}

#[tokio::test(start_paused = true)]
async fn an_outage_that_the_gateway_survives_is_observed_and_passes_every_check() {
    for window in [secs(9), secs(10), secs(15)] {
        let rig = Fake::new();
        let mut streams = [
            Stream::open(rig.start),
            Stream::open(rig.start),
            Stream::open(rig.start),
        ];
        let observation = observe(&rig, &mut streams, window).await;
        assert_eq!(observation.window, window);
        assert_eq!(
            observation.measured, window,
            "the unpause comes W after the pause"
        );
        assert!(observation.health_failed_at.expect("failed") <= secs(1));
        assert!(observation.served >= u32::try_from(window.as_secs()).expect("small") * 2 - 2);
        assert_eq!(observation.fenced_answers, 0);
        assert!(
            observation.peak >= window && observation.peak < *HARD_BOUND,
            "{observation:?}"
        );
        let recovery = observation.recovery.expect("recovered");
        assert!(recovery <= secs(3), "{recovery:?}");
        assert!(
            observation
                .streams
                .iter()
                .all(|log| log.keep_alives >= 3 && log.end.is_none())
        );
        for check in [
            check_not_fenced,
            check_readiness_failed,
            check_keep_alives,
            check_served,
            check_recovered,
        ] {
            assert_eq!(check(&observation), Ok(()), "{observation:?}");
        }
        assert_eq!(
            rig.recovered.load(Ordering::SeqCst),
            0,
            "the guard stays quiet on success"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_ends_after_the_unpause_is_a_fence_blamed_on_the_gateway_with_the_numbers() {
    let rig = Fake::new();
    let mut streams = [
        Stream::open(rig.start),
        Stream::ending_at(rig.start, secs(15), 1013),
    ];
    let observation = observe(&rig, &mut streams, secs(10)).await;
    let end = observation.streams[1].end.expect("ended");
    assert_eq!((end.close_code, end.before_unpause), (Some(1013), false));
    assert_eq!(end.after_unpause, secs(5));
    let text = check_not_fenced(&observation).expect_err("a fence");
    let failure = failure_of(&text, "step");
    assert_eq!(failure.component, "gateway");
    for needle in [
        "W 10.0 s",
        "R 2.0 s",
        "peak proof age",
        "bound 30.0 s",
        "WebSocket",
        "1013",
    ] {
        assert!(text.contains(needle), "{needle} in {text}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_503_and_a_peak_at_the_bound_are_fences_too() {
    let mut rig = Fake::new();
    rig.gateway = 503;
    let mut streams = [Stream::open(rig.start)];
    let observation = observe(&rig, &mut streams, secs(10)).await;
    assert_eq!(observation.served, 0);
    assert!(
        check_not_fenced(&observation)
            .expect_err("503")
            .contains("503")
    );
    assert!(
        check_served(&observation)
            .expect_err("none served")
            .starts_with("gateway: ")
    );
    let mut peaked = observation;
    peaked.fenced_answers = 0;
    peaked.streams.clear();
    peaked.peak = *HARD_BOUND;
    assert!(
        check_not_fenced(&peaked)
            .expect_err("peak")
            .contains("reached the bound")
    );
    assert!(
        check_recovered(&peaked)
            .expect_err("peak")
            .starts_with("gateway: ")
    );
}

#[tokio::test(start_paused = true)]
async fn a_proof_that_never_heals_has_no_recovery_and_counts_as_its_deadline() {
    let mut rig = Fake::new();
    rig.heals_after = secs(100);
    let mut streams = [Stream::open(rig.start)];
    let observation = observe(&rig, &mut streams, secs(10)).await;
    assert_eq!(observation.recovery, None);
    let text = check_recovered(&observation).expect_err("no recovery");
    assert!(text.starts_with("gateway: "), "{text}");
    assert_eq!(outage_of(&observation).recovery, 20_000);
}

#[tokio::test(start_paused = true)]
async fn the_guard_recovers_the_broker_when_the_unpause_fails() {
    let mut rig = Fake::new();
    rig.fail_unpause = true;
    let mut streams = [Stream::open(rig.start)];
    let error = run(&rig, &mut streams, secs(10)).await.expect_err("fails");
    assert_eq!(error.component, "kafka");
    assert_eq!(rig.recovered.load(Ordering::SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn the_guard_recovers_the_broker_when_a_poll_panics() {
    let mut rig = Fake::new();
    rig.panic_on_proof = true;
    let mut streams = [Stream::open(rig.start)];
    let outcome = std::panic::AssertUnwindSafe(run(&rig, &mut streams, secs(10)))
        .catch_unwind()
        .await;
    assert!(outcome.is_err(), "the panic leaves the timeline");
    assert_eq!(rig.recovered.load(Ordering::SeqCst), 1);
}

#[test]
fn a_stream_with_a_fault_or_no_keep_alive_is_named() {
    let log = |keep_alives, fault: Option<&str>| StreamLog {
        keep_alives,
        fault: fault.map(str::to_owned),
        ..StreamLog::default()
    };
    let observation = |streams| Observation {
        window: secs(10),
        measured: secs(10),
        health_failed_at: None,
        served: 0,
        fenced_answers: 0,
        peak: secs(11),
        recovery: Some(secs(1)),
        streams,
    };
    let quiet = observation(vec![log(2, None), log(0, None)]);
    let text = check_keep_alives(&quiet).expect_err("quiet");
    assert!(
        text.starts_with("notification-service: ") && text.contains("WebSocket"),
        "{text}"
    );
    let broken = observation(vec![log(2, Some("the read failed"))]);
    assert!(
        check_keep_alives(&broken)
            .expect_err("fault")
            .starts_with("client: ")
    );
    assert!(
        check_readiness_failed(&quiet)
            .expect_err("no 500")
            .contains(NOT_READY)
    );
    assert_eq!(check_keep_alives(&observation(vec![log(1, None)])), Ok(()));
}

#[test]
fn a_duration_is_a_number_and_a_unit() {
    assert_eq!(parse_duration("6s"), Ok(Duration::from_secs(6)));
    assert_eq!(parse_duration("500ms"), Ok(Duration::from_millis(500)));
    assert_eq!(parse_duration("2m"), Ok(secs(120)));
    for bad in ["", "s", "6", "6h", "-1s", "1.5s"] {
        assert!(parse_duration(bad).is_err(), "{bad:?}");
    }
}

#[test]
fn the_bounds_come_from_the_compose_file_of_the_service() {
    let bounds = Bounds::of(SERVICE).expect("bounds");
    assert_eq!((bounds.stale_after, bounds.keep_alive), (secs(6), secs(2)));
    assert_eq!(bounds.shortest(), secs(9));
    assert!(
        bounds.keep_alive * 3 <= bounds.shortest(),
        "a keep-alive falls in every window"
    );
    assert!(Bounds::of("services: {}").is_err());
    assert!(Bounds::of(": not yaml").is_err());
}

#[test]
fn a_setting_that_leaves_no_keep_alive_in_a_window_is_refused() {
    let compose = SERVICE.replace("STREAM_KEEP_ALIVE: 2s", "STREAM_KEEP_ALIVE: 4s");
    assert_ne!(compose, SERVICE, "the file sets a keep-alive of 2s");
    assert!(
        Bounds::of(&compose)
            .expect_err("too long")
            .contains("a third")
    );
}

#[test]
fn the_window_is_valid_from_the_stale_bound_plus_three_seconds_to_fifteen() {
    let bounds = Bounds::of(SERVICE).expect("bounds");
    assert_eq!(bounds.window(None), Ok(secs(10)));
    assert_eq!(bounds.window(Some("9")), Ok(secs(9)));
    assert_eq!(bounds.window(Some(" 15 ")), Ok(secs(15)));
    for bad in ["8", "16", "0", "ten", "", "-1", "9.5"] {
        assert!(bounds.window(Some(bad)).is_err(), "{bad:?}");
    }
}

#[test]
fn every_window_keeps_the_deadlines_inside_the_lifetime_of_a_token() {
    for window in [secs(9), secs(10), secs(15)] {
        assert!(
            crate::tokens::budget_fits(deadlines(window), Duration::ZERO),
            "{window:?}"
        );
    }
    assert!(deadlines(secs(15)) > deadlines(secs(9)));
}

#[test]
fn the_outage_reaches_the_report_in_milliseconds() {
    let observation = Observation {
        window: secs(10),
        measured: Duration::from_millis(10_040),
        health_failed_at: Some(secs(1)),
        served: 20,
        fenced_answers: 0,
        peak: Duration::from_millis(10_900),
        recovery: Some(Duration::from_millis(1_200)),
        streams: Vec::new(),
    };
    let outage = outage_of(&observation);
    assert_eq!(
        (
            outage.window,
            outage.recovery,
            outage.peak_proof_age,
            outage.bound
        ),
        (10_040, 1_200, 10_900, 30_000)
    );
    let _round_trip: Observation =
        serde_json::from_str(&serde_json::to_string(&observation).expect("JSON"))
            .expect("an observation");
}

#[test]
fn the_feature_is_the_destructive_one_and_not_pending() {
    let text = include_str!("../features/99_s7_kafka_outage.feature");
    let found = crate::pending::scan_text("99_s7_kafka_outage.feature", text).expect("a feature");
    assert_eq!(found.len(), 1);
    for tag in ["S7", "org", "destructive"] {
        assert!(found[0].tags.contains(&tag.to_owned()), "{tag}");
    }
    assert!(!found[0].tags.contains(&"pending".to_owned()));
}

#[test]
fn the_hard_bound_is_read_from_the_compose_file_of_iam() {
    use crate::steps::s7::timeline::hard_bound_of;
    let real = include_str!("../compose/compose.iam.yml");
    assert_eq!(hard_bound_of(real), Ok(Duration::from_secs(30)));
    assert_eq!(*HARD_BOUND, Duration::from_secs(30));
    let longer = "services:\n  iam-gateway:\n    environment:\n      FRESHNESS_HARD_BOUND: 45s\n";
    assert_eq!(hard_bound_of(longer), Ok(Duration::from_secs(45)));
    let error =
        hard_bound_of("services:\n  iam-gateway:\n    environment: {}\n").expect_err("none");
    assert!(error.contains("FRESHNESS_HARD_BOUND"), "{error}");
}

#[test]
fn the_setting_is_checked_before_the_run_whether_or_not_the_scenario_is_selected() {
    assert_eq!(check_setting(None), Ok(()));
    assert_eq!(check_setting(Some("9")), Ok(()));
    assert!(
        check_setting(Some("abc"))
            .expect_err("not a number")
            .contains("whole seconds")
    );
    assert!(
        check_setting(Some("8"))
            .expect_err("too short")
            .contains("must be from")
    );
    assert!(
        check_setting(Some("16"))
            .expect_err("too long")
            .contains("to 15 s")
    );
}
