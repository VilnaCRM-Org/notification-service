//! The closure benchmark of the hub (story 2.2): how long a global closure takes, how long it holds
//! the registry mutex, and how long a delivery that overlaps it waits.
//!
//! It is run by hand, in the development container, as a **release** run: a debug build is 3 to 4
//! times slower and is not the evidence. Its numbers go to the pull-request body:
//!
//! ```text
//! cargo test --release --locked -p e2e-tests --test benchmark -- --ignored --nocapture
//! ```
//!
//! It asserts nothing, runs neither in CI nor in the coverage run. The target is 50 ms of closure
//! time for 100 000 subscribers (NFR-1).
//!
//! Every subscriber stays armed and in the route map while the closure runs: each queue is larger
//! than the events delivered during a run, so no subscriber falls behind and no route is removed
//! before the closure. In the `partial` runs one subscriber in ten carries the policy version of
//! the closure and survives it; in the `all` runs every subscriber ends.
//!
//! Each configuration runs twice:
//!
//! - `paced`: one delivery every 200 us. The closure does not have to win the registry mutex from a
//!   deliverer that relocks at once, so its time is the time of its work. The delivery that
//!   overlaps the closure is reported as `overlap`, apart from the `fan-out` of the deliveries that
//!   do not overlap it.
//! - `unpaced`: deliveries back to back, no sleep. This is the regression check of the writer gate
//!   (M1): without the gate the closure waits for seconds for the mutex, with it for one delivery.
//!
//! The closure's time is split. `wait` is the time to the mutex, read from the instant the hub
//! asked its clock, which it does right after it got the mutex; `hold` runs from there to the first
//! probe of the mutex that was blocked meanwhile; `after` is what follows (the wakes and the
//! drops of the senders, outside the mutex).

#[cfg(test)]
mod hub_closure {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex, PoisonError};
    use std::time::{Duration, SystemTime};

    use event_stream_application::{Hub, HubSettings, StreamCloser as _, Subscriber};
    use event_stream_domain::{
        CloseWindow, Closure, ClosureTarget, Cursor, EventType, PolicyVersion, Scope,
        StreamIdentity,
    };
    use shared_domain::Clock;
    use test_support::fixture::stored_event;
    use tokio::time::Instant;

    /// The subscribers each run registers and the types each holds.
    const RUNS: [(usize, usize); 4] = [(100_000, 1), (100_000, 10), (5_000, 1), (5_000, 10)];

    /// The frames each queue holds: more than the events one run delivers (`EVENT_BUDGET`).
    const BUFFER: usize = 1_024;

    /// The most events one run delivers, so that no queue (nobody reads them) ever fills.
    const EVENT_BUDGET: u64 = 900;

    /// A clock that stays at the epoch and remembers when it was last read. The hub reads it once
    /// per closure, right after it got the registry mutex, so the stamp is the start of the hold.
    #[derive(Debug, Clone)]
    struct StampingClock(Arc<Mutex<Instant>>);

    impl Clock for StampingClock {
        fn now(&self) -> SystemTime {
            *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Instant::now();
            SystemTime::UNIX_EPOCH
        }
    }

    fn types(count: usize) -> std::collections::BTreeSet<EventType> {
        (0..count)
            .map(|index| EventType::new(format!("bench.t{index}")).unwrap())
            .collect()
    }

    /// Registers `subscribers` connections of `held` types each with policy version 1, except
    /// every tenth one when `survivors` is set, which carries version 2 and survives the closure.
    fn register(
        hub: &Arc<Hub>,
        subscribers: usize,
        held: usize,
        survivors: bool,
    ) -> Vec<Subscriber> {
        let types = types(held);
        (0..subscribers)
            .map(|index| {
                let version = if survivors && index % 10 == 0 { 2 } else { 1 };
                let identity = StreamIdentity::new(
                    None,
                    None,
                    Some(PolicyVersion::from_i64(version).unwrap()),
                );
                hub.register(&types, &Scope::default(), identity).unwrap()
            })
            .collect()
    }

    /// One run: how many subscribers hold how many types each, whether a tenth of them survives
    /// the closure, and whether the deliveries are paced.
    #[derive(Debug, Clone, Copy)]
    struct Config {
        subscribers: usize,
        held: usize,
        survivors: bool,
        paced: bool,
    }

    type Spans = Vec<(Instant, Instant)>;

    /// Delivers events of the first type, at most `EVENT_BUDGET`, until `stop`, paced or back to
    /// back; returns the span of each delivery and how many subscribers fell behind.
    fn deliver_until(hub: &Hub, stop: &AtomicBool, paced: bool) -> (Spans, usize) {
        let mut spans = Vec::new();
        let mut behind = 0_usize;
        let mut sequence = 1_u64;
        while !stop.load(Ordering::Acquire) {
            if sequence > EVENT_BUDGET {
                std::thread::yield_now();
                continue;
            }
            let event = stored_event(sequence, "bench.t0", r#"{"n":1}"#);
            let started = Instant::now();
            if let Some(delivery) = hub.deliver(&event) {
                behind = behind.saturating_add(delivery.behind);
            }
            spans.push((started, Instant::now()));
            sequence = sequence.saturating_add(1);
            if paced {
                std::thread::sleep(Duration::from_micros(200));
            }
        }
        (spans, behind)
    }

    /// Takes the registry mutex briefly every 50 us and records when it got it: the probe that
    /// was blocked by the closure returns when the closure released the mutex.
    fn probe_until(hub: &Hub, stop: &AtomicBool) -> Spans {
        let mut spans = Vec::new();
        while !stop.load(Ordering::Acquire) {
            let started = Instant::now();
            let _types = hub.type_count();
            spans.push((started, Instant::now()));
            std::thread::sleep(Duration::from_micros(50));
        }
        spans
    }

    fn median(mut values: Vec<Duration>) -> Duration {
        values.sort();
        values.get(values.len() / 2).copied().unwrap_or_default()
    }

    async fn run(config: Config) {
        let Config {
            subscribers,
            held,
            survivors,
            paced,
        } = config;
        let stamp = Arc::new(Mutex::new(Instant::now()));
        let hub = Hub::with_metrics(
            HubSettings {
                max_subscribers: subscribers,
                buffer: BUFFER,
            },
            Arc::new(test_support::metrics::RecordingMetrics::new()),
            Arc::new(StampingClock(Arc::clone(&stamp))),
        );
        hub.start(Cursor::new(0));
        let streams = register(&hub, subscribers, held, survivors);
        let stop = Arc::new(AtomicBool::new(false));
        let delivering = {
            let (hub, stop) = (Arc::clone(&hub), Arc::clone(&stop));
            tokio::task::spawn_blocking(move || deliver_until(&hub, &stop, paced))
        };
        let probing = {
            let (hub, stop) = (Arc::clone(&hub), Arc::clone(&stop));
            tokio::task::spawn_blocking(move || probe_until(&hub, &stop))
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
        let types_before = hub.type_count();
        let closure = Closure::new(
            ClosureTarget::All,
            SystemTime::UNIX_EPOCH,
            Some(PolicyVersion::from_i64(2).unwrap()),
        );
        let started = Instant::now();
        let ended = hub.close_streams(
            &closure,
            CloseWindow::new(Duration::from_secs(30), Duration::from_secs(600)),
        );
        let finished = Instant::now();
        let acquired = *stamp.lock().unwrap_or_else(PoisonError::into_inner);
        stop.store(true, Ordering::Release);
        let (deliveries, behind) = delivering.await.unwrap();
        let probes = probing.await.unwrap();
        report(
            config,
            (types_before, ended, behind),
            (started, acquired, finished),
            &deliveries,
            &probes,
        );
        drop(streams);
    }

    fn report(
        config: Config,
        counts: (usize, usize, usize),
        closure: (Instant, Instant, Instant),
        deliveries: &Spans,
        probes: &Spans,
    ) {
        let Config {
            subscribers,
            held,
            survivors,
            paced,
        } = config;
        let (types_before, ended, behind) = counts;
        let (started, acquired, finished) = closure;
        let released = probes
            .iter()
            .filter(|(_, end)| *end > acquired)
            .map(|(_, end)| *end)
            .min();
        let locked = released.map(|at| at.saturating_duration_since(acquired));
        let after = released.map(|at| finished.saturating_duration_since(at));
        let (overlapping, others): (Vec<_>, Vec<_>) = deliveries
            .iter()
            .partition(|(begin, end)| *begin <= finished && *end >= started);
        let overlap = overlapping
            .iter()
            .map(|(begin, end)| end.duration_since(*begin))
            .max();
        let own: Vec<Duration> = others
            .iter()
            .map(|(begin, end)| end.duration_since(*begin))
            .collect();
        let own_max = own.iter().copied().max();
        let own_median = median(own);
        let share = if survivors { "partial" } else { "all" };
        let mode = if paced { "paced" } else { "unpaced" };
        println!(
            "{subscribers:>6} subs, {held:>2} types, {share:<7} {mode:<7}: closed {ended} ({types_before} types routed before), \
             closure total {total:?} = wait {wait:?} + hold {locked:?} + after {after:?}; \
             overlap delivery {overlap:?}; fan-out of the others median {own_median:?} max {own_max:?}; \
             {behind} fell behind",
            total = finished.duration_since(started),
            wait = acquired.saturating_duration_since(started),
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "benchmark: run by hand, see the module documentation"]
    async fn a_global_closure_over_many_subscribers() {
        let configs = RUNS.into_iter().flat_map(|(subscribers, held)| {
            [true, false].into_iter().flat_map(move |paced| {
                [true, false].into_iter().map(move |survivors| Config {
                    subscribers,
                    held,
                    survivors,
                    paced,
                })
            })
        });
        for config in configs {
            run(config).await;
        }
    }
}
