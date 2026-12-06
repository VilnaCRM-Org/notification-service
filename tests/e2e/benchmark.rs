//! The closure benchmark of the hub (story 2.2): how long a global closure takes and how long a
//! concurrent delivery waits for the registry mutex meanwhile.
//!
//! It is run by hand, in the development container, and its numbers go to the pull-request body:
//!
//! ```text
//! cargo test --locked -p e2e-tests --test benchmark -- --ignored --nocapture
//! ```
//!
//! It asserts nothing, runs neither in CI nor in the coverage run, and measures with
//! `tokio::time::Instant`. The target is 50 ms of closure time for 100 000 subscribers.
//!
//! Every subscriber stays armed and in the route map while the closure runs: each queue is larger
//! than the events delivered during a run, so no subscriber falls behind and no route is removed
//! before the closure. In the `partial` runs one subscriber in ten carries the policy version of
//! the closure and survives it, so the closure takes the single `retain` pass over every route
//! while a delivery waits for the mutex; in the `all` runs every subscriber ends and the indices
//! are cleared.

#[cfg(test)]
mod hub_closure {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, SystemTime};

    use event_stream_application::{Hub, HubSettings, StreamCloser as _, Subscriber};
    use event_stream_domain::{
        CloseWindow, Closure, ClosureTarget, Cursor, EventType, PolicyVersion, Scope,
        StreamIdentity,
    };
    use test_support::clock::SettableClock;
    use test_support::fixture::stored_event;
    use tokio::time::Instant;

    /// The subscribers each run registers and the types each holds.
    const RUNS: [(usize, usize); 4] = [(100_000, 1), (100_000, 10), (5_000, 1), (5_000, 10)];

    /// The frames each queue holds: more than the events one run delivers (`EVENT_BUDGET`).
    const BUFFER: usize = 1_024;

    /// The most events one run delivers, so that no queue (nobody reads them) ever fills.
    const EVENT_BUDGET: u64 = 900;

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

    /// Delivers events of the first type, at most `EVENT_BUDGET`, until `stop`; returns the longest
    /// one `deliver` took and how many subscribers fell behind.
    fn deliver_until(hub: &Hub, stop: &AtomicBool) -> (Duration, usize) {
        let mut longest = Duration::ZERO;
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
            longest = longest.max(started.elapsed());
            sequence = sequence.saturating_add(1);
            // Paced, so that the std mutex, which is not fair, does not starve the closure that
            // waits for it: the closure time is the time of the work, not of the wait for the lock.
            std::thread::sleep(Duration::from_micros(200));
        }
        (longest, behind)
    }

    async fn run(subscribers: usize, held: usize, survivors: bool) {
        let clock = SettableClock::at(SystemTime::UNIX_EPOCH);
        let hub = Hub::with_metrics(
            HubSettings {
                max_subscribers: subscribers,
                buffer: BUFFER,
            },
            Arc::new(test_support::metrics::RecordingMetrics::new()),
            Arc::new(clock),
        );
        hub.start(Cursor::new(0));
        let streams = register(&hub, subscribers, held, survivors);
        let stop = Arc::new(AtomicBool::new(false));
        let delivering = {
            let (hub, stop) = (Arc::clone(&hub), Arc::clone(&stop));
            tokio::task::spawn_blocking(move || deliver_until(&hub, &stop))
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
        let elapsed = started.elapsed();
        stop.store(true, Ordering::Release);
        let (stall, behind) = delivering.await.unwrap();
        let share = if survivors { "partial" } else { "all" };
        println!(
            "{subscribers} subscribers, {held} types each, {share}: {types_before} types routed before, closed {ended} in {elapsed:?}, longest delivery {stall:?}, {behind} fell behind"
        );
        drop(streams);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "benchmark: run by hand, see the module documentation"]
    async fn a_global_closure_over_many_subscribers() {
        for (subscribers, held) in RUNS {
            run(subscribers, held, true).await;
            run(subscribers, held, false).await;
        }
    }
}
