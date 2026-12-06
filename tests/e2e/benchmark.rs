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

    /// The subscribers each run registers, with the types each of them holds.
    const RUNS: [(usize, usize); 4] = [(100_000, 1), (100_000, 10), (5_000, 1), (5_000, 10)];

    fn types(count: usize) -> std::collections::BTreeSet<EventType> {
        (0..count)
            .map(|index| EventType::new(format!("bench.t{index}")).unwrap())
            .collect()
    }

    /// Registers `subscribers` connections of `held` types each, all with policy version 1.
    fn register(
        hub: &Arc<Hub>,
        clock: &SettableClock,
        subscribers: usize,
        held: usize,
    ) -> Vec<Subscriber> {
        let types = types(held);
        (0..subscribers)
            .map(|_| {
                let identity =
                    StreamIdentity::new(None, None, Some(PolicyVersion::from_i64(1).unwrap()));
                hub.register(&types, &Scope::default(), identity, clock)
                    .unwrap()
            })
            .collect()
    }

    /// Delivers events of the first type until `stop`; returns the longest one `deliver` took.
    fn deliver_until(hub: &Hub, stop: &AtomicBool) -> Duration {
        let mut longest = Duration::ZERO;
        let mut sequence = 1_u64;
        while !stop.load(Ordering::Acquire) {
            let event = stored_event(sequence, "bench.t0", r#"{"n":1}"#);
            let started = Instant::now();
            hub.deliver(&event);
            longest = longest.max(started.elapsed());
            sequence = sequence.saturating_add(1);
        }
        longest
    }

    async fn run(subscribers: usize, held: usize) {
        let clock = SettableClock::at(SystemTime::UNIX_EPOCH);
        let hub = Hub::with_clock(
            HubSettings {
                max_subscribers: subscribers,
                buffer: 1,
            },
            Arc::new(test_support::metrics::RecordingMetrics::new()),
            Arc::new(clock.clone()),
        );
        hub.start(Cursor::new(0));
        let streams = register(&hub, &clock, subscribers, held);
        let stop = Arc::new(AtomicBool::new(false));
        let delivering = {
            let (hub, stop) = (Arc::clone(&hub), Arc::clone(&stop));
            tokio::task::spawn_blocking(move || deliver_until(&hub, &stop))
        };
        tokio::time::sleep(Duration::from_millis(50)).await;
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
        let stall = delivering.await.unwrap();
        println!(
            "{subscribers} subscribers, {held} types each: closed {ended} in {elapsed:?}, longest delivery {stall:?}"
        );
        drop(streams);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "benchmark: run by hand, see the module documentation"]
    async fn a_global_closure_over_many_subscribers() {
        for (subscribers, held) in RUNS {
            run(subscribers, held).await;
        }
    }
}
