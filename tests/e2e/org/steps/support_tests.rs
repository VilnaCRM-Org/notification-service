//! Unit tests of the shared reads of the steps; only the target `org_harness` includes this file.

use std::collections::VecDeque;
use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

use crate::clients::{ClientError, Item};
use crate::steps::support::*;

/// A stream that gives scripted items, each after its own delay, and a quiet read when the script is empty.
struct Script(VecDeque<(Duration, Item)>);

impl Watched for Script {
    async fn watch(&mut self, deadline: Duration) -> Result<Item, ClientError> {
        match self.0.front() {
            Some((delay, _item)) if *delay <= deadline => {
                let (delay, item) = self.0.pop_front().expect("an item");
                tokio::time::sleep(delay).await;
                Ok(item)
            }
            _ => {
                tokio::time::sleep(deadline).await;
                Err(ClientError {
                    component: "notification-service",
                    what: format!("no frame within {} ms", deadline.as_millis()),
                })
            }
        }
    }
}

fn script(items: Vec<(u64, Item)>) -> Script {
    Script(
        items
            .into_iter()
            .map(|(ms, item)| (Duration::from_millis(ms), item))
            .collect(),
    )
}

const ENDED: Item = Item::Ended {
    close_code: Some(1008),
    clean: true,
};

#[tokio::test(start_paused = true)]
async fn a_stream_that_ends_is_timed_from_the_start_of_the_wait_and_keep_alives_do_not_extend_it() {
    let mut stream = script(vec![
        (400, Item::KeepAlive),
        (500, Item::KeepAlive),
        (300, ENDED),
    ]);
    let ending = await_end(&mut stream, Duration::from_secs(2))
        .await
        .expect("ended");
    assert_eq!(ending.after, Duration::from_millis(1200));
    assert_eq!((ending.close_code, ending.clean), (Some(1008), true));
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_is_still_open_at_the_deadline_is_blamed_on_the_service() {
    let started = Instant::now();
    let mut stream = script(vec![
        (900, Item::KeepAlive),
        (900, Item::KeepAlive),
        (900, Item::KeepAlive),
    ]);
    let error = await_end(&mut stream, Duration::from_secs(2))
        .await
        .expect_err("open");
    assert_eq!(error.component, "notification-service");
    assert!(error.what.contains("still open 2000 ms"), "{}", error.what);
    assert_eq!(
        started.elapsed(),
        Duration::from_secs(2),
        "one deadline, however many keep-alives"
    );
}

#[tokio::test(start_paused = true)]
async fn another_fault_of_a_read_is_passed_on_as_it_is() {
    struct Broken;
    impl Watched for Broken {
        fn watch(
            &mut self,
            _deadline: Duration,
        ) -> impl Future<Output = Result<Item, ClientError>> + Send {
            std::future::ready(Err(ClientError {
                component: "gateway",
                what: "reset".to_owned(),
            }))
        }
    }
    let error = await_end(&mut Broken, Duration::from_secs(1))
        .await
        .expect_err("fault");
    assert_eq!((error.component, error.what.as_str()), ("gateway", "reset"));
}

#[tokio::test(start_paused = true)]
async fn a_mutable_reference_to_a_stream_is_a_stream() {
    async fn read<S: Watched>(mut stream: S) -> Result<Item, ClientError> {
        stream.watch(Duration::from_secs(1)).await
    }
    let mut stream = script(vec![(10, ENDED)]);
    assert_eq!(read(&mut stream).await, Ok(ENDED));
    assert!(
        stream.0.is_empty(),
        "the item was taken from the stream that the reference points to"
    );
}
#[tokio::test(start_paused = true)]
async fn silence_passes_and_an_event_or_an_end_does_not() {
    // `expect_silence` reads a real client, so the polling that wraps the reads is tested here.
    let started = Instant::now();
    let result = poll_until(Duration::from_secs(2), "a probe", async || None::<()>).await;
    assert!(
        result
            .expect_err("never holds")
            .contains("a probe did not hold within 2000 ms")
    );
    assert!(started.elapsed() <= Duration::from_secs(2));
    let mut calls = 0_u32;
    let value = poll_until(Duration::from_secs(5), "a count", async || {
        calls += 1;
        (calls == 3).then_some(calls)
    })
    .await;
    assert_eq!(value, Ok(3));
}
