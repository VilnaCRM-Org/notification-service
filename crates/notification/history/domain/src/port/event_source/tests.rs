use std::task::{Context, Poll, Waker};

use async_trait::async_trait;

use super::{EventSource, SourceRecord};
use crate::error::HistoryError;

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
    }
}

#[derive(Debug)]
struct OneRecord;

#[async_trait]
impl EventSource for OneRecord {
    async fn poll(&mut self, max_records: usize) -> Result<Vec<SourceRecord>, HistoryError> {
        Ok(vec![
            SourceRecord {
                value: Some(b"{}".to_vec()),
                offset: 0,
            };
            max_records
        ])
    }

    async fn commit(&mut self) -> Result<(), HistoryError> {
        Err(HistoryError::Unavailable)
    }

    fn position(&self) -> Option<u64> {
        Some(7)
    }
}

#[test]
fn the_source_is_used_as_a_boxed_trait_object() {
    let mut source: Box<dyn EventSource> = Box::new(OneRecord);

    assert_eq!(block_on(source.poll(2)).map(|records| records.len()), Ok(2));
    assert_eq!(block_on(source.commit()), Err(HistoryError::Unavailable));
    assert_eq!(source.position(), Some(7));
}

#[test]
fn debug_output_shows_the_size_of_the_value_and_never_the_value() {
    let record = SourceRecord {
        value: Some(b"{\"userId\":\"secret\"}".to_vec()),
        offset: 41,
    };

    assert_eq!(
        format!("{record:?}"),
        "SourceRecord { bytes: Some(19), .. }"
    );
    assert_eq!(
        format!(
            "{:?}",
            SourceRecord {
                value: None,
                offset: 0
            }
        ),
        "SourceRecord { bytes: None, .. }"
    );
}
