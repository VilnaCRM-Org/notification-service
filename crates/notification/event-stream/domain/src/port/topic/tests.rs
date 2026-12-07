use std::error::Error as _;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::SystemTime;

use async_trait::async_trait;

use super::{Batch, Refusal, Refused, TopicError, TopicProbe, TopicRecord, TopicReplay, TopicTail};
use crate::value_object::cursor::Cursor;
use crate::value_object::offset::Offset;
use crate::value_object::watermarks::Watermarks;

fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = std::pin::pin!(future);
    let mut context = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut context) {
            return output;
        }
    }
}

const WATERMARKS: Watermarks = Watermarks {
    earliest: Cursor::new(2),
    end: Cursor::new(5),
};

/// A one-record topic, enough to prove that the traits are used as trait objects.
#[derive(Debug)]
struct OneRecord {
    position: Cursor,
}

const fn one_record() -> OneRecord {
    OneRecord {
        position: Cursor::START,
    }
}

fn batch_from(position: Cursor) -> Result<Batch, TopicError> {
    if position < WATERMARKS.earliest {
        return Err(TopicError::BelowEarliest {
            earliest: WATERMARKS.earliest,
        });
    }
    Ok(Batch {
        records: vec![TopicRecord {
            offset: Offset::new(4),
            value: Some(b"{}".to_vec()),
            timestamp: SystemTime::UNIX_EPOCH,
            traceparent: None,
        }],
        next: WATERMARKS.end,
    })
}

#[async_trait]
impl TopicProbe for OneRecord {
    async fn partition_count(&self) -> Result<Option<u32>, TopicError> {
        Ok(Some(1))
    }

    async fn watermarks(&self) -> Result<Watermarks, TopicError> {
        Ok(WATERMARKS)
    }

    async fn offset_at(&self, time: SystemTime) -> Result<Option<Cursor>, TopicError> {
        Ok((time <= SystemTime::UNIX_EPOCH).then_some(Cursor::new(4)))
    }
}

#[async_trait]
impl TopicTail for OneRecord {
    async fn seek(&mut self, position: Cursor) -> Result<(), TopicError> {
        self.position = position;
        Ok(())
    }

    async fn fetch(&mut self) -> Result<Batch, TopicError> {
        batch_from(self.position)
    }
}

#[async_trait]
impl TopicReplay for OneRecord {
    async fn page(&self, from: Cursor) -> Result<Batch, TopicError> {
        batch_from(from)
    }
}

#[test]
fn the_probe_is_used_as_a_shared_trait_object() {
    let probe: Arc<dyn TopicProbe> = Arc::new(one_record());

    assert_eq!(block_on(probe.partition_count()).unwrap(), Some(1));
    assert_eq!(block_on(probe.watermarks()).unwrap(), WATERMARKS);
    assert_eq!(
        block_on(probe.offset_at(SystemTime::UNIX_EPOCH)).unwrap(),
        Some(Cursor::new(4))
    );
}

#[test]
fn the_tail_is_used_as_an_owned_trait_object() {
    let mut tail: Box<dyn TopicTail> = Box::new(one_record());

    assert!(matches!(
        block_on(tail.fetch()),
        Err(TopicError::BelowEarliest { earliest }) if earliest == Cursor::new(2)
    ));
    block_on(tail.seek(Cursor::new(3))).unwrap();
    let batch = block_on(tail.fetch()).unwrap();

    assert_eq!(batch.next, Cursor::new(5));
    assert_eq!(batch.records[0].offset, Offset::new(4));
}

#[test]
fn the_replay_is_used_as_a_shared_trait_object() {
    let replay: Arc<dyn TopicReplay> = Arc::new(one_record());

    let batch = block_on(replay.page(Cursor::new(2))).unwrap();

    assert_eq!(
        batch.records,
        vec![TopicRecord {
            offset: Offset::new(4),
            value: Some(b"{}".to_vec()),
            timestamp: SystemTime::UNIX_EPOCH,
            traceparent: None,
        }]
    );
}

#[test]
fn unavailable_keeps_its_source_in_the_error_chain() {
    let error = TopicError::Unavailable("connection refused".into());

    assert_eq!(error.to_string(), "the topic is unavailable");
    assert_eq!(
        error.source().map(ToString::to_string).as_deref(),
        Some("connection refused")
    );
}

#[test]
fn below_earliest_names_the_rule_and_has_no_source() {
    let error = TopicError::BelowEarliest {
        earliest: Cursor::new(9),
    };

    assert_eq!(
        error.to_string(),
        "the position is below the earliest retained offset"
    );
    assert!(error.source().is_none());
}

#[test]
fn a_topic_error_has_exactly_two_variants() {
    let describe = |error: &TopicError| match error {
        TopicError::Unavailable(_) => "unavailable",
        TopicError::BelowEarliest { .. } => "below earliest",
    };

    assert_eq!(
        describe(&TopicError::Unavailable("x".into())),
        "unavailable"
    );
    assert_eq!(
        describe(&TopicError::BelowEarliest {
            earliest: Cursor::START
        }),
        "below earliest"
    );
}

/// An error that wraps `source`, so that a refusal can sit deeper in the chain than the first
/// source.
#[derive(Debug, thiserror::Error)]
#[error("outer")]
struct Wrapper(#[source] Box<dyn std::error::Error + Send + Sync>);

#[test]
fn a_refusal_in_the_chain_of_unavailable_is_found() {
    let refused = Refused {
        refusal: Refusal::Tls,
        source: "bad certificate".into(),
    };

    let direct = TopicError::Unavailable(Box::new(refused));

    assert_eq!(direct.refusal(), Some(Refusal::Tls));
}

#[test]
fn a_refusal_deeper_in_the_chain_is_found() {
    let refused = Refused {
        refusal: Refusal::Credentials,
        source: "bad password".into(),
    };

    let nested = TopicError::Unavailable(Box::new(Wrapper(Box::new(refused))));

    assert_eq!(nested.refusal(), Some(Refusal::Credentials));
}

#[test]
fn an_unavailable_error_without_a_refusal_and_below_earliest_have_none() {
    let plain = TopicError::Unavailable(Box::new(Wrapper("connection reset".into())));
    let below = TopicError::BelowEarliest {
        earliest: Cursor::START,
    };

    assert_eq!(plain.refusal(), None);
    assert_eq!(below.refusal(), None);
}

#[test]
fn a_refusal_names_its_kind_and_keeps_the_client_error_as_its_source() {
    let refused = Refused {
        refusal: Refusal::Tls,
        source: "unknown issuer".into(),
    };

    assert_eq!(refused.to_string(), "the TLS handshake failed");
    assert_eq!(
        refused.source().map(ToString::to_string).as_deref(),
        Some("unknown issuer")
    );
    assert_eq!(
        Refusal::Credentials.to_string(),
        "the SASL credentials were rejected"
    );
}

#[test]
fn a_record_may_have_no_value() {
    let record = TopicRecord {
        offset: Offset::new(0),
        value: None,
        timestamp: SystemTime::UNIX_EPOCH,
        traceparent: None,
    };

    assert_eq!(record.clone(), record);
    assert!(record.value.is_none());
}
