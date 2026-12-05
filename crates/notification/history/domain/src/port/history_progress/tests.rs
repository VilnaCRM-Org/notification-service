use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use async_trait::async_trait;

use super::HistoryProgress;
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
struct Fixed(Option<u64>);

#[async_trait]
impl HistoryProgress for Fixed {
    async fn record(&self, up_to: u64) -> Result<(), HistoryError> {
        if up_to == 0 {
            Err(HistoryError::Unavailable)
        } else {
            Ok(())
        }
    }

    async fn processed(&self) -> Result<Option<u64>, HistoryError> {
        Ok(self.0)
    }
}

#[test]
fn the_port_is_used_as_a_shared_trait_object() {
    let progress: Arc<dyn HistoryProgress> = Arc::new(Fixed(Some(9)));

    assert_eq!(block_on(progress.record(1)), Ok(()));
    assert_eq!(block_on(progress.record(0)), Err(HistoryError::Unavailable));
    assert_eq!(block_on(progress.processed()), Ok(Some(9)));
}
