use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::WarningBound;

#[derive(Debug)]
struct EveryThird(AtomicU64);

impl WarningBound for EveryThird {
    fn admit(&self, _operation: &'static str, _reason: &'static str) -> Option<u64> {
        let seen = self.0.fetch_add(1, Ordering::SeqCst);
        seen.is_multiple_of(3).then_some(seen.saturating_sub(1))
    }
}

#[test]
fn the_bound_is_used_as_a_shared_trait_object() {
    let bound: Arc<dyn WarningBound> = Arc::new(EveryThird(AtomicU64::new(0)));

    assert_eq!(bound.admit("publish", "unavailable"), Some(0));
    assert_eq!(bound.admit("publish", "unavailable"), None);
    assert_eq!(bound.admit("publish", "unavailable"), None);
    assert_eq!(bound.admit("publish", "unavailable"), Some(2));
}
