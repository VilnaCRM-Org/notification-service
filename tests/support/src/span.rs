//! Span capture for tests: a minimal `tracing` subscriber that records the spans of one thread
//! with their fields, the fields recorded after their creation and how often each was entered.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::subscriber::DefaultGuard;
use tracing::{Event, Metadata, Subscriber};

/// One recorded span.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpanRecord {
    /// The name of the span.
    pub name: String,
    /// The fields as `(name, value)` pairs, in the order they were first recorded.
    pub fields: Vec<(String, String)>,
    /// How many times the span was entered.
    pub entered: usize,
}

impl SpanRecord {
    /// The value of the field `name`, if the span has it.
    #[must_use]
    pub fn field(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|(field, _value)| field == name)
            .map(|(_field, value)| value.as_str())
    }
}

/// Records every span of the current thread while the guard of [`SpanRecorder::install`] lives.
#[derive(Debug, Clone, Default)]
pub struct SpanRecorder {
    spans: Arc<Mutex<Vec<SpanRecord>>>,
    entered: Arc<Mutex<Vec<Id>>>,
    next: Arc<AtomicU64>,
}

struct Fields<'a>(&'a mut Vec<(String, String)>);

impl Fields<'_> {
    fn put(&mut self, field: &Field, value: String) {
        match self
            .0
            .iter_mut()
            .find(|(name, _value)| name == field.name())
        {
            Some((_name, slot)) => *slot = value,
            None => self.0.push((field.name().to_owned(), value)),
        }
    }
}

impl Visit for Fields<'_> {
    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field, value.to_owned());
    }

    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        self.put(field, format!("{value:?}"));
    }
}

impl SpanRecorder {
    /// Installs a recorder as the default subscriber of this thread.
    #[must_use]
    pub fn install() -> (Self, DefaultGuard) {
        let recorder = Self::default();
        let guard = tracing::subscriber::set_default(recorder.clone());
        (recorder, guard)
    }

    /// The recorded spans, in the order they were created.
    #[must_use]
    pub fn spans(&self) -> Vec<SpanRecord> {
        self.locked().clone()
    }

    /// The names of the spans that are entered now, outermost first.
    #[must_use]
    pub fn open(&self) -> Vec<String> {
        let entered = self.entered.lock().unwrap_or_else(PoisonError::into_inner);
        let spans = self.locked();
        entered
            .iter()
            .filter_map(|id| spans.get(Self::index(id)))
            .map(|record| record.name.clone())
            .collect()
    }

    fn locked(&self) -> MutexGuard<'_, Vec<SpanRecord>> {
        self.spans.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn index(id: &Id) -> usize {
        usize::try_from(id.into_u64().saturating_sub(1)).unwrap_or(usize::MAX)
    }
}

impl Subscriber for SpanRecorder {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, span: &Attributes<'_>) -> Id {
        let mut record = SpanRecord {
            name: span.metadata().name().to_owned(),
            fields: Vec::new(),
            entered: 0,
        };
        span.record(&mut Fields(&mut record.fields));
        self.locked().push(record);

        Id::from_u64(self.next.fetch_add(1, Ordering::Relaxed).saturating_add(1))
    }

    fn record(&self, span: &Id, values: &Record<'_>) {
        if let Some(record) = self.locked().get_mut(Self::index(span)) {
            values.record(&mut Fields(&mut record.fields));
        }
    }

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, _event: &Event<'_>) {}

    fn enter(&self, span: &Id) {
        if let Some(record) = self.locked().get_mut(Self::index(span)) {
            record.entered = record.entered.saturating_add(1);
        }
        self.entered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(span.clone());
    }

    fn exit(&self, _span: &Id) {
        self.entered
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
    }
}

#[cfg(test)]
mod tests;
