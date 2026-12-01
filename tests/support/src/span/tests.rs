use super::SpanRecorder;

#[test]
fn a_span_is_recorded_with_its_fields_the_later_ones_and_its_entries() {
    let (recorder, _guard) = SpanRecorder::install();

    let first = tracing::info_span!("first", a = "x", b = 2, c = tracing::field::Empty);
    let second = tracing::info_span!("second");
    first.record("c", 3);
    first.record("a", "y");
    drop(first.enter());
    drop(first.enter());
    drop(second.enter());

    let spans = recorder.spans();
    assert_eq!(spans.len(), 2);
    assert_eq!(spans[0].name, "first");
    assert_eq!(
        spans[0].fields,
        vec![
            ("a".to_owned(), "y".to_owned()),
            ("b".to_owned(), "2".to_owned()),
            ("c".to_owned(), "3".to_owned())
        ]
    );
    assert_eq!(spans[0].field("b"), Some("2"));
    assert_eq!(spans[0].field("missing"), None);
    assert_eq!(spans[0].entered, 2);
    assert_eq!(spans[1].name, "second");
    assert_eq!(spans[1].entered, 1);
    tracing::info!("an event is not a span");
    assert_eq!(recorder.spans().len(), 2);
}

#[test]
fn the_open_spans_are_the_entered_ones_outermost_first() {
    let (recorder, _guard) = SpanRecorder::install();

    assert_eq!(recorder.open(), Vec::<String>::new());
    let outer = tracing::info_span!("outer");
    let inner = tracing::info_span!("inner");
    let _outer = outer.enter();
    assert_eq!(recorder.open(), ["outer"]);
    {
        let _inner = inner.enter();
        assert_eq!(recorder.open(), ["outer", "inner"]);
    }
    assert_eq!(recorder.open(), ["outer"]);
}
