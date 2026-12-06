use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use event_stream_domain::{
    CatchUpCursor, CatchUpEpoch, CatchUpFrame, CatchUpOutcome, Cursor, EventType,
    NotificationsError, Offset, OwnerNotifications, Replay, ReplayRequest, Scope, ScopeId,
    TopicRecord, TopicReplay,
};
use rstest::rstest;
use test_support::catch_up::metrics::RecordingCatchUpMetrics;
use test_support::catch_up::{FakeNotification, FakeOwnerNotifications};
use test_support::static_topic::StaticTopic;

use super::{CatchUpFeed, CatchUpRequest, FeedEnd, FeedItem, FeedStep, Signal};
use crate::http::frame::Frame;
use crate::http::hub::HubSettings;
use crate::http::subscription::{EndReason, ReplaySettings};
use crate::http::test_node::{Node, REPLAY};
use crate::settings::StoreWait;

const EPOCH: &str = "0123456789abcdef";
const HUB: HubSettings = HubSettings {
    max_subscribers: 8,
    buffer: 1_000,
};

fn scope_id(text: &str) -> ScopeId {
    ScopeId::new(text.to_owned()).unwrap()
}

fn event_type(name: &str) -> EventType {
    EventType::new(name.to_owned()).unwrap()
}

fn cursor_at(key: u64) -> CatchUpCursor {
    CatchUpCursor::at(&CatchUpEpoch::new(EPOCH.to_owned()).unwrap(), key).unwrap()
}

fn cursor_text(key: u64) -> String {
    format!("n1.{EPOCH}.{key}")
}

/// A node, a store and a recorder: the node's hub position and window floor are `position`.
struct Harness {
    node: Node,
    store: FakeOwnerNotifications,
    metrics: RecordingCatchUpMetrics,
}

fn harness_with(position: u64, window: usize, settings: ReplaySettings) -> Harness {
    harness_on(position, window, settings, HUB)
}

fn harness_on(position: u64, window: usize, settings: ReplaySettings, hub: HubSettings) -> Harness {
    harness_over(
        position,
        window,
        settings,
        hub,
        Arc::new(StaticTopic::empty()),
    )
}

fn harness_over(
    position: u64,
    window: usize,
    settings: ReplaySettings,
    hub: HubSettings,
    topic: Arc<dyn TopicReplay>,
) -> Harness {
    let store = FakeOwnerNotifications::new();
    store.keep(&["order.paid"]);
    store.set_mark(Some(Cursor::new(position)));
    Harness {
        node: Node::started(position, topic, settings, hub, window),
        store,
        metrics: RecordingCatchUpMetrics::new(),
    }
}

fn harness(position: u64) -> Harness {
    harness_with(position, 100, REPLAY)
}

fn request(cursor: CatchUpCursor, floor: u64, project: Option<&str>) -> CatchUpRequest {
    CatchUpRequest {
        owner: scope_id("u1"),
        types: vec![event_type("order.paid")],
        project: project.map(scope_id),
        cursor,
        floor: Cursor::new(floor),
    }
}

impl Harness {
    fn feed_for(&self, request: CatchUpRequest, wait: Duration) -> CatchUpFeed {
        let scope = Scope::new(Some(request.owner.clone()), request.project.clone());
        let types: Vec<&str> = request.types.iter().map(EventType::as_str).collect();
        let subscription = self.node.open_scoped(&types, scope, None);
        CatchUpFeed::new(
            subscription,
            Arc::new(self.store.clone()),
            request,
            StoreWait::new(wait).unwrap(),
            Arc::new(self.metrics.clone()),
        )
    }

    fn feed(&self) -> CatchUpFeed {
        self.feed_for(
            request(CatchUpCursor::origin(), 0, None),
            Duration::from_millis(200),
        )
    }

    /// Stores the notifications `keys` of the type `order.paid`.
    fn store_keys(&self, keys: impl IntoIterator<Item = u64>) {
        for key in keys {
            self.store.insert(FakeNotification::new(key, "order.paid"));
        }
    }

    /// A live event of the owner.
    fn live(&self, id: u64) {
        self.node.pass_scoped(id, "order.paid", Some("u1"), None);
    }
}

fn describe(item: &FeedItem) -> String {
    match item {
        FeedItem::Frame(frame) => format!("F{}", frame.id()),
        FeedItem::Signal(Signal::Live {
            retention_gap,
            cursor,
        }) => format!("live:{retention_gap}:{cursor}"),
        FeedItem::Signal(Signal::Behind { cursor }) => format!("behind:{cursor}"),
        FeedItem::Signal(Signal::Reset) => "reset".to_owned(),
    }
}

/// How long a test waits for the feed before it fails: a feed that went wrong must fail a test, not hang it.
const FEED_DEADLINE: Duration = Duration::from_secs(10);

/// `feed.next()` under the deadline: a step that never completes fails the test and never hangs it.
async fn next_item(feed: &mut CatchUpFeed) -> Option<FeedItem> {
    tokio::time::timeout(FEED_DEADLINE, feed.next())
        .await
        .expect("the feed must answer")
}

/// `feed.step()` under the deadline.
async fn step_of(feed: &mut CatchUpFeed) -> FeedStep {
    tokio::time::timeout(FEED_DEADLINE, feed.step())
        .await
        .expect("the step must complete")
}

/// `feed.live_step()` under the deadline.
async fn live_step_of(feed: &mut CatchUpFeed) -> FeedStep {
    tokio::time::timeout(FEED_DEADLINE, feed.live_step())
        .await
        .expect("the live step must complete")
}

async fn take(feed: &mut CatchUpFeed, count: usize) -> Vec<String> {
    let mut items = Vec::new();
    while items.len() < count {
        let item = tokio::time::timeout(FEED_DEADLINE, feed.next())
            .await
            .expect("the feed must answer")
            .expect("the feed must not end");
        items.push(describe(&item));
    }
    items
}

/// Every item up to and including the first signal.
async fn until_signal(feed: &mut CatchUpFeed) -> Vec<String> {
    let mut items = Vec::new();
    loop {
        let item = tokio::time::timeout(FEED_DEADLINE, feed.next())
            .await
            .expect("the feed must answer")
            .expect("the feed must not end");
        let signal = matches!(item, FeedItem::Signal(_));
        items.push(describe(&item));
        if signal {
            return items;
        }
    }
}

fn frames(keys: impl IntoIterator<Item = u64>) -> Vec<String> {
    keys.into_iter().map(|key| format!("F{key}")).collect()
}

async fn end_of(feed: &mut CatchUpFeed) -> FeedEnd {
    // A feed that never ends makes the helper fail after a few steps and never hang a test.
    for _ in 0..64 {
        if let FeedStep::End(end) = step_of(feed).await {
            return end;
        }
    }
    panic!("the feed did not end");
}

// ----- wait ---------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn nothing_is_written_until_the_mark_reaches_the_hub_position_then_everything_is_replayed() {
    let h = harness(1_000);
    h.store.set_mark(Some(Cursor::new(900)));
    h.store_keys([10, 20]);
    let mut feed = h.feed();
    let raiser = {
        let store = h.store.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            store.set_mark(Some(Cursor::new(1_000)));
        })
    };
    let started = tokio::time::Instant::now();

    let items = until_signal(&mut feed).await;

    raiser.await.unwrap();
    assert!(started.elapsed() >= Duration::from_millis(120));
    assert!(started.elapsed() < Duration::from_millis(200));
    assert_eq!(
        items,
        ["F10", "F20", &format!("live:false:{}", cursor_text(20))]
    );
    assert_eq!(h.store.replay_calls(), 1);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Live), 1);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::Replayed), 2);
}

#[tokio::test(start_paused = true)]
async fn a_mark_that_stays_below_the_position_ends_the_wait_and_the_window_delivers_the_rest() {
    let h = harness(1_000);
    for id in 1_001..=1_010 {
        h.live(id);
    }
    h.store.set_mark(Some(Cursor::new(1_004)));
    h.store_keys([1_002, 1_008]);
    let mut feed = h.feed();
    let started = tokio::time::Instant::now();

    let replayed = until_signal(&mut feed).await;
    let live = take(&mut feed, 6).await;

    assert!(started.elapsed() >= Duration::from_millis(200));
    assert_eq!(
        replayed,
        ["F1002", &format!("live:false:{}", cursor_text(1_002))]
    );
    assert_eq!(live, frames(1_005..=1_010));
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Live), 1);
    assert_eq!(h.store.replay_calls(), 1);
}

// ----- behind -------------------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn a_missing_mark_is_behind_without_a_replay_and_the_live_frames_carry_no_cursor() {
    let h = harness(1_000);
    h.store.set_mark(None);
    h.store_keys([10]);
    let given = cursor_at(5);
    let mut feed = h.feed_for(request(given.clone(), 0, None), Duration::from_millis(200));

    let items = until_signal(&mut feed).await;
    h.live(1_001);
    let live = tokio::time::timeout(Duration::from_secs(5), feed.next())
        .await
        .unwrap();

    assert_eq!(items, [format!("behind:{given}")]);
    assert_eq!(h.store.replay_calls(), 0);
    let Some(FeedItem::Frame(frame)) = live else {
        panic!("a live frame");
    };
    assert_eq!(frame.id(), "1001");
    assert!(!frame.json().as_str().contains("cursor"));
    assert!(
        !frame.carries_id(),
        "a stream that is behind must not move the Last-Event-ID of the browser"
    );
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Behind), 1);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Live), 0);
}

#[tokio::test(start_paused = true)]
async fn a_mark_below_the_window_floor_is_behind_too() {
    let h = harness(1_000);
    h.store.set_mark(Some(Cursor::new(500)));
    let mut feed = h.feed();

    let items = until_signal(&mut feed).await;

    assert_eq!(items, ["behind:0"]);
    assert_eq!(h.store.replay_calls(), 0);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Behind), 1);
}

#[tokio::test]
async fn a_replay_that_needs_kafka_after_the_window_moved_on_without_a_permit_is_behind() {
    let settings = ReplaySettings {
        permits: 0,
        ..REPLAY
    };
    let h = harness_with(1_000, 10, settings);
    for id in 1_001..=1_010 {
        h.live(id);
    }
    h.store.set_mark(Some(Cursor::new(1_005)));
    h.store_keys(1..=150);
    let mut feed = h.feed();
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    for id in 1_011..=1_020 {
        h.live(id);
    }

    let items = until_signal(&mut feed).await;

    assert_eq!(items.len(), 151);
    assert_eq!(
        items.last().unwrap(),
        &format!("behind:{}", cursor_text(150))
    );
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Behind), 1);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Live), 0);
    let Some(FeedItem::Frame(frame)) = next_item(&mut feed).await else {
        panic!("a live frame");
    };
    assert!(!frame.json().as_str().contains("cursor"));
    assert!(!frame.carries_id());
}

// ----- the replay ---------------------------------------------------------------------------------

#[tokio::test]
async fn the_replay_writes_keys_at_or_below_the_bound_and_stops_at_the_first_key_above_it() {
    let h = harness(230);
    h.store_keys(1..=250);
    let mut feed = h.feed();

    let items = until_signal(&mut feed).await;

    let mut expected = frames(1..=230);
    expected.push(format!("live:false:{}", cursor_text(230)));
    assert_eq!(items, expected);
    assert_eq!(h.store.replay_calls(), 3);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::Replayed), 230);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::FloorDropped), 0);
}

#[tokio::test]
async fn the_replay_pages_by_one_hundred_from_the_cursor_of_the_last_event() {
    let h = harness(230);
    h.store_keys(1..=250);
    let mut feed = h.feed();

    until_signal(&mut feed).await;

    let cursors: Vec<String> = h
        .store
        .requests()
        .iter()
        .map(|request| request.cursor.to_string())
        .collect();
    assert_eq!(
        cursors,
        ["0".to_owned(), cursor_text(100), cursor_text(200)]
    );
    assert!(
        h.store
            .requests()
            .iter()
            .all(|request| request.limit == 100)
    );
}

#[tokio::test]
async fn the_replay_ignores_the_floor_and_writes_every_key_after_the_cursor() {
    let h = harness(230);
    h.store_keys(1..=250);
    let mut feed = h.feed_for(
        request(CatchUpCursor::origin(), 40, None),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;

    let mut expected = frames(1..=230);
    expected.push(format!("live:false:{}", cursor_text(230)));
    assert_eq!(items, expected);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::FloorDropped), 0);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::Replayed), 230);
}

#[tokio::test]
async fn a_floor_above_every_replayed_key_still_replays_them_and_signals_the_last_one() {
    let h = harness(230);
    h.store_keys(1..=5);
    let mut feed = h.feed_for(
        request(CatchUpCursor::origin(), 100, None),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;

    let mut expected = frames(1..=5);
    expected.push(format!("live:false:{}", cursor_text(5)));
    assert_eq!(items, expected);
}

#[rstest]
#[case::origin_and_nothing(CatchUpCursor::origin(), 0, "0".to_owned())]
#[case::given_cursor_and_nothing(cursor_at(7), 0, cursor_text(7))]
#[case::floor_above_the_origin(CatchUpCursor::origin(), 9, "0".to_owned())]
#[case::floor_above_the_given_cursor(cursor_at(7), 90, cursor_text(7))]
#[case::floor_below_the_given_cursor(cursor_at(7), 3, cursor_text(7))]
#[tokio::test]
async fn nothing_replayed_signals_the_given_cursor_whatever_the_floor_is(
    #[case] given: CatchUpCursor,
    #[case] floor: u64,
    #[case] expected: String,
) {
    let h = harness(230);
    let mut feed = h.feed_for(request(given, floor, None), Duration::from_millis(200));

    let items = until_signal(&mut feed).await;

    assert_eq!(items, [format!("live:false:{expected}")]);
}

#[tokio::test]
async fn a_floor_inside_the_replay_repeats_the_keys_below_it_and_goes_live_after_the_bound() {
    // A reconnect holds the id 1_003 of a live frame and the stale cursor 5; the store is up to
    // date at 1_003: the replay writes every key after the cursor, then the live part starts after
    // the bound, so that no live frame at or below the last replayed key is written twice.
    let h = harness(1_003);
    h.store_keys(6..=9);
    h.store_keys(1_001..=1_003);
    let mut feed = h.feed_for(
        request(cursor_at(5), 1_003, None),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;
    h.live(1_004);
    let live = take(&mut feed, 1).await;

    let mut expected = frames([6, 7, 8, 9, 1_001, 1_002, 1_003]);
    expected.push(format!("live:false:{}", cursor_text(1_003)));
    assert_eq!(items, expected);
    assert_eq!(live, frames([1_004]));
}

#[tokio::test]
async fn the_retention_gap_of_any_page_is_in_the_live_signal() {
    let h = harness(230);
    h.store_keys(1..=150);
    h.store.set_retention_gap(true);
    let mut feed = h.feed();

    let items = until_signal(&mut feed).await;

    assert_eq!(
        items.last().unwrap(),
        &format!("live:true:{}", cursor_text(150))
    );
}

#[tokio::test]
async fn a_notification_inserted_after_the_first_page_above_the_bound_is_written_once_by_the_live_path()
 {
    let h = harness(230);
    h.store_keys(1..=150);
    h.store
        .insert_after_replay_call(1, FakeNotification::new(231, "order.paid"));
    h.live(231);
    let mut feed = h.feed();

    let mut items = until_signal(&mut feed).await;
    items.extend(take(&mut feed, 1).await);

    assert_eq!(
        items.iter().filter(|item| item.as_str() == "F231").count(),
        1
    );
    assert_eq!(items.last().unwrap(), "F231");
}

#[tokio::test]
async fn a_notification_inserted_after_the_first_page_at_or_below_the_bound_is_written_once_by_the_replay()
 {
    let h = harness(230);
    h.store_keys((1..=100).chain(151..=160));
    h.store
        .insert_after_replay_call(1, FakeNotification::new(150, "order.paid"));
    let mut feed = h.feed();

    let items = until_signal(&mut feed).await;

    assert_eq!(
        items.iter().filter(|item| item.as_str() == "F150").count(),
        1
    );
    assert_eq!(
        items.iter().filter(|item| item.starts_with('F')).count(),
        111
    );
}

#[tokio::test]
async fn the_frames_of_a_replay_are_in_arrival_order_with_strictly_increasing_ids() {
    let h = harness(230);
    h.store_keys([30, 10, 20, 150, 100]);
    let mut feed = h.feed();

    let items = until_signal(&mut feed).await;

    assert_eq!(
        items[..5],
        ["F10", "F20", "F30", "F100", "F150"].map(str::to_owned)
    );
}

#[tokio::test]
async fn a_replayed_frame_carries_the_stored_parameters_and_its_cursor() {
    let h = harness(230);
    h.store_keys([7]);
    let mut feed = h.feed();

    let Some(FeedItem::Frame(frame)) = next_item(&mut feed).await else {
        panic!("a replayed frame");
    };

    assert_eq!(
        frame.json().as_str(),
        format!(
            r#"{{"id":"7","type":"order.paid","data":{{"id":"{}","type":"order.paid","occurredAt":"2026-12-05T10:00:00.000Z","data":{{}},"cursor":"{}"}}}}"#,
            uuid::Uuid::from_u128(7).hyphenated(),
            cursor_text(7)
        )
    );
}

// ----- the matching table -------------------------------------------------------------------------

#[rstest]
#[case::other_type(&["order.shipped"], None, vec![4])]
#[case::user_only_stream_skips_project_notifications(&["order.paid", "order.shipped"], None, vec![1, 4])]
#[case::another_project(&["order.paid", "order.shipped"], Some("other"), vec![1, 4])]
#[case::own_project(&["order.paid", "order.shipped"], Some("p1"), vec![1, 2, 3, 4])]
#[case::own_project_and_one_type(&["order.paid"], Some("p1"), vec![1, 3])]
#[case::no_types(&[], None, vec![])]
#[tokio::test]
async fn the_replay_writes_exactly_the_rows_that_live_delivery_selects(
    #[case] types: &[&str],
    #[case] project: Option<&str>,
    #[case] expected: Vec<u64>,
) {
    let h = harness(230);
    h.store.keep(&["order.paid", "order.shipped"]);
    h.store.insert(FakeNotification::new(1, "order.paid"));
    h.store
        .insert(FakeNotification::new(2, "order.shipped").in_project("p1"));
    h.store
        .insert(FakeNotification::new(3, "order.paid").in_project("p1"));
    h.store.insert(FakeNotification::new(4, "order.shipped"));
    let mut feed_request = request(CatchUpCursor::origin(), 0, project);
    feed_request.types = types.iter().map(|name| event_type(name)).collect();
    let mut feed = h.feed_for(feed_request, Duration::from_millis(200));

    let items = until_signal(&mut feed).await;

    let mut written = frames(expected);
    let signal = written.last().map_or_else(
        || "0".to_owned(),
        |key| cursor_text(key.trim_start_matches('F').parse().unwrap()),
    );
    written.push(format!("live:false:{signal}"));
    assert_eq!(items, written);
}

// ----- live cursors -------------------------------------------------------------------------------

#[tokio::test]
async fn a_live_frame_of_a_kept_type_for_the_owner_carries_its_cursor() {
    let h = harness(230);
    let mut feed = h.feed();
    until_signal(&mut feed).await;
    h.live(231);

    let Some(FeedItem::Frame(frame)) = next_item(&mut feed).await else {
        panic!("a live frame");
    };

    let expected = format!(r#"{{"n":231,"cursor":"{}"}}"#, cursor_text(231));
    assert!(
        frame.json().as_str().contains(&expected),
        "{:?}",
        frame.json()
    );
    assert!(
        frame
            .sse()
            .windows(expected.len())
            .any(|w| w == expected.as_bytes())
    );
    assert!(frame.carries_id());
    let parsed: serde_json::Value = serde_json::from_str(frame.json().as_str()).unwrap();
    assert_eq!(parsed["data"]["cursor"], cursor_text(231));
}

#[tokio::test]
async fn a_live_frame_of_another_type_or_without_a_user_is_the_shared_frame() {
    let h = harness(230);
    let mut feed = h.feed();
    until_signal(&mut feed).await;
    h.node.pass_scoped(231, "order.paid", None, None);
    h.node.pass_scoped(232, "order.shipped", Some("u1"), None);
    h.node.pass_scoped(233, "order.paid", Some("u2"), None);
    h.live(234);

    let mut seen = Vec::new();
    for _ in 0..2 {
        let Some(FeedItem::Frame(frame)) = next_item(&mut feed).await else {
            panic!("a live frame");
        };
        seen.push((
            frame.id().to_owned(),
            frame.json().as_str().contains("cursor"),
        ));
    }

    assert_eq!(seen, [("231".to_owned(), false), ("234".to_owned(), true)]);
}

#[tokio::test]
async fn a_live_frame_whose_id_no_cursor_can_name_is_the_shared_frame() {
    let h = harness(230);
    let mut feed = h.feed();
    until_signal(&mut feed).await;
    h.live(1 << 53);

    let Some(FeedItem::Frame(frame)) = next_item(&mut feed).await else {
        panic!("a live frame");
    };

    assert_eq!(frame.id(), (1_u64 << 53).to_string());
    assert!(!frame.json().as_str().contains("cursor"));
}

#[tokio::test]
async fn try_next_returns_the_queued_items_then_the_ready_live_frames() {
    let h = harness(230);
    h.store_keys([1, 2]);
    let mut feed = h.feed();
    assert!(feed.try_next().is_none());

    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    let queued: Vec<String> = std::iter::from_fn(|| feed.try_next())
        .map(|item| describe(&item))
        .take(3)
        .collect();
    h.live(231);
    h.node.pass_scoped(232, "order.paid", None, None);
    // A subscription that was moved takes its first live frame through a step.
    let first = next_item(&mut feed).await.unwrap();
    let live: Vec<String> = std::iter::once(describe(&first))
        .chain(std::iter::from_fn(|| feed.try_next()).map(|item| describe(&item)))
        .collect();

    assert_eq!(
        queued,
        ["F1", "F2", &format!("live:false:{}", cursor_text(2))]
    );
    assert_eq!(live, ["F231", "F232"]);
    assert!(feed.try_next().is_none());
}

#[tokio::test]
async fn disabled_cursors_leave_the_live_frames_shared() {
    let h = harness(230);
    let mut feed = h.feed();
    feed.disable_cursors();
    until_signal(&mut feed).await;
    feed.disable_cursors();
    h.live(231);

    let Some(FeedItem::Frame(frame)) = next_item(&mut feed).await else {
        panic!("a live frame");
    };

    assert!(!frame.json().as_str().contains("cursor"));
    assert!(
        !frame.carries_id(),
        "a view that changed no longer moves the Last-Event-ID"
    );
}

// ----- a view that changes, the cap and the floor --------------------------------------------------

/// The frames of the feed up to and including its first signal, as (type, has a cursor).
async fn typed_until_signal(feed: &mut CatchUpFeed) -> Vec<(String, bool)> {
    let mut items = Vec::new();
    loop {
        match tokio::time::timeout(FEED_DEADLINE, feed.next())
            .await
            .expect("the feed must answer")
            .expect("the feed must not end")
        {
            FeedItem::Frame(frame) => items.push((
                frame.event_type().as_str().to_owned(),
                frame.json().as_str().contains("cursor"),
            )),
            FeedItem::Signal(_signal) => return items,
        }
    }
}

#[tokio::test]
async fn a_view_that_changes_during_a_replay_filters_and_uncursors_the_frames_still_to_come() {
    let h = harness(230);
    h.store.keep(&["order.paid", "order.refunded"]);
    for key in 1..=150 {
        let name = if key % 2 == 0 {
            "order.refunded"
        } else {
            "order.paid"
        };
        h.store.insert(FakeNotification::new(key, name));
    }
    let mut request = request(CatchUpCursor::origin(), 0, None);
    request.types.push(event_type("order.refunded"));
    let mut feed = h.feed_for(request, Duration::from_millis(200));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    feed.subscription_mut()
        .unsubscribe(&[event_type("order.refunded")].into());
    feed.disable_cursors();

    let written = typed_until_signal(&mut feed).await;
    h.live(231);
    let Some(FeedItem::Frame(live)) = next_item(&mut feed).await else {
        panic!("a live frame");
    };

    assert_eq!(written.len(), 75, "only the odd keys of the held type");
    assert!(written.iter().all(|(name, _)| name == "order.paid"));
    assert!(written.iter().all(|(_, cursor)| !cursor));
    assert!(!live.json().as_str().contains("cursor"));
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Live), 1);
}

#[tokio::test]
async fn a_view_that_did_not_change_keeps_the_cursor_of_every_replayed_frame() {
    let h = harness(230);
    h.store_keys(1..=3);
    let mut feed = h.feed();

    let written = typed_until_signal(&mut feed).await;

    assert_eq!(written.len(), 3);
    assert!(written.iter().all(|(_, cursor)| *cursor));
}

/// A feed of two pages over the keys 1 to 150 of two types, given the cursor of key 5, that has
/// written its first page.
async fn feed_after_the_first_page(h: &Harness) -> CatchUpFeed {
    h.store.keep(&["order.paid", "order.refunded"]);
    for key in 1..=150 {
        h.store.insert(FakeNotification::new(key, "order.paid"));
    }
    let mut feed = h.feed_for(request(cursor_at(5), 0, None), Duration::from_millis(200));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    feed
}

#[tokio::test]
async fn an_unsubscribe_during_the_replay_signals_live_with_the_given_cursor() {
    let h = harness(230);
    let mut feed = feed_after_the_first_page(&h).await;
    feed.subscription_mut()
        .unsubscribe(&[event_type("order.refunded")].into());
    feed.disable_cursors();

    let items = until_signal(&mut feed).await;

    assert_eq!(
        items.last().unwrap(),
        &format!("live:false:{}", cursor_text(5))
    );
}

#[tokio::test]
async fn a_subscribe_during_the_replay_signals_live_with_the_given_cursor() {
    let h = harness(230);
    let mut feed = feed_after_the_first_page(&h).await;
    feed.subscription_mut()
        .subscribe([event_type("order.refunded")].into())
        .unwrap();
    feed.disable_cursors();

    let items = until_signal(&mut feed).await;

    assert_eq!(
        items.len(),
        146,
        "the 145 notifications after key 5, then the signal"
    );
    assert_eq!(
        items.last().unwrap(),
        &format!("live:false:{}", cursor_text(5))
    );
}

#[tokio::test]
async fn a_view_change_and_a_missing_permit_signal_behind_with_the_given_cursor() {
    let settings = ReplaySettings {
        permits: 0,
        ..REPLAY
    };
    let h = harness_with(1_000, 10, settings);
    for id in 1_001..=1_010 {
        h.live(id);
    }
    h.store.set_mark(Some(Cursor::new(1_005)));
    let mut feed = feed_after_the_first_page(&h).await;
    feed.disable_cursors();
    for id in 1_011..=1_020 {
        h.live(id);
    }

    let items = until_signal(&mut feed).await;

    assert_eq!(items.last().unwrap(), &format!("behind:{}", cursor_text(5)));
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Live), 0);
}

/// A feed over the keys 1 to 10 of two held types, given the cursor of key 5, that has queued its
/// only page and its `Live` signal: nothing of the queue was taken yet.
async fn feed_with_the_single_page_queued(h: &Harness) -> CatchUpFeed {
    h.store.keep(&["order.paid", "order.refunded"]);
    h.store_keys(1..=10);
    let mut feed = h.feed_for(request(cursor_at(5), 0, None), Duration::from_millis(200));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    feed
}

#[tokio::test]
async fn a_signal_takes_the_cursor_of_the_replay_when_the_view_did_not_change() {
    let h = harness(230);
    let mut feed = feed_with_the_single_page_queued(&h).await;

    let items = until_signal(&mut feed).await;

    assert_eq!(items.len(), 6, "the keys 6 to 10, then the signal");
    assert_eq!(
        items.last().unwrap(),
        &format!("live:false:{}", cursor_text(10))
    );
}

#[tokio::test]
async fn an_unsubscribe_after_the_only_page_was_queued_signals_live_with_the_given_cursor() {
    let h = harness(230);
    let mut feed = feed_with_the_single_page_queued(&h).await;
    feed.subscription_mut()
        .unsubscribe(&[event_type("order.refunded")].into());
    feed.disable_cursors();

    let items = until_signal(&mut feed).await;

    assert_eq!(
        items.last().unwrap(),
        &format!("live:false:{}", cursor_text(5))
    );
    h.live(231);
    let Some(FeedItem::Frame(live)) = next_item(&mut feed).await else {
        panic!("a live frame");
    };
    assert!(!live.json().as_str().contains("cursor"));
}

#[tokio::test]
async fn a_subscribe_after_the_only_page_was_queued_signals_live_with_the_given_cursor() {
    let h = harness(230);
    let mut feed = feed_with_the_single_page_queued(&h).await;
    feed.subscription_mut()
        .subscribe([event_type("order.refunded")].into())
        .unwrap();
    feed.disable_cursors();

    let items = until_signal(&mut feed).await;

    assert_eq!(
        items.last().unwrap(),
        &format!("live:false:{}", cursor_text(5))
    );
}

#[tokio::test]
async fn a_view_change_after_the_behind_fallback_queued_its_signal_signals_the_given_cursor() {
    let settings = ReplaySettings {
        permits: 0,
        ..REPLAY
    };
    let h = harness_with(1_000, 10, settings);
    for id in 1_001..=1_010 {
        h.live(id);
    }
    h.store.set_mark(Some(Cursor::new(1_005)));
    h.store_keys(1..=10);
    let mut feed = h.feed_for(request(cursor_at(5), 0, None), Duration::from_millis(200));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    for id in 1_011..=1_020 {
        h.live(id);
    }
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    feed.disable_cursors();

    let items = until_signal(&mut feed).await;

    assert_eq!(items.last().unwrap(), &format!("behind:{}", cursor_text(5)));
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Behind), 1);
}

#[tokio::test]
async fn a_hub_that_moves_on_during_the_replay_does_not_move_the_cap_of_the_stream() {
    let settings = ReplaySettings {
        max_events: 5,
        ..REPLAY
    };
    let h = harness_with(1_000, 100, settings);
    h.store_keys(1..=3);
    let mut feed = h.feed();
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    for id in 1_001..=1_010 {
        h.live(id);
    }
    tokio::task::yield_now().await;

    let items = until_signal(&mut feed).await;

    // The cap is `max_events` below the position of the subscriber, which the hub does not move.
    assert_eq!(items.len(), 4);
    assert_eq!(
        items.last().unwrap(),
        &format!("live:false:{}", cursor_text(3))
    );
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Behind), 0);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Live), 1);
}

#[rstest]
#[case::below_the_cap(1_003, "behind")]
#[case::at_the_cap(1_005, "live")]
#[tokio::test(start_paused = true)]
async fn a_bound_below_what_the_capped_replay_reaches_is_behind(
    #[case] mark: u64,
    #[case] status: &str,
) {
    let settings = ReplaySettings {
        max_events: 5,
        ..REPLAY
    };
    let h = harness_with(1_000, 100, settings);
    for id in 1_001..=1_010 {
        h.live(id);
    }
    h.store.set_mark(Some(Cursor::new(mark)));
    h.store_keys([1_002]);
    let mut feed = h.feed_for(
        request(CatchUpCursor::origin(), 0, None),
        Duration::from_millis(100),
    );

    let items = until_signal(&mut feed).await;

    assert!(items.last().unwrap().starts_with(status), "{items:?}");
    assert_eq!(h.store.replay_calls(), usize::from(status == "live"));
}

#[tokio::test(start_paused = true)]
async fn a_stream_that_is_behind_writes_no_live_frame_at_or_below_its_floor() {
    let h = harness(1_000);
    h.store.set_mark(None);
    let mut feed = h.feed_for(
        request(CatchUpCursor::origin(), 1_005, None),
        Duration::from_millis(100),
    );

    let items = until_signal(&mut feed).await;
    for id in 1_001..=1_010 {
        h.live(id);
    }
    let tail = h.node.tail.clone();
    tokio::spawn(async move {
        for _observation in 0..2 {
            tokio::time::sleep(Duration::from_millis(10)).await;
            tail.send_modify(|state| {
                state.observations = state.observations.saturating_add(1);
                state.end = Some(Cursor::new(1_010));
            });
        }
    });
    let live = take(&mut feed, 5).await;

    assert_eq!(items, ["behind:0"]);
    assert_eq!(live, frames(1_006..=1_010));
}

#[tokio::test]
async fn a_stream_that_falls_behind_in_the_resume_with_a_floor_keeps_the_replay_and_writes_no_live_frame_below_the_floor()
 {
    let settings = ReplaySettings {
        permits: 0,
        ..REPLAY
    };
    let h = harness_with(1_000, 10, settings);
    for id in 1_001..=1_010 {
        h.live(id);
    }
    h.store.set_mark(Some(Cursor::new(1_005)));
    h.store_keys(1..=150);
    let mut feed = h.feed_for(
        request(CatchUpCursor::origin(), 1_005, None),
        Duration::from_millis(200),
    );
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    assert!(matches!(step_of(&mut feed).await, FeedStep::Idle));
    for id in 1_011..=1_020 {
        h.live(id);
    }

    let items = until_signal(&mut feed).await;
    let live = take(&mut feed, 1).await;

    let mut expected = frames(1..=150);
    expected.push(format!("behind:{}", cursor_text(150)));
    assert_eq!(items, expected);
    assert_eq!(live, frames([1_011]));
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Behind), 1);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::FloorDropped), 0);
}

// ----- a floor below the bound: the live part resumes after the floor ------------------------------

/// A request for the types `order.paid` and `user.created` of the owner `u1`.
fn mixed_request(cursor: CatchUpCursor, floor: u64) -> CatchUpRequest {
    let mut mixed = request(cursor, floor, None);
    mixed.types.push(event_type("user.created"));
    mixed
}

// The events 1_001 to 1_006 of a node at 1_000: stored notifications of the owner (1_001, 1_004,
// 1_006), an event of another type for the owner (1_002), an unscoped event of a kept type
// (1_003) and an unscoped event of the other type (1_005).
fn mixed_events(h: &Harness) {
    h.live(1_001);
    h.node.pass_scoped(1_002, "user.created", Some("u1"), None);
    h.node.pass_scoped(1_003, "order.paid", None, None);
    h.live(1_004);
    h.node.pass_scoped(1_005, "user.created", None, None);
    h.live(1_006);
    h.store_keys([1_001, 1_004, 1_006]);
    h.store.set_mark(Some(Cursor::new(1_006)));
}

#[tokio::test(start_paused = true)]
async fn a_floor_below_the_bound_resumes_the_events_that_are_not_stored_and_writes_no_notification_twice()
 {
    let h = harness(1_000);
    mixed_events(&h);
    let mut feed = h.feed_for(
        mixed_request(CatchUpCursor::origin(), 1_000),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;
    h.live(1_007);
    let live = take(&mut feed, 4).await;

    let mut expected = frames([1_001, 1_004, 1_006]);
    expected.push(format!("live:false:{}", cursor_text(1_006)));
    assert_eq!(items, expected);
    assert_eq!(live, frames([1_002, 1_003, 1_005, 1_007]));
}

#[tokio::test(start_paused = true)]
async fn a_floor_inside_the_events_resumes_after_the_floor_and_a_notification_it_repeats_is_written_once()
 {
    let h = harness(1_000);
    mixed_events(&h);
    let mut feed = h.feed_for(
        mixed_request(cursor_at(1_001), 1_003),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;
    h.live(1_007);
    let live = take(&mut feed, 2).await;

    let mut expected = frames([1_004, 1_006]);
    expected.push(format!("live:false:{}", cursor_text(1_006)));
    assert_eq!(items, expected);
    assert_eq!(live, frames([1_005, 1_007]));
}

#[tokio::test(start_paused = true)]
async fn the_live_frames_after_the_bound_keep_their_cursors_when_the_floor_was_below_it() {
    let h = harness(1_000);
    mixed_events(&h);
    let mut feed = h.feed_for(
        mixed_request(CatchUpCursor::origin(), 1_000),
        Duration::from_millis(200),
    );
    until_signal(&mut feed).await;
    take(&mut feed, 3).await;
    h.live(1_007);

    let written = typed_frames_until(&mut feed, 1_007).await;

    assert_eq!(written, [("1007".to_owned(), true, true)]);
}

#[tokio::test(start_paused = true)]
async fn the_try_next_leaves_out_the_notifications_the_replay_wrote() {
    let h = harness(1_000);
    mixed_events(&h);
    let mut feed = h.feed_for(
        mixed_request(CatchUpCursor::origin(), 1_000),
        Duration::from_millis(200),
    );
    until_signal(&mut feed).await;
    // The first live step reads the window into the pending frames of the subscription.
    let mut ready = Vec::new();
    for _step in 0..8 {
        match step_of(&mut feed).await {
            FeedStep::Item(item) => {
                ready.push(describe(&item));
                break;
            }
            FeedStep::Idle | FeedStep::End(_) => {}
        }
    }
    while let Some(item) = feed.try_next() {
        ready.push(describe(&item));
    }

    assert_eq!(ready, frames([1_002, 1_003, 1_005]));
    assert!(feed.try_next().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_live_step_leaves_out_the_notifications_the_replay_wrote() {
    let h = harness(1_000);
    mixed_events(&h);
    let mut feed = h.feed_for(
        mixed_request(CatchUpCursor::origin(), 1_003),
        Duration::from_millis(200),
    );
    until_signal(&mut feed).await;

    h.live(1_007);
    let mut written = Vec::new();
    for _step in 0..16 {
        if let FeedStep::Item(item) = live_step_of(&mut feed).await {
            written.push(describe(&item));
            if written.len() == 2 {
                break;
            }
        }
    }

    // The frames 1_004 and 1_006 are notifications of the owner at or below the bound.
    assert_eq!(written, frames([1_005, 1_007]));
}

#[rstest]
#[case::no_floor(0)]
#[case::floor_at_the_bound(1_006)]
#[case::floor_above_the_bound(1_100)]
#[tokio::test(start_paused = true)]
async fn without_a_floor_below_the_bound_the_live_part_starts_after_the_bound(#[case] floor: u64) {
    let h = harness(1_000);
    mixed_events(&h);
    let mut feed = h.feed_for(
        mixed_request(CatchUpCursor::origin(), floor),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;
    h.live(1_101);
    h.live(1_102);
    let live = take(&mut feed, 1).await;

    let mut expected = frames([1_001, 1_004, 1_006]);
    expected.push(format!("live:false:{}", cursor_text(1_006)));
    assert_eq!(items, expected);
    assert_eq!(live, frames([1_101]));
}

#[tokio::test(start_paused = true)]
async fn a_floor_below_the_window_without_a_permit_resumes_after_the_bound() {
    // The floor needs Kafka and no permit is free: the stream resumes after the bound and writes
    // the events of `(floor, bound]` that are not stored notifications never (the normal rule of a
    // resume); the stored notifications were written by the replay.
    let settings = ReplaySettings {
        permits: 0,
        ..REPLAY
    };
    let h = harness_with(1_000, 3, settings);
    mixed_events(&h);
    let mut feed = h.feed_for(
        mixed_request(CatchUpCursor::origin(), 1_001),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;
    h.live(1_007);
    let live = take(&mut feed, 1).await;

    let mut expected = frames([1_001, 1_004, 1_006]);
    expected.push(format!("live:false:{}", cursor_text(1_006)));
    assert_eq!(items, expected);
    assert_eq!(live, frames([1_007]));
}

#[tokio::test(start_paused = true)]
async fn a_floor_below_a_log_start_that_moved_skips_and_loses_no_notification() {
    // The events 1_001 to 1_006 are outside the window of 3 and the log of the topic starts at
    // 1_004: the resume at the floor 1_001 skips, so the frames after the skip have no id; every
    // stored notification was written by the replay and none is written twice.
    let records = (1_004..=1_006).map(kafka_record).collect();
    let topic = StaticTopic::new(records, Cursor::new(1_003), Cursor::new(1_006));
    let h = harness_over(1_000, 3, REPLAY, HUB, Arc::new(topic));
    mixed_events(&h);
    let mut feed = h.feed_for(
        mixed_request(CatchUpCursor::origin(), 1_001),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;
    h.live(1_007);
    let written = typed_frames_until(&mut feed, 1_007).await;

    let mut expected = frames([1_001, 1_004, 1_006]);
    expected.push(format!("live:false:{}", cursor_text(1_006)));
    assert_eq!(items, expected);
    assert!(feed.subscription().skipped());
    let ids: Vec<&str> = written.iter().map(|(id, _, _)| id.as_str()).collect();
    assert!(
        !ids.contains(&"1004") && !ids.contains(&"1006"),
        "no stored notification is written twice: {ids:?}"
    );
    assert!(
        written
            .iter()
            .all(|(_, cursor, id_line)| !cursor && !id_line),
        "{written:?}"
    );
}

// ----- a subscription that skips events ------------------------------------------------------------

/// The record of the event `id` of the owner `u1` and the type `order.paid`, at offset `id - 1`.
fn kafka_record(id: u64) -> TopicRecord {
    let value = format!(
        r#"{{"id":"00000000-0000-0000-0000-{id:012x}","type":"order.paid","occurredAt":"2026-01-01T00:00:00Z","data":{{"n":{id}}},"userId":"u1"}}"#
    );
    TopicRecord {
        offset: Offset::new(id.saturating_sub(1)),
        value: Some(value.into_bytes()),
        traceparent: None,
    }
}

/// The frames of the feed, as (id, has a cursor, has an SSE `id` line), up to the one with id `last`.
async fn typed_frames_until(feed: &mut CatchUpFeed, last: u64) -> Vec<(String, bool, bool)> {
    let mut written = Vec::new();
    loop {
        let item = tokio::time::timeout(FEED_DEADLINE, feed.next())
            .await
            .expect("the feed must answer")
            .expect("the feed must not end");
        if let FeedItem::Frame(frame) = item {
            written.push((
                frame.id().to_owned(),
                frame.json().as_str().contains("cursor"),
                frame.carries_id(),
            ));
            if frame.id() == last.to_string() {
                return written;
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn live_frames_carry_no_cursor_after_the_subscription_capped_its_replay() {
    let settings = ReplaySettings {
        max_events: 5,
        ..REPLAY
    };
    let hub = HubSettings {
        max_subscribers: 8,
        buffer: 4,
    };
    let h = harness_on(230, 100, settings, hub);
    h.store_keys(1..=3);
    let mut feed = h.feed();
    until_signal(&mut feed).await;
    h.live(231);
    let Some(FeedItem::Frame(before)) = next_item(&mut feed).await else {
        panic!("a live frame");
    };
    assert!(before.json().as_str().contains("cursor"));
    assert!(!feed.subscription().skipped());
    for id in 232..=245 {
        h.live(id);
    }

    let written = typed_frames_until(&mut feed, 245).await;

    assert!(feed.subscription().skipped());
    let expected: Vec<(String, bool, bool)> = (232..=235)
        .map(|id| (id.to_string(), true, true))
        .chain((241..=245).map(|id| (id.to_string(), false, false)))
        .collect();
    assert_eq!(
        written, expected,
        "the frames before the skip keep their cursors and ids, the frames after it have neither"
    );
}

#[tokio::test(start_paused = true)]
async fn live_frames_carry_no_cursor_after_the_log_start_moved_the_floor_of_the_subscription() {
    let records = (239..=245).map(kafka_record).collect();
    let topic = StaticTopic::new(records, Cursor::new(238), Cursor::new(245));
    let hub = HubSettings {
        max_subscribers: 8,
        buffer: 4,
    };
    let h = harness_over(230, 3, REPLAY, hub, Arc::new(topic));
    h.store_keys(1..=3);
    let mut feed = h.feed();
    until_signal(&mut feed).await;
    for id in 231..=245 {
        h.live(id);
    }

    let written = typed_frames_until(&mut feed, 245).await;

    assert!(feed.subscription().skipped());
    let after_the_skip: Vec<_> = written
        .iter()
        .filter(|(id, _, _)| id.parse::<u64>().is_ok_and(|id| id > 238))
        .collect();
    assert_eq!(after_the_skip.len(), 7, "the ids 239 to 245");
    assert!(
        after_the_skip
            .iter()
            .all(|(_, cursor, id_line)| !cursor && !id_line),
        "{written:?}"
    );
}

// ----- the Last-Event-ID of a browser that reconnects ----------------------------------------------

/// The `Last-Event-ID` an `EventSource` holds after `frames`: the id of the last frame that has an
/// `id` line.
fn last_event_id(frames: &[Arc<Frame>]) -> Option<u64> {
    frames
        .iter()
        .rfind(|frame| frame.carries_id())
        .map(|frame| frame.sequence().value())
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_after_a_stream_that_was_behind_still_receives_what_it_never_wrote() {
    // Connection 1: the store is behind, the stream goes live from P1 = 1_000 and writes the
    // frames above it; the notifications 10 to 14 of the owner, stored below P1, are never written.
    let h = harness(1_000);
    h.store.set_mark(None);
    h.store_keys(10..=14);
    let given = cursor_at(5);
    let mut first = h.feed_for(request(given.clone(), 0, None), Duration::from_millis(200));
    assert_eq!(until_signal(&mut first).await, [format!("behind:{given}")]);
    let mut written = Vec::new();
    for id in 1_001..=1_003 {
        h.live(id);
        let Some(FeedItem::Frame(frame)) = next_item(&mut first).await else {
            panic!("a live frame");
        };
        written.push(frame);
    }
    let held = last_event_id(&written);
    assert_eq!(held, None, "no live frame moved the id of the browser");

    // Connection 2: the browser repeats the URL with the Last-Event-ID it holds; the store is up
    // to date now.
    h.store.set_mark(Some(Cursor::new(1_003)));
    let mut second = h.feed_for(
        request(given, held.unwrap_or(0), None),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut second).await;

    let mut expected = frames(10..=14);
    expected.push(format!("live:false:{}", cursor_text(14)));
    assert_eq!(items, expected);
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_with_the_id_of_a_live_frame_written_after_behind_still_receives_what_it_never_wrote()
 {
    // QA-R5-1: a WebSocket or GraphQL client keeps the id of the last live frame (here 1_003) and
    // sends it as the floor of connection 2 together with the stale cursor.
    let h = harness(1_000);
    h.store.set_mark(None);
    h.store_keys(10..=14);
    let given = cursor_at(5);
    let mut first = h.feed_for(request(given.clone(), 0, None), Duration::from_millis(200));
    assert_eq!(until_signal(&mut first).await, [format!("behind:{given}")]);
    for id in 1_001..=1_003 {
        h.live(id);
        let Some(FeedItem::Frame(_frame)) = next_item(&mut first).await else {
            panic!("a live frame");
        };
    }

    h.store_keys(1_001..=1_003);
    h.store.set_mark(Some(Cursor::new(1_003)));
    let mut second = h.feed_for(request(given, 1_003, None), Duration::from_millis(200));

    let items = until_signal(&mut second).await;
    h.live(1_004);
    let live = take(&mut second, 1).await;

    let mut expected = frames(10..=14);
    expected.extend(frames(1_001..=1_003));
    expected.push(format!("live:false:{}", cursor_text(1_003)));
    assert_eq!(items, expected);
    assert_eq!(live, frames([1_004]));
}

#[tokio::test(start_paused = true)]
async fn the_id_of_a_browser_moves_over_the_replay_and_the_live_frames_that_follow_it() {
    let h = harness(230);
    h.store_keys(1..=3);
    let mut feed = h.feed();
    let mut written = Vec::new();
    for _ in 0..3 {
        let Some(FeedItem::Frame(frame)) = next_item(&mut feed).await else {
            panic!("a replayed frame");
        };
        written.push(frame);
    }
    assert_eq!(last_event_id(&written), Some(3));
    let FeedItem::Signal(_live) = next_item(&mut feed).await.unwrap() else {
        panic!("the live signal");
    };
    h.live(231);
    let Some(FeedItem::Frame(frame)) = next_item(&mut feed).await else {
        panic!("a live frame");
    };
    written.push(frame);

    assert_eq!(last_event_id(&written), Some(231));
}

// ----- unknown cursor and store failures ----------------------------------------------------------

#[tokio::test]
async fn an_unknown_cursor_yields_reset_and_ends() {
    let h = harness(230);
    h.store.set_unknown(true);
    let mut feed = h.feed_for(request(cursor_at(9), 0, None), Duration::from_millis(200));

    let items = take(&mut feed, 1).await;
    let end = end_of(&mut feed).await;

    assert_eq!(items, ["reset"]);
    assert_eq!(end, FeedEnd::Reset);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Reset), 1);
    assert!(next_item(&mut feed).await.is_none());
}

#[tokio::test]
async fn a_store_that_cannot_be_read_ends_the_stream_without_a_frame() {
    let h = harness(230);
    h.store.set_failing(true);
    let mut feed = h.feed();

    let end = end_of(&mut feed).await;

    assert_eq!(end, FeedEnd::Unavailable);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Unavailable), 1);
    assert!(next_item(&mut feed).await.is_none());
}

/// A store whose mark is readable and whose replay fails.
#[derive(Debug)]
struct FailingReplay;

#[async_trait]
impl OwnerNotifications for FailingReplay {
    fn keeps(&self, _event_type: &EventType) -> bool {
        true
    }

    async fn processed_up_to(&self) -> Result<Option<Cursor>, NotificationsError> {
        Ok(Some(Cursor::new(230)))
    }

    async fn replay(&self, _request: ReplayRequest) -> Result<Replay, NotificationsError> {
        Err(NotificationsError::Unavailable)
    }
}

#[tokio::test]
async fn a_replay_that_fails_ends_the_stream_without_a_frame_and_counts_unavailable() {
    let h = harness(230);
    let subscription = h.node.open_scoped(
        &["order.paid"],
        Scope::new(Some(scope_id("u1")), None),
        None,
    );
    let mut feed = CatchUpFeed::new(
        subscription,
        Arc::new(FailingReplay),
        request(CatchUpCursor::origin(), 0, None),
        StoreWait::default(),
        Arc::new(h.metrics.clone()),
    );

    let end = end_of(&mut feed).await;

    assert_eq!(end, FeedEnd::Unavailable);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Unavailable), 1);
}

#[tokio::test]
async fn a_subscription_that_ends_ends_the_feed_with_its_reason() {
    let h = harness(230);
    let mut feed = h.feed();
    until_signal(&mut feed).await;

    h.node.hub.close();

    assert_eq!(
        end_of(&mut feed).await,
        FeedEnd::Subscription(EndReason::HubClosed)
    );
}

#[tokio::test]
async fn the_feed_hands_out_its_subscription() {
    let h = harness(230);
    let mut feed = h.feed();

    assert_eq!(feed.subscription().position(), Cursor::new(230));
    assert_eq!(feed.subscription_mut().type_count(), 1);
}

// ----- the wire form of the signals, the state and the helpers of the transports ------------------

#[test]
fn the_signals_are_written_in_the_shapes_of_decision_d11() {
    let live = Signal::Live {
        retention_gap: true,
        cursor: cursor_at(9),
    };
    let behind = Signal::Behind {
        cursor: cursor_at(5),
    };
    let body = |status: &str, rest: &str| format!(r#"{{"status":"{status}"{rest}}}"#);
    let live_body = body(
        "live",
        &format!(r#","retentionGap":true,"cursor":"{}""#, cursor_text(9)),
    );
    let behind_body = body("behind", &format!(r#","cursor":"{}""#, cursor_text(5)));
    let reset_body = body("reset", "");

    assert_eq!(
        live.sse_block(),
        format!("event: CatchUp\ndata: {live_body}\n\n")
    );
    assert_eq!(live.ws_text(), format!(r#"{{"catchUp":{live_body}}}"#));
    assert_eq!(
        behind.sse_block(),
        format!("event: CatchUp\ndata: {behind_body}\n\n")
    );
    assert_eq!(behind.ws_text(), format!(r#"{{"catchUp":{behind_body}}}"#));
    assert_eq!(
        Signal::Reset.sse_block(),
        format!("event: CatchUp\ndata: {reset_body}\n\n")
    );
    assert_eq!(
        Signal::Reset.ws_text(),
        format!(r#"{{"catchUp":{reset_body}}}"#)
    );
    assert!(!live.sse_block().contains("id:"));
}

#[tokio::test]
async fn an_item_is_a_frame_for_the_byte_transports_and_a_signal_a_frame_of_its_own_kind() {
    let h = harness(230);
    h.store_keys([1]);
    let mut feed = h.feed();
    let Some(first) = next_item(&mut feed).await else {
        panic!("a replayed frame");
    };
    let Some(second) = next_item(&mut feed).await else {
        panic!("the signal");
    };

    let replayed = first.into_frame();
    let signal = second.into_frame();

    assert_eq!(replayed.sequence().value(), 1);
    assert_eq!(signal.sequence(), event_stream_domain::Sequence::SIGNAL);
    assert_eq!(signal.event_type().as_str(), "CatchUp");
    assert!(signal.user().is_none());
    assert!(signal.sse().starts_with(b"event: CatchUp\ndata: "));
    assert!(
        signal
            .json()
            .as_str()
            .starts_with(r#"{"catchUp":{"status":"live""#)
    );
}

#[rstest]
#[case::reset(FeedEnd::Reset, EndReason::CatchUpReset)]
#[case::unavailable(FeedEnd::Unavailable, EndReason::TopicFailed)]
#[case::hub_closed(FeedEnd::Subscription(EndReason::HubClosed), EndReason::HubClosed)]
#[case::topic_failed(FeedEnd::Subscription(EndReason::TopicFailed), EndReason::TopicFailed)]
fn a_feed_ends_for_the_reason_its_transport_closes_with(
    #[case] end: FeedEnd,
    #[case] reason: EndReason,
) {
    assert_eq!(end.reason(), reason);
}

#[test]
fn the_request_of_a_stream_takes_the_types_the_project_and_the_floor_of_its_scope() {
    let types: std::collections::BTreeSet<EventType> =
        [event_type("order.paid"), event_type("order.shipped")].into();
    let scope = Scope::new(Some(scope_id("u1")), Some(scope_id("p1")));

    let floored = CatchUpRequest::new(
        scope_id("u1"),
        &types,
        &scope,
        cursor_at(3),
        Some(Cursor::new(7)),
    );
    let unfloored = CatchUpRequest::new(
        scope_id("u1"),
        &types,
        &Scope::new(Some(scope_id("u1")), None),
        CatchUpCursor::origin(),
        None,
    );

    assert_eq!(floored.owner, scope_id("u1"));
    assert_eq!(
        floored.types,
        [event_type("order.paid"), event_type("order.shipped")]
    );
    assert_eq!(floored.project, Some(scope_id("p1")));
    assert_eq!(floored.cursor, cursor_at(3));
    assert_eq!(floored.floor, Cursor::new(7));
    assert_eq!(unfloored.project, None);
    assert_eq!(unfloored.floor, Cursor::START);
}

#[tokio::test(start_paused = true)]
async fn the_state_builds_a_feed_over_its_store_wait_and_metrics() {
    let h = harness(230);
    h.store_keys([1, 2]);
    let state = super::CatchUpState {
        store: Arc::new(h.store.clone()),
        wait: StoreWait::new(Duration::from_millis(200)).unwrap(),
        metrics: Arc::new(h.metrics.clone()),
    };
    let scope = Scope::new(Some(scope_id("u1")), None);
    let subscription = h.node.open_scoped(&["order.paid"], scope, None);
    let mut feed = state.feed(subscription, request(CatchUpCursor::origin(), 0, None));

    let items = until_signal(&mut feed).await;

    assert_eq!(
        items,
        ["F1", "F2", &format!("live:false:{}", cursor_text(2))]
    );
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Live), 1);
}

#[tokio::test]
async fn a_feed_reads_the_store_until_it_is_live_and_the_subscription_after_it() {
    let h = harness(230);
    h.store_keys([1]);
    let mut feed = h.feed();
    let replaying = [feed.replaying()];
    step_of(&mut feed).await;
    let replaying = [replaying[0], feed.replaying()];
    step_of(&mut feed).await;
    let queued = live_step_of(&mut feed).await;
    let signal = live_step_of(&mut feed).await;

    // The queue holds a frame and the signal: no store read is due, the subscription is live.
    assert_eq!(replaying, [true, true]);
    assert!(matches!(queued, FeedStep::Item(FeedItem::Frame(_))));
    assert!(matches!(
        signal,
        FeedStep::Item(FeedItem::Signal(Signal::Live { .. }))
    ));
    assert!(!feed.replaying());
    assert!(matches!(live_step_of(&mut feed).await, FeedStep::Idle));
    h.live(231);
    let frame = tokio::time::timeout(FEED_DEADLINE, async {
        loop {
            match live_step_of(&mut feed).await {
                FeedStep::Item(FeedItem::Frame(frame)) => break frame,
                FeedStep::Idle => {}
                step @ (FeedStep::Item(_) | FeedStep::End(_)) => {
                    panic!("unexpected step {step:?}")
                }
            }
        }
    })
    .await
    .expect("the live frame must arrive");
    assert_eq!(frame.id(), "231");
    assert!(frame.json().as_str().contains(r#""cursor":"#));
}

#[tokio::test]
async fn a_step_that_never_reads_the_store_idles_before_the_live_phase() {
    let h = harness(230);
    let mut feed = h.feed();

    let step = live_step_of(&mut feed).await;

    assert!(matches!(step, FeedStep::Idle));
    assert_eq!(h.store.replay_calls(), 0);
}

#[tokio::test]
async fn a_live_step_reports_the_end_of_the_subscription_and_of_a_finished_feed() {
    let h = harness(230);
    h.store.set_unknown(true);
    let mut feed = h.feed();
    until_signal_or_reset(&mut feed).await;

    let finished = live_step_of(&mut feed).await;

    assert!(matches!(finished, FeedStep::End(FeedEnd::Reset)));
    assert!(!feed.replaying());
    let h = harness(230);
    let mut live = h.feed();
    until_signal(&mut live).await;
    h.node.hub.close();
    assert!(matches!(
        live_step_of(&mut live).await,
        FeedStep::End(FeedEnd::Subscription(EndReason::HubClosed))
    ));
}

/// Steps until the first item that is a signal, the unknown cursor included.
async fn until_signal_or_reset(feed: &mut CatchUpFeed) {
    loop {
        if let FeedStep::Item(FeedItem::Signal(_)) = step_of(feed).await {
            return;
        }
    }
}
