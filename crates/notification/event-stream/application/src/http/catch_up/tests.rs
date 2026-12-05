use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use event_stream_domain::{
    CatchUpCursor, CatchUpEpoch, CatchUpFrame, CatchUpOutcome, Cursor, EventType,
    NotificationsError, OwnerNotifications, Replay, ReplayRequest, Scope, ScopeId,
};
use rstest::rstest;
use test_support::catch_up::metrics::RecordingCatchUpMetrics;
use test_support::catch_up::{FakeNotification, FakeOwnerNotifications};
use test_support::static_topic::StaticTopic;

use super::{CatchUpFeed, CatchUpRequest, FeedEnd, FeedItem, FeedStep, Signal};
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
    let store = FakeOwnerNotifications::new();
    store.keep(&["order.paid"]);
    store.set_mark(Some(Cursor::new(position)));
    Harness {
        node: Node::started(
            position,
            Arc::new(StaticTopic::empty()),
            settings,
            HUB,
            window,
        ),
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

async fn take(feed: &mut CatchUpFeed, count: usize) -> Vec<String> {
    let mut items = Vec::new();
    while items.len() < count {
        let item = tokio::time::timeout(Duration::from_secs(60), feed.next())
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
        let item = tokio::time::timeout(Duration::from_secs(60), feed.next())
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
        if let FeedStep::End(end) = feed.step().await {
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
    assert!(matches!(feed.step().await, FeedStep::Idle));
    assert!(matches!(feed.step().await, FeedStep::Idle));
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
    let Some(FeedItem::Frame(frame)) = feed.next().await else {
        panic!("a live frame");
    };
    assert!(!frame.json().as_str().contains("cursor"));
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
async fn a_frame_at_or_below_the_floor_is_dropped_counted_and_still_moves_the_cursor() {
    let h = harness(230);
    h.store_keys(1..=250);
    let mut feed = h.feed_for(
        request(CatchUpCursor::origin(), 40, None),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;

    let mut expected = frames(41..=230);
    expected.push(format!("live:false:{}", cursor_text(230)));
    assert_eq!(items, expected);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::FloorDropped), 40);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::Replayed), 190);
}

#[tokio::test]
async fn a_floor_above_every_replayed_key_is_the_cursor_of_the_signal() {
    let h = harness(230);
    h.store_keys(1..=5);
    let mut feed = h.feed_for(
        request(CatchUpCursor::origin(), 100, None),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;

    assert_eq!(items, [format!("live:false:{}", cursor_text(100))]);
    assert_eq!(h.metrics.frame_count(CatchUpFrame::FloorDropped), 5);
}

#[rstest]
#[case::origin_and_nothing(CatchUpCursor::origin(), 0, "0".to_owned())]
#[case::given_cursor_and_nothing(cursor_at(7), 0, cursor_text(7))]
#[case::floor_above_the_origin(CatchUpCursor::origin(), 9, cursor_text(9))]
#[case::floor_below_the_given_cursor(cursor_at(7), 3, cursor_text(7))]
#[tokio::test]
async fn nothing_replayed_signals_the_given_cursor_or_the_floor_whichever_is_higher(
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
async fn a_floor_that_no_cursor_can_name_leaves_the_given_cursor_as_the_signal() {
    let h = harness(230);
    h.store_keys(1..=5);
    let mut feed = h.feed_for(
        request(CatchUpCursor::origin(), 1 << 53, None),
        Duration::from_millis(200),
    );

    let items = until_signal(&mut feed).await;

    assert_eq!(items, ["live:false:0"]);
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

    let Some(FeedItem::Frame(frame)) = feed.next().await else {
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

    let Some(FeedItem::Frame(frame)) = feed.next().await else {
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
        let Some(FeedItem::Frame(frame)) = feed.next().await else {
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

    let Some(FeedItem::Frame(frame)) = feed.next().await else {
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

    assert!(matches!(feed.step().await, FeedStep::Idle));
    assert!(matches!(feed.step().await, FeedStep::Idle));
    let queued: Vec<String> = std::iter::from_fn(|| feed.try_next())
        .map(|item| describe(&item))
        .take(3)
        .collect();
    h.live(231);
    h.node.pass_scoped(232, "order.paid", None, None);
    // A subscription that was moved takes its first live frame through a step.
    let first = feed.next().await.unwrap();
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

    let Some(FeedItem::Frame(frame)) = feed.next().await else {
        panic!("a live frame");
    };

    assert!(!frame.json().as_str().contains("cursor"));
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
    assert!(feed.next().await.is_none());
}

#[tokio::test]
async fn a_store_that_cannot_be_read_ends_the_stream_without_a_frame() {
    let h = harness(230);
    h.store.set_failing(true);
    let mut feed = h.feed();

    let end = end_of(&mut feed).await;

    assert_eq!(end, FeedEnd::Unavailable);
    assert_eq!(h.metrics.stream_count(CatchUpOutcome::Unavailable), 1);
    assert!(feed.next().await.is_none());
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
