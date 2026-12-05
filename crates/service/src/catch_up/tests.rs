use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use event_stream_domain::{
    CatchUpCursor, CatchUpFrame, CatchUpMetrics as _, CatchUpOutcome as StreamOutcome, Cursor,
    EventType, NotificationsError, OwnerNotifications as _, Replay, ReplayPage, ReplayRequest,
    ScopeId,
};
use futures_util::future::join_all;
use history_application::HistoryTypes;
use history_domain::{
    CatchUpFrameKind, CatchUpItem, CatchUpOutcome, CatchUpPage, CatchUpQuery, CatchUpStart,
    CatchUpStreamOutcome, Digest, Epoch, HistoryCursor, HistoryError, HistoryProgress, Listing,
    Notification, NotificationId, NotificationRepository, OccurredAt, OwnerId, ParameterValue,
    Parameters, StoreOutcome, StoredNotification, TypeCode, UnreadCount,
};
use rstest::rstest;
use test_support::clock::SettableClock;
use test_support::history::{
    FakeHistoryProgress, FakeNotificationRepository, HistoryMetricCall, RecordingHistoryMetrics,
    RecordingUnreadPublisher, ScriptedEventSource,
};

use super::{HistoryNotifications, StreamMetrics, wire};
use crate::cli::{HistoryArgs, KafkaArgs, ServeArgs, StreamArgs};
use crate::config::Config;
use crate::history::{HistoryAdapters, HistoryHealth, SourceFactory, StatusMetrics};
use event_stream_application::http::catch_up::CatchUpState;

const TYPES: &str = "order.paid:amount,user.registered";

fn owner() -> OwnerId {
    OwnerId::new("u1".to_owned()).unwrap()
}

fn scope(name: &str) -> ScopeId {
    ScopeId::new(name.to_owned()).unwrap()
}

fn event_type(name: &str) -> EventType {
    EventType::new(name.to_owned()).unwrap()
}

/// A notification of `u1` with the arrival key `key` (0 for none); its id is the key.
fn keyed(type_code: &str, key: u64, project: Option<&str>) -> Notification {
    let id = format!(
        "00000000-0000-4000-8000-{:012}",
        key.max(1) % 1_000_000_000_000
    );
    Notification {
        id: NotificationId::parse(&id).unwrap(),
        owner: owner(),
        type_code: TypeCode::new(type_code.to_owned()).unwrap(),
        occurred_at: OccurredAt::parse(format!("2026-12-05T10:00:{:02}.000Z", key % 60)).unwrap(),
        parameters: Parameters::new(BTreeMap::from([(
            "amount".to_owned(),
            ParameterValue::number("4".to_owned()).unwrap(),
        )]))
        .unwrap(),
        read: false,
        event_id: Some(key).filter(|key| *key > 0),
        project_id: project.map(|id| OwnerId::new(id.to_owned()).unwrap()),
    }
}

async fn store(repository: &FakeNotificationRepository, batch: &[Notification]) {
    repository
        .store(batch, SystemTime::UNIX_EPOCH)
        .await
        .unwrap();
}

fn adapter(repository: &Arc<dyn NotificationRepository>) -> HistoryNotifications {
    HistoryNotifications::new(
        Arc::clone(repository),
        Arc::new(FakeHistoryProgress::at(7)),
        HistoryTypes::parse(TYPES).unwrap(),
    )
}

fn over(repository: &FakeNotificationRepository) -> HistoryNotifications {
    let repository: Arc<dyn NotificationRepository> = Arc::new(repository.clone());
    adapter(&repository)
}

fn request(types: &[&str], project: Option<&str>, cursor: &str, limit: usize) -> ReplayRequest {
    ReplayRequest {
        owner: scope("u1"),
        types: types.iter().map(|name| event_type(name)).collect(),
        project: project.map(scope),
        cursor: CatchUpCursor::parse(cursor).unwrap(),
        limit,
    }
}

async fn page(notifications: &HistoryNotifications, request: ReplayRequest) -> ReplayPage {
    match notifications.replay(request).await.unwrap() {
        Replay::Page(page) => page,
        Replay::Unknown => panic!("a page was expected"),
    }
}

fn wire_ids(page: &ReplayPage) -> Vec<u64> {
    page.events
        .iter()
        .map(|event| event.wire_id.value())
        .collect()
}

#[rstest]
#[case::a_type_with_members("order.paid", true)]
#[case::a_type_without_members("user.registered", true)]
#[case::a_type_that_is_not_stored("user.deleted", false)]
#[case::a_prefix_of_a_stored_type("order", false)]
fn keeps_is_true_for_exactly_the_stored_types(#[case] name: &str, #[case] kept: bool) {
    let notifications = over(&FakeNotificationRepository::new());

    assert_eq!(notifications.keeps(&event_type(name)), kept);
}

#[tokio::test]
async fn a_missing_mark_is_reported_as_missing_and_a_mark_of_zero_as_zero() {
    let repository: Arc<dyn NotificationRepository> = Arc::new(FakeNotificationRepository::new());
    let missing = HistoryNotifications::new(
        Arc::clone(&repository),
        Arc::new(FakeHistoryProgress::new()),
        HistoryTypes::default(),
    );
    let zero = HistoryNotifications::new(
        Arc::clone(&repository),
        Arc::new(FakeHistoryProgress::at(0)),
        HistoryTypes::default(),
    );

    assert_eq!(missing.processed_up_to().await, Ok(None));
    assert_eq!(zero.processed_up_to().await, Ok(Some(Cursor::START)));
    assert_eq!(
        over(&FakeNotificationRepository::new())
            .processed_up_to()
            .await,
        Ok(Some(Cursor::new(7)))
    );
}

/// A progress mark that counts its reads, answers what the test set and takes `delay` to answer.
#[derive(Debug)]
struct CountingProgress {
    reads: AtomicUsize,
    answer: Mutex<Result<Option<u64>, HistoryError>>,
    delay: Duration,
}

impl CountingProgress {
    fn new(delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            reads: AtomicUsize::new(0),
            answer: Mutex::new(Ok(Some(5))),
            delay,
        })
    }

    fn set(&self, answer: Result<Option<u64>, HistoryError>) {
        *self.answer.lock().unwrap_or_else(PoisonError::into_inner) = answer;
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::Relaxed)
    }
}

#[async_trait]
impl HistoryProgress for CountingProgress {
    async fn record(&self, _up_to: u64) -> Result<(), HistoryError> {
        Ok(())
    }

    async fn processed(&self) -> Result<Option<u64>, HistoryError> {
        self.reads.fetch_add(1, Ordering::Relaxed);
        tokio::time::sleep(self.delay).await;
        *self.answer.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn counting(progress: &Arc<CountingProgress>) -> HistoryNotifications {
    HistoryNotifications::new(
        Arc::new(FakeNotificationRepository::new()),
        Arc::<CountingProgress>::clone(progress),
        HistoryTypes::default(),
    )
}

type Marks = Vec<Result<Option<Cursor>, NotificationsError>>;

async fn ask(notifications: &HistoryNotifications, waiters: usize) -> Marks {
    join_all((0..waiters).map(|_| notifications.processed_up_to())).await
}

#[tokio::test(start_paused = true)]
async fn two_hundred_waiters_cost_one_read_of_the_store() {
    let progress = CountingProgress::new(Duration::ZERO);
    let notifications = counting(&progress);

    let answers = ask(&notifications, 200).await;

    assert_eq!(answers.len(), 200);
    assert!(
        answers
            .iter()
            .all(|answer| *answer == Ok(Some(Cursor::new(5))))
    );
    assert_eq!(progress.reads(), 1);
}

#[tokio::test(start_paused = true)]
async fn waiters_that_queue_behind_a_slow_read_share_its_answer() {
    let progress = CountingProgress::new(Duration::from_millis(30));
    let notifications = counting(&progress);

    let answers = ask(&notifications, 200).await;

    assert!(
        answers
            .iter()
            .all(|answer| *answer == Ok(Some(Cursor::new(5))))
    );
    assert_eq!(progress.reads(), 1);
}

#[tokio::test(start_paused = true)]
async fn the_store_is_read_again_exactly_when_the_answer_is_fifty_milliseconds_old() {
    let progress = CountingProgress::new(Duration::ZERO);
    let notifications = counting(&progress);
    ask(&notifications, 1).await;
    progress.set(Ok(Some(9)));

    tokio::time::advance(Duration::from_millis(49)).await;
    let reused = ask(&notifications, 1).await;
    tokio::time::advance(Duration::from_millis(1)).await;
    let renewed = ask(&notifications, 1).await;

    assert_eq!(reused, [Ok(Some(Cursor::new(5)))]);
    assert_eq!(renewed, [Ok(Some(Cursor::new(9)))]);
    assert_eq!(progress.reads(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_wakes_every_waiter_with_the_error_and_the_next_period_reads_again() {
    let progress = CountingProgress::new(Duration::from_millis(30));
    progress.set(Err(HistoryError::Unavailable));
    let notifications = counting(&progress);

    let failed = ask(&notifications, 200).await;
    progress.set(Ok(Some(8)));
    tokio::time::advance(Duration::from_millis(50)).await;
    let healed = ask(&notifications, 1).await;

    assert_eq!(failed.len(), 200);
    assert!(
        failed
            .iter()
            .all(|answer| *answer == Err(NotificationsError::Unavailable))
    );
    assert_eq!(healed, [Ok(Some(Cursor::new(8)))]);
    assert_eq!(progress.reads(), 2);
}

#[tokio::test]
async fn a_replay_selects_the_view_and_writes_each_event_as_the_frame_needs_it() {
    let repository = FakeNotificationRepository::new();
    store(
        &repository,
        &[
            keyed("order.paid", 4, None),
            keyed("user.registered", 5, None),
            keyed("order.paid", 6, Some("p1")),
            keyed("order.paid", 7, Some("p2")),
        ],
    )
    .await;
    let notifications = over(&repository);

    let user_only = page(&notifications, request(&["order.paid"], None, "0", 100)).await;
    let project = page(
        &notifications,
        request(&["order.paid"], Some("p1"), "0", 100),
    )
    .await;
    let both = page(
        &notifications,
        request(&["order.paid", "user.registered"], Some("p2"), "0", 100),
    )
    .await;
    let none = page(&notifications, request(&[], None, "0", 100)).await;

    assert_eq!(wire_ids(&user_only), [4]);
    assert_eq!(wire_ids(&project), [4, 6]);
    assert_eq!(wire_ids(&both), [4, 5, 7]);
    assert_eq!(none.events, []);
    assert!(!user_only.more && !none.more);
    let first = &user_only.events[0];
    assert_eq!(first.id.to_string(), "00000000-0000-4000-8000-000000000004");
    assert_eq!(first.event_type, event_type("order.paid"));
    assert_eq!(first.occurred_at, "2026-12-05T10:00:04.000Z");
    assert_eq!(first.parameters, r#"{"amount":4}"#);
    assert_eq!(first.project, None);
    assert_eq!(project.events[1].project, Some(scope("p1")));
    assert_eq!(
        first.cursor.to_string(),
        format!("n1.{}.4", user_only.epoch.as_str())
    );
}

#[tokio::test]
async fn a_replay_after_a_cursor_returns_the_later_keys_only() {
    let repository = FakeNotificationRepository::new();
    let batch: Vec<_> = (1..=6).map(|key| keyed("order.paid", key, None)).collect();
    store(&repository, &batch).await;
    let notifications = over(&repository);
    let all = page(&notifications, request(&["order.paid"], None, "0", 3)).await;
    let cursor = all.events[2].cursor.to_string();

    let rest = page(&notifications, request(&["order.paid"], None, &cursor, 100)).await;

    assert_eq!(wire_ids(&all), [1, 2, 3]);
    assert_eq!(wire_ids(&rest), [4, 5, 6]);
    assert!(all.more);
    assert!(!rest.more);
    assert_eq!(all.epoch, rest.epoch);
}

#[rstest]
#[case::limit_at_the_end_of_the_walk(6, 6, false)]
#[case::limit_inside_the_walk(2, 2, true)]
#[case::limit_beyond_the_walk(100, 6, false)]
#[tokio::test]
async fn the_page_ends_at_the_limit_and_says_whether_more_follow(
    #[case] limit: usize,
    #[case] count: usize,
    #[case] more: bool,
) {
    let repository = FakeNotificationRepository::new();
    let batch: Vec<_> = (1..=6).map(|key| keyed("order.paid", key, None)).collect();
    store(&repository, &batch).await;

    let found = page(
        &over(&repository),
        request(&["order.paid"], None, "0", limit),
    )
    .await;

    assert_eq!(found.events.len(), count);
    assert_eq!(found.more, more);
}

#[tokio::test]
async fn pages_of_the_store_are_read_until_the_limit_of_the_view_is_met() {
    let repository = FakeNotificationRepository::new();
    let batch: Vec<_> = (1..=12)
        .map(|key| {
            let name = if key % 4 == 0 {
                "order.paid"
            } else {
                "user.registered"
            };
            keyed(name, key, None)
        })
        .collect();
    store(&repository, &batch).await;
    let notifications = over(&repository);

    let two = page(&notifications, request(&["order.paid"], None, "0", 2)).await;
    let all = page(&notifications, request(&["order.paid"], None, "0", 3)).await;
    let one = page(&notifications, request(&["order.paid"], None, "0", 1)).await;

    assert_eq!(wire_ids(&two), [4, 8]);
    assert!(two.more);
    assert_eq!(wire_ids(&all), [4, 8, 12]);
    assert!(!all.more);
    assert_eq!(wire_ids(&one), [4]);
}

#[tokio::test]
async fn a_limit_met_inside_a_page_says_more_follow_even_when_the_store_has_no_more_pages() {
    let repository = FakeNotificationRepository::new();
    let batch = [
        keyed("user.registered", 1, None),
        keyed("order.paid", 2, None),
        keyed("order.paid", 3, None),
        keyed("user.registered", 4, None),
    ];
    store(&repository, &batch).await;

    let found = page(&over(&repository), request(&["order.paid"], None, "0", 2)).await;

    assert_eq!(wire_ids(&found), [2, 3]);
    assert!(found.more, "key 4 follows the last event of the page");
}

#[tokio::test]
async fn a_cursor_of_another_epoch_or_owner_is_unknown_with_one_answer() {
    let repository = FakeNotificationRepository::new();
    store(&repository, &[keyed("order.paid", 1, None)]).await;
    let notifications = over(&repository);
    let own = page(&notifications, request(&["order.paid"], None, "0", 10)).await;
    let epoch = own.epoch.as_str().to_owned();
    let mut other_owner = request(&["order.paid"], None, &format!("n1.{epoch}.1"), 10);
    other_owner.owner = scope("u2");
    let forged = request(&["order.paid"], None, "n1.0000000000000001.1", 10);

    let foreign = notifications.replay(other_owner).await;
    let invented = notifications.replay(forged).await;

    assert_eq!(foreign, Ok(Replay::Unknown));
    assert_eq!(invented, Ok(Replay::Unknown));
}

#[tokio::test]
async fn a_replay_makes_the_epoch_of_an_owner_with_nothing() {
    let repository = FakeNotificationRepository::new();
    let notifications = over(&repository);

    let first = page(&notifications, request(&["order.paid"], None, "0", 10)).await;
    let second = page(&notifications, request(&["order.paid"], None, "0", 10)).await;

    assert_eq!(first.events, []);
    assert!(!first.more && !first.retention_gap);
    assert_eq!(first.epoch, second.epoch);
}

#[tokio::test]
async fn a_cursor_below_the_floor_is_a_retention_gap() {
    let clock = SettableClock::at(
        SystemTime::UNIX_EPOCH
            .checked_add(Duration::from_hours(499_018))
            .unwrap(),
    );
    let repository =
        FakeNotificationRepository::new().with_policy(2, Duration::from_hours(24), Arc::new(clock));
    store(
        &repository,
        &[keyed("order.paid", 10, None), keyed("order.paid", 11, None)],
    )
    .await;
    store(&repository, &[keyed("order.paid", 12, None)]).await;
    let notifications = over(&repository);
    let epoch = page(&notifications, request(&["order.paid"], None, "0", 10))
        .await
        .epoch;
    let below = format!("n1.{}.5", epoch.as_str());
    let at_the_floor = format!("n1.{}.10", epoch.as_str());

    let behind = page(&notifications, request(&["order.paid"], None, &below, 10)).await;
    let level = page(
        &notifications,
        request(&["order.paid"], None, &at_the_floor, 10),
    )
    .await;

    assert_eq!(wire_ids(&behind), [11, 12]);
    assert!(behind.retention_gap);
    assert!(!level.retention_gap);
}

#[tokio::test]
async fn an_unreachable_store_is_unavailable() {
    let repository = FakeNotificationRepository::new();
    let notifications = over(&repository);
    repository.set_unavailable(true);

    let found = notifications
        .replay(request(&["order.paid"], None, "0", 10))
        .await;

    assert_eq!(found, Err(NotificationsError::Unavailable));
}

/// A store whose `catch_up` answers what the test scripted and remembers the queries.
#[derive(Debug)]
struct Scripted {
    inner: FakeNotificationRepository,
    answers: Mutex<VecDeque<Result<CatchUpOutcome, HistoryError>>>,
    queries: Mutex<Vec<CatchUpQuery>>,
}

impl Scripted {
    fn new(answers: Vec<Result<CatchUpOutcome, HistoryError>>) -> Arc<Self> {
        Arc::new(Self {
            inner: FakeNotificationRepository::new(),
            answers: Mutex::new(answers.into()),
            queries: Mutex::new(Vec::new()),
        })
    }

    fn queries(&self) -> Vec<CatchUpQuery> {
        self.queries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

#[async_trait]
impl NotificationRepository for Scripted {
    async fn store(
        &self,
        batch: &[Notification],
        not_before: SystemTime,
    ) -> Result<Vec<StoreOutcome>, HistoryError> {
        self.inner.store(batch, not_before).await
    }

    async fn list(
        &self,
        owner: &OwnerId,
        before: Option<HistoryCursor>,
        limit: u32,
    ) -> Result<Listing, HistoryError> {
        self.inner.list(owner, before, limit).await
    }

    async fn unread_count(&self, owner: &OwnerId) -> Result<UnreadCount, HistoryError> {
        self.inner.unread_count(owner).await
    }

    async fn mark_read(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        self.inner.mark_read(owner, id).await
    }

    async fn mark_all_read(&self, owner: &OwnerId) -> Result<(), HistoryError> {
        self.inner.mark_all_read(owner).await
    }

    async fn delete(&self, owner: &OwnerId, id: NotificationId) -> Result<u64, HistoryError> {
        self.inner.delete(owner, id).await
    }

    async fn digest(&self, owner: &OwnerId) -> Result<Digest, HistoryError> {
        self.inner.digest(owner).await
    }

    async fn catch_up(
        &self,
        _owner: &OwnerId,
        query: CatchUpQuery,
    ) -> Result<CatchUpOutcome, HistoryError> {
        self.queries
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(query);
        self.answers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front()
            .unwrap_or(Err(HistoryError::Unavailable))
    }
}

const EPOCH: Epoch = Epoch::new(0x00ab_cdef_0123_4567);

fn item(key: Option<u64>, type_code: &str) -> CatchUpItem {
    let notification = keyed(type_code, key.unwrap_or(0), None);
    CatchUpItem {
        key,
        project_id: None,
        stored: StoredNotification {
            cursor: HistoryCursor::new(1).unwrap(),
            notification,
        },
    }
}

fn page_of(items: Vec<CatchUpItem>, more: bool) -> CatchUpPage {
    CatchUpPage {
        last_key: items.last().map(|item| item.key.unwrap_or(0)),
        items,
        more,
        retention_gap: false,
        epoch: Some(EPOCH),
    }
}

fn answer(items: Vec<CatchUpItem>, more: bool) -> CatchUpOutcome {
    CatchUpOutcome::Page(page_of(items, more))
}

fn gapped(items: Vec<CatchUpItem>, more: bool) -> CatchUpOutcome {
    CatchUpOutcome::Page(CatchUpPage {
        retention_gap: true,
        ..page_of(items, more)
    })
}

fn over_script(
    answers: Vec<Result<CatchUpOutcome, HistoryError>>,
) -> (Arc<Scripted>, HistoryNotifications) {
    let store = Scripted::new(answers);
    let repository: Arc<dyn NotificationRepository> = Arc::<Scripted>::clone(&store);
    let notifications = adapter(&repository);
    (store, notifications)
}

/// A store that answers each outcome in turn.
fn scripted(outcomes: Vec<CatchUpOutcome>) -> (Arc<Scripted>, HistoryNotifications) {
    over_script(outcomes.into_iter().map(Ok).collect())
}

/// A store whose only answer is a failure.
fn failing(failure: HistoryError) -> HistoryNotifications {
    over_script(vec![Err(failure)]).1
}

#[tokio::test]
async fn the_store_is_asked_with_the_epoch_flag_the_cursor_and_a_page_of_the_limit() {
    let (store, notifications) = scripted(vec![
        answer(vec![item(Some(3), "order.paid")], true),
        answer(vec![item(Some(4), "order.paid")], false),
    ]);

    let found = page(&notifications, request(&["order.paid"], None, "0", 7)).await;

    assert_eq!(wire_ids(&found), [3, 4]);
    let queries = store.queries();
    assert_eq!(queries.len(), 2);
    assert_eq!(queries[0].start, Some(CatchUpStart::Origin));
    assert_eq!(
        queries[1].start,
        Some(CatchUpStart::parse(&format!("n1.{EPOCH}.3")).unwrap())
    );
    for query in queries {
        assert_eq!(
            (query.limit, query.since, query.ensure_epoch),
            (7, None, true)
        );
    }
}

#[rstest]
#[case::the_limit_of_a_request(100, 100)]
#[case::no_more_than_the_page_limit(5_000, 100)]
#[tokio::test]
async fn a_page_of_the_store_is_at_most_a_page_of_a_replay(
    #[case] limit: usize,
    #[case] asked: u32,
) {
    let (store, notifications) = scripted(vec![answer(vec![], false)]);

    page(&notifications, request(&["order.paid"], None, "0", limit)).await;

    assert_eq!(store.queries()[0].limit, asked);
}

#[tokio::test]
async fn a_notification_without_a_usable_key_is_never_returned() {
    let (_store, notifications) = scripted(vec![answer(
        vec![
            item(None, "order.paid"),
            item(Some(0), "order.paid"),
            item(Some(5), "order.paid"),
        ],
        false,
    )]);

    let found = page(&notifications, request(&["order.paid"], None, "0", 10)).await;

    assert_eq!(wire_ids(&found), [5]);
}

#[tokio::test]
async fn a_gap_on_any_page_is_a_gap_of_the_replay() {
    let (_store, notifications) = scripted(vec![
        answer(vec![item(Some(1), "user.registered")], true),
        gapped(vec![item(Some(2), "order.paid")], false),
    ]);

    let found = page(&notifications, request(&["order.paid"], None, "0", 10)).await;

    assert!(found.retention_gap);
    assert_eq!(wire_ids(&found), [2]);
}

#[tokio::test]
async fn a_page_without_a_key_to_advance_from_ends_the_walk_with_more_to_come() {
    let (store, notifications) = scripted(vec![
        answer(
            vec![item(Some(1), "order.paid"), item(None, "user.registered")],
            true,
        ),
        answer(vec![], true),
    ]);
    let (empty_store, empty) = scripted(vec![answer(vec![], true)]);

    let found = page(&notifications, request(&["order.paid"], None, "0", 10)).await;
    let nothing = page(&empty, request(&["order.paid"], None, "0", 10)).await;

    assert_eq!(wire_ids(&found), [1]);
    assert!(found.more);
    assert_eq!(store.queries().len(), 1);
    assert_eq!(nothing.events, []);
    assert!(nothing.more);
    assert_eq!(empty_store.queries().len(), 1);
}

#[tokio::test]
async fn a_page_whose_bodies_were_all_refused_still_moves_the_replay_on() {
    let refused = CatchUpOutcome::Page(CatchUpPage {
        last_key: Some(40),
        ..page_of(vec![], true)
    });
    let (store, notifications) = scripted(vec![
        refused,
        answer(vec![item(Some(41), "order.paid")], false),
    ]);

    let found = page(&notifications, request(&["order.paid"], None, "0", 10)).await;

    assert_eq!(wire_ids(&found), [41]);
    assert!(!found.more);
    let queries = store.queries();
    assert_eq!(queries.len(), 2);
    assert_eq!(
        queries[1].start,
        Some(CatchUpStart::parse(&format!("n1.{EPOCH}.40")).unwrap())
    );
}

#[tokio::test]
async fn a_key_beyond_the_cursor_grammar_cannot_be_written_or_walked_past() {
    let beyond = 1_u64 << 53;
    let (store, notifications) = scripted(vec![answer(
        vec![
            item(Some(2), "order.paid"),
            item(Some(beyond), "order.paid"),
        ],
        true,
    )]);

    let found = page(&notifications, request(&["order.paid"], None, "0", 10)).await;

    assert_eq!(wire_ids(&found), [2]);
    assert!(found.more);
    assert_eq!(store.queries().len(), 1);
}

#[tokio::test]
async fn a_page_without_an_epoch_is_a_store_that_broke_its_contract() {
    let (_store, notifications) = scripted(vec![CatchUpOutcome::Page(CatchUpPage {
        epoch: None,
        ..page_of(vec![], false)
    })]);

    let found = notifications
        .replay(request(&["order.paid"], None, "0", 10))
        .await;

    assert_eq!(found, Err(NotificationsError::Unavailable));
}

#[rstest]
#[case::unavailable(HistoryError::Unavailable)]
#[case::not_found(HistoryError::NotFound)]
#[tokio::test]
async fn every_failure_of_the_store_is_unavailable(#[case] failure: HistoryError) {
    let notifications = failing(failure);

    let found = notifications
        .replay(request(&["order.paid"], None, "0", 10))
        .await;

    assert_eq!(found, Err(NotificationsError::Unavailable));
}

#[tokio::test]
async fn an_unknown_cursor_on_a_later_page_resets_the_whole_replay() {
    let (_store, notifications) = scripted(vec![
        answer(vec![item(Some(1), "order.paid")], true),
        CatchUpOutcome::CursorUnknown,
    ]);

    let found = notifications
        .replay(request(&["order.paid"], None, "0", 10))
        .await;

    assert_eq!(found, Ok(Replay::Unknown));
}

#[rstest]
#[case::live(StreamOutcome::Live, CatchUpStreamOutcome::Live)]
#[case::behind(StreamOutcome::Behind, CatchUpStreamOutcome::Behind)]
#[case::reset(StreamOutcome::Reset, CatchUpStreamOutcome::Reset)]
#[case::unavailable(StreamOutcome::Unavailable, CatchUpStreamOutcome::Unavailable)]
fn each_outcome_of_a_stream_is_the_metric_of_the_same_name(
    #[case] outcome: StreamOutcome,
    #[case] expected: CatchUpStreamOutcome,
) {
    let recorded = RecordingHistoryMetrics::new();

    StreamMetrics::new(Arc::new(recorded.clone())).stream(outcome);

    assert_eq!(
        recorded.calls(),
        [HistoryMetricCall::CatchUpStream(expected)]
    );
}

#[rstest]
#[case::replayed(CatchUpFrame::Replayed, CatchUpFrameKind::Replayed)]
#[case::dropped(CatchUpFrame::FloorDropped, CatchUpFrameKind::FloorDropped)]
fn each_kind_of_frame_is_the_metric_of_the_same_name_with_its_count(
    #[case] kind: CatchUpFrame,
    #[case] expected: CatchUpFrameKind,
) {
    let recorded = RecordingHistoryMetrics::new();

    StreamMetrics::new(Arc::new(recorded.clone())).frames(kind, 7);

    assert_eq!(
        recorded.calls(),
        [HistoryMetricCall::CatchUpFrames(expected, 7)]
    );
}

fn config(wait: Option<&str>) -> Config {
    Config::from_args(ServeArgs {
        kafka: KafkaArgs {
            bootstrap_servers: Some("localhost:9092".to_owned()),
            ..KafkaArgs::default()
        },
        streams: StreamArgs {
            catch_up_store_wait: wait.map(str::to_owned),
            ..StreamArgs::default()
        },
        history: HistoryArgs {
            types: Some(TYPES.to_owned()),
            ..HistoryArgs::default()
        },
        ..ServeArgs::default()
    })
    .unwrap()
}

fn adapters(progress: FakeHistoryProgress, metrics: &RecordingHistoryMetrics) -> HistoryAdapters {
    let health = Arc::new(HistoryHealth::enabled());
    HistoryAdapters {
        repository: Arc::new(FakeNotificationRepository::new()),
        publisher: Arc::new(RecordingUnreadPublisher::new()),
        progress: Arc::new(progress),
        source: SourceFactory::new(|| Box::new(ScriptedEventSource::new())),
        metrics: Arc::new(StatusMetrics::new(
            Arc::clone(&health),
            Arc::new(metrics.clone()),
        )),
        registry: Arc::new(history_infrastructure::PrometheusHistoryMetrics::new()),
        health,
        store_timeout: Duration::from_secs(1),
        probe: None,
    }
}

#[tokio::test]
async fn the_catch_up_of_a_node_reads_its_mark_its_types_its_wait_and_reports_to_its_metrics() {
    let recorded = RecordingHistoryMetrics::new();
    let adapters = adapters(FakeHistoryProgress::at(11), &recorded);

    let catch_up = wire(&adapters, &config(Some("4s")));

    assert_eq!(catch_up.wait.get(), Duration::from_secs(4));
    assert_eq!(
        catch_up.store.processed_up_to().await,
        Ok(Some(Cursor::new(11)))
    );
    assert!(catch_up.store.keeps(&event_type("user.registered")));
    assert!(!catch_up.store.keeps(&event_type("user.deleted")));
    catch_up.metrics.stream(StreamOutcome::Reset);
    assert_eq!(
        recorded.calls(),
        [HistoryMetricCall::CatchUpStream(
            CatchUpStreamOutcome::Reset
        )]
    );
}

#[test]
fn the_default_wait_is_three_seconds() {
    let recorded = RecordingHistoryMetrics::new();
    let adapters = adapters(FakeHistoryProgress::new(), &recorded);

    let catch_up = wire(&adapters, &config(None));

    assert_eq!(catch_up.wait.get(), Duration::from_secs(3));
    assert!(format!("{catch_up:?}").starts_with("CatchUp"));
}

#[tokio::test]
async fn the_state_of_the_event_stream_carries_the_store_the_wait_and_the_metrics_of_the_catch_up()
{
    let recorded = RecordingHistoryMetrics::new();
    let adapters = adapters(FakeHistoryProgress::at(11), &recorded);

    let state = CatchUpState::from(wire(&adapters, &config(Some("4s"))));

    assert_eq!(state.wait.get(), Duration::from_secs(4));
    assert_eq!(
        state.store.processed_up_to().await,
        Ok(Some(Cursor::new(11)))
    );
    state.metrics.stream(StreamOutcome::Reset);
    assert_eq!(recorded.calls().len(), 1);
}
