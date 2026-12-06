use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use history_domain::{
    CatchUpItem, CatchUpMode, CatchUpOutcome, CatchUpPage, CatchUpResult, CatchUpStart, Epoch,
    HistoryCursor, HistoryError, Notification, NotificationId, NotificationRepository as _,
    OccurredAt, OwnerId, PageSize, Parameters, StoredNotification, SyncCursor, TypeCode,
};
use rstest::rstest;
use test_support::history::{
    FakeNotificationRepository, HistoryMetricCall, RecordingHistoryMetrics,
};

use super::{CHUNK, CatchUpNotifications, CatchUpSpec, ProjectChoice, ViewSpec};
use crate::owner::{NextCursor, NotificationPage};

const OWNER: &str = "owner-a";

fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

fn id(number: u128) -> NotificationId {
    NotificationId::parse(&format!("00000000-0000-4000-8000-{number:012}")).unwrap()
}

fn type_code(name: &str) -> TypeCode {
    TypeCode::new(name.to_owned()).unwrap()
}

fn time(text: &str) -> OccurredAt {
    OccurredAt::parse(text.to_owned()).unwrap()
}

/// A notification of `owner_name` with the arrival key `key` (none for 0), the type and project.
fn made(
    owner_name: &str,
    (number, key): (u128, u64),
    kind: &str,
    project: Option<&str>,
    occurred_at: &str,
) -> Notification {
    Notification {
        id: id(number),
        owner: owner(owner_name),
        type_code: type_code(kind),
        occurred_at: time(occurred_at),
        parameters: Parameters::default(),
        read: false,
        event_id: Some(key).filter(|key| *key > 0),
        project_id: project.map(owner),
    }
}

/// A notification of the type `order.paid` without a project at 2026-12-01T10:00:00Z.
fn plain(number: u128, key: u64) -> Notification {
    made(
        OWNER,
        (number, key),
        "order.paid",
        None,
        "2026-12-01T10:00:00Z",
    )
}

struct Fixture {
    repository: FakeNotificationRepository,
    metrics: RecordingHistoryMetrics,
    use_case: CatchUpNotifications,
}

fn fixture() -> Fixture {
    let repository = FakeNotificationRepository::new().with_policy(
        1000,
        Duration::from_hours(87_600),
        Arc::new(test_support::clock::SettableClock::at(
            SystemTime::UNIX_EPOCH
                .checked_add(Duration::from_secs(1_796_000_000))
                .unwrap(),
        )),
    );
    let metrics = RecordingHistoryMetrics::new();
    let use_case =
        CatchUpNotifications::new(Arc::new(repository.clone()), Arc::new(metrics.clone()));
    Fixture {
        repository,
        metrics,
        use_case,
    }
}

fn seeded(keys: impl IntoIterator<Item = u64>) -> Fixture {
    let fixture = fixture();
    for key in keys {
        fixture.repository.seed(plain(u128::from(key), key));
    }
    fixture
}

fn size(value: u32) -> PageSize {
    PageSize::new(value).unwrap()
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), future)
        .await
        .unwrap()
}

/// The epoch of the owner's index, as the newest cursor of a list tells it.
async fn epoch_of(fixture: &Fixture, name: &str) -> Epoch {
    let listing = fixture
        .repository
        .list(&owner(name), None, 1)
        .await
        .unwrap();
    listing.newest.unwrap().epoch()
}

fn after(epoch: Epoch, key: u64) -> CatchUpSpec {
    CatchUpSpec {
        start: Some(CatchUpStart::After(SyncCursor::new(epoch, key).unwrap())),
        since: None,
        view: ViewSpec::all(),
    }
}

fn origin() -> CatchUpSpec {
    CatchUpSpec {
        start: Some(CatchUpStart::Origin),
        since: None,
        view: ViewSpec::all(),
    }
}

fn since(text: &str) -> CatchUpSpec {
    CatchUpSpec {
        start: None,
        since: Some(time(text)),
        view: ViewSpec::all(),
    }
}

fn numbers(page: &NotificationPage) -> Vec<u128> {
    page.items
        .iter()
        .map(|item| {
            let text = item.notification.id.to_string();
            text.rsplit('-').next().unwrap().parse().unwrap()
        })
        .collect()
}

fn keys(page: &NotificationPage) -> Vec<Option<u64>> {
    page.items
        .iter()
        .map(|item| item.sync_cursor.map(SyncCursor::key))
        .collect()
}

fn cursor(epoch: Epoch, key: u64) -> CatchUpStart {
    CatchUpStart::After(SyncCursor::new(epoch, key).unwrap())
}

#[tokio::test]
async fn what_arrived_after_the_cursor_is_returned_oldest_first_with_the_cursor_to_store() {
    let fixture = seeded(1..=9);
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(epoch, 5), size(30)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&page), [6, 7, 8, 9]);
    assert_eq!(keys(&page), [Some(6), Some(7), Some(8), Some(9)]);
    assert_eq!(page.next_cursor, None);
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 9)));
    assert!(!page.retention_gap);
}

#[tokio::test]
async fn pages_of_two_are_six_and_seven_then_eight_and_nine_and_the_first_names_the_next() {
    let fixture = seeded(1..=9);
    let epoch = epoch_of(&fixture, OWNER).await;

    let first = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(epoch, 5), size(2)),
    )
    .await
    .unwrap();
    let second = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(epoch, 7), size(2)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&first), [6, 7]);
    assert_eq!(
        first.next_cursor,
        Some(NextCursor::Arrival(cursor(epoch, 7)))
    );
    assert_eq!(first.resume_cursor, Some(cursor(epoch, 7)));
    assert_eq!(numbers(&second), [8, 9]);
    assert_eq!(second.next_cursor, None);
    assert_eq!(second.resume_cursor, Some(cursor(epoch, 9)));
}

#[tokio::test]
async fn a_page_that_holds_exactly_the_limit_has_no_next_page() {
    let fixture = seeded(1..=4);
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(epoch, 2), size(2)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&page), [3, 4]);
    assert_eq!(page.next_cursor, None);
}

#[tokio::test]
async fn a_late_event_with_an_older_time_arrives_after_the_cursor_and_is_caught_up() {
    let fixture = fixture();
    fixture.repository.seed(plain(1, 1));
    fixture.repository.seed(made(
        OWNER,
        (2, 2),
        "order.paid",
        None,
        "2026-11-01T10:00:00Z",
    ));
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(epoch, 1), size(30)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&page), [2]);
}

#[tokio::test]
async fn the_origin_returns_every_notification_with_a_key_and_none_without() {
    let fixture = seeded(1..=2);
    fixture.repository.seed(plain(7, 0));

    let page = within(fixture.use_case.run(&owner(OWNER), &origin(), size(30)))
        .await
        .unwrap();

    assert_eq!(numbers(&page), [1, 2]);
    assert!(page.retention_gap, "a notification without a key is a gap");
    assert!(page.resume_cursor.is_some());
}

#[tokio::test]
async fn since_returns_what_occurred_at_or_after_the_time_in_arrival_order() {
    let fixture = fixture();
    fixture.repository.seed(made(
        OWNER,
        (1, 1),
        "order.paid",
        None,
        "2026-11-30T10:00:00Z",
    ));
    fixture.repository.seed(made(
        OWNER,
        (2, 2),
        "order.paid",
        None,
        "2026-12-01T10:00:00Z",
    ));
    fixture.repository.seed(made(
        OWNER,
        (3, 3),
        "order.paid",
        None,
        "2026-12-02T10:00:00Z",
    ));
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(fixture.use_case.run(
        &owner(OWNER),
        &since("2026-12-01T10:00:00Z"),
        size(30),
    ))
    .await
    .unwrap();

    assert_eq!(numbers(&page), [2, 3]);
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 3)));
    assert!(!page.retention_gap);
}

#[tokio::test]
async fn since_with_after_narrows_the_catch_up() {
    let fixture = fixture();
    for (number, day) in [(1, "2026-11-30"), (2, "2026-11-30"), (3, "2026-12-02")] {
        fixture.repository.seed(made(
            OWNER,
            (number, u64::try_from(number).unwrap()),
            "order.paid",
            None,
            &format!("{day}T10:00:00Z"),
        ));
    }
    let epoch = epoch_of(&fixture, OWNER).await;
    let spec = CatchUpSpec {
        since: Some(time("2026-12-01T00:00:00Z")),
        ..after(epoch, 1)
    };

    let page = within(fixture.use_case.run(&owner(OWNER), &spec, size(30)))
        .await
        .unwrap();

    assert_eq!(numbers(&page), [3]);
}

#[tokio::test]
async fn since_alone_lists_the_notifications_without_a_key_first_and_reports_the_gap() {
    let fixture = seeded(1..=2);
    fixture.repository.seed(plain(9, 0));
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(fixture.use_case.run(
        &owner(OWNER),
        &since("2026-12-01T10:00:00Z"),
        size(30),
    ))
    .await
    .unwrap();

    assert_eq!(numbers(&page), [9, 1, 2]);
    assert_eq!(keys(&page), [None, Some(1), Some(2)]);
    assert!(page.retention_gap);
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 2)));
}

#[tokio::test]
async fn a_page_of_notifications_without_a_key_continues_from_the_origin() {
    let fixture = fixture();
    for number in 1..=3 {
        fixture.repository.seed(plain(number, 0));
    }
    fixture.repository.seed(plain(10, 1));

    let page = within(
        fixture
            .use_case
            .run(&owner(OWNER), &since("2026-12-01T10:00:00Z"), size(2)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&page), [1, 2]);
    assert_eq!(
        page.next_cursor,
        Some(NextCursor::Arrival(CatchUpStart::Origin))
    );
    assert_eq!(page.resume_cursor, Some(CatchUpStart::Origin));
}

#[tokio::test]
async fn an_owner_with_nothing_stored_has_no_resume_cursor_for_since_and_the_origin_for_the_origin()
{
    let fixture = fixture();

    let since_page = within(fixture.use_case.run(
        &owner("nobody"),
        &since("2026-12-01T10:00:00Z"),
        size(5),
    ))
    .await
    .unwrap();
    let origin_page = within(fixture.use_case.run(&owner("nobody"), &origin(), size(5)))
        .await
        .unwrap();

    assert_eq!(numbers(&since_page), Vec::<u128>::new());
    assert_eq!(since_page.resume_cursor, None);
    assert_eq!(origin_page.resume_cursor, Some(CatchUpStart::Origin));
    assert_eq!(origin_page.next_cursor, None);
}

#[tokio::test]
async fn an_empty_page_after_the_newest_cursor_resumes_from_the_given_cursor() {
    let fixture = seeded(1..=3);
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(epoch, 3), size(30)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&page), Vec::<u128>::new());
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 3)));
    assert_eq!(page.next_cursor, None);
}

#[tokio::test]
async fn a_cursor_above_the_highest_key_is_accepted_and_returns_what_is_stored_later() {
    let fixture = seeded(1..=2);
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(epoch, 50), size(30)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&page), Vec::<u128>::new());
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 50)));
}

#[tokio::test]
async fn another_owners_cursor_a_forged_one_and_one_of_expired_keys_are_unknown() {
    let fixture = seeded(1..=3);
    fixture.repository.seed(made(
        "owner-b",
        (50, 4),
        "order.paid",
        None,
        "2026-12-01T10:00:00Z",
    ));
    let own = epoch_of(&fixture, OWNER).await;
    let other = epoch_of(&fixture, "owner-b").await;
    fixture.repository.seed(made(
        "owner-c",
        (60, 1),
        "order.paid",
        None,
        "2026-12-01T10:00:00Z",
    ));
    let expired = epoch_of(&fixture, "owner-c").await;
    fixture.repository.expire_epoch(&owner("owner-c"));
    let forged = Epoch::new(0x0123_4567_89ab_cdef);

    for epoch in [other, forged] {
        let result = within(
            fixture
                .use_case
                .run(&owner(OWNER), &after(epoch, 1), size(5)),
        )
        .await;
        assert_eq!(result, Err(HistoryError::CursorUnknown));
    }
    let result = within(
        fixture
            .use_case
            .run(&owner("owner-c"), &after(expired, 1), size(5)),
    )
    .await;
    assert_eq!(result, Err(HistoryError::CursorUnknown));
    assert!(
        within(fixture.use_case.run(&owner(OWNER), &after(own, 1), size(5)))
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn an_unavailable_store_fails_the_request_and_counts_nothing() {
    let fixture = seeded(1..=2);
    fixture.repository.set_unavailable(true);

    let result = within(fixture.use_case.run(&owner(OWNER), &origin(), size(5))).await;

    assert_eq!(result, Err(HistoryError::Unavailable));
    assert_eq!(fixture.metrics.calls(), Vec::new());
}

#[tokio::test]
async fn the_request_is_counted_by_mode_and_result() {
    let fixture = seeded(1..=2);
    fixture.repository.seed(plain(9, 0));
    let fixture_clean = seeded(1..=2);
    let clean_epoch = epoch_of(&fixture_clean, OWNER).await;

    within(fixture.use_case.run(&owner(OWNER), &origin(), size(5)))
        .await
        .unwrap();
    within(
        fixture
            .use_case
            .run(&owner(OWNER), &since("2026-12-01T10:00:00Z"), size(5)),
    )
    .await
    .unwrap();
    let unknown = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(Epoch::new(1), 1), size(5)),
    )
    .await;
    assert_eq!(unknown, Err(HistoryError::CursorUnknown));
    within(
        fixture_clean
            .use_case
            .run(&owner(OWNER), &after(clean_epoch, 1), size(5)),
    )
    .await
    .unwrap();

    assert_eq!(
        fixture.metrics.calls(),
        [
            HistoryMetricCall::CatchUpRequest(CatchUpMode::After, CatchUpResult::RetentionGap),
            HistoryMetricCall::CatchUpRequest(CatchUpMode::Since, CatchUpResult::RetentionGap),
            HistoryMetricCall::CatchUpRequest(CatchUpMode::After, CatchUpResult::CursorUnknown),
        ]
    );
    assert_eq!(
        fixture_clean.metrics.calls(),
        [HistoryMetricCall::CatchUpRequest(
            CatchUpMode::After,
            CatchUpResult::Ok
        )]
    );
}

fn choice(name: &str) -> ProjectChoice {
    match name {
        "all" => ProjectChoice::All,
        "user-only" => ProjectChoice::UserOnly,
        project => ProjectChoice::Project(owner(project)),
    }
}

fn view_of(types: &[&str], project: &str) -> ViewSpec {
    ViewSpec {
        types: (!types.is_empty()).then(|| {
            types
                .iter()
                .map(|name| type_code(name))
                .collect::<BTreeSet<_>>()
        }),
        project: choice(project),
    }
}

fn spec_of(types: &[&str], project: &str) -> CatchUpSpec {
    CatchUpSpec {
        start: Some(CatchUpStart::Origin),
        since: None,
        view: view_of(types, project),
    }
}

/// One notification of each kind of the matching table; the key and the number are the position.
fn table_fixture() -> Fixture {
    let fixture = fixture();
    let rows = [
        ("order.paid", None),
        ("order.shipped", None),
        ("order.paid", Some("p1")),
        ("order.paid", Some("p2")),
        ("order.shipped", Some("p1")),
    ];
    for (position, (kind, scope)) in (1_u64..).zip(rows) {
        fixture.repository.seed(made(
            OWNER,
            (u128::from(position), position),
            kind,
            scope,
            "2026-12-01T10:00:00Z",
        ));
    }
    fixture
}

#[rstest]
#[case::every_type_every_project(&[], "all", &[1, 2, 3, 4, 5])]
#[case::one_type_every_project(&["order.paid"], "all", &[1, 3, 4])]
#[case::two_types(&["order.paid", "order.shipped"], "all", &[1, 2, 3, 4, 5])]
#[case::a_type_nothing_stored(&["order.none"], "all", &[])]
#[case::user_only_never_sees_a_project_notification(&[], "user-only", &[1, 2])]
#[case::user_only_of_a_type(&["order.paid"], "user-only", &[1])]
#[case::a_project_sees_its_own_and_the_unscoped(&[], "p1", &[1, 2, 3, 5])]
#[case::a_project_of_a_type(&["order.paid"], "p1", &[1, 3])]
#[case::another_project(&[], "p2", &[1, 2, 4])]
#[case::a_project_nothing_stored(&[], "p9", &[1, 2])]
#[tokio::test]
async fn the_view_selects_what_live_delivery_would_have_delivered(
    #[case] types: &[&str],
    #[case] project: &str,
    #[case] expected: &[u128],
) {
    let fixture = table_fixture();

    let page = within(
        fixture
            .use_case
            .run(&owner(OWNER), &spec_of(types, project), size(30)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&page), expected);
}

#[tokio::test]
async fn a_view_that_selects_nothing_still_moves_the_cursor_to_the_last_examined_item() {
    let fixture = table_fixture();
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(fixture.use_case.run(
        &owner(OWNER),
        &spec_of(&["order.none"], "all"),
        size(30),
    ))
    .await
    .unwrap();

    assert_eq!(numbers(&page), Vec::<u128>::new());
    assert_eq!(page.next_cursor, None);
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 5)));
}

#[tokio::test]
async fn a_chunk_that_the_view_filters_out_is_skipped_and_the_walk_goes_on() {
    let fixture = fixture();
    let rows = u64::from(CHUNK) + 2;
    for key in 1..=rows {
        fixture.repository.seed(made(
            OWNER,
            (u128::from(key), key),
            "order.shipped",
            None,
            "2026-12-01T10:00:00Z",
        ));
    }
    fixture.repository.seed(made(
        OWNER,
        (900, rows + 1),
        "order.paid",
        None,
        "2026-12-01T10:00:00Z",
    ));
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(fixture.use_case.run(
        &owner(OWNER),
        &spec_of(&["order.paid"], "all"),
        size(5),
    ))
    .await
    .unwrap();
    let none = within(fixture.use_case.run(
        &owner(OWNER),
        &spec_of(&["order.none"], "all"),
        size(5),
    ))
    .await
    .unwrap();

    assert_eq!(numbers(&page), [900]);
    assert_eq!(page.resume_cursor, Some(cursor(epoch, rows + 1)));
    assert_eq!(numbers(&none), Vec::<u128>::new());
    assert_eq!(none.resume_cursor, Some(cursor(epoch, rows + 1)));
}

#[tokio::test]
async fn a_full_page_is_cut_at_the_extra_match_even_behind_filtered_items() {
    let fixture = fixture();
    for (key, kind) in [
        (1, "order.paid"),
        (2, "order.shipped"),
        (3, "order.paid"),
        (4, "order.shipped"),
        (5, "order.paid"),
    ] {
        fixture.repository.seed(made(
            OWNER,
            (u128::from(key), key),
            kind,
            None,
            "2026-12-01T10:00:00Z",
        ));
    }
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(fixture.use_case.run(
        &owner(OWNER),
        &spec_of(&["order.paid"], "all"),
        size(2),
    ))
    .await
    .unwrap();

    assert_eq!(numbers(&page), [1, 3]);
    assert_eq!(
        page.next_cursor,
        Some(NextCursor::Arrival(cursor(epoch, 3)))
    );
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 3)));
}

#[tokio::test]
async fn keys_of_the_owner_only_are_walked() {
    let fixture = seeded(1..=2);
    fixture.repository.seed(made(
        "owner-b",
        (80, 3),
        "order.paid",
        None,
        "2026-12-01T10:00:00Z",
    ));
    let epoch = epoch_of(&fixture, OWNER).await;

    let page = within(
        fixture
            .use_case
            .run(&owner(OWNER), &after(epoch, 0), size(30)),
    )
    .await
    .unwrap();

    assert_eq!(numbers(&page), [1, 2]);
}

fn scripted_item(number: u128, key: Option<u64>) -> CatchUpItem {
    let notification = made(
        OWNER,
        (number, key.unwrap_or(0)),
        "order.paid",
        None,
        "2026-12-01T10:00:00Z",
    );
    CatchUpItem {
        key,
        project_id: None,
        stored: StoredNotification {
            cursor: HistoryCursor::new(1).unwrap(),
            notification,
        },
    }
}

fn scripted_page(
    items: Vec<CatchUpItem>,
    (more, gap): (bool, bool),
    epoch: Epoch,
) -> CatchUpOutcome {
    CatchUpOutcome::Page(CatchUpPage {
        last_key: items.last().map(|item| item.key.unwrap_or(0)),
        items,
        more,
        retention_gap: gap,
        epoch: Some(epoch),
    })
}

/// A fixture whose catch-up answers come from `answers`, in order.
fn scripted(answers: impl IntoIterator<Item = CatchUpOutcome>) -> Fixture {
    let fixture = fixture();
    for answer in answers {
        fixture.repository.script_catch_up(answer);
    }
    fixture
}

#[tokio::test]
async fn an_empty_page_that_says_more_follow_ends_the_walk_with_what_was_examined() {
    let epoch = Epoch::new(7);
    let fixture = scripted([
        scripted_page(vec![scripted_item(1, Some(4))], (true, false), epoch),
        scripted_page(Vec::new(), (true, true), epoch),
    ]);
    let spec = spec_of(&["order.none"], "all");

    let page = within(fixture.use_case.run(&owner(OWNER), &spec, size(5)))
        .await
        .unwrap();

    assert_eq!(numbers(&page), Vec::<u128>::new());
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 4)));
    assert!(page.retention_gap, "the gap of a later chunk counts");
    assert_eq!(fixture.repository.catch_up_queries().len(), 2);
}

#[tokio::test]
async fn a_chunk_whose_bodies_were_all_refused_still_moves_the_walk_on() {
    let epoch = Epoch::new(7);
    let refused = CatchUpOutcome::Page(CatchUpPage {
        items: Vec::new(),
        more: true,
        last_key: Some(40),
        retention_gap: false,
        epoch: Some(epoch),
    });
    let fixture = scripted([
        refused,
        scripted_page(vec![scripted_item(2, Some(41))], (false, false), epoch),
    ]);

    let page = within(fixture.use_case.run(&owner(OWNER), &origin(), size(5)))
        .await
        .unwrap();

    assert_eq!(numbers(&page), [2]);
    let asked = fixture.repository.catch_up_queries();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[1].start, Some(cursor(epoch, 40)));
}

#[tokio::test]
async fn a_last_chunk_of_refused_bodies_resumes_after_them() {
    let epoch = Epoch::new(7);
    let refused = CatchUpOutcome::Page(CatchUpPage {
        items: Vec::new(),
        more: false,
        last_key: Some(40),
        retention_gap: false,
        epoch: Some(epoch),
    });
    let fixture = scripted([
        scripted_page(vec![scripted_item(1, Some(4))], (true, false), epoch),
        refused,
    ]);

    let page = within(fixture.use_case.run(&owner(OWNER), &origin(), size(5)))
        .await
        .unwrap();

    assert_eq!(numbers(&page), [1]);
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 40)));
}

#[tokio::test]
async fn each_chunk_is_asked_for_a_hundred_after_the_last_examined_key_without_an_epoch_made() {
    let epoch = Epoch::new(7);
    let fixture = scripted([
        scripted_page(vec![scripted_item(1, Some(4))], (true, false), epoch),
        scripted_page(vec![scripted_item(2, Some(9))], (false, false), epoch),
    ]);
    let spec = CatchUpSpec {
        since: Some(time("2026-12-01T00:00:00Z")),
        ..origin()
    };

    let page = within(fixture.use_case.run(&owner(OWNER), &spec, size(5)))
        .await
        .unwrap();

    assert_eq!(numbers(&page), [1, 2]);
    let asked = fixture.repository.catch_up_queries();
    assert_eq!(asked.len(), 2);
    assert_eq!(asked[0].start, Some(CatchUpStart::Origin));
    assert_eq!(asked[1].start, Some(cursor(epoch, 4)));
    for query in &asked {
        assert_eq!(query.limit, CHUNK);
        assert!(!query.ensure_epoch);
        assert_eq!(query.since, spec.since);
    }
}

#[tokio::test]
async fn a_chunk_that_ends_on_a_notification_without_a_key_goes_on_from_the_origin() {
    let epoch = Epoch::new(7);
    let fixture = scripted([
        scripted_page(vec![scripted_item(1, None)], (true, true), epoch),
        scripted_page(vec![scripted_item(2, Some(3))], (false, true), epoch),
    ]);
    let spec = CatchUpSpec {
        start: None,
        since: Some(time("2026-12-01T00:00:00Z")),
        view: view_of(&["order.none"], "all"),
    };

    let page = within(fixture.use_case.run(&owner(OWNER), &spec, size(5)))
        .await
        .unwrap();

    assert_eq!(numbers(&page), Vec::<u128>::new());
    assert_eq!(
        fixture.repository.catch_up_queries()[1].start,
        Some(CatchUpStart::Origin)
    );
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 3)));
}

#[tokio::test]
async fn a_chunk_of_notifications_without_a_key_that_says_more_and_moves_nowhere_ends_the_walk() {
    let epoch = Epoch::new(7);
    let fixture = scripted([
        scripted_page(vec![scripted_item(1, None)], (true, false), epoch),
        scripted_page(vec![scripted_item(2, None)], (true, false), epoch),
    ]);
    let spec = after(epoch, 4);

    let page = within(fixture.use_case.run(&owner(OWNER), &spec, size(5)))
        .await
        .unwrap();

    assert_eq!(fixture.repository.catch_up_queries().len(), 1);
    assert_eq!(page.resume_cursor, Some(cursor(epoch, 4)));
    assert_eq!(page.next_cursor, None);
}

#[tokio::test]
async fn an_unknown_cursor_in_a_later_chunk_is_unknown() {
    let epoch = Epoch::new(7);
    let fixture = scripted([
        scripted_page(vec![scripted_item(1, Some(4))], (true, false), epoch),
        CatchUpOutcome::CursorUnknown,
    ]);
    let spec = spec_of(&["order.none"], "all");

    let result = within(fixture.use_case.run(&owner(OWNER), &spec, size(5))).await;

    assert_eq!(result, Err(HistoryError::CursorUnknown));
    assert_eq!(
        fixture.metrics.calls(),
        [HistoryMetricCall::CatchUpRequest(
            CatchUpMode::After,
            CatchUpResult::CursorUnknown
        )]
    );
}

#[test]
fn the_view_of_a_request_without_parameters_selects_everything() {
    assert_eq!(
        ViewSpec::all(),
        ViewSpec {
            types: None,
            project: ProjectChoice::All
        }
    );
}
