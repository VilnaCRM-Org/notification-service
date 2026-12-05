use std::collections::BTreeMap;

use history_domain::{
    Notification, NotificationId, OccurredAt, OwnerId, Parameters, StoreOutcome, TypeCode,
};
use redis::Value;
use uuid::Uuid;

use history_domain::{CatchUpOutcome, Epoch};

use super::{Mark, catch_up, digest, integer, mark, outcomes, page};
use crate::valkey::codec;

fn owner() -> OwnerId {
    OwnerId::new("user-1".to_owned()).unwrap()
}

fn body(at: &str) -> Vec<u8> {
    codec::encode(&Notification {
        id: NotificationId::new(Uuid::from_u128(1)),
        owner: owner(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse(at.to_owned()).unwrap(),
        parameters: Parameters::new(BTreeMap::new()).unwrap(),
        read: false,
        event_id: None,
        project_id: None,
    })
}

fn headed(entries: Vec<Value>) -> Value {
    let mut flat = vec![bulk(""), bulk("0")];
    flat.extend(entries);
    Value::Array(flat)
}

fn bulk(text: &str) -> Value {
    Value::BulkString(text.as_bytes().to_vec())
}

fn quad(score: &str, id: &str, body: Vec<u8>, unread: &str) -> Vec<Value> {
    keyed(score, id, body, unread, "0")
}

fn keyed(score: &str, id: &str, body: Vec<u8>, unread: &str, key: &str) -> Vec<Value> {
    vec![
        bulk(score),
        bulk(id),
        Value::BulkString(body),
        bulk(unread),
        bulk(key),
    ]
}

const ID: &str = "00000000-0000-0000-0000-000000000001";

#[test]
fn an_integer_is_read_and_nothing_else_is() {
    assert_eq!(integer(&Value::Int(3)), Some(3));
    assert_eq!(integer(&Value::Nil), None);
    assert_eq!(integer(&bulk("3")), None);
}

#[test]
fn the_four_outcome_codes_are_read_in_order() {
    let value = Value::Array((0..4).map(Value::Int).collect());

    assert_eq!(
        outcomes(&value, 4),
        Some(vec![
            StoreOutcome::Stored,
            StoreOutcome::Duplicate,
            StoreOutcome::OverCap,
            StoreOutcome::Expired
        ])
    );
}

#[test]
fn outcomes_of_another_count_code_or_shape_are_refused() {
    assert_eq!(outcomes(&Value::Array(vec![Value::Int(0)]), 2), None);
    assert_eq!(outcomes(&Value::Array(vec![Value::Int(4)]), 1), None);
    assert_eq!(outcomes(&Value::Array(vec![Value::Nil]), 1), None);
    assert_eq!(outcomes(&Value::Int(0), 1), None);
}

#[test]
fn a_page_holds_the_notifications_newest_first_with_their_scores() {
    let first = quad("3678452121600001", ID, body("2026-12-01T10:00:00Z"), "1");
    let second = quad("3675444019200003", ID, body("2026-11-14T10:00:00Z"), "0");
    let value = headed([first, second].concat());

    let page = page(&owner(), &value).unwrap();

    assert_eq!(page.invalid, 0);
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0].cursor.value(), 3_678_452_121_600_001);
    assert!(!page.items[0].notification.read);
    assert!(page.items[1].notification.read);
    assert_eq!(page.items[0].notification.owner, owner());
}

#[test]
fn a_body_that_does_not_read_back_is_counted_and_left_out() {
    let value = headed(
        [
            quad("3678452121600001", ID, b"garbage".to_vec(), "1"),
            quad("3678452121600000", ID, body("2026-12-01T10:00:00Z"), "1"),
            quad(
                "3678452121600000",
                "not-a-uuid",
                body("2026-12-01T10:00:00Z"),
                "1",
            ),
            quad("x", ID, body("2026-12-01T10:00:00Z"), "1"),
        ]
        .concat(),
    );

    let page = page(&owner(), &value).unwrap();

    assert_eq!(page.items.len(), 1);
    assert_eq!(page.invalid, 3);
}

#[test]
fn an_empty_page_is_a_page() {
    let page = page(&owner(), &headed(Vec::new())).unwrap();

    assert_eq!(page.items.len(), 0);
    assert_eq!(page.raw, 0);
    assert_eq!(page.last_score, None);
}

#[test]
fn a_page_counts_every_entry_and_names_the_score_of_the_last_one_whatever_its_body() {
    let value = headed(
        [
            quad("3678452121600001", ID, body("2026-12-01T10:00:00Z"), "1"),
            quad("3678452121600000", ID, b"garbage".to_vec(), "1"),
        ]
        .concat(),
    );

    let page = page(&owner(), &value).unwrap();

    assert_eq!(page.items.len(), 1);
    assert_eq!(page.invalid, 1);
    assert_eq!(page.raw, 2);
    assert_eq!(page.last_score, Some(3_678_452_121_600_000));
}

#[test]
fn a_last_score_that_is_no_integer_is_none_and_the_page_still_reads() {
    let value = headed(quad("x", ID, body("2026-12-01T10:00:00Z"), "1"));

    let page = page(&owner(), &value).unwrap();

    assert_eq!(page.raw, 1);
    assert_eq!(page.last_score, None);
}

#[test]
fn a_page_of_another_shape_is_refused() {
    let short = Value::Array(vec![bulk("1"), bulk(ID), bulk("x")]);
    let not_text = Value::Array(vec![
        Value::Int(1),
        bulk(ID),
        bulk("x"),
        bulk("1"),
        bulk("0"),
    ]);

    assert_eq!(page(&owner(), &Value::Nil), None);
    assert_eq!(page(&owner(), &short), None);
    assert_eq!(page(&owner(), &not_text), None);
    for position in 1..5 {
        let mut broken = quad("1", ID, body("2026-12-01T10:00:00Z"), "1");
        broken[position] = Value::Nil;
        assert_eq!(page(&owner(), &headed(broken)), None);
    }
    let mut not_utf8 = quad("1", ID, body("2026-12-01T10:00:00Z"), "1");
    not_utf8[0] = Value::BulkString(vec![0xff]);
    assert_eq!(page(&owner(), &headed(not_utf8)), None);
    let mut not_utf8 = quad("1", ID, body("2026-12-01T10:00:00Z"), "1");
    not_utf8[1] = Value::BulkString(vec![0xff]);
    assert_eq!(page(&owner(), &headed(not_utf8)), None);
}

#[test]
fn an_entry_carries_its_arrival_key_and_a_zero_key_is_none() {
    let value = headed(
        [
            keyed(
                "3678452121600001",
                ID,
                body("2026-12-01T10:00:00Z"),
                "1",
                "7",
            ),
            keyed(
                "3678452121600000",
                ID,
                body("2026-12-01T10:00:00Z"),
                "1",
                "0",
            ),
        ]
        .concat(),
    );

    let page = page(&owner(), &value).unwrap();

    assert_eq!(page.items[0].notification.event_id, Some(7));
    assert_eq!(page.items[1].notification.event_id, None);
}

#[test]
fn a_key_that_is_no_number_refuses_the_page() {
    for key in ["x", "-1", ""] {
        let value = headed(keyed("1", ID, body("2026-12-01T10:00:00Z"), "1", key));
        assert_eq!(page(&owner(), &value), None, "{key:?}");
    }
    let mut not_utf8 = keyed("1", ID, body("2026-12-01T10:00:00Z"), "1", "1");
    not_utf8[4] = Value::BulkString(vec![0xff]);
    assert_eq!(page(&owner(), &headed(not_utf8)), None);
}

#[test]
fn the_head_of_a_page_names_the_newest_cursor_or_none() {
    let none = page(&owner(), &headed(Vec::new())).unwrap();
    let some = page(
        &owner(),
        &Value::Array(vec![bulk("00000000000000ff"), bulk("42")]),
    )
    .unwrap();

    assert_eq!(none.newest, None);
    assert_eq!(some.newest.unwrap().to_string(), "n1.00000000000000ff.42");
}

#[test]
fn a_head_that_the_script_never_writes_is_refused() {
    let heads = [
        vec![bulk("00000000000000ff"), bulk("x")],
        vec![bulk("00000000000000ff"), Value::Int(1)],
        vec![bulk("00000000000000ff"), bulk("9007199254740992")],
        vec![bulk("zz"), bulk("1")],
        vec![Value::Nil, bulk("1")],
        vec![bulk("00000000000000ff")],
        Vec::new(),
    ];

    for head in heads {
        assert_eq!(page(&owner(), &Value::Array(head)), None);
    }
}

fn digest_value(epoch: &str, numbers: [&str; 3], unread: Value) -> Value {
    Value::Array(vec![
        bulk(epoch),
        bulk(numbers[0]),
        bulk(numbers[1]),
        bulk(numbers[2]),
        unread,
    ])
}

#[test]
fn a_digest_is_read_with_or_without_an_epoch() {
    let with = digest(&digest_value(
        "00000000000000ff",
        ["7", "3", "9"],
        Value::Int(2),
    ))
    .unwrap();
    let without = digest(&digest_value("", ["0", "0", "0"], Value::Int(0))).unwrap();

    assert_eq!(with.epoch, Some(Epoch::new(255)));
    assert_eq!((with.high, with.floor, with.revision), (7, 3, 9));
    assert_eq!(with.unread.value(), 2);
    assert_eq!(without.epoch, None);
    assert_eq!(
        (
            without.high,
            without.floor,
            without.revision,
            without.unread.value()
        ),
        (0, 0, 0, 0)
    );
}

#[test]
fn a_digest_of_another_shape_is_refused() {
    let good = || digest_value("00000000000000ff", ["7", "3", "9"], Value::Int(2));
    let mut cases = vec![
        Value::Nil,
        Value::Array(Vec::new()),
        digest_value("zz", ["7", "3", "9"], Value::Int(2)),
        digest_value("", ["x", "3", "9"], Value::Int(2)),
        digest_value("", ["7", "x", "9"], Value::Int(2)),
        digest_value("", ["7", "3", "x"], Value::Int(2)),
        digest_value("", ["7", "3", "-1"], Value::Int(2)),
        digest_value("", ["7", "3", "9"], bulk("2")),
    ];
    let mut extra = good();
    if let Value::Array(flat) = &mut extra {
        flat.push(Value::Int(0));
    }
    cases.push(extra);
    let mut nil_epoch = good();
    if let Value::Array(flat) = &mut nil_epoch {
        flat[0] = Value::Nil;
    }
    cases.push(nil_epoch);

    for case in cases {
        assert_eq!(digest(&case), None, "{case:?}");
    }
}

#[test]
fn a_missing_mark_is_none_and_a_mark_is_its_number() {
    assert_eq!(mark(&Value::Nil), Some(Mark::Missing));
    assert_eq!(mark(&bulk("0")), Some(Mark::At(0)));
    assert_eq!(
        mark(&bulk("9007199254740991")),
        Some(Mark::At(9_007_199_254_740_991))
    );
}

#[test]
fn a_mark_that_is_no_unsigned_integer_is_refused() {
    assert_eq!(mark(&bulk("")), None);
    assert_eq!(mark(&bulk("-1")), None);
    assert_eq!(mark(&bulk("1.5")), None);
    assert_eq!(mark(&bulk("12 ")), None);
    assert_eq!(mark(&Value::BulkString(vec![0xff])), None);
    assert_eq!(mark(&Value::Int(4)), None);
}

fn six(key: &str, body: Vec<u8>, project: &str, score: &str, unread: &str) -> Vec<Value> {
    vec![
        bulk(key),
        bulk(ID),
        Value::BulkString(body),
        bulk(project),
        bulk(score),
        bulk(unread),
    ]
}

fn answer(epoch: &str, more: i64, gap: i64, entries: &[Vec<Value>]) -> Value {
    let mut flat = vec![
        Value::Int(1),
        bulk(epoch),
        Value::Int(more),
        Value::Int(gap),
    ];
    flat.extend(entries.concat());
    Value::Array(flat)
}

const EPOCH: &str = "00000000000000ff";

#[test]
fn an_unknown_cursor_is_the_answer_zero_alone() {
    let answer = catch_up(&owner(), &Value::Array(vec![Value::Int(0)])).unwrap();

    assert_eq!(answer.outcome, CatchUpOutcome::CursorUnknown);
    assert_eq!(answer.invalid, 0);
}

#[test]
fn a_catch_up_page_holds_the_keys_projects_flags_and_the_epoch() {
    let first = six(
        "42",
        body("2026-12-01T10:00:00Z"),
        "project-7",
        "3678452121600001",
        "1",
    );
    let second = six(
        "0",
        body("2026-11-14T10:00:00Z"),
        "",
        "3675444019200003",
        "0",
    );
    let value = answer(EPOCH, 1, 0, &[first, second]);

    let answer = catch_up(&owner(), &value).unwrap();

    let CatchUpOutcome::Page(page) = answer.outcome else {
        panic!("a page was expected");
    };
    assert_eq!(page.epoch, Some(Epoch::new(255)));
    assert!(page.more);
    assert!(!page.retention_gap);
    assert_eq!(page.items.len(), 2);
    assert_eq!(page.items[0].key, Some(42));
    assert_eq!(
        page.items[0].project_id.as_ref().unwrap().as_str(),
        "project-7"
    );
    assert_eq!(page.items[0].stored.cursor.value(), 3_678_452_121_600_001);
    assert!(!page.items[0].stored.notification.read);
    assert_eq!(page.last_key, Some(0), "an entry without a key is 0");
    assert_eq!(page.items[1].key, None);
    assert_eq!(page.items[1].project_id, None);
    assert!(page.items[1].stored.notification.read);
    assert_eq!(answer.invalid, 0);
}

#[test]
fn a_catch_up_names_the_key_of_the_last_entry_whatever_its_body() {
    let value = answer(
        EPOCH,
        1,
        0,
        &[
            six("7", b"garbage".to_vec(), "", "3678452121600001", "1"),
            six("9", b"garbage".to_vec(), "", "3678452121600002", "1"),
        ],
    );

    let answer = catch_up(&owner(), &value).unwrap();

    let CatchUpOutcome::Page(page) = answer.outcome else {
        panic!("a page was expected");
    };
    assert_eq!(page.items.len(), 0);
    assert_eq!(answer.invalid, 2);
    assert_eq!(page.last_key, Some(9));
}

#[test]
fn an_empty_catch_up_names_no_last_key() {
    let answer = catch_up(&owner(), &answer(EPOCH, 0, 0, &[])).unwrap();

    let CatchUpOutcome::Page(page) = answer.outcome else {
        panic!("a page was expected");
    };
    assert_eq!(page.last_key, None);
}

#[test]
fn the_gap_flag_and_an_empty_epoch_are_read() {
    let value = answer("", 0, 1, &[]);

    let answer = catch_up(&owner(), &value).unwrap();

    let CatchUpOutcome::Page(page) = answer.outcome else {
        panic!("a page was expected");
    };
    assert_eq!(page.epoch, None);
    assert!(!page.more);
    assert!(page.retention_gap);
    assert_eq!(page.items, []);
}

#[test]
fn a_refused_body_is_left_out_and_counted() {
    let good = six(
        "5",
        body("2026-12-01T10:00:00Z"),
        "",
        "3678452121600001",
        "0",
    );
    let bad = six("6", b"garbage".to_vec(), "", "3678452121600002", "0");
    let value = answer(EPOCH, 0, 0, &[bad, good]);

    let answer = catch_up(&owner(), &value).unwrap();

    let CatchUpOutcome::Page(page) = answer.outcome else {
        panic!("a page was expected");
    };
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].key, Some(5));
    assert_eq!(answer.invalid, 1);
}

#[test]
fn shapes_that_the_script_never_writes_are_refused() {
    let good = || {
        six(
            "5",
            body("2026-12-01T10:00:00Z"),
            "",
            "3678452121600001",
            "0",
        )
    };
    let with = |index: usize, value: Value| {
        let mut entry = good();
        entry[index] = value;
        answer(EPOCH, 0, 0, &[entry])
    };
    let mut leftover = answer(EPOCH, 0, 0, &[good()]);
    if let Value::Array(flat) = &mut leftover {
        flat.push(Value::Int(1));
    }
    let cases = [
        Value::Int(1),
        Value::Array(Vec::new()),
        Value::Array(vec![bulk("1")]),
        Value::Array(vec![Value::Int(2)]),
        Value::Array(vec![Value::Int(0), Value::Int(0)]),
        Value::Array(vec![Value::Int(1), bulk(EPOCH), Value::Int(0)]),
        leftover,
        answer("zz", 0, 0, &[]),
        answer("00000000000000fg", 0, 0, &[]),
        answer(EPOCH, 2, 0, &[]),
        answer(EPOCH, 0, 2, &[]),
        answer(EPOCH, 0, -1, &[]),
        with(0, bulk("x")),
        with(0, Value::Nil),
        with(1, Value::Nil),
        with(2, Value::Nil),
        with(3, bulk("not a project!")),
        with(3, Value::Nil),
        with(4, Value::Nil),
        with(5, Value::Nil),
        Value::Array(vec![
            Value::Int(1),
            Value::Int(5),
            Value::Int(0),
            Value::Int(0),
        ]),
        Value::Array(vec![Value::Int(1), bulk(EPOCH), bulk("0"), Value::Int(0)]),
        Value::Array(vec![Value::Int(1), bulk(EPOCH), Value::Int(0), bulk("0")]),
    ];

    for case in cases {
        assert_eq!(catch_up(&owner(), &case), None, "{case:?}");
    }
}
