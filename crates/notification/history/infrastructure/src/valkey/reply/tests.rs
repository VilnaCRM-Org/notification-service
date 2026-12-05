use std::collections::BTreeMap;

use history_domain::{
    Notification, NotificationId, OccurredAt, OwnerId, Parameters, StoreOutcome, TypeCode,
};
use redis::Value;
use uuid::Uuid;

use super::{Mark, integer, mark, outcomes, page};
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

fn bulk(text: &str) -> Value {
    Value::BulkString(text.as_bytes().to_vec())
}

fn quad(score: &str, id: &str, body: Vec<u8>, unread: &str) -> Vec<Value> {
    vec![bulk(score), bulk(id), Value::BulkString(body), bulk(unread)]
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
    let value = Value::Array([first, second].concat());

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
    let value = Value::Array(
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
    let page = page(&owner(), &Value::Array(Vec::new())).unwrap();

    assert_eq!(page.items.len(), 0);
    assert_eq!(page.raw, 0);
    assert_eq!(page.last_score, None);
}

#[test]
fn a_page_counts_every_entry_and_names_the_score_of_the_last_one_whatever_its_body() {
    let value = Value::Array(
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
    let value = Value::Array(quad("x", ID, body("2026-12-01T10:00:00Z"), "1"));

    let page = page(&owner(), &value).unwrap();

    assert_eq!(page.raw, 1);
    assert_eq!(page.last_score, None);
}

#[test]
fn a_page_of_another_shape_is_refused() {
    let short = Value::Array(vec![bulk("1"), bulk(ID), bulk("x")]);
    let not_text = Value::Array(vec![Value::Int(1), bulk(ID), bulk("x"), bulk("1")]);

    assert_eq!(page(&owner(), &Value::Nil), None);
    assert_eq!(page(&owner(), &short), None);
    assert_eq!(page(&owner(), &not_text), None);
    for position in 1..4 {
        let mut broken = quad("1", ID, body("2026-12-01T10:00:00Z"), "1");
        broken[position] = Value::Nil;
        assert_eq!(page(&owner(), &Value::Array(broken)), None);
    }
    let mut not_utf8 = quad("1", ID, body("2026-12-01T10:00:00Z"), "1");
    not_utf8[0] = Value::BulkString(vec![0xff]);
    assert_eq!(page(&owner(), &Value::Array(not_utf8)), None);
    let mut not_utf8 = quad("1", ID, body("2026-12-01T10:00:00Z"), "1");
    not_utf8[1] = Value::BulkString(vec![0xff]);
    assert_eq!(page(&owner(), &Value::Array(not_utf8)), None);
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
