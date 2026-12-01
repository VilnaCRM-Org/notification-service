use std::collections::BTreeSet;

use history_domain::TypeCode;
use rstest::rstest;

use super::{HistoryTypes, InvalidHistoryTypes};

fn code(name: &str) -> TypeCode {
    TypeCode::new(name.to_owned()).unwrap()
}

fn members(types: &HistoryTypes, name: &str) -> Option<Vec<String>> {
    types
        .members_of(&code(name))
        .map(|set| set.iter().cloned().collect())
}

#[test]
fn an_empty_value_stores_no_type() {
    for text in ["", "  ", ",", " , ,"] {
        let types = HistoryTypes::parse(text).unwrap();

        assert!(types.is_empty(), "{text:?}");
        assert_eq!(types.len(), 0);
    }
}

#[test]
fn entries_give_their_types_and_members() {
    let types = HistoryTypes::parse(
        " order.paid:orderNumber+amount , user.registered,account.locked:attempts,",
    )
    .unwrap();

    assert_eq!(types.len(), 3);
    assert!(!types.is_empty());
    assert_eq!(
        members(&types, "order.paid"),
        Some(vec!["amount".to_owned(), "orderNumber".to_owned()])
    );
    assert_eq!(members(&types, "user.registered"), Some(Vec::new()));
    assert_eq!(
        members(&types, "account.locked"),
        Some(vec!["attempts".to_owned()])
    );
    assert_eq!(members(&types, "other.type"), None);
}

#[test]
fn a_repeated_member_is_one_member() {
    let types = HistoryTypes::parse("order.paid:amount+amount").unwrap();

    assert_eq!(
        types.members_of(&code("order.paid")),
        Some(&BTreeSet::from(["amount".to_owned()]))
    );
}

#[rstest]
#[case::bad_type("Order.paid")]
#[case::bad_type_with_members("Order.paid:amount")]
#[case::empty_type(":amount")]
#[case::empty_member_list("order.paid:")]
#[case::empty_member("order.paid:amount++total")]
#[case::trailing_plus("order.paid:amount+")]
#[case::leading_plus("order.paid:+amount")]
#[case::bad_member("order.paid:Amount")]
#[case::member_with_dash("order.paid:order-number")]
#[case::second_colon("order.paid:amount:total")]
#[case::blank_inside("order.paid: amount")]
fn a_malformed_entry_is_refused_by_name(#[case] entry: &str) {
    let error = HistoryTypes::parse(&format!("user.registered,{entry}")).unwrap_err();

    assert_eq!(
        error,
        InvalidHistoryTypes {
            entry: entry.to_owned()
        }
    );
    assert_eq!(
        error.to_string(),
        format!(
            "HISTORY_EVENT_TYPES entry `{entry}` is not `<type>` or `<type>:<member>+<member>`"
        )
    );
}

#[test]
fn a_type_listed_twice_is_refused_at_its_second_entry() {
    let error = HistoryTypes::parse("order.paid:amount,user.registered,order.paid").unwrap_err();

    assert_eq!(error.entry, "order.paid");
}
