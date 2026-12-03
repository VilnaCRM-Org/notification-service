use rstest::rstest;
use uuid::Uuid;

use super::NotificationId;
use crate::error::InvalidValue;

const LOWER: &str = "8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b";

#[rstest]
#[case::lower(LOWER)]
#[case::upper("8F14E45F-CEEA-467F-A8F4-3D1B5C4E1A2B")]
#[case::nil("00000000-0000-0000-0000-000000000000")]
fn reads_the_hyphenated_form_in_either_case(#[case] text: &str) {
    let id = NotificationId::parse(text).unwrap();

    assert_eq!(id.as_uuid(), Uuid::try_parse(text).unwrap());
}

#[rstest]
#[case::simple("8f14e45fceea467fa8f43d1b5c4e1a2b")]
#[case::braced("{8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b}")]
#[case::urn("urn:uuid:8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b")]
#[case::empty("")]
#[case::short("8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2")]
#[case::long("8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b0")]
#[case::not_hex("8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2g")]
#[case::blank(" 8f14e45f-ceea-467f-a8f4-3d1b5c4e1a2b")]
fn refuses_any_other_text(#[case] text: &str) {
    assert_eq!(
        NotificationId::parse(text),
        Err(InvalidValue::NotificationId)
    );
}

#[test]
fn displays_the_lower_case_hyphenated_form() {
    let id = NotificationId::parse("8F14E45F-CEEA-467F-A8F4-3D1B5C4E1A2B").unwrap();

    assert_eq!(id.to_string(), LOWER);
}

#[test]
fn wraps_the_uuid_it_was_made_from() {
    let uuid = Uuid::from_u128(7);

    assert_eq!(NotificationId::new(uuid).as_uuid(), uuid);
}

#[test]
fn parsing_the_display_gives_the_id_back() {
    let id = NotificationId::new(Uuid::from_u128(0x1234_5678_9abc_def0));

    assert_eq!(NotificationId::parse(&id.to_string()), Ok(id));
}
