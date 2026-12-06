use std::collections::BTreeMap;

use uuid::Uuid;

use super::Notification;
use crate::value_object::notification_id::NotificationId;
use crate::value_object::occurred_at::OccurredAt;
use crate::value_object::owner_id::OwnerId;
use crate::value_object::parameters::{ParameterValue, Parameters};
use crate::value_object::type_code::TypeCode;

fn notification() -> Notification {
    let members = BTreeMap::from([(
        "recipientName".to_owned(),
        ParameterValue::text("hunter2".to_owned()).unwrap(),
    )]);
    Notification {
        id: NotificationId::new(Uuid::from_u128(1)),
        owner: OwnerId::new("owner-4711".to_owned()).unwrap(),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-11-14T10:00:00Z".to_owned()).unwrap(),
        parameters: Parameters::new(members).unwrap(),
        read: false,
        event_id: None,
        project_id: None,
    }
}

#[test]
fn debug_output_names_the_notification_and_holds_no_owner_and_no_parameter_value() {
    let output = format!("{:?}", notification());

    assert!(output.contains("Notification"));
    assert!(output.contains("order.paid"));
    assert!(output.contains("2026-11-14T10:00:00Z"));
    assert!(output.contains("read: false"));
    assert!(!output.contains("owner-4711"));
    assert!(!output.contains("hunter2"));
    assert!(!output.contains("recipientName"));
}

#[test]
fn a_notification_carries_its_members() {
    let notification = notification();

    assert_eq!(notification.id, NotificationId::new(Uuid::from_u128(1)));
    assert_eq!(notification.owner.as_str(), "owner-4711");
    assert_eq!(notification.type_code.as_str(), "order.paid");
    assert_eq!(notification.parameters.len(), 1);
    assert!(!notification.read);
}
