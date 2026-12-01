//! Fixtures of the integration tests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use history_domain::{
    Notification, NotificationId, OccurredAt, OwnerId, ParameterValue, Parameters, TypeCode,
};
use history_infrastructure::PgNotificationRepository;
use shared_infrastructure::persistence::{MIGRATOR, PostgresSettings, connect_lazy};
use sqlx::PgPool;
use test_support::history::RecordingHistoryMetrics;
use uuid::Uuid;

/// URL that nothing listens on: the "unreachable database" case. No container is stopped.
pub(crate) const DEAD_DATABASE_URL: &str = "postgres://app:unused@127.0.0.1:1/app";

/// The limit of every awaited call of a test.
pub(crate) const TEST_LIMIT: Duration = Duration::from_secs(60);

/// A user id.
pub(crate) fn owner(name: &str) -> OwnerId {
    OwnerId::new(name.to_owned()).unwrap()
}

/// A notification id.
pub(crate) fn id(number: u128) -> NotificationId {
    NotificationId::new(Uuid::from_u128(number))
}

/// A notification of `owner` with the id `number`, of the type `order.paid`, that occurred at
/// `at` and has the parameter `orderNumber`.
pub(crate) fn notification(owner_name: &str, number: u128, at: &str) -> Notification {
    Notification {
        id: id(number),
        owner: owner(owner_name),
        type_code: TypeCode::new("order.paid".to_owned()).unwrap(),
        occurred_at: OccurredAt::parse(at.to_owned()).unwrap(),
        parameters: Parameters::new(BTreeMap::from([(
            "orderNumber".to_owned(),
            ParameterValue::number(number.to_string()).unwrap(),
        )]))
        .unwrap(),
        read: false,
    }
}

/// The database of one test with its tables, and the store over it.
pub(crate) async fn repository(
    pool: PgPool,
) -> (PgNotificationRepository, RecordingHistoryMetrics) {
    MIGRATOR.run(&pool).await.unwrap();
    let metrics = RecordingHistoryMetrics::new();
    (
        PgNotificationRepository::new(pool, Arc::new(metrics.clone())),
        metrics,
    )
}

/// A store over a database that nothing listens on; a call gives up after 300 ms.
pub(crate) fn unreachable_repository() -> (PgNotificationRepository, RecordingHistoryMetrics) {
    let settings = PostgresSettings {
        url: DEAD_DATABASE_URL.to_owned(),
        max_connections: 1,
        acquire_timeout: Duration::from_millis(300),
        statement_timeout: Duration::from_secs(5),
    };
    let metrics = RecordingHistoryMetrics::new();
    (
        PgNotificationRepository::new(connect_lazy(&settings).unwrap(), Arc::new(metrics.clone())),
        metrics,
    )
}
