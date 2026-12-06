//! One table of cases run through the REST route and the GraphQL query, compared member by member
//! (story 3.1): the transports call one function, and this proves they answer alike.

use async_graphql::{EmptySubscription, Request, Schema};
use axum::body::Body;
use axum::http::{Request as HttpRequest, StatusCode};
use history_domain::{
    Epoch, Notification, NotificationId, NotificationRepository as _, OccurredAt, OwnerId,
    Parameters, TypeCode,
};
use http_body_util::BodyExt as _;
use serde_json::Value;
use shared_domain::{ProjectScope, TypeFilter, View, matches};
use tower::ServiceExt as _;

use crate::graphql::{NotificationsMutation, NotificationsQuery};
use crate::http::HistoryApi;
use crate::http::tests::{Fixture, READY, app, disabled, fixture};

const OWNER: &str = "owner-a";

type TestSchema = Schema<NotificationsQuery, NotificationsMutation, EmptySubscription>;

/// The stored notifications of the table: number, key (0 for none), type and project.
const ROWS: [(u128, u64, &str, Option<&str>); 6] = [
    (1, 1, "order.paid", None),
    (2, 2, "order.shipped", None),
    (3, 3, "order.paid", Some("p1")),
    (4, 4, "order.paid", Some("p2")),
    (5, 5, "order.shipped", Some("p1")),
    (6, 0, "order.paid", None),
];

fn made(owner: &str, number: u128, key: u64, kind: &str, project: Option<&str>) -> Notification {
    Notification {
        id: NotificationId::parse(&format!("00000000-0000-4000-8000-{number:012}")).unwrap(),
        owner: OwnerId::new(owner.to_owned()).unwrap(),
        type_code: TypeCode::new(kind.to_owned()).unwrap(),
        occurred_at: OccurredAt::parse("2026-12-01T10:00:00Z".to_owned()).unwrap(),
        parameters: Parameters::default(),
        read: false,
        event_id: Some(key).filter(|key| *key > 0),
        project_id: project.map(|id| OwnerId::new(id.to_owned()).unwrap()),
    }
}

fn seeded() -> Fixture {
    let fixture = fixture(READY);
    for (number, key, kind, project) in ROWS {
        fixture
            .repository
            .seed(made(OWNER, number, key, kind, project));
    }
    fixture
        .repository
        .seed(made("owner-b", 90, 7, "order.paid", None));
    fixture
}

async fn epoch_of(fixture: &Fixture, owner: &str) -> Epoch {
    let listing = fixture
        .repository
        .list(&OwnerId::new(owner.to_owned()).unwrap(), None, 1)
        .await
        .unwrap();
    listing.newest.unwrap().epoch()
}

fn cursor(epoch: Epoch, key: u64) -> String {
    format!("n1.{epoch}.{key}")
}

/// The parameters of one request, in the shared vocabulary of the two transports.
#[derive(Debug, Clone, Default)]
struct Case {
    limit: Option<u32>,
    cursor: Option<String>,
    after: Option<String>,
    since: Option<String>,
    types: Option<Vec<&'static str>>,
    project_id: Option<&'static str>,
    without_project: Option<bool>,
}

impl Case {
    fn query_string(&self) -> String {
        let mut parts = vec![format!("userId={OWNER}")];
        if let Some(limit) = self.limit {
            parts.push(format!("limit={limit}"));
        }
        if let Some(cursor) = &self.cursor {
            parts.push(format!("cursor={cursor}"));
        }
        if let Some(after) = &self.after {
            parts.push(format!("after={after}"));
        }
        if let Some(since) = &self.since {
            parts.push(format!("since={since}"));
        }
        if let Some(types) = &self.types {
            parts.push(format!("types={}", types.join(",")));
        }
        if let Some(project) = self.project_id {
            parts.push(format!("projectId={project}"));
        }
        if let Some(flag) = self.without_project {
            parts.push(format!("withoutProject={flag}"));
        }
        parts.join("&")
    }

    fn document(&self) -> String {
        let mut arguments = vec![format!("userId: \"{OWNER}\"")];
        if let Some(limit) = self.limit {
            arguments.push(format!("limit: {limit}"));
        }
        if let Some(cursor) = &self.cursor {
            arguments.push(format!("cursor: \"{cursor}\""));
        }
        if let Some(after) = &self.after {
            arguments.push(format!("after: \"{after}\""));
        }
        if let Some(since) = &self.since {
            arguments.push(format!("since: \"{since}\""));
        }
        if let Some(types) = &self.types {
            let names: Vec<String> = types.iter().map(|name| format!("\"{name}\"")).collect();
            arguments.push(format!("types: [{}]", names.join(", ")));
        }
        if let Some(project) = self.project_id {
            arguments.push(format!("projectId: \"{project}\""));
        }
        if let Some(flag) = self.without_project {
            arguments.push(format!("withoutProject: {flag}"));
        }
        format!(
            "{{ notifications({}) {{ items {{ id type occurredAt read parameters syncCursor }} \
             nextCursor resumeCursor retentionGap }} }}",
            arguments.join(", ")
        )
    }
}

/// What a transport answered, reduced to what both can say.
#[derive(Debug, PartialEq)]
enum Answer {
    Page(Value),
    Invalid(Vec<(String, String)>),
    Unknown(String),
    Unavailable(String),
}

async fn rest(api: &HistoryApi, case: &Case) -> Answer {
    let request = HttpRequest::builder()
        .uri(format!(
            "/notifications?{}",
            case.query_string().replace(' ', "%20")
        ))
        .body(Body::empty())
        .unwrap();
    let response = app(api.clone()).oneshot(request).await.unwrap();
    let status = response.status();
    assert!(
        response.headers().get("etag").is_none(),
        "the list route carries no ETag"
    );
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    if body["type"] == "/problems/validation-failed" {
        let conflict = body["violations"][0]["code"] == "conflict";
        assert_eq!(status == StatusCode::CONFLICT, conflict, "{body}");
        assert_eq!(
            body["title"],
            if conflict {
                "Conflict"
            } else {
                "Unprocessable Entity"
            }
        );
        assert_eq!(body["type"], "/problems/validation-failed");
    }
    match status {
        StatusCode::OK => Answer::Page(body),
        StatusCode::CONFLICT if body["type"] == "/problems/cursor-unknown" => {
            assert_eq!(body["title"], "Conflict");
            Answer::Unknown(body["detail"].as_str().unwrap().to_owned())
        }
        StatusCode::UNPROCESSABLE_ENTITY | StatusCode::CONFLICT => Answer::Invalid(
            body["violations"]
                .as_array()
                .unwrap()
                .iter()
                .map(|violation| {
                    (
                        violation["propertyPath"].as_str().unwrap().to_owned(),
                        violation["code"].as_str().unwrap().to_owned(),
                    )
                })
                .collect(),
        ),
        other => {
            assert_eq!(other, StatusCode::SERVICE_UNAVAILABLE);
            Answer::Unavailable(body["detail"].as_str().unwrap().to_owned())
        }
    }
}

async fn graphql(api: &HistoryApi, case: &Case) -> Answer {
    let schema: TestSchema =
        Schema::build(NotificationsQuery, NotificationsMutation, EmptySubscription)
            .data(api.clone())
            .finish();
    let response =
        serde_json::to_value(schema.execute(Request::new(case.document())).await).unwrap();
    let Some(error) = response["errors"].get(0) else {
        return Answer::Page(response["data"]["notifications"].clone());
    };
    let message = error["message"].as_str().unwrap().to_owned();
    match error["extensions"]["code"].as_str().unwrap() {
        "VALIDATION_FAILED" => Answer::Invalid(
            error["extensions"]["violations"]
                .as_array()
                .unwrap()
                .iter()
                .map(|violation| {
                    (
                        violation["propertyPath"].as_str().unwrap().to_owned(),
                        violation["code"].as_str().unwrap().to_owned(),
                    )
                })
                .collect(),
        ),
        "CURSOR_UNKNOWN" => Answer::Unknown(message),
        other => {
            assert_eq!(other, "SERVICE_UNAVAILABLE");
            Answer::Unavailable(message)
        }
    }
}

/// Runs `case` through both transports and answers what they agree on.
async fn both(api: &HistoryApi, case: &Case) -> Answer {
    let rest = rest(api, case).await;
    let graphql = graphql(api, case).await;
    assert_eq!(rest, graphql, "{case:?}");
    rest
}

fn page(answer: Answer) -> Value {
    assert!(matches!(answer, Answer::Page(_)), "not a page: {answer:?}");
    let Answer::Page(page) = answer else { panic!() };
    page
}

fn unknown(answer: Answer) -> String {
    assert!(
        matches!(answer, Answer::Unknown(_)),
        "not unknown: {answer:?}"
    );
    let Answer::Unknown(t) = answer else { panic!() };
    t
}

fn numbers(page: &Value) -> Vec<u128> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            item["id"]
                .as_str()
                .unwrap()
                .rsplit('-')
                .next()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

#[tokio::test]
async fn the_two_transports_answer_a_request_without_a_catch_up_alike() {
    let fixture = seeded();
    let epoch = epoch_of(&fixture, OWNER).await;
    let case = Case {
        limit: Some(4),
        ..Case::default()
    };

    let page = page(both(&fixture.api, &case).await);

    assert_eq!(numbers(&page), [6, 5, 4, 3]);
    assert_eq!(page["resumeCursor"], cursor(epoch, 5));
    assert_eq!(page["retentionGap"], false);
    assert!(page["nextCursor"].is_string());
    assert_eq!(page["items"][1]["syncCursor"], cursor(epoch, 5));
    assert_eq!(page["items"][0]["syncCursor"], Value::Null);
}

#[tokio::test]
async fn the_two_transports_catch_up_alike_after_a_cursor_and_in_pages() {
    let fixture = seeded();
    let epoch = epoch_of(&fixture, OWNER).await;
    let first = Case {
        after: Some(cursor(epoch, 1)),
        limit: Some(2),
        ..Case::default()
    };
    let second = Case {
        after: Some(cursor(epoch, 3)),
        limit: Some(2),
        ..Case::default()
    };

    let first = page(both(&fixture.api, &first).await);
    let second = page(both(&fixture.api, &second).await);

    assert_eq!(numbers(&first), [2, 3]);
    assert_eq!(first["nextCursor"], cursor(epoch, 3));
    assert_eq!(first["resumeCursor"], cursor(epoch, 3));
    assert_eq!(numbers(&second), [4, 5]);
    assert_eq!(second["nextCursor"], Value::Null);
    assert_eq!(second["resumeCursor"], cursor(epoch, 5));
    assert_eq!(
        second["retentionGap"], true,
        "a notification without a key exists"
    );
}

#[tokio::test]
async fn the_two_transports_catch_up_alike_since_a_time_and_with_both() {
    let fixture = seeded();
    let epoch = epoch_of(&fixture, OWNER).await;
    let since = Case {
        since: Some("2026-12-01T10:00:00Z".to_owned()),
        ..Case::default()
    };
    let both_given = Case {
        after: Some(cursor(epoch, 3)),
        since: Some("2026-12-01T10:00:00Z".to_owned()),
        ..Case::default()
    };
    let future = Case {
        since: Some("2027-01-01T00:00:00Z".to_owned()),
        ..Case::default()
    };

    let since = page(both(&fixture.api, &since).await);
    let both_given = page(both(&fixture.api, &both_given).await);
    let future = page(both(&fixture.api, &future).await);

    assert_eq!(numbers(&since), [6, 1, 2, 3, 4, 5]);
    assert_eq!(since["items"][0]["syncCursor"], Value::Null);
    assert_eq!(numbers(&both_given), [4, 5]);
    assert_eq!(numbers(&future), Vec::<u128>::new());
}

#[tokio::test]
async fn a_lower_case_t_and_z_in_since_is_the_same_time_on_both_transports() {
    let fixture = seeded();
    let upper = Case {
        since: Some("2026-12-01T10:00:00Z".to_owned()),
        ..Case::default()
    };
    let lower = Case {
        since: Some("2026-12-01t10:00:00z".to_owned()),
        ..Case::default()
    };

    let upper = page(both(&fixture.api, &upper).await);
    let lower = page(both(&fixture.api, &lower).await);

    assert_eq!(numbers(&lower), [6, 1, 2, 3, 4, 5]);
    assert_eq!(lower, upper);
}

/// The numbers that live delivery of the view would have delivered after the key `after`.
fn expected(types: Option<&[&str]>, project: ProjectScope<'_>, after: u64) -> Vec<u128> {
    let view = View {
        types: types.map_or(TypeFilter::Every, TypeFilter::Only),
        project,
    };
    ROWS.iter()
        .filter(|(_, key, _, _)| *key > after)
        .filter(|(_, _, kind, scope)| matches(&view, kind, *scope))
        .map(|(number, ..)| *number)
        .collect()
}

/// The types, the project, the flag and the scope of one view of the parity table.
type ViewCase<'a> = (
    Option<Vec<&'static str>>,
    Option<&'static str>,
    Option<bool>,
    ProjectScope<'a>,
);

#[tokio::test]
async fn a_cursor_read_from_a_stream_of_a_view_returns_exactly_the_matching_notifications_not_yet_seen()
 {
    let fixture = seeded();
    let epoch = epoch_of(&fixture, OWNER).await;
    let views: [ViewCase<'_>; 6] = [
        (None, None, None, ProjectScope::All),
        (Some(vec!["order.paid"]), None, None, ProjectScope::All),
        (None, Some("p1"), None, ProjectScope::Project("p1")),
        (
            Some(vec!["order.paid", "order.shipped"]),
            Some("p2"),
            None,
            ProjectScope::Project("p2"),
        ),
        (None, None, Some(true), ProjectScope::UserOnly),
        (
            Some(vec!["order.shipped"]),
            None,
            Some(true),
            ProjectScope::UserOnly,
        ),
    ];

    for (types, project, flag, scope) in views {
        for key in 0..=5 {
            let case = Case {
                after: Some(if key == 0 {
                    "0".to_owned()
                } else {
                    cursor(epoch, key)
                }),
                types: types.clone(),
                project_id: project,
                without_project: flag,
                ..Case::default()
            };
            let answer = page(both(&fixture.api, &case).await);
            assert_eq!(
                numbers(&answer),
                expected(types.as_deref(), scope, key),
                "{case:?}"
            );
        }
    }
}

#[tokio::test]
async fn without_project_false_is_the_view_all_on_both_transports() {
    let fixture = seeded();
    let absent = Case {
        after: Some("0".to_owned()),
        ..Case::default()
    };
    let off = Case {
        without_project: Some(false),
        ..absent.clone()
    };

    let absent = page(both(&fixture.api, &absent).await);
    let off = page(both(&fixture.api, &off).await);

    assert_eq!(absent, off);
    assert_eq!(numbers(&off), [1, 2, 3, 4, 5]);
}

#[tokio::test]
async fn the_refusals_are_the_same_violation_on_both_transports() {
    let fixture = seeded();
    let after = Some("0".to_owned());
    let cases: [(Case, &str, &str); 12] = [
        (
            Case {
                limit: Some(0),
                ..Case::default()
            },
            "limit",
            "range",
        ),
        (
            Case {
                after: Some("n1.zz".to_owned()),
                ..Case::default()
            },
            "after",
            "format",
        ),
        (
            Case {
                since: Some("yesterday".to_owned()),
                ..Case::default()
            },
            "since",
            "format",
        ),
        (
            Case {
                after: after.clone(),
                types: Some(vec!["Bad"]),
                ..Case::default()
            },
            "types",
            "pattern",
        ),
        (
            Case {
                after: after.clone(),
                project_id: Some("a b"),
                ..Case::default()
            },
            "projectId",
            "pattern",
        ),
        (
            Case {
                cursor: Some("5".to_owned()),
                after: after.clone(),
                ..Case::default()
            },
            "after",
            "conflict",
        ),
        (
            Case {
                cursor: Some("5".to_owned()),
                since: Some("2026-12-01T10:00:00Z".to_owned()),
                ..Case::default()
            },
            "since",
            "conflict",
        ),
        (
            Case {
                types: Some(vec!["order.paid"]),
                ..Case::default()
            },
            "types",
            "conflict",
        ),
        (
            Case {
                project_id: Some("p1"),
                ..Case::default()
            },
            "projectId",
            "conflict",
        ),
        (
            Case {
                without_project: Some(true),
                ..Case::default()
            },
            "withoutProject",
            "conflict",
        ),
        (
            Case {
                after: after.clone(),
                project_id: Some("p1"),
                without_project: Some(true),
                ..Case::default()
            },
            "withoutProject",
            "conflict",
        ),
        (
            Case {
                cursor: Some("5".to_owned()),
                after,
                project_id: Some("p1"),
                without_project: Some(true),
                ..Case::default()
            },
            "after",
            "conflict",
        ),
    ];

    for (case, field, code) in cases {
        let answer = both(&fixture.api, &case).await;
        assert_eq!(
            answer,
            Answer::Invalid(vec![(field.to_owned(), code.to_owned())]),
            "{case:?}"
        );
    }
}

#[tokio::test]
async fn another_owners_cursor_a_forged_one_and_one_of_expired_keys_are_one_answer_on_both_transports()
 {
    let fixture = seeded();
    fixture
        .repository
        .seed(made("owner-c", 91, 9, "order.paid", None));
    let other = cursor(epoch_of(&fixture, "owner-b").await, 1);
    let expired = cursor(epoch_of(&fixture, "owner-c").await, 1);
    fixture
        .repository
        .expire_epoch(&OwnerId::new("owner-c".to_owned()).unwrap());
    let forged = "n1.0123456789abcdef.1".to_owned();
    let mut texts = Vec::new();

    for after in [other, forged, expired] {
        let case = Case {
            after: Some(after),
            ..Case::default()
        };
        let text = unknown(both(&fixture.api, &case).await);
        texts.push(text);
    }
    // The expired cursor belongs to another owner than `OWNER`, so it is unknown here too.
    assert_eq!(texts.len(), 3);
    assert!(texts.iter().all(|text| *text == texts[0]));
    assert_eq!(
        texts[0],
        "The cursor does not belong to this user or is no longer valid; list the notifications from scratch."
    );
}

#[tokio::test]
async fn a_store_that_is_down_and_a_disabled_history_are_unavailable_after_the_input_checks() {
    let fixture = seeded();
    fixture.repository.set_unavailable(true);
    let case = Case {
        after: Some("0".to_owned()),
        ..Case::default()
    };
    let faulty = Case {
        after: Some("x".to_owned()),
        ..Case::default()
    };

    let down = both(&fixture.api, &case).await;
    let off = both(&disabled(), &case).await;
    let faulty_off = both(&disabled(), &faulty).await;

    assert!(matches!(down, Answer::Unavailable(_)));
    assert_eq!(down, off);
    assert_eq!(
        faulty_off,
        Answer::Invalid(vec![("after".to_owned(), "format".to_owned())])
    );
}

#[tokio::test]
async fn a_list_ignores_if_none_match_and_the_answers_carry_no_etag() {
    let fixture = seeded();
    let request = HttpRequest::builder()
        .uri(format!("/notifications?userId={OWNER}"))
        .header("if-none-match", "*")
        .body(Body::empty())
        .unwrap();

    let response = app(fixture.api.clone()).oneshot(request).await.unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get("etag").is_none());
}
