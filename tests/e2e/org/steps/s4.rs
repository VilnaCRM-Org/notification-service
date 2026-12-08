//! The steps of scenario 4, core-service publishes `crm.customer.created` exactly once (story 4.7, pending on XR-4).
//!
//! The feature is tagged `@pending @dep_XR_4` at the feature level, so the runner never starts it and never touches
//! the stack. The steps are written against [`RealProducer`], whose only implementation here is [`NotAvailable`]; a
//! harness test fails if the feature loses its `@pending` tag while no real producer exists, so the scenario cannot
//! turn green by accident. The day core-service publishes, the one change is to implement the trait and remove the
//! tags (the flip text of XR-4 in `pending.toml`).

use cucumber::{given, then, when};
use serde_json::Value;

use super::support::DELIVERY;
use crate::clients::{Subscription, Transport};
use crate::producer::ProducerError;
use crate::tokens::{Principal, Token};
use crate::world::{Opening, OrgWorld};

/// The type that core-service writes when it creates a customer.
pub(crate) const TYPE: &str = "crm.customer.created";
/// The name of the stream of the owner.
const OWNER_STREAM: &str = "stream of the owner";

/// A producer of a repository of the organisation, driven through its own API (never the stand-in).
pub(crate) trait RealProducer: Sync {
    /// Whether the producer exists. The harness check ties this to the `@pending` tag of the feature.
    const AVAILABLE: bool;

    /// core-service creates a customer through its API with `token`, which the gateway accepts; the broker is paused
    /// for one publish attempt, so that the publish is retried. It returns the id of the customer.
    fn create_customer(&self, token: &Token)
    -> impl Future<Output = Result<String, ProducerError>>;

    /// user-service changes the password of the user `user_id` through its API (the real-producer leg of scenario 2).
    fn change_password(&self, user_id: &str) -> impl Future<Output = Result<(), ProducerError>>;

    /// The envelopes of `event_type` on the retained topic, each parsed.
    fn envelopes_of(
        &self,
        event_type: &str,
    ) -> impl Future<Output = Result<Vec<Value>, ProducerError>>;
}

/// The producer that does not exist yet.
pub(crate) struct NotAvailable;

impl NotAvailable {
    fn error() -> ProducerError {
        ProducerError {
            component: "producer",
            what: "no real producer is available: core-service does not publish yet (XR-4) and user-service is not a compose service (XR-1)".to_owned(),
        }
    }
}

impl RealProducer for NotAvailable {
    const AVAILABLE: bool = false;

    fn create_customer(
        &self,
        _token: &Token,
    ) -> impl Future<Output = Result<String, ProducerError>> {
        std::future::ready(Err(Self::error()))
    }

    fn change_password(&self, _user_id: &str) -> impl Future<Output = Result<(), ProducerError>> {
        std::future::ready(Err(Self::error()))
    }

    fn envelopes_of(
        &self,
        _event_type: &str,
    ) -> impl Future<Output = Result<Vec<Value>, ProducerError>> {
        std::future::ready(Err(Self::error()))
    }
}

/// What the agreed envelope of a created customer must look like; the text of the first fault, or `Ok`.
pub(crate) fn check_envelope(envelope: &Value, owner: &str) -> Result<(), String> {
    let id = envelope
        .get("id")
        .and_then(Value::as_str)
        .ok_or("the envelope has no `id`")?;
    if !is_lowercase_uuid(id) {
        return Err(format!("the envelope id {id:?} is not a lowercase UUID"));
    }
    if envelope.get("type").and_then(Value::as_str) != Some(TYPE) {
        return Err(format!("the envelope is not of the type {TYPE}"));
    }
    if envelope.get("userId").and_then(Value::as_str) != Some(owner) {
        return Err(format!(
            "the envelope's `userId` is not the owner {owner:?}"
        ));
    }
    if let Some(name) = personal_member(envelope.get("data").unwrap_or(&Value::Null)) {
        return Err(format!("`data` carries the personal member {name:?}"));
    }
    Ok(())
}

/// A lowercase UUID in the canonical 8-4-4-4-12 form.
pub(crate) fn is_lowercase_uuid(text: &str) -> bool {
    let groups: Vec<&str> = text.split('-').collect();
    groups.len() == 5
        && groups
            .iter()
            .zip([8_usize, 4, 4, 4, 12])
            .all(|(group, length)| {
                group.len() == length
                    && group
                        .bytes()
                        .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
}

/// The first member at any depth whose name says that it holds an e-mail address or a phone number.
fn personal_member(value: &Value) -> Option<String> {
    match value {
        Value::Object(members) => members.iter().find_map(|(name, inner)| {
            let lowered: String = name
                .chars()
                .filter(char::is_ascii_alphanumeric)
                .map(|letter| letter.to_ascii_lowercase())
                .collect();
            if lowered.contains("email") || lowered.contains("phone") {
                Some(name.clone())
            } else {
                personal_member(inner)
            }
        }),
        Value::Array(items) => items.iter().find_map(personal_member),
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => None,
    }
}

fn owner_of(world: &OrgWorld) -> String {
    world.subject(Principal::UserA)
}

#[given("core-service creates a customer through its API with a token that the gateway accepts")]
async fn creates_a_customer(world: &mut OrgWorld) {
    let token = world.tokens().get(Principal::UserA).clone();
    let customer = NotAvailable
        .create_customer(&token)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    world.note("customer", customer);
}

#[given("the owner has an SSE stream through the gateway for the customer events")]
async fn the_owner_has_a_stream(world: &mut OrgWorld) {
    let subscription = Subscription {
        types: vec![TYPE.to_owned()],
        user_id: Some(owner_of(world)),
        project_id: None,
    };
    world
        .open_client_with(
            Transport::Sse,
            Principal::UserA,
            &subscription,
            Opening {
                name: Some(OWNER_STREAM),
                ..Opening::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("{error}"));
}

#[when("the broker is paused for one publish attempt and core-service retries the publish")]
fn the_publish_is_retried(_world: &mut OrgWorld) {
    // The pause and the retry belong to `RealProducer::create_customer`: a producer that retries is the subject.
}

#[then(
    "exactly one envelope of the customer exists on the topic, counted by envelope id over the retained topic"
)]
#[expect(
    clippy::needless_pass_by_ref_mut,
    reason = "cucumber fixes the step signature"
)]
async fn exactly_one_envelope(world: &mut OrgWorld) {
    let owner = owner_of(world);
    let envelopes = NotAvailable
        .envelopes_of(TYPE)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    let mut ids: Vec<&str> = envelopes
        .iter()
        .filter_map(|envelope| envelope.get("id").and_then(Value::as_str))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(
        (ids.len(), envelopes.len()),
        (1, 1),
        "producer: one envelope id and one record of {TYPE} on the topic"
    );
    check_envelope(&envelopes[0], &owner).unwrap_or_else(|error| panic!("producer: {error}"));
}

#[then("the owner's stream receives it once")]
async fn the_owner_receives_it_once(world: &mut OrgWorld) {
    let frame = world
        .client_named(OWNER_STREAM)
        .next_frame(DELIVERY)
        .await
        .unwrap_or_else(|error| panic!("{error}"));
    assert_eq!(frame.event_type, TYPE, "notification-service: the type");
}
