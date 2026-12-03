use std::time::Duration;

use history_domain::OwnerId;

use super::{Failure, LinkError, Request, ValkeyLink};
use crate::valkey::key::OwnerKeys;
use crate::valkey::script::{self, Window};

const LIMIT: Duration = Duration::from_millis(300);

fn seeds(urls: &[&str]) -> Vec<String> {
    urls.iter().map(|url| (*url).to_owned()).collect()
}

#[test]
fn no_seed_is_refused() {
    let error = ValkeyLink::new(&[], LIMIT, LIMIT).unwrap_err();

    assert_eq!(error, LinkError::Empty);
}

#[test]
fn mixed_schemes_are_refused() {
    let urls = seeds(&["redis://a:1", "rediss://b:2"]);

    assert_eq!(
        ValkeyLink::new(&urls, LIMIT, LIMIT).unwrap_err(),
        LinkError::Scheme
    );
}

#[test]
fn another_scheme_is_refused_without_echoing_it() {
    let urls = seeds(&["http://user:secret@a:1"]);

    let error = ValkeyLink::new(&urls, LIMIT, LIMIT).unwrap_err();

    assert_eq!(error, LinkError::Scheme);
    assert!(!error.to_string().contains("secret"));
}

#[test]
fn a_seed_that_is_no_url_is_refused_without_echoing_it() {
    let urls = seeds(&["redis://user:secret@host:notaport"]);

    let error = ValkeyLink::new(&urls, LIMIT, LIMIT).unwrap_err();

    assert_eq!(error, LinkError::Url);
    assert!(!error.to_string().contains("secret"));
}

#[test]
fn valid_seeds_make_a_link_without_connecting() {
    let urls = seeds(&["redis://127.0.0.1:1", "redis://127.0.0.1:2"]);

    let link = ValkeyLink::new(&urls, LIMIT, LIMIT);

    assert!(link.is_ok());
}

#[tokio::test]
async fn an_unreachable_cluster_fails_within_the_limit() {
    let urls = seeds(&["redis://127.0.0.1:1"]);
    let link = ValkeyLink::new(&urls, LIMIT, LIMIT).unwrap();
    let request = Request::Command(redis::cmd("PING"));

    let started = tokio::time::Instant::now();
    let failure = link.call(&request).await.unwrap_err();

    assert!(matches!(failure, Failure::Connection | Failure::Timeout));
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[test]
fn every_failure_has_a_fixed_word() {
    assert_eq!(Failure::Timeout.reason(), "timeout");
    assert_eq!(Failure::Connection.reason(), "connection");
    assert_eq!(Failure::Server.reason(), "server");
}

#[test]
fn an_io_error_is_a_connection_failure_and_a_response_error_a_server_failure() {
    let io = redis::RedisError::from(std::io::Error::from(std::io::ErrorKind::ConnectionReset));
    let server = redis::RedisError::from((
        redis::ErrorKind::Server(redis::ServerErrorKind::ResponseError),
        "x",
    ));

    assert_eq!(Failure::of(&io), Failure::Connection);
    assert_eq!(Failure::of(&server), Failure::Server);
}

#[test]
fn a_timeout_of_the_client_is_a_timeout_failure() {
    let timeout = redis::RedisError::from(std::io::Error::from(std::io::ErrorKind::TimedOut));

    assert_eq!(Failure::of(&timeout), Failure::Timeout);
}

#[test]
fn the_debug_text_of_a_request_and_a_link_names_no_argument_and_no_seed() {
    let urls = seeds(&["redis://user:secret@127.0.0.1:1"]);
    let link = ValkeyLink::new(&urls, LIMIT, LIMIT).unwrap();
    let keys = OwnerKeys::of(&OwnerId::new("o".to_owned()).unwrap());
    let window = Window {
        now_ms: 0,
        ttl_ms: 1,
    };
    let script = script::count(&keys, window);
    let command = Request::Command(redis::cmd("PING").arg("secret-argument").to_owned());

    assert_eq!(format!("{script:?}"), "Request::Eval");
    assert_eq!(format!("{command:?}"), "Request::Command");
    let text = format!("{link:?}");
    assert!(text.starts_with("ValkeyLink"));
    assert!(!text.contains("secret"));
}

#[tokio::test]
async fn the_answers_of_a_test_come_before_the_cluster_and_run_out() {
    let urls = seeds(&["redis://127.0.0.1:1"]);
    let link = ValkeyLink::new(&urls, LIMIT, LIMIT)
        .unwrap()
        .answering([Ok(redis::Value::Okay), Err(Failure::Server)]);
    let request = Request::Command(redis::cmd("PING"));

    assert_eq!(link.call(&request).await, Ok(redis::Value::Okay));
    assert_eq!(link.call(&request).await, Err(Failure::Server));
    assert!(matches!(
        link.call(&request).await,
        Err(Failure::Connection | Failure::Timeout)
    ));
}

#[test]
fn seeds_that_all_use_the_secure_scheme_are_accepted() {
    let urls = seeds(&["rediss://a:1", "rediss://b:2"]);

    assert_eq!(super::check_schemes(&urls), Ok(()));
}
