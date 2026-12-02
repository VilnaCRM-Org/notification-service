use std::time::Duration;

use super::{Failure, LinkError, Request, ValkeyLink};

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
    let urls = seeds(&["postgres://user:secret@a:1"]);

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
