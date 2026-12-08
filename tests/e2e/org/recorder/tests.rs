//! Tests of the recorder (story 2.4b): the relay on fake upstreams of a loopback socket, the allowlist, the bind rule
//! and the reading of `docker network inspect`. Only the target `org_harness` includes this file.
//!
//! Every await sits inside [`within`], on a real clock: a paused clock would fire a timeout while a socket read is
//! still pending.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::recorder::bind::{BindError, Cidr, inspect};
use crate::recorder::relay::REDACTION;
use crate::recorder::{
    Allow, Kind, Recorder, bind_after_failed_probe, default_bind, gateway_of, inspect_async,
    subnets_of,
};

const LIMIT: Duration = Duration::from_secs(10);
const HOUR: Duration = Duration::from_secs(3600);
const OK: &[u8] = b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\nok";
const LOOPBACK: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(LIMIT, future)
        .await
        .expect("the call ends within the time limit")
}

#[expect(
    clippy::disallowed_methods,
    reason = "the recorder tests serve fake peers on a loopback port"
)]
async fn listen(address: &str) -> (TcpListener, SocketAddr) {
    let listener = TcpListener::bind(address).await.expect("a port");
    let bound = listener.local_addr().expect("a bound address");
    (listener, bound)
}

#[expect(
    clippy::disallowed_methods,
    reason = "the recorder tests connect to the recorder on a loopback port"
)]
async fn dial(address: SocketAddr) -> TcpStream {
    TcpStream::connect(address)
        .await
        .expect("the recorder accepts")
}

/// A fake service: takes one connection, reads until it holds `want` bytes, answers `reply`, reads to the end and
/// gives back what it received.
fn canned(listener: TcpListener, want: usize, reply: &'static [u8]) -> JoinHandle<Vec<u8>> {
    tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.expect("a connection");
        let mut received = Vec::new();
        let mut buffer = [0_u8; 1024];
        while received.len() < want {
            let read = peer.read(&mut buffer).await.expect("a read");
            assert_ne!(read, 0, "the recorder closed before the request was whole");
            received.extend_from_slice(&buffer[..read]);
        }
        peer.write_all(reply).await.expect("the answer");
        peer.read_to_end(&mut received).await.expect("the rest");
        received
    })
}

async fn recorder_for(upstream: SocketAddr, allow: Allow) -> Recorder {
    Recorder::start("127.0.0.1:0".parse().expect("an address"), upstream, allow)
        .await
        .expect("the recorder listens")
}

/// Sends `request` through a recorder to a canned service and gives the recorder, the bytes of the answer and the
/// bytes that the service received.
async fn exchange(request: &'static [u8], reply: &'static [u8]) -> (Recorder, Vec<u8>, Vec<u8>) {
    let (listener, upstream) = listen("127.0.0.1:0").await;
    let service = canned(listener, request.len(), reply);
    let recorder = recorder_for(upstream, Allow::default()).await;
    let mut client = dial(recorder.address()).await;
    client.write_all(request).await.expect("the request");
    let mut answer = vec![0_u8; reply.len()];
    within(client.read_exact(&mut answer))
        .await
        .expect("the answer");
    drop(client);
    let received = within(service).await.expect("the service ends");
    (recorder, answer, received)
}

fn everything(recorder: &Recorder, path: &str) -> Vec<crate::recorder::Record> {
    let now = Instant::now();
    let start = now.checked_sub(HOUR).expect("an hour ago");
    recorder.query(path, start, now.checked_add(HOUR).expect("in an hour"))
}

const REQUEST: &[u8] = b"POST /api/notifications?x=1 HTTP/1.1\r\nHost: gw.org.test\r\nX-IAM-Subject: real\r\nx_iam_subject: forged\r\nAuthorization: Bearer top-secret\r\nCookie: sid=1\r\nContent-Length: 5\r\n\r\nhello";

#[tokio::test]
async fn a_request_is_recorded_with_its_exact_names_and_forwarded_unchanged() {
    let (recorder, answer, received) = exchange(REQUEST, OK).await;
    assert_eq!(answer, OK);
    assert_eq!(received, REQUEST);
    let records = everything(&recorder, "/api/notifications");
    assert_eq!(records.len(), 1);
    let record = &records[0];
    assert_eq!(
        (record.kind, record.method.as_str()),
        (Kind::Relayed, "POST")
    );
    assert_eq!(record.peer, LOOPBACK);
    assert_eq!(record.header("X-IAM-Subject"), Some("real"));
    assert_eq!(record.header("x_iam_subject"), Some("forged"));
    assert_eq!(record.header("x-iam-subject"), None);
    assert_eq!(record.header_ignoring_case("x-iam-subject"), Some("real"));
    assert_eq!(record.header_ignoring_case("X-Absent"), None);
    assert_eq!(record.header("Content-Length"), Some("5"));
    assert_eq!(record.header("Authorization"), Some(REDACTION));
    assert_eq!(record.header("Cookie"), Some(REDACTION));
    assert!(!format!("{record:?}").contains("top-secret"));
}

#[tokio::test]
async fn the_log_is_queried_by_path_and_window_in_arrival_order() {
    let first = b"GET /a HTTP/1.1\r\nHost: h\r\n\r\n";
    let second = b"GET /b HTTP/1.1\r\nHost: h\r\n\r\n";
    let third = b"GET /a?q=2 HTTP/1.1\r\nHost: h\r\n\r\n";
    let (listener, upstream) = listen("127.0.0.1:0").await;
    let want = first.len() + second.len() + third.len();
    let service = canned(listener, want, b"");
    let recorder = recorder_for(upstream, Allow::default()).await;
    let mut client = dial(recorder.address()).await;
    let before = Instant::now();
    client.write_all(first).await.expect("sent");
    client.write_all(second).await.expect("sent");
    client.write_all(third).await.expect("sent");
    client.shutdown().await.expect("closed");
    let received = within(service).await.expect("the service ends");
    assert_eq!(received.len(), want);
    let after = Instant::now();
    let a = recorder.query("/a", before, after);
    assert_eq!(a.len(), 2);
    assert!(a[0].id < a[1].id && a[0].at <= a[1].at);
    assert_eq!(recorder.query("/b", before, after).len(), 1);
    assert_eq!(recorder.query("/none", before, after), Vec::new());
    let early = before - Duration::from_secs(1);
    assert_eq!(
        recorder.query("/a", early, before - Duration::from_millis(1)),
        Vec::new()
    );
}

#[tokio::test]
async fn an_answer_that_never_ends_streams_and_a_client_that_leaves_ends_the_connection() {
    let (listener, upstream) = listen("127.0.0.1:0").await;
    let service = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.expect("a connection");
        let mut buffer = [0_u8; 1024];
        assert_ne!(peer.read(&mut buffer).await.expect("the head"), 0);
        let head = b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\n\r\ndata: 1\n\n";
        peer.write_all(head).await.expect("the first event");
        // The answer never ends: it is over when the recorder closes the connection.
        peer.read(&mut buffer).await.expect("the end")
    });
    let recorder = recorder_for(upstream, Allow::default()).await;
    let mut client = dial(recorder.address()).await;
    client
        .write_all(b"GET /api/notifications HTTP/1.1\r\nAccept: text/event-stream\r\n\r\n")
        .await
        .expect("sent");
    let mut seen = Vec::new();
    let mut buffer = [0_u8; 256];
    while !seen.ends_with(b"data: 1\n\n") {
        let read = within(client.read(&mut buffer)).await.expect("a read");
        assert_ne!(read, 0);
        seen.extend_from_slice(&buffer[..read]);
    }
    drop(client);
    assert_eq!(within(service).await.expect("the service ends"), 0);
    assert_eq!(everything(&recorder, "/api/notifications").len(), 1);
}

#[tokio::test]
async fn a_websocket_upgrade_passes_the_frames_both_ways_and_records_one_request() {
    let (listener, upstream) = listen("127.0.0.1:0").await;
    tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.expect("a connection");
        let mut buffer = [0_u8; 1024];
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let read = peer.read(&mut buffer[..1]).await.expect("a read");
            head.extend_from_slice(&buffer[..read]);
        }
        peer.write_all(b"HTTP/1.1 101 Switching Protocols\r\n\r\n")
            .await
            .expect("101");
        loop {
            let read = peer.read(&mut buffer).await.expect("a read");
            if read == 0 {
                return;
            }
            peer.write_all(&buffer[..read]).await.expect("an echo");
        }
    });
    let recorder = recorder_for(upstream, Allow::default()).await;
    let mut client = dial(recorder.address()).await;
    let frames = b"GET /not-a-request HTTP/1.1\r\n\r\n\x81\x05hello";
    let mut upgrade =
        b"GET /api/graphql HTTP/1.1\r\nUpgrade: WebSocket\r\nConnection: Upgrade\r\n\r\n".to_vec();
    upgrade.extend_from_slice(frames);
    client.write_all(&upgrade).await.expect("sent");
    let switching = b"HTTP/1.1 101 Switching Protocols\r\n\r\n";
    let mut answer = vec![0_u8; switching.len() + frames.len()];
    within(client.read_exact(&mut answer))
        .await
        .expect("the answer");
    assert_eq!(&answer[..switching.len()], switching);
    assert_eq!(&answer[switching.len()..], frames);
    assert_eq!(everything(&recorder, "/api/graphql").len(), 1);
    assert_eq!(everything(&recorder, "/not-a-request"), Vec::new());
}

/// Sends `request` to a recorder whose service never takes a connection and reads the answer to the end.
/// The fake service of the handle takes connections and keeps every byte it is sent.
async fn refused(request: &[u8]) -> (Recorder, String, Silent) {
    let (listener, upstream) = listen("127.0.0.1:0").await;
    let service = Silent::start(listener);
    let recorder = recorder_for(upstream, Allow::default()).await;
    let mut client = dial(recorder.address()).await;
    drop(client.write_all(request).await);
    let mut answer = Vec::new();
    within(client.read_to_end(&mut answer))
        .await
        .expect("the answer");
    (
        recorder,
        String::from_utf8_lossy(&answer).into_owned(),
        service,
    )
}

/// A fake service that collects what it receives, on every connection, until it is dropped.
struct Silent {
    received: Arc<Mutex<Vec<u8>>>,
    task: JoinHandle<()>,
}

impl Silent {
    fn start(listener: TcpListener) -> Self {
        let received = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&received);
        let task = tokio::spawn(async move {
            while let Ok((peer, _)) = listener.accept().await {
                let sink = Arc::clone(&sink);
                tokio::spawn(collect(peer, sink));
            }
        });
        Self { received, task }
    }
}

/// Appends everything that `peer` sends to `sink`.
async fn collect(mut peer: TcpStream, sink: Arc<Mutex<Vec<u8>>>) {
    let mut buffer = [0_u8; 1024];
    while let Ok(read) = peer.read(&mut buffer).await {
        if read == 0 {
            return;
        }
        sink.lock()
            .expect("no panic holds the buffer")
            .extend_from_slice(&buffer[..read]);
    }
}

/// Asserts that the fake service of [`refused`] received no byte.
async fn assert_untouched(service: Silent) {
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        *service.received.lock().expect("no panic holds the buffer"),
        b"",
        "the service received bytes"
    );
    service.task.abort();
}

#[tokio::test]
async fn a_chunked_request_is_recorded_and_refused_with_a_411() {
    let request = b"POST /c HTTP/1.1\r\nTransfer-Encoding: Chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n";
    let (recorder, answer, service) = refused(request).await;
    assert!(
        answer.starts_with("HTTP/1.1 411 Length Required\r\n"),
        "{answer}"
    );
    let records = everything(&recorder, "/c");
    assert_eq!(records.len(), 1);
    assert_eq!(records[0].kind, Kind::Refused);
    assert_untouched(service).await;
}

/// A head that the recorder refuses: the status line that the client gets, with the recorder and the fake service
/// to inspect. The service must have received nothing.
async fn refused_with(request: &[u8], status: &str) -> Recorder {
    let (recorder, answer, service) = refused(request).await;
    assert!(
        answer.starts_with(&format!("HTTP/1.1 {status} ")),
        "{answer}"
    );
    assert_untouched(service).await;
    recorder
}

#[tokio::test]
async fn a_head_that_is_not_a_request_or_is_too_long_is_refused_and_not_recorded() {
    let long = vec![b'a'; 70 * 1024];
    for (request, status) in [
        (&b"nonsense\r\n\r\n"[..], "400"),
        (
            &b"GET /a HTTP/1.1\r\nContent-Length: many\r\n\r\n"[..],
            "400",
        ),
        (&b"GET /a HTTP/1.1\r\nbroken header\r\n\r\n"[..], "400"),
        (&b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"[..], "400"),
        (&b"GET /a\r\nHost: h\r\n\r\n"[..], "400"),
        (&b"GET /a HTTP/1.1 extra\r\nHost: h\r\n\r\n"[..], "400"),
        (&b"GET /a SPDY/3\r\nHost: h\r\n\r\n"[..], "400"),
        (&long[..], "431"),
    ] {
        let recorder = refused_with(request, status).await;
        assert_eq!(
            recorder.all(),
            Vec::new(),
            "{}",
            String::from_utf8_lossy(&request[..request.len().min(40)])
        );
    }
}

#[tokio::test]
async fn a_refused_chunked_request_forwards_nothing_to_the_service() {
    let (listener, upstream) = listen("127.0.0.1:0").await;
    let service = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.expect("a connection");
        let mut received = Vec::new();
        peer.read_to_end(&mut received).await.expect("to the end");
        received
    });
    let recorder = recorder_for(upstream, Allow::default()).await;
    let mut client = dial(recorder.address()).await;
    client
        .write_all(b"POST /c HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n0\r\n\r\n")
        .await
        .expect("sent");
    let mut answer = Vec::new();
    within(client.read_to_end(&mut answer))
        .await
        .expect("the answer");
    assert!(answer.starts_with(b"HTTP/1.1 411 "));
    drop(client);
    assert_eq!(within(service).await.expect("the service ends"), b"");
}

#[tokio::test]
async fn a_request_inside_a_body_is_body_and_not_a_second_record() {
    let inner = b"GET /x HTTP/1.1\r\n\r\n";
    let mut request = b"POST /outer HTTP/1.1\r\nHost: h\r\nContent-Length: 19\r\n\r\n".to_vec();
    request.extend_from_slice(inner);
    assert_eq!(inner.len(), 19);
    let (listener, upstream) = listen("127.0.0.1:0").await;
    let service = canned(listener, request.len(), b"");
    let recorder = recorder_for(upstream, Allow::default()).await;
    let mut client = dial(recorder.address()).await;
    client.write_all(&request).await.expect("sent");
    client.shutdown().await.expect("closed");
    assert_eq!(within(service).await.expect("the service ends"), request);
    let records = recorder.all();
    assert_eq!(records.len(), 1, "{records:?}");
    assert_eq!(records[0].path, "/outer");
    assert_eq!(everything(&recorder, "/x"), Vec::new());
}

#[tokio::test]
async fn the_proxy_credential_is_redacted_like_the_others() {
    let request =
        b"GET /p HTTP/1.1\r\nProxy-Authorization: Basic c2VjcmV0\r\nauthorization: x\r\n\r\n";
    let (recorder, _answer, received) = exchange(request, OK).await;
    assert_eq!(received, request);
    let records = everything(&recorder, "/p");
    assert_eq!(records[0].header("Proxy-Authorization"), Some(REDACTION));
    assert_eq!(records[0].header("authorization"), Some(REDACTION));
    assert!(!format!("{records:?}").contains("c2VjcmV0"));
}

#[tokio::test]
async fn two_content_lengths_that_disagree_are_refused_and_equal_ones_are_one_length() {
    let recorder = refused_with(
        b"POST /a HTTP/1.1\r\nContent-Length: 5\r\nContent-Length: 6\r\n\r\nhello!",
        "400",
    )
    .await;
    assert_eq!(recorder.all(), Vec::new());
    let recorder = refused_with(
        b"POST /a HTTP/1.1\r\nContent-Length: 5, 6\r\n\r\nhello!",
        "400",
    )
    .await;
    assert_eq!(recorder.all(), Vec::new());
    for request in [
        &b"POST /a HTTP/1.1\r\nContent-Length: 5, 5\r\n\r\nhello"[..],
        &b"POST /a HTTP/1.1\r\nContent-Length: 5\r\nContent-Length: 5\r\n\r\nhello"[..],
    ] {
        let (listener, upstream) = listen("127.0.0.1:0").await;
        let service = canned(listener, request.len(), b"");
        let recorder = recorder_for(upstream, Allow::default()).await;
        let mut client = dial(recorder.address()).await;
        client.write_all(request).await.expect("sent");
        client.shutdown().await.expect("closed");
        assert_eq!(within(service).await.expect("the service ends"), request);
        assert_eq!(everything(&recorder, "/a").len(), 1);
    }
}

#[tokio::test]
async fn bytes_that_stop_short_are_forwarded_as_they_came() {
    for sent in [
        &b"GET /x HTT"[..],
        &b"POST /x HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc"[..],
    ] {
        let (listener, upstream) = listen("127.0.0.1:0").await;
        let service = canned(listener, sent.len(), b"");
        let recorder = recorder_for(upstream, Allow::default()).await;
        let mut client = dial(recorder.address()).await;
        client.write_all(sent).await.expect("sent");
        client.shutdown().await.expect("closed");
        assert_eq!(within(service).await.expect("the service ends"), sent);
        assert_eq!(
            everything(&recorder, "/x").len(),
            usize::from(sent.len() > 10)
        );
    }
}

#[tokio::test]
async fn a_service_that_is_down_answers_502() {
    let (listener, upstream) = listen("127.0.0.1:0").await;
    drop(listener);
    let recorder = recorder_for(upstream, Allow::default()).await;
    let mut client = dial(recorder.address()).await;
    let mut answer = Vec::new();
    within(client.read_to_end(&mut answer))
        .await
        .expect("the answer");
    assert!(String::from_utf8_lossy(&answer).starts_with("HTTP/1.1 502 Bad Gateway"));
}

#[tokio::test]
async fn a_service_that_is_down_is_recorded_as_a_failed_forward() {
    let (listener, upstream) = listen("127.0.0.1:0").await;
    drop(listener);
    let recorder = recorder_for(upstream, Allow::default()).await;
    let before = Instant::now();
    assert!(!recorder.forward_failed_since(before));
    let mut client = dial(recorder.address()).await;
    let mut answer = Vec::new();
    within(client.read_to_end(&mut answer))
        .await
        .expect("the answer");
    assert!(recorder.forward_failed_since(before));
    let later = Instant::now();
    assert!(!recorder.forward_failed_since(later));
    assert_eq!(recorder.rejected().len(), 0);
}

#[tokio::test]
async fn a_forwarded_request_is_not_a_failed_forward() {
    let (recorder, _answer, _received) = exchange(REQUEST, OK).await;
    let hour_ago = Instant::now().checked_sub(HOUR).expect("an hour ago");
    assert!(!recorder.forward_failed_since(hour_ago));
}

/// An address of this host that is not loopback: the one that a route to an outside address would use.
async fn outside_address() -> IpAddr {
    async fn socket() -> UdpSocket {
        UdpSocket::bind("0.0.0.0:0").await.expect("a socket")
    }
    let probe = socket().await;
    probe
        .connect("192.0.2.1:9")
        .await
        .expect("a route to an outside address");
    let address = probe.local_addr().expect("a local address").ip();
    assert!(!address.is_loopback(), "{address}");
    address
}

#[tokio::test]
async fn a_peer_outside_the_allowlist_is_closed_unread_and_named() {
    let outside = outside_address().await;
    let (listener, upstream) = listen("127.0.0.1:0").await;
    let service = canned(listener, usize::MAX, b"");
    let recorder = Recorder::start(
        "0.0.0.0:0".parse().expect("an address"),
        upstream,
        Allow::default(),
    )
    .await
    .expect("the recorder listens");
    let mut client = dial(SocketAddr::new(outside, recorder.address().port())).await;
    drop(
        client
            .write_all(b"GET /secret HTTP/1.1\r\nX-IAM-Subject: forged\r\n\r\n")
            .await,
    );
    let mut answer = Vec::new();
    drop(within(client.read_to_end(&mut answer)).await);
    assert_eq!(answer, Vec::<u8>::new());
    let rejected = recorder.rejected();
    assert_eq!(rejected.len(), 1);
    assert_eq!(
        (rejected[0].kind, rejected[0].peer),
        (Kind::PeerRejected, outside)
    );
    assert_eq!(everything(&recorder, "/secret"), Vec::new());
    service.abort();
}

#[tokio::test]
async fn a_peer_of_an_added_network_is_relayed() {
    let outside = outside_address().await;
    let (listener, upstream) = listen("127.0.0.1:0").await;
    let service = canned(listener, 28, OK);
    let allow = Allow::new(Allow::parse_list(&format!("{outside}/32")).expect("a network"));
    let recorder = Recorder::start("0.0.0.0:0".parse().expect("an address"), upstream, allow)
        .await
        .expect("the recorder listens");
    let mut client = dial(SocketAddr::new(outside, recorder.address().port())).await;
    client
        .write_all(b"GET /ok HTTP/1.1\r\nHost: h\r\n\r\n")
        .await
        .expect("sent");
    let mut answer = vec![0_u8; OK.len()];
    within(client.read_exact(&mut answer))
        .await
        .expect("the answer");
    assert_eq!(answer, OK);
    assert_eq!(everything(&recorder, "/ok")[0].peer, outside);
    service.abort();
}

fn ip(text: &str) -> IpAddr {
    text.parse().expect("an address")
}

#[test]
fn the_allowlist_has_loopback_and_the_networks_that_were_added() {
    let allow =
        Allow::new(Allow::parse_list("172.18.0.0/16, 172.17.0.1 ,,fd00::/8").expect("networks"));
    for allowed in [
        "127.0.0.1",
        "127.9.9.9",
        "::1",
        "::ffff:127.0.0.1",
        "172.18.4.5",
        "172.17.0.1",
        "fd00::5",
    ] {
        assert!(allow.contains(ip(allowed)), "{allowed}");
    }
    for refused in [
        "10.0.0.5",
        "172.17.0.2",
        "172.19.0.1",
        "fe80::1",
        "::ffff:10.0.0.5",
    ] {
        assert!(!allow.contains(ip(refused)), "{refused}");
    }
    assert!(!Allow::default().contains(ip("172.17.0.1")));
}

#[test]
fn a_network_has_a_length_of_at_most_its_family_allows() {
    assert!(
        "0.0.0.0/0"
            .parse::<Cidr>()
            .expect("all")
            .contains(ip("8.8.8.8"))
    );
    assert!("::/0".parse::<Cidr>().expect("all").contains(ip("::5")));
    assert!(!"::/0".parse::<Cidr>().expect("all").contains(ip("8.8.8.8")));
    assert!("10.0.0.0/32".parse::<Cidr>().is_ok());
    assert!("::1/128".parse::<Cidr>().is_ok());
    for bad in [
        "10.0.0.0/33",
        "::/129",
        "10.0.0.0/x",
        "ten",
        "",
        "10.0.0.0/",
    ] {
        let error = bad.parse::<Cidr>().expect_err("not a network");
        assert!(error.to_string().contains(&format!("`{bad}`")), "{bad}");
    }
    assert!(Allow::parse_list("10.0.0.0/8,bad").is_err());
    assert_eq!(Allow::parse_list(""), Ok(Vec::new()));
}

#[test]
fn the_bind_follows_the_platform_and_the_override() {
    let bridge = Some(Ipv4Addr::new(172, 17, 0, 1));
    assert_eq!(default_bind(true, bridge, None), Ok(ip("172.17.0.1")));
    assert_eq!(default_bind(false, bridge, None), Ok(LOOPBACK));
    assert_eq!(default_bind(false, None, None), Ok(LOOPBACK));
    assert_eq!(
        default_bind(true, bridge, Some(" 192.168.5.5 ")),
        Ok(ip("192.168.5.5"))
    );
    assert_eq!(default_bind(false, None, Some("::1")), Ok(ip("::1")));
    let invalid =
        default_bind(true, bridge, Some("host.docker.internal")).expect_err("not an address");
    assert_eq!(
        invalid,
        BindError::Invalid("host.docker.internal".to_owned())
    );
    assert!(invalid.to_string().contains("ORG_E2E_RECORDER_BIND"));
    let none = default_bind(true, None, None).expect_err("no bridge");
    assert_eq!(none, BindError::NoBridge);
    assert!(none.to_string().contains("no IPv4 gateway"));
    for linux in [true, false] {
        assert_ne!(default_bind(linux, bridge, None), Ok(ip("0.0.0.0")));
    }
}

#[test]
fn a_failed_probe_widens_the_bind_only_off_linux() {
    for component in ["recorder", "gateway", "iam"] {
        assert_eq!(
            bind_after_failed_probe(true, component),
            None,
            "{component}"
        );
    }
    assert_eq!(
        bind_after_failed_probe(false, "recorder"),
        Some(ip("0.0.0.0"))
    );
    assert_eq!(
        bind_after_failed_probe(false, "gateway"),
        Some(ip("0.0.0.0"))
    );
    assert_eq!(bind_after_failed_probe(false, "iam"), None);
    assert_eq!(bind_after_failed_probe(false, "harness"), None);
}

const BRIDGE: &str = r#"[{"Name":"bridge","IPAM":{"Config":[{"Subnet":"fd00::/64","Gateway":"fd00::1"},{"Subnet":"172.17.0.0/16","Gateway":"172.17.0.1"}]}}]"#;

#[test]
fn the_gateway_and_the_subnets_come_from_the_inspect_output() {
    assert_eq!(gateway_of(BRIDGE), Some(Ipv4Addr::new(172, 17, 0, 1)));
    let subnets = subnets_of(BRIDGE);
    assert_eq!(subnets.len(), 2);
    assert!(
        subnets
            .iter()
            .any(|subnet| subnet.contains(ip("172.17.3.4")))
    );
    for text in [
        "",
        "not json",
        "[]",
        r#"[{"IPAM":{"Config":[{"Gateway":"fd00::1"}]}}]"#,
    ] {
        assert_eq!(gateway_of(text), None, "{text}");
    }
    assert_eq!(subnets_of("not json"), Vec::new());
    assert_eq!(subnets_of("[]"), Vec::new());
}

#[test]
fn the_inspect_command_gives_its_output_or_says_why_not() {
    let output = inspect(Path::new("echo"), "bridge").expect("echo succeeds");
    assert_eq!(output.trim(), "network inspect bridge");
    let failed = inspect(Path::new("false"), "bridge").expect_err("false fails");
    assert!(
        failed
            .to_string()
            .starts_with("docker network inspect failed: exit status")
    );
    let missing = inspect(Path::new("/nonexistent/docker"), "bridge").expect_err("no such command");
    assert!(missing.to_string().contains("No such file"), "{missing}");
}

#[tokio::test]
async fn the_inspect_command_runs_on_the_blocking_pool() {
    let output = within(inspect_async(PathBuf::from("echo"), "bridge".to_owned()))
        .await
        .expect("echo succeeds");
    assert_eq!(output.trim(), "network inspect bridge");
    let failed = within(inspect_async(PathBuf::from("false"), "bridge".to_owned()))
        .await
        .expect_err("false fails");
    assert!(failed.to_string().contains("exit status"), "{failed}");
}
