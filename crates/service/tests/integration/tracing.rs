//! The trace export of `service serve` as a process: a collector of the test receives the spans
//! over OTLP/HTTP, and one trace spans the producer, Kafka and the delivery (issue 21).

use std::io::{Read as _, Write as _};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use serde_json::json;
use tokio::time::Instant;

use crate::broker::{TYPE, TestTopic, bootstrap_servers, envelope};
use crate::client::{Sse, local, subscription, wait_for};
use crate::support::{Scratch, serve};

/// The producer's trace: the ids a producer put in the `traceparent` header of its record.
const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PRODUCER_SPAN: &str = "00f067aa0c4902b7";

/// One request the collector received.
#[derive(Debug, Clone)]
struct Export {
    path: String,
    content_type: String,
    body: Vec<u8>,
}

/// A collector of OTLP/HTTP exports: answers 200 with an empty protobuf body to every POST and
/// keeps what it received.
struct Collector {
    address: SocketAddr,
    received: Arc<Mutex<Vec<Export>>>,
}

impl Collector {
    #[expect(
        clippy::disallowed_methods,
        reason = "integration tests open the sockets their subject talks to"
    )]
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let received = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&received);
        std::thread::spawn(move || {
            for stream in listener.incoming().map_while(Result::ok) {
                let sink = Arc::clone(&sink);
                std::thread::spawn(move || serve_exports(stream, &sink));
            }
        });
        Self { address, received }
    }

    fn endpoint(&self) -> String {
        format!("http://{}", self.address)
    }

    fn exports(&self) -> Vec<Export> {
        self.received
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Waits until an export holds `needle`, for at most ten seconds; returns every export.
    fn wait_for_bytes(&self, needle: &[u8]) -> Vec<Export> {
        for _ in 0..200 {
            let exports = self.exports();
            if exports.iter().any(|export| contains(&export.body, needle)) {
                return exports;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        panic!("no export holds the bytes");
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// Reads requests from one connection until it closes, answering each.
fn serve_exports(mut stream: TcpStream, sink: &Mutex<Vec<Export>>) {
    let mut buffer = Vec::new();
    let mut chunk = [0_u8; 8192];
    loop {
        let Some(split) = find_head_end(&buffer) else {
            match stream.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(count) => buffer.extend_from_slice(&chunk[..count]),
            }
            continue;
        };
        let head = String::from_utf8_lossy(&buffer[..split]).to_string();
        let length = header(&head, "content-length")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let body_start = split.saturating_add(4);
        let body_end = body_start.saturating_add(length);
        while buffer.len() < body_end {
            match stream.read(&mut chunk) {
                Ok(0) | Err(_) => return,
                Ok(count) => buffer.extend_from_slice(&chunk[..count]),
            }
        }
        let body = buffer[body_start..body_end].to_vec();
        buffer.drain(..body_end);
        let path = head
            .lines()
            .next()
            .and_then(|line| line.split(' ').nth(1))
            .unwrap_or_default()
            .to_owned();
        sink.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(Export {
                path,
                content_type: header(&head, "content-type").unwrap_or_default(),
                body,
            });
        let answer =
            "HTTP/1.1 200 OK\r\ncontent-type: application/x-protobuf\r\ncontent-length: 0\r\n\r\n";
        if stream.write_all(answer.as_bytes()).is_err() {
            return;
        }
    }
}

fn find_head_end(buffer: &[u8]) -> Option<usize> {
    buffer.windows(4).position(|window| window == b"\r\n\r\n")
}

fn header(head: &str, name: &str) -> Option<String> {
    head.lines().skip(1).find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.trim()
            .eq_ignore_ascii_case(name)
            .then(|| value.trim().to_owned())
    })
}

fn bytes_of(hex: &str) -> Vec<u8> {
    hex.as_bytes()
        .chunks(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trace_started_by_a_producer_shows_the_delivery_span_of_the_node() {
    let collector = Collector::start();
    let endpoint = collector.endpoint();
    let mut topic = TestTopic::create("serve-trace", 1).await;
    let scratch = Scratch::new();
    let bootstrap = bootstrap_servers();
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", &bootstrap),
            ("KAFKA_TOPIC", &topic.name),
            ("EVENT_TYPES", TYPE),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint),
        ],
    );
    let address = local(server.port);
    wait_for(address, "state", &json!("ready")).await;
    let mut open = Sse::open(address, &subscription(TYPE), None).await;

    topic
        .produce_traced(&envelope(1), &format!("00-{TRACE}-{PRODUCER_SPAN}-01"))
        .await;
    let delivered = open.events(1).await;
    let finished = server.terminate();
    topic.delete().await;
    drop(topic);

    assert_eq!(delivered.len(), 1);
    assert_eq!(finished.code, Some(0));
    assert_eq!(finished.stderr, "");
    let exports = collector.wait_for_bytes(b"event.deliver");
    assert!(
        exports.iter().all(|export| export.path == "/v1/traces"),
        "{exports:?}"
    );
    assert!(
        exports
            .iter()
            .all(|export| export.content_type == "application/x-protobuf"),
        "{exports:?}"
    );
    let delivery = exports
        .iter()
        .find(|export| contains(&export.body, b"event.deliver"))
        .unwrap();
    assert!(
        contains(&delivery.body, &bytes_of(TRACE)),
        "the delivery span belongs to the trace of the producer"
    );
    assert!(
        contains(&delivery.body, &bytes_of(PRODUCER_SPAN)),
        "the delivery span is a child of the span of the producer"
    );
    assert!(contains(&delivery.body, b"notification-service"));
    assert!(contains(&delivery.body, b"user.created"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_with_the_traceparent_of_the_gateway_is_exported_in_its_trace() {
    let collector = Collector::start();
    let endpoint = collector.endpoint();
    let scratch = Scratch::new();
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1"),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint),
        ],
    );
    let traceparent = format!("00-{TRACE}-{PRODUCER_SPAN}-01");
    let answer = server.request("GET", "/ping", &[("traceparent", &traceparent)], "");
    let finished = server.terminate();

    assert_eq!(answer.status, 200, "{}", answer.body);
    assert_eq!(finished.code, Some(0));
    let exports = collector.wait_for_bytes(b"http.request");
    let request_span = exports
        .iter()
        .find(|export| contains(&export.body, b"http.request"))
        .unwrap();
    assert!(contains(&request_span.body, &bytes_of(TRACE)));
    assert!(contains(&request_span.body, &bytes_of(PRODUCER_SPAN)));
    assert!(contains(&request_span.body, b"/ping"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_node_without_a_collector_url_exports_nothing() {
    let collector = Collector::start();
    let scratch = Scratch::new();
    let server = serve(&scratch, &[("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1")]);
    let answer = server.get("/ping");
    assert_eq!(answer.status, 200);

    let finished = server.terminate();

    assert_eq!(finished.code, Some(0));
    std::thread::sleep(Duration::from_millis(300));
    assert!(collector.exports().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::disallowed_methods,
    reason = "integration tests open the sockets their subject talks to"
)]
async fn a_collector_that_does_not_answer_never_blocks_the_shutdown_for_long() {
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", silent.local_addr().unwrap());
    let scratch = Scratch::new();
    let server = serve(
        &scratch,
        &[
            ("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:1"),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", &endpoint),
        ],
    );
    let answer = server.get("/ping");
    assert_eq!(answer.status, 200);
    // The batch processor also exports every 5 seconds: on a slow machine that export can take the
    // first span before the shutdown, leaving nothing to flush. A request right before the signal
    // puts a span in the buffer that only the flush at shutdown can send.
    assert_eq!(server.get("/ping").status, 200);

    let started = Instant::now();
    let finished = server.terminate();

    assert_eq!(finished.code, Some(0));
    assert_eq!(finished.stderr, "");
    let failed = finished
        .lines
        .iter()
        .find(|line| line["message"] == "trace export did not flush")
        .expect("the failed flush is logged");
    assert_eq!(failed["level"], "WARN");
    assert!(failed["error"].is_string());
    assert!(
        started.elapsed() < Duration::from_secs(9),
        "the flush is bounded: {:?}",
        started.elapsed()
    );
    drop(silent);
}
