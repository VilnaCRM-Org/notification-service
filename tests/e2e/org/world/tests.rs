//! Tests of the world (story 3.2a). Only the target `org_harness` includes this file.

use std::collections::HashMap;
use std::fs;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use crate::clients::{Subscription, Transport};
use crate::contract::{Kit, Registry};
use crate::gateway_seed::Seeded;
use crate::gateway_seed::http::Reply;
use crate::recorder::{Allow, Recorder};
use crate::report::Outage;
use crate::report::collect::Extras;
use crate::stack::Stack;
use crate::tokens::{Clock, Credentials, Principal, StderrSink};
use crate::world::{
    ADMINISTRATOR, Endpoints, NOBODY, OPERATOR, OrgWorld, Ports, Principals, Suite, install,
};

/// Awaits `future` within a limit, so that a test that waits for ever fails (the time rule of the repository).
async fn within<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("the call ends within the time limit")
}

const FIXED: &str = "aGVhZGVy.eyJpYXQiOjEwMDB9.c2ln";

fn lookup(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let map: HashMap<String, String> = pairs
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    move |name| map.get(name).cloned()
}

#[test]
fn the_ports_default_to_those_of_the_compose_files() {
    let ports = Ports::from_lookup(lookup(&[])).expect("defaults");
    assert_eq!(
        ports,
        Ports {
            gateway: 18443,
            iam: 18082,
            service: 18081,
            broker: 19097,
            recorder: 18095,
            internal: 19090
        }
    );
}

#[test]
fn a_port_variable_overrides_its_default_and_only_its_own() {
    let ports = Ports::from_lookup(lookup(&[
        ("ORG_E2E_GATEWAY_PORT", "20443"),
        ("ORG_E2E_KAFKA_PORT", " 29097 "),
        ("ORG_E2E_GATEWAY_INTERNAL_PORT", "29090"),
    ]))
    .expect("overrides");
    assert_eq!(
        (ports.gateway, ports.broker, ports.internal),
        (20443, 29097, 29090)
    );
    assert_eq!(
        (ports.iam, ports.service, ports.recorder),
        (18082, 18081, 18095)
    );
}

#[test]
fn a_port_is_valid_from_one_to_65535() {
    for ok in ["1", "65535"] {
        assert!(
            Ports::from_lookup(lookup(&[("ORG_E2E_IAM_PORT", ok)])).is_ok(),
            "{ok}"
        );
    }
    for bad in ["0", "65536", "-1", "abc", ""] {
        let error = Ports::from_lookup(lookup(&[("ORG_E2E_SERVICE_PORT", bad)])).expect_err(bad);
        assert!(error.contains("ORG_E2E_SERVICE_PORT"), "{error}");
    }
}

#[test]
fn the_endpoints_are_on_loopback_with_the_recorder_where_it_listens() {
    let ports = Ports::from_lookup(lookup(&[])).expect("defaults");
    let recorder = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(172, 17, 0, 1)), 18095);
    let endpoints = Endpoints::new(ports, recorder);
    assert_eq!(
        endpoints.gateway,
        "127.0.0.1:18443".parse().expect("an address")
    );
    assert_eq!(endpoints.iam.port(), 18082);
    assert_eq!(endpoints.service.port(), 18081);
    assert_eq!(endpoints.broker.port(), 19097);
    assert_eq!(endpoints.internal.port(), 19090);
    assert_eq!(endpoints.recorder, recorder);
}

#[test]
fn the_principals_are_read_from_their_two_lines() {
    let text = "ORG_E2E_USER_A_ID=aaa\nORG_E2E_USER_B_ID=bbb\n";
    let principals = Principals::parse(text).expect("both ids");
    assert_eq!(
        (principals.user_a.as_str(), principals.user_b.as_str()),
        ("aaa", "bbb")
    );
}

#[test]
fn a_missing_or_empty_id_names_its_line() {
    let error = Principals::parse("ORG_E2E_USER_A_ID=aaa\n").expect_err("no B");
    assert!(error.contains("ORG_E2E_USER_B_ID"), "{error}");
    let error =
        Principals::parse("ORG_E2E_USER_A_ID=\nORG_E2E_USER_B_ID=bbb\n").expect_err("empty A");
    assert!(error.contains("ORG_E2E_USER_A_ID"), "{error}");
    let error = Principals::parse("XORG_E2E_USER_A_ID=aaa\nORG_E2E_USER_B_ID=b\n")
        .expect_err("a longer name");
    assert!(error.contains("ORG_E2E_USER_A_ID"), "{error}");
}

fn directory() -> PathBuf {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "world-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    // The credentials script wants `/target/` in the path of the run directory, whatever the target directory of
    // the build is called.
    let dir = dir.join("target").join("run");
    drop(fs::remove_dir_all(&dir));
    fs::create_dir_all(&dir).expect("a directory");
    dir
}

#[test]
fn the_principals_file_of_a_run_is_read_and_a_missing_one_is_named() {
    let dir = directory();
    let error = Principals::read(&dir).expect_err("no file yet");
    assert!(error.contains("principals.env"), "{error}");
    fs::write(
        dir.join("principals.env"),
        "ORG_E2E_USER_A_ID=a\nORG_E2E_USER_B_ID=b\n",
    )
    .expect("a file");
    assert_eq!(Principals::read(&dir).expect("read").user_b, "b");
}

struct FixedClock(u64);

impl Clock for FixedClock {
    fn unix_seconds(&self) -> u64 {
        self.0
    }
}

#[derive(Default)]
struct Sink(Vec<u8>);

impl StderrSink for Sink {
    fn forward(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
}

async fn suite(script_body: &str) -> Arc<Suite> {
    Arc::new(build_suite(script_body, None).await)
}

async fn build_suite(script_body: &str, gateway_port: Option<u16>) -> Suite {
    let dir = directory();
    let script = dir.join("credentials.sh");
    fs::write(&script, format!("#!/usr/bin/env bash\n{script_body}\n")).expect("a script");
    fs::set_permissions(&script, fs::Permissions::from_mode(0o755)).expect("executable");
    suite_of(Credentials::new(&script, &dir), dir, gateway_port).await
}

async fn suite_of(credentials: Credentials, dir: PathBuf, gateway_port: Option<u16>) -> Suite {
    let loopback = IpAddr::V4(Ipv4Addr::LOCALHOST);
    let recorder = Recorder::start(
        SocketAddr::new(loopback, 0),
        SocketAddr::new(loopback, 9),
        Allow::default(),
    )
    .await
    .expect("a recorder");
    let mut ports = Ports::from_lookup(lookup(&[])).expect("defaults");
    if let Some(port) = gateway_port {
        ports.gateway = port;
    }
    Suite {
        credentials,
        endpoints: Endpoints::new(ports, recorder.address()),
        principals: Principals {
            user_a: "user-a-id".to_owned(),
            user_b: "user-b-id".to_owned(),
        },
        run_dir: dir,
        recorder,
        seeded: Seeded {
            upstream: "u".to_owned(),
            openapi: "o".to_owned(),
            graphql: "g".to_owned(),
            subscriber: "s".to_owned(),
            operator: "p".to_owned(),
        },
        registry: Arc::new(Registry::read(&checkout()).expect("the registry")),
        kit: Arc::new(Kit::read(&checkout().join("producer-kit")).expect("the kit")),
        outage_window: None,
        stack: Stack::new(
            Path::new("docker"),
            "notification-org-e2e",
            &checkout(),
            Vec::new(),
        ),
        stand_in: tokio::sync::OnceCell::new(),
    }
}

fn checkout() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[tokio::test]
async fn a_world_exposes_the_run_the_endpoints_and_the_subjects_of_its_principals() {
    let suite = suite("echo x").await;
    let world = OrgWorld::on(Arc::clone(&suite));
    assert_eq!(world.run_dir(), suite.run_dir.as_path());
    assert_eq!(world.endpoints().gateway.port(), 18443);
    assert_eq!(world.gateway().address(), suite.endpoints.gateway);
    assert_eq!(world.recorder().address(), suite.recorder.address());
    assert_eq!(world.principals().user_a, "user-a-id");
    assert_eq!(world.subject(Principal::UserA), "user-a-id");
    assert_eq!(world.subject(Principal::UserB), "user-b-id");
    assert_eq!(world.subject(Principal::Administrator), ADMINISTRATOR);
    assert_eq!(world.subject(Principal::Operator), OPERATOR);
    assert_eq!(world.subject(Principal::Nobody), NOBODY);
    assert_eq!(world.open_clients(), 0);
}

#[tokio::test]
async fn a_world_hands_its_producer_label_and_its_outage_to_the_report() {
    let suite = suite("echo x").await;
    let mut world = OrgWorld::on(suite);
    assert_eq!(world.extras(), Extras::default());
    let outage = Outage {
        window: 10_000,
        recovery: 340,
        peak_proof_age: 10_550,
        bound: 30_000,
    };
    world.record_outage(outage);
    assert_eq!(world.extras().outage, Some(outage));
    assert_eq!(world.extras().producer, None, "no event was written");
}

#[tokio::test]
async fn a_world_hands_its_observations_to_the_report_in_order() {
    let suite = suite("echo x").await;
    let mut world = OrgWorld::on(suite);
    world.report_note("the streams were closed by the service");
    world.report_note(String::from("in 0.4 s"));
    assert_eq!(
        world.extras().notes,
        ["the streams were closed by the service", "in 0.4 s"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_mark_gives_the_time_since_a_step_noted_it() {
    let suite = suite("echo x").await;
    let mut world = OrgWorld::on(suite);
    world.mark("revoked");
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(world.since("revoked"), Duration::from_secs(3));
    world.mark("revoked");
    assert_eq!(world.since("revoked"), Duration::ZERO, "a mark is replaced");
}

#[tokio::test]
#[should_panic(expected = "no step marked")]
async fn a_key_that_no_step_marked_is_a_fault_of_the_harness() {
    let suite = suite("echo x").await;
    let world = OrgWorld::on(suite);
    let _elapsed = world.since("never");
}

#[tokio::test]
async fn the_ids_of_a_scenario_are_its_own_and_are_kept() {
    let suite = suite("echo x").await;
    let mut first = OrgWorld::on(Arc::clone(&suite));
    let mut second = OrgWorld::on(suite);
    let own_one = first.new_id("order");
    let own_two = first.new_id("order");
    let other = second.new_id("order");
    assert!(own_one.starts_with("order-") && own_two.starts_with("order-"));
    assert_ne!(own_one, own_two);
    assert_ne!(own_one, other);
    assert_eq!(first.ids(), [own_one, own_two]);
    assert_eq!(second.ids(), [other]);
}

#[tokio::test]
async fn refreshing_mints_every_token_and_forwards_the_standard_error() {
    let suite = suite(&format!("echo '::add-mask::m' >&2\necho '{FIXED}'")).await;
    let mut world = OrgWorld::on(suite);
    let mut sink = Sink::default();
    tokio::time::timeout(
        Duration::from_secs(60),
        world.refresh_tokens_with(&FixedClock(1000), &mut sink),
    )
    .await
    .expect("within the limit")
    .expect("fresh tokens");
    assert_eq!(world.tokens().get(Principal::Nobody).as_str(), FIXED);
    let forwarded = String::from_utf8(sink.0).expect("text");
    assert_eq!(
        forwarded.matches("::add-mask::m").count(),
        Principal::ALL.len()
    );
}

#[tokio::test]
async fn a_failing_script_ends_the_refresh_with_the_component_harness() {
    let suite = suite("exit 1").await;
    let mut world = OrgWorld::on(suite);
    let error = world
        .refresh_tokens_with(&FixedClock(1000), &mut Sink::default())
        .await
        .expect_err("no token");
    assert!(error.to_string().starts_with("harness:"), "{error}");
}

#[tokio::test]
async fn closing_the_clients_of_a_world_with_none_is_harmless() {
    let suite = suite("echo x").await;
    let mut world = OrgWorld::on(suite);
    world.close_clients().await;
    assert_eq!(world.open_clients(), 0);
}

#[tokio::test]
async fn the_installed_suite_is_the_one_that_a_new_world_uses_and_it_is_installed_once() {
    let first = build_suite("echo x", None).await;
    let run_dir = first.run_dir.clone();
    assert!(install(Arc::new(first)));
    assert!(
        !install(Arc::new(build_suite("echo y", None).await)),
        "a second suite is refused"
    );
    let world = OrgWorld::installed();
    assert_eq!(world.run_dir(), run_dir.as_path());
    assert_eq!(world.open_clients(), 0);
}

#[tokio::test]
async fn the_ids_that_the_seed_made_stay_with_the_suite() {
    let suite = suite("echo x").await;
    assert_eq!(suite.seeded.upstream, "u");
    assert_eq!(suite.seeded.subscriber, "s");
    assert_eq!(suite.seeded.operator, "p");
    assert_eq!(
        (suite.seeded.openapi.as_str(), suite.seeded.graphql.as_str()),
        ("o", "g")
    );
}

#[tokio::test]
async fn the_real_script_gives_a_world_fresh_tokens_on_the_wall_clock() {
    let dir = directory();
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/e2e-org-credentials.sh");
    let status = std::process::Command::new("bash")
        .arg(&script)
        .arg("init")
        .env("ORG_E2E_RUN_DIR", &dir)
        .env_remove("CI")
        .status()
        .expect("bash runs");
    assert!(status.success());
    let suite = suite_of(Credentials::new(&script, &dir), dir, None).await;
    let mut world = OrgWorld::on(Arc::new(suite));
    tokio::time::timeout(Duration::from_secs(120), world.refresh_tokens())
        .await
        .expect("within the limit")
        .expect("tokens of the real script");
    assert_ne!(
        world.tokens().get(Principal::UserA).as_str(),
        world.tokens().get(Principal::UserB).as_str()
    );
}

#[expect(
    clippy::disallowed_methods,
    reason = "the world tests serve a fake gateway on a loopback port"
)]
async fn fake_gateway() -> (tokio::net::TcpListener, u16) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let port = listener.local_addr().expect("an address").port();
    (listener, port)
}

#[tokio::test]
async fn a_world_opens_a_client_through_the_gateway_keeps_it_and_closes_it() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (listener, port) = fake_gateway().await;
    let server = tokio::spawn(async move {
        let (mut peer, _) = listener.accept().await.expect("a connection");
        let mut buffer = [0_u8; 4096];
        let read = peer.read(&mut buffer).await.expect("a request");
        assert!(read > 0);
        let body = "id: 3\nevent: crm.broadcast\ndata: {\"id\":\"e\"}\n\n";
        let reply = format!(
            "HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n{:x}\r\n{body}\r\n",
            body.len()
        );
        peer.write_all(reply.as_bytes()).await.expect("a reply");
        std::future::pending::<()>().await;
    });
    let suite = build_suite(&format!("echo '{FIXED}'"), Some(port)).await;
    let mut world = OrgWorld::on(Arc::new(suite));
    world
        .refresh_tokens_with(&FixedClock(1000), &mut Sink::default())
        .await
        .expect("tokens");
    let subscription = Subscription {
        types: vec!["crm.broadcast".to_owned()],
        ..Subscription::default()
    };
    let index = tokio::time::timeout(
        Duration::from_secs(20),
        world.open_client(Transport::Sse, Principal::UserA, &subscription),
    )
    .await
    .expect("within the limit")
    .expect("an open client");
    assert_eq!((index, world.open_clients()), (0, 1));
    let frame = tokio::time::timeout(
        Duration::from_secs(20),
        world.client(index).next_frame(Duration::from_secs(15)),
    )
    .await
    .expect("within the limit")
    .expect("a frame");
    assert_eq!(frame.id.as_deref(), Some("3"));
    world.close_clients().await;
    assert_eq!(world.open_clients(), 0);
    server.abort();
}

#[tokio::test]
async fn a_world_names_its_clients_closes_one_by_name_and_keeps_notes_and_an_answer() {
    use crate::clients::Resume;
    use crate::world::Opening;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let (listener, port) = fake_gateway().await;
    let server = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((mut peer, _)) = listener.accept().await {
            let mut buffer = [0_u8; 4096];
            let read = peer.read(&mut buffer).await.expect("a request");
            assert!(read > 0);
            peer.write_all(b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\n\r\n3\r\n:\n\n\r\n")
                .await
                .expect("a reply");
            held.push(peer);
            assert!(held.len() < 16, "the fake gateway holds a few connections");
        }
    });
    let suite = build_suite(&format!("echo '{FIXED}'"), Some(port)).await;
    let mut world = OrgWorld::on(Arc::new(suite));
    world
        .refresh_tokens_with(&FixedClock(1000), &mut Sink::default())
        .await
        .expect("tokens");
    let subscription = Subscription {
        types: vec!["crm.broadcast".to_owned()],
        ..Subscription::default()
    };
    let resume = Resume::Cursor("0".to_owned());
    let first = within(world.open_client_with(
        Transport::Sse,
        Principal::UserA,
        &subscription,
        Opening {
            resume: Some(&resume),
            origin: Some("https://crm.example.test"),
            name: Some("first"),
            headers: &[],
        },
    ))
    .await
    .expect("open");
    let second = within(world.open_client(Transport::Sse, Principal::UserB, &subscription))
        .await
        .expect("open");
    assert_eq!((first, second, world.open_clients()), (0, 1, 2));
    assert_eq!(world.client_named("first").transport(), Transport::Sse);
    within(world.close_client_named("first")).await;
    assert_eq!(world.open_clients(), 1);
    world.note("cursor", "n1.1.2");
    assert_eq!(world.noted("cursor"), Some("n1.1.2"));
    assert_eq!(world.noted("other"), None);
    world.keep_reply(Reply {
        status: 204,
        headers: Vec::new(),
        body: String::new(),
    });
    assert_eq!(world.reply().status, 204);
    assert!(world.started() <= tokio::time::Instant::now());
    within(world.close_clients()).await;
    assert_eq!(world.open_clients(), 0);
    server.abort();
}

#[tokio::test]
async fn a_world_starts_without_a_producer_label_and_without_written_events() {
    let world = OrgWorld::on(suite("echo x").await);
    assert_eq!(world.producer_label(), None);
    assert_eq!(world.written_ids(), Vec::<String>::new());
}

#[tokio::test]
async fn a_write_without_a_broker_labels_the_world_and_fails_with_the_component_producer() {
    let mut world = OrgWorld::on(Arc::new(build_suite("echo x", None).await));
    let draft = crate::producer::Draft {
        event_type: "crm.broadcast".to_owned(),
        user_id: None,
        project_id: None,
        data: serde_json::json!({"message": "m"}),
    };
    // Nothing listens on the broker port of the test suite, and the run directory holds no password file.
    let error = within(world.produce(&draft)).await.expect_err("no broker");
    assert_eq!(error.component, "producer");
    assert_eq!(world.producer_label(), Some("stand-in"));
    assert_eq!(world.written_ids(), Vec::<String>::new());
}

#[tokio::test]
async fn a_write_to_a_port_where_nothing_listens_is_refused_by_the_connection_and_not_by_a_missing_file()
 {
    let dir = directory();
    fs::write(dir.join("kafka-password"), "pw\n").expect("a password");
    fs::create_dir_all(dir.join("kafka-ca")).expect("a directory");
    let suite = suite_of(
        Credentials::new(&dir.join("credentials.sh"), &dir),
        dir,
        None,
    )
    .await;
    let mut world = OrgWorld::on(Arc::new(suite));
    let draft = crate::producer::Draft {
        event_type: "crm.broadcast".to_owned(),
        user_id: None,
        project_id: None,
        data: serde_json::json!({"message": "m"}),
    };
    let error = within(world.produce(&draft)).await.expect_err("no broker");
    assert_eq!(error.component, "producer");
    assert!(
        !error.what.contains("kafka-password cannot be read"),
        "{}",
        error.what
    );
}

#[tokio::test]
async fn closing_a_suite_that_never_wrote_an_event_does_nothing() {
    let suite = suite("echo x").await;
    suite.close().await;
    assert!(suite.stand_in.get().is_none());
}
