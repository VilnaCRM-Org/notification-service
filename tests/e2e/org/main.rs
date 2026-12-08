//! The org-wide end-to-end suite: the real gateway, IAM, the service, Kafka and the Valkey Cluster as one stack.
//!
//! The runner is built up by the stories of issue #25 (ADR 0033). It checks the pins of the stack first, so that a
//! floating version fails before a container starts (`scripts/e2e-org.sh run` calls it with `ORG_E2E_PLAN_ONLY=1`
//! before `up`, and the full run does the same checks again). Then it starts the recorder, seeds the gateway once through the
//! API of IAM, proves that the gateway, the service and the recorder answer, and runs the features of
//! `tests/e2e/org/features/` one scenario at a time. Each scenario starts with fresh tokens and closes its clients.

#[cfg(test)]
mod attribution;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "`FRAME_DEADLINE` and `MAX_FRAME_WAITS` (read by the token-budget test), `Gateway::address` and `post`, `EventClient::open` and `transport` are read by the unit tests of the clients only; the scenarios open clients with `open_from` and wait on their own deadlines"
)]
mod clients;
#[cfg(test)]
mod contract;
#[cfg(test)]
mod gateway_seed;
#[cfg(test)]
mod pending;
#[cfg(test)]
mod pins;
#[cfg(test)]
mod producer;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "`Record::header`, the read by the exact spelling of a header, is used by the recorder tests only; the scenarios read headers with `header_ignoring_case`"
)]
mod recorder;
#[cfg(test)]
mod report;
#[cfg(test)]
mod run_dir;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "`Stack::with_blocking_limit` is used by the unit tests of the drop guard only, and the live subscription of the gateway by the runner"
)]
mod stack;
#[cfg(test)]
mod steps;
#[cfg(test)]
mod tokens;
#[cfg(test)]
#[path = "../wire/mod.rs"]
#[expect(
    dead_code,
    reason = "the SSE event parser (`SseEvent`, `Field`, `parse`), `next_event`, `next_event_within`, `take_event`, `end_of`, `next_message`, `next_text` and `send_command` are used by the in-process suite (`tests/e2e/main.rs`), not by the org runner"
)]
mod wire;
#[cfg(test)]
mod world;

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use cucumber::gherkin::tagexpr::TagOperation;
use cucumber::writer::{Basic, Normalize, Tee};
use cucumber::{World as _, WriterExt as _};

use clients::{Extras, Item, Subscription, Transport};
use gateway_seed::http::{Client, Request};
use gateway_seed::{Inputs, Probe, Seeded, Target};
use pending::{Found, Register};
use recorder::{
    Allow, Recorder, bind_after_failed_probe, default_bind, gateway_of, inspect_async, subnets_of,
};
use report::collect::{Collector, Extras as WorldExtras};
use report::guard::GhCli;
use report::lock::Pins;
use report::redact::Redactor;
use report::{Check, Inputs as ReportInputs, Report, Run, Started, guard, lock, render};
use stack::Stack;
use tokens::{Credentials, Principal, RunnerStderr};
use world::{Endpoints, OrgWorld, Ports, Principals, Suite};

/// The namespace of the gateway (`POD_NAMESPACE` of `compose.iam.yml`).
const NAMESPACE: &str = "org";
/// How long the seed waits for the gateway to apply its policy, and the pause between two probes.
const PROBE: Probe = Probe {
    deadline: Duration::from_secs(60),
    interval: Duration::from_secs(1),
};
/// The limit of the first call to the service.
const SERVICE_LIMIT: Duration = Duration::from_secs(15);

#[expect(
    clippy::disallowed_methods,
    reason = "the runner is the composition root of the harness: it reads its configuration here, once"
)]
fn lookup(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

fn arguments() -> Vec<String> {
    std::env::args().collect()
}

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// The run directory of `scripts/e2e-org.sh up`: `ORG_E2E_RUN_DIR`, else the one in `current`.
fn find_run_dir() -> Result<PathBuf, String> {
    if let Some(dir) = lookup("ORG_E2E_RUN_DIR") {
        return Ok(PathBuf::from(dir));
    }
    let base = lookup("ORG_E2E_BASE").map_or_else(|| root().join("target/e2e-org"), PathBuf::from);
    run_dir::current(&base).map_err(|error| {
        format!("no run directory: {error}; run scripts/e2e-org.sh up or set ORG_E2E_RUN_DIR")
    })
}

/// The recorder: it listens where the gateway container reaches the host and lets the networks of the project in.
async fn start_recorder(ports: Ports, bind: Option<IpAddr>) -> Result<Recorder, String> {
    let docker = PathBuf::from(lookup("DOCKER").unwrap_or_else(|| "docker".to_owned()));
    let project = lookup("ORG_E2E_PROJECT").unwrap_or_else(|| "notification-org-e2e".to_owned());
    let bridge = match bind {
        Some(_) => None,
        None => inspect_async(docker.clone(), "bridge".to_owned())
            .await
            .ok()
            .and_then(|text| gateway_of(&text)),
    };
    let address = match bind {
        Some(address) => address,
        None => default_bind(
            cfg!(target_os = "linux"),
            bridge,
            lookup("ORG_E2E_RECORDER_BIND").as_deref(),
        )
        .map_err(|error| format!("recorder: {error}"))?,
    };
    let network = inspect_async(docker, format!("{project}_org"))
        .await
        .map_err(|error| format!("harness: {error}"))?;
    let extra = Allow::parse_list(&lookup("ORG_E2E_RECORDER_ALLOW").unwrap_or_default())
        .map_err(|error| format!("harness: ORG_E2E_RECORDER_ALLOW: {error}"))?;
    let allow = Allow::new([subnets_of(&network), extra].concat());
    let service = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), ports.service);
    Recorder::start(SocketAddr::new(address, ports.recorder), service, allow)
        .await
        .map_err(|error| {
            format!(
                "recorder: could not listen on {address}:{}: {error}",
                ports.recorder
            )
        })
}

/// The service answers its health check on the published port.
async fn check_service(endpoints: &Endpoints) -> Result<(), String> {
    let client = Client::new(endpoints.service, "127.0.0.1", SERVICE_LIMIT);
    let request = Request {
        method: "GET",
        target: "/api/health",
        ..Request::default()
    };
    let reply = client
        .send(&request)
        .await
        .map_err(|error| format!("notification-service: GET /api/health: {error}"))?;
    if reply.is_success() {
        Ok(())
    } else {
        Err(format!(
            "notification-service: GET /api/health answered {}",
            reply.status
        ))
    }
}

/// The seed of the gateway through IAM. It runs once: a second run fails at the dry run, which lists routes that
/// exist already.
async fn seed(
    endpoints: &Endpoints,
    ports: Ports,
    credentials: &Credentials,
    principals: &Principals,
) -> Result<Seeded, String> {
    let administrator = credentials
        .mint(Principal::Administrator, &mut RunnerStderr)
        .await
        .map_err(|error| error.to_string())?;
    let target = Target {
        iam: endpoints.iam,
        namespace: NAMESPACE.to_owned(),
        recorder_port: ports.recorder,
    };
    let subjects = gateway_seed::Principals {
        user_a: principals.user_a.clone(),
        user_b: principals.user_b.clone(),
        user_c: principals.user_c.clone(),
        operator: world::OPERATOR.to_owned(),
    };
    let inputs = Inputs::from_checkout().map_err(|error| format!("harness: {error}"))?;
    gateway_seed::gateway_seed(&target, &inputs, administrator.as_str(), &subjects)
        .await
        .map_err(|error| error.to_string())
}

/// The probe through the gateway to the recorder: the end of the seed.
async fn probe(
    endpoints: &Endpoints,
    credentials: &Credentials,
    recorder: &Recorder,
) -> Result<(), gateway_seed::SeedError> {
    let user_a = credentials
        .mint(Principal::UserA, &mut RunnerStderr)
        .await
        .map_err(|error| gateway_seed::SeedError {
            component: "harness",
            step: "mint the token of user A".to_owned(),
            status: None,
            detail: error.to_string(),
        })?;
    gateway_seed::probe(endpoints.gateway, user_a.as_str(), recorder, PROBE).await
}

/// The contract preflight (FR-17): it runs with the plan, before anything is started or seeded.
async fn preflight_contract() -> Result<contract::Contract, String> {
    let cargo = PathBuf::from(lookup("CARGO").unwrap_or_else(|| "cargo".to_owned()));
    contract::preflight(&root(), &cargo)
        .await
        .map_err(|errors| {
            errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("\n")
        })
}

/// Everything that the scenarios share, made once: the recorder, the seed and the proof that the stack answers.
async fn start(contract: contract::Contract) -> Result<Suite, String> {
    let ports = Ports::from_lookup(lookup)?;
    let run_dir = find_run_dir()?;
    let principals = Principals::read(&run_dir)?;
    let credentials = Credentials::new(&root().join("scripts/e2e-org-credentials.sh"), &run_dir);
    let mut recorder = start_recorder(ports, None).await?;
    let mut endpoints = Endpoints::new(ports, recorder.address());
    check_service(&endpoints).await?;
    let seeded = seed(&endpoints, ports, &credentials, &principals).await?;
    if let Err(first) = probe(&endpoints, &credentials, &recorder).await {
        let Some(address) = bind_after_failed_probe(cfg!(target_os = "linux"), first.component)
        else {
            return Err(first.to_string());
        };
        // Only the probe runs again: the seed is done, and a second seed cannot succeed.
        drop(writeln!(
            std::io::stderr(),
            "e2e-org: warning: the gateway did not reach the recorder on {}; listening on {address} and keeping the allowlist",
            recorder.address()
        ));
        drop(recorder);
        recorder = start_recorder(ports, Some(address)).await?;
        endpoints = Endpoints::new(ports, recorder.address());
        probe(&endpoints, &credentials, &recorder)
            .await
            .map_err(|second| format!("{first}\nafter the retry on {address}: {second}"))?;
    }
    Ok(Suite {
        run_dir,
        principals,
        endpoints,
        credentials,
        recorder,
        seeded,
        registry: Arc::new(contract.registry),
        kit: Arc::new(contract.kit),
        stack: compose_stack(),
        outage_window: lookup("ORG_E2E_OUTAGE"),
        stand_in: tokio::sync::OnceCell::new(),
    })
}

/// How long a fresh stream may take to show its first keep-alive: the service runs with `STREAM_KEEP_ALIVE=2s`.
const KEEP_ALIVE_WAIT: Duration = Duration::from_secs(10);

/// Opens `transport` for user A and waits for its first keep-alive, which proves the whole path of a stream: the
/// gateway (token, route, permission), the recorder and the service.
async fn check_stream(world: &mut OrgWorld, transport: Transport) -> Result<(), String> {
    let subscription = Subscription {
        types: vec!["crm.broadcast".to_owned()],
        user_id: Some(world.subject(Principal::UserA)),
        project_id: None,
    };
    let index = world
        .open_client(transport, Principal::UserA, &subscription)
        .await
        .map_err(|error| error.to_string())?;
    let item = world
        .client(index)
        .next_item(KEEP_ALIVE_WAIT)
        .await
        .map_err(|error| error.to_string())?;
    match item {
        Item::KeepAlive => Ok(()),
        Item::Frame(_) => Err(format!(
            "client: {transport:?} sent a frame where a keep-alive was due"
        )),
        Item::Ended { .. } => Err(format!(
            "client: {transport:?} ended where a keep-alive was due"
        )),
    }
}

/// A scenario-less world: tokens for every principal, the catalog through the gateway, one SSE and one GraphQL
/// client of user A (each reads its first keep-alive) and a WebSocket that opens and closes. It proves that the seed
/// gave the principals their rights and that the gateway reaches the recorder and the service.
async fn check_world(suite: Arc<Suite>) -> Result<(), String> {
    let mut world = OrgWorld::on(suite);
    world
        .refresh_tokens()
        .await
        .map_err(|error| error.to_string())?;
    let result = check_paths(&mut world).await;
    world.close_clients().await;
    result
}

async fn check_paths(world: &mut OrgWorld) -> Result<(), String> {
    let token = world.tokens().get(Principal::UserA).clone();
    let extras = Extras {
        token: Some(&token),
        ..Extras::default()
    };
    let catalog = world
        .gateway()
        .get("/api/event-types", extras)
        .await
        .map_err(|error| error.to_string())?;
    if catalog.status != 200 {
        return Err(format!(
            "gateway: GET /api/event-types answered {}",
            catalog.status
        ));
    }
    check_stream(world, Transport::Sse).await?;
    check_stream(world, Transport::GraphQl).await?;
    let socket = Subscription {
        types: vec!["crm.broadcast".to_owned()],
        user_id: Some(world.subject(Principal::UserA)),
        project_id: None,
    };
    world
        .open_client(Transport::WebSocket, Principal::UserA, &socket)
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn say(line: &str) {
    let mut stderr = std::io::stderr().lock();
    drop(writeln!(stderr, "e2e-org: {line}"));
}

/// What the run decided before it started the scenarios.
struct Plan {
    scenarios: Vec<Found>,
    register: Register,
    expression: Option<TagOperation>,
    selection: Option<String>,
    selected: usize,
}

/// The checks that run before a container is touched: the pins, the register and the tags, the options, the
/// selection. A failure of any of them is a failed check of the report (exit status 1).
fn plan(org: &Path) -> Result<Plan, Vec<Check>> {
    if let Err(errors) = pins::check_directory(org) {
        return Err(errors
            .iter()
            .map(|error| report::check_of(&format!("harness: pin check: {error}")))
            .collect());
    }
    if let Err(errors) = pending::check_directory(org) {
        return Err(errors
            .iter()
            .map(|error| report::check_of(&format!("harness: pending check: {error}")))
            .collect());
    }
    steps::s7::check_setting(lookup("ORG_E2E_OUTAGE").as_deref())
        .map_err(|error| vec![report::check_of(&error)])?;
    // The filter is the only selection: cucumber's own `--tags` and `--name` would replace it.
    let expression = pending::refuse_overrides(arguments(), lookup)
        .and_then(|()| pending::expression(lookup))
        .map_err(|error| vec![report::check_of(&error)])?;
    let register = Register::standard().map_err(|errors| {
        errors
            .iter()
            .map(|error| report::check_of(error))
            .collect::<Vec<_>>()
    })?;
    let scenarios = pending::scan(&org.join("features"))
        .map_err(|error| vec![report::check_of(&format!("harness: {error}"))])?;
    let selection = lookup(pending::TAGS_VARIABLE);
    let selected = scenarios
        .iter()
        .filter(|found| pending::runs(&found.tags, expression.as_ref()))
        .count();
    if let Some(check) = report::selection_check(selection.as_deref(), selected, None) {
        return Err(vec![check]);
    }
    Ok(Plan {
        scenarios,
        register,
        expression,
        selection,
        selected,
    })
}

/// The scenarios, one at a time, through the filter of `ORG_E2E_TAGS` and the pending register.
#[expect(
    clippy::future_not_send,
    reason = "the stream of events of the cucumber runner is not Send; main runs it on its own thread"
)]
async fn run_scenarios(
    plan: &Plan,
    contract: contract::Contract,
    collector: &Collector,
) -> Result<(), Vec<Check>> {
    let suite = Arc::new(
        start(contract)
            .await
            .map_err(|error| vec![report::check_of(&error)])?,
    );
    check_world(Arc::clone(&suite))
        .await
        .map_err(|error| vec![report::check_of(&error)])?;
    say(&format!(
        "seeded: upstream {}, specs {} and {}, roles {} and {}",
        suite.seeded.upstream,
        suite.seeded.openapi,
        suite.seeded.graphql,
        suite.seeded.subscriber,
        suite.seeded.operator
    ));
    assert!(
        world::install(Arc::clone(&suite)),
        "the suite is installed once"
    );
    let (before, after) = (collector.clone(), collector.clone());
    OrgWorld::cucumber()
        .max_concurrent_scenarios(1)
        .with_writer(Tee::new(
            Basic::stdout::<OrgWorld>().summarized(),
            Normalize::new(collector.writer()),
        ))
        // The command line is not parsed (`refuse_overrides` ran in the plan): `--tags` and `--name` would replace
        // the filter below, and a pending scenario would start.
        .with_default_cli()
        // Every skipped step fails the run, also in a scenario, rule or feature tagged `@allow.skipped`, as in the
        // in-process runner (FR55).
        .fail_on_skipped_with(|_feature, _rule, _scenario| true)
        .before(move |_feature, _rule, _scenario, world| {
            before.begin();
            Box::pin(async move {
                if let Err(error) = world.refresh_tokens().await {
                    panic!("{error}");
                }
            })
        })
        .after(move |feature, _rule, scenario, finished, world| {
            let extras = world.as_deref().map_or_else(WorldExtras::default, OrgWorld::extras);
            after.end(feature, scenario, finished, extras);
            Box::pin(async move {
                if let Some(world) = world {
                    world.close_clients().await;
                }
            })
        })
        // A pending scenario and a scenario outside `ORG_E2E_TAGS` are dropped here, before they start, so
        // `fail_on_skipped_with` never sees them (story 3.3a).
        .filter_run(
            concat!(env!("CARGO_MANIFEST_DIR"), "/org/features"),
            pending::filter(plan.expression.clone()),
        )
        .await;
    suite.close().await;
    Ok(())
}

/// The subscription to the stops and starts of the gateway, or `None` (with a warning) when it cannot start; the report
/// then replays the events and reads the container (B31).
async fn start_gateway_watch() -> Option<stack::GatewayWatch> {
    match compose_stack().watch_gateway().await {
        Ok(watch) => watch,
        Err(error) => {
            say(&format!(
                "warning: no live subscription to the gateway events ({error}); the report replays them"
            ));
            None
        }
    }
}

/// The directory of the report: the run directory of the stack, else `target/e2e-org`.
fn report_directory() -> PathBuf {
    find_run_dir().unwrap_or_else(|_| {
        lookup("ORG_E2E_BASE").map_or_else(|| root().join("target/e2e-org"), PathBuf::from)
    })
}

/// The commit of the checkout under test.
async fn checkout_commit() -> String {
    if let Some(sha) = lookup("GITHUB_SHA") {
        return sha;
    }
    let output = tokio::process::Command::new("git")
        .args(["rev-parse", "HEAD"])
        .current_dir(root())
        .kill_on_drop(true)
        .output();
    match tokio::time::timeout(Duration::from_secs(10), output).await {
        Ok(Ok(output)) if output.status.success() => {
            String::from_utf8_lossy(&output.stdout).trim().to_owned()
        }
        _ => "unknown".to_owned(),
    }
}

/// The compose project of the run. The variables that its files need (`ORG_E2E_RUN_DIR` and the others) are those of
/// the process: `scripts/e2e-org.sh run` exports them.
fn compose_stack() -> Stack {
    let docker = PathBuf::from(lookup("DOCKER").unwrap_or_else(|| "docker".to_owned()));
    let project = lookup("ORG_E2E_PROJECT").unwrap_or_else(|| "notification-org-e2e".to_owned());
    let directory = Path::new(env!("CARGO_MANIFEST_DIR")).join("org/compose");
    Stack::new(&docker, &project, &directory, Vec::new())
        .with_real_producers(lookup("ORG_E2E_REAL_PRODUCERS").as_deref() == Some("1"))
}

/// The log of the compose service of every component that a failure names, when the stack still runs (the whole of
/// the run: the excerpt keeps only its last `EXCERPT_LINES`, the attribution reads the window of the scenario).
async fn fetch_logs(components: &BTreeSet<String>) -> BTreeMap<String, String> {
    let stack = compose_stack();
    let mut logs = BTreeMap::new();
    for component in components {
        let Some(service) = report::log_service(component) else {
            continue;
        };
        if let Ok(text) = stack.logs(service, report::ATTRIBUTION_LINES).await {
            logs.insert(component.clone(), text);
        }
    }
    logs
}

/// The components that the failures of `started` name.
fn failed_components(started: &[Started]) -> BTreeSet<String> {
    started
        .iter()
        .filter_map(|scenario| scenario.failure.as_ref())
        .map(|failure| failure.component.clone())
        .collect()
}

/// The lock of the run: its pins and the sources whose lag the guard reads.
fn read_lock(org: &Path) -> (Pins, Vec<Check>) {
    let overrides: BTreeMap<String, String> = lookup("ORG_E2E_GATEWAY_COMMIT")
        .map(|commit| ("gateway".to_owned(), commit))
        .into_iter()
        .collect();
    let read = std::fs::read_to_string(org.join("images.lock"))
        .map_err(|error| format!("harness: images.lock: {error}"))
        .and_then(|text| lock::read(&text, &overrides));
    match read {
        Ok(pins) => (pins, Vec::new()),
        Err(error) => (Pins::default(), vec![report::check_of(&error)]),
    }
}

/// Everything that is known when the scenarios ended or the run stopped.
struct Finished {
    plan: Option<Plan>,
    checks: Vec<Check>,
    started: Vec<Started>,
    began: tokio::time::Instant,
    stamp: String,
    /// The live subscription to the stops and starts of the gateway, when it could start (B31).
    watch: Option<stack::GatewayWatch>,
}

/// The report of the run, with the guard's questions answered and the logs of the components that failed.
async fn assemble(org: &Path, finished: Finished) -> Report {
    let Finished {
        plan,
        mut checks,
        started,
        began,
        stamp,
        watch,
    } = finished;
    // The subscription ends here, whatever the scenarios found; its events are read only when a failure needs them.
    let collected = match watch {
        Some(watch) => Some(watch.stop().await),
        None => None,
    };
    let (pins, lock_checks) = read_lock(org);
    checks.extend(lock_checks);
    let (found, not_started, register, selection) = plan.as_ref().map_or_else(
        || (Vec::new(), Vec::new(), None, lookup(pending::TAGS_VARIABLE)),
        |plan| {
            (
                plan.scenarios.clone(),
                pending::not_started(&plan.scenarios, &plan.register, plan.expression.as_ref()),
                Some(&plan.register),
                plan.selection.clone(),
            )
        },
    );
    let fallback = Register::standard().unwrap_or_default();
    let register = register.unwrap_or(&fallback);
    let waiting = report::waiting_on(&not_started);
    say(&format!(
        "register: {} dependencies, {} waited on by a pending scenario",
        register.ids().count(),
        waiting.len()
    ));
    let guard = guard::run(&GhCli::new("gh"), register, &waiting, &pins.sources).await;
    let mut started = started;
    // A gateway that was away ended the streams that were open and answers `iam_stale` while it warms up; the service
    // ran on (B27, B27r). Its container says when it was away; only the scenarios of that interval are renamed.
    if started
        .iter()
        .filter_map(|scenario| scenario.failure.as_ref())
        .any(|failure| matches!(failure.component.as_str(), "notification-service" | "kafka"))
        && let Ok(run_start) = stamp.parse::<jiff::Timestamp>()
        && let Ok(Some(state)) = compose_stack().gateway_state().await
    {
        // Every stop and start of the container since the run began (a gateway restarted twice has two outages,
        // B27r2), as the live subscription saw them: the daemon keeps only its last 256 events, so a replay at report
        // time loses the first outage of a busy daemon (B31). The state of the container is merged in, so that a
        // missed tail event still shows. Without a subscription: the replay, then the last stop and start that
        // `inspect` keeps.
        let outage = if let Some(events) = &collected {
            attribution::GatewayOutage::from_events(events, &state, run_start)
        } else {
            match compose_stack()
                .gateway_events(run_start, jiff::Timestamp::now())
                .await
            {
                Ok(Some(events)) if !events.is_empty() => {
                    attribution::GatewayOutage::from_events(&events, &state, run_start)
                }
                _ => attribution::GatewayOutage::of(&state, run_start),
            }
        };
        report::reattribute_gateway(&mut started, outage.as_ref());
    }
    let mut logs = fetch_logs(&failed_components(&started)).await;
    // The log of the service tells a fault of the history store or of the broker from a fault of the service.
    if report::reattribute(&mut started, &logs) {
        let more: BTreeSet<String> = failed_components(&started)
            .into_iter()
            .filter(|component| !logs.contains_key(component))
            .collect();
        logs.extend(fetch_logs(&more).await);
    }
    let redactor = Redactor::new(lookup("ORG_E2E_KAFKA_PASSWORD"));
    report::build(&ReportInputs {
        run: Run {
            commit: checkout_commit().await,
            head: lookup("ORG_E2E_HEAD_SHA"),
            started: stamp,
            duration_ms: u64::try_from(began.elapsed().as_millis()).unwrap_or(u64::MAX),
            leg: if pins.heads { "heads" } else { "lock" }.to_owned(),
            pins: pins.entries,
            image_ids: ["SERVICE", "GATEWAY"]
                .iter()
                .filter_map(|name| {
                    lookup(&format!("ORG_E2E_{name}_IMAGE_ID"))
                        .map(|id| (name.to_ascii_lowercase(), id))
                })
                .collect(),
            third_party: pins::third_party_images(
                org,
                lookup("ORG_E2E_REAL_PRODUCERS").as_deref() == Some("1"),
            ),
            images: ["SERVICE", "GATEWAY"]
                .iter()
                .filter_map(|name| {
                    lookup(&format!("ORG_E2E_{name}_IMAGE"))
                        .map(|image| (name.to_ascii_lowercase(), image))
                })
                .collect(),
            selection,
        },
        register,
        found: &found,
        started: &started,
        not_started: &not_started,
        checks,
        guard,
        logs: &logs,
        redactor: &redactor,
    })
}

/// Writes the report files and appends the markdown, and only that, to `$GITHUB_STEP_SUMMARY`.
fn write_report(report: &Report) -> Result<(), String> {
    let summary = lookup("GITHUB_STEP_SUMMARY").map(PathBuf::from);
    let path = render::write(report, &report_directory(), summary.as_deref())?;
    say(&format!("report: {}", path.display()));
    Ok(())
}

/// The run: the plan, the scenarios, then the report and the exit status.
#[tokio::main]
async fn main() -> ExitCode {
    let began = tokio::time::Instant::now();
    let stamp = jiff::Timestamp::now().to_string();
    let org = Path::new(env!("CARGO_MANIFEST_DIR")).join("org");
    let collector = Collector::new();
    let mut checks = Vec::new();
    let plan = match plan(&org) {
        Ok(plan) => Some(plan),
        Err(failed) => {
            checks.extend(failed);
            None
        }
    };
    // The contract is read with the plan: a registry that does not agree with the kit fails the run before any
    // scenario starts, so no scenario is counted as lost.
    let mut contract = None;
    let mut plan = plan;
    if plan.is_some() {
        match preflight_contract().await {
            Ok(found) => contract = Some(found),
            Err(error) => {
                checks.push(report::check_of(&error));
                plan = None;
            }
        }
    }
    // `scripts/e2e-org.sh run` asks for the plan alone before it starts a container (ORG_E2E_PLAN_ONLY=1).
    if lookup("ORG_E2E_PLAN_ONLY").as_deref() == Some("1") && checks.is_empty() {
        say(
            "plan: the pins, the pending register, the tags, the options and the contract are fine",
        );
        return ExitCode::SUCCESS;
    }
    let mut watch = None;
    if let (Some(plan), Some(contract)) = (&plan, contract) {
        // The stack is up: the outages of the gateway are recorded from here (B31).
        watch = start_gateway_watch().await;
        if let Err(failed) = run_scenarios(plan, contract, &collector).await {
            checks.extend(failed);
        }
    }
    let started = collector.started();
    checks.extend(
        collector
            .parse_errors()
            .iter()
            .map(|error| report::check_of(error)),
    );
    if let Some(plan) = &plan
        && checks.is_empty()
    {
        let finished = Some(started.len());
        checks.extend(report::selection_check(None, plan.selected, finished));
    }
    let report = assemble(
        &org,
        Finished {
            plan,
            checks,
            started,
            began,
            stamp,
            watch,
        },
    )
    .await;
    for check in &report.checks {
        say(&format!("{}: {}", check.component, check.what));
    }
    if lookup("GITHUB_ACTIONS").is_some() {
        let redactor = Redactor::new(lookup("ORG_E2E_KAFKA_PASSWORD"));
        let mut stdout = std::io::stdout().lock();
        for line in render::annotations(&report, &redactor) {
            drop(writeln!(stdout, "{line}"));
        }
    }
    let written = write_report(&report);
    if let Err(error) = &written {
        say(error);
    }
    if report.failed() || written.is_err() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
