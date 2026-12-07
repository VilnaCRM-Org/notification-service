//! The org-wide end-to-end suite: the real gateway, IAM, the service, Kafka and the Valkey Cluster as one stack.
//!
//! The runner is built up by the stories of issue #25 (ADR 0033). It checks the pins of the stack first, so that a
//! floating version fails before a container starts. Then it starts the recorder, seeds the gateway once through the
//! API of IAM, proves that the gateway, the service and the recorder answer, and runs the features of
//! `tests/e2e/org/features/` one scenario at a time. Each scenario starts with fresh tokens and closes its clients.

#[cfg(test)]
#[expect(
    dead_code,
    reason = "the runner uses part of this module; the unit tests of org_harness and the scenario stories use the rest"
)]
mod clients;
#[cfg(test)]
mod compose_iam;
#[cfg(test)]
mod compose_kafka;
#[cfg(test)]
mod compose_service;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "the runner uses part of this module; the unit tests of org_harness and the scenario stories use the rest"
)]
mod contract;
#[cfg(test)]
mod gateway_seed;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "the runner uses the filter and the check; the report (story 3.3b) and the unit tests of org_harness use the rest"
)]
mod pending;
#[cfg(test)]
mod pins;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "the runner uses part of this module; the unit tests of org_harness and the scenario stories use the rest"
)]
mod producer;
#[cfg(test)]
#[expect(
    dead_code,
    unused_imports,
    reason = "the runner uses part of this module; the unit tests of org_harness and the scenario stories use the rest"
)]
mod recorder;
#[cfg(test)]
mod report;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "the runner uses part of this module; the unit tests of org_harness and the scenario stories use the rest"
)]
mod run_dir;
#[cfg(test)]
mod steps;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "the runner uses part of this module; the unit tests of org_harness and the scenario stories use the rest"
)]
mod tokens;
#[cfg(test)]
#[path = "../wire/mod.rs"]
#[expect(
    dead_code,
    reason = "the runner uses part of this module; the unit tests of org_harness and the scenario stories use the rest"
)]
mod wire;
#[cfg(test)]
#[expect(
    dead_code,
    reason = "the runner uses part of this module; the unit tests of org_harness and the scenario stories use the rest"
)]
mod world;

use std::io::Write as _;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use cucumber::World as _;
use cucumber::writer::Stats as _;

use clients::{Extras, Item, Subscription, Transport};
use gateway_seed::http::{Client, Request};
use gateway_seed::{Inputs, Probe, Seeded, Target};
use recorder::{
    Allow, Recorder, bind_after_failed_probe, default_bind, gateway_of, inspect_async, subnets_of,
};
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

/// The seed, then the probe through the gateway to the recorder.
async fn seed(
    endpoints: &Endpoints,
    ports: Ports,
    credentials: &Credentials,
    principals: &Principals,
    recorder: &Recorder,
) -> Result<Seeded, String> {
    let administrator = credentials
        .mint(Principal::Administrator, &mut RunnerStderr)
        .await
        .map_err(|error| error.to_string())?;
    let user_a = credentials
        .mint(Principal::UserA, &mut RunnerStderr)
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
        operator: world::OPERATOR.to_owned(),
    };
    let inputs = Inputs::from_checkout().map_err(|error| format!("harness: {error}"))?;
    let seeded = gateway_seed::gateway_seed(&target, &inputs, administrator.as_str(), &subjects)
        .await
        .map_err(|error| error.to_string())?;
    gateway_seed::probe(endpoints.gateway, user_a.as_str(), recorder, PROBE)
        .await
        .map_err(|error| error.to_string())?;
    Ok(seeded)
}

/// The contract preflight (FR-17): it runs before anything is started or seeded.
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
async fn start() -> Result<Suite, String> {
    let ports = Ports::from_lookup(lookup)?;
    let contract = preflight_contract().await?;
    let run_dir = find_run_dir()?;
    let principals = Principals::read(&run_dir)?;
    let credentials = Credentials::new(&root().join("scripts/e2e-org-credentials.sh"), &run_dir);
    let mut recorder = start_recorder(ports, None).await?;
    let mut endpoints = Endpoints::new(ports, recorder.address());
    check_service(&endpoints).await?;
    let mut outcome = seed(&endpoints, ports, &credentials, &principals, &recorder).await;
    if outcome.is_err()
        && let Some(address) = bind_after_failed_probe(cfg!(target_os = "linux"))
    {
        drop(recorder);
        recorder = start_recorder(ports, Some(address)).await?;
        endpoints = Endpoints::new(ports, recorder.address());
        outcome = seed(&endpoints, ports, &credentials, &principals, &recorder).await;
    }
    Ok(Suite {
        run_dir,
        principals,
        endpoints,
        credentials,
        recorder,
        seeded: outcome?,
        registry: Arc::new(contract.registry),
        kit: Arc::new(contract.kit),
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

fn report(line: &str) {
    let mut stderr = std::io::stderr().lock();
    drop(writeln!(stderr, "e2e-org: {line}"));
}

#[tokio::main]
async fn main() -> ExitCode {
    let org = Path::new(env!("CARGO_MANIFEST_DIR")).join("org");
    if let Err(errors) = pins::check_directory(&org) {
        for error in errors {
            report(&format!("pin check: {error}"));
        }
        return ExitCode::FAILURE;
    }
    if let Err(errors) = pending::check_directory(&org) {
        for error in errors {
            report(&format!("harness: pending check: {error}"));
        }
        return ExitCode::FAILURE;
    }
    // The filter is the only selection: cucumber's own `--tags` and `--name` would replace it.
    let expression = match pending::refuse_overrides(arguments(), lookup)
        .and_then(|()| pending::expression(lookup))
    {
        Ok(expression) => expression,
        Err(error) => {
            report(&error);
            return ExitCode::FAILURE;
        }
    };
    let suite = match start().await {
        Ok(suite) => Arc::new(suite),
        Err(error) => {
            report(&error);
            return ExitCode::FAILURE;
        }
    };
    if let Err(error) = check_world(Arc::clone(&suite)).await {
        report(&error);
        return ExitCode::FAILURE;
    }
    report(&format!(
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
    let writer = OrgWorld::cucumber()
        .max_concurrent_scenarios(1)
        // The command line is not parsed (`refuse_overrides` ran above): `--tags` and `--name` would replace the
        // filter below, and a pending scenario would start.
        .with_default_cli()
        // Every skipped step fails the run, also in a scenario, rule or feature tagged `@allow.skipped`, as in the
        // in-process runner (FR55).
        .fail_on_skipped_with(|_feature, _rule, _scenario| true)
        .before(|_feature, _rule, _scenario, world| {
            Box::pin(async move {
                if let Err(error) = world.refresh_tokens().await {
                    panic!("{error}");
                }
            })
        })
        .after(|_feature, _rule, _scenario, _event, world| {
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
            pending::filter(expression),
        )
        .await;
    suite.close().await;
    if writer.execution_has_failed() {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}
