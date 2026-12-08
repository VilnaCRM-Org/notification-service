# The org-wide end-to-end suite

The suite runs the real API gateway with its IAM control plane, notification-service, a TLS and SCRAM Kafka and the Valkey Cluster as one Docker Compose project, and drives it with the clients of a CRM user. It answers three questions that no single repository can answer alone: does a client that reaches the service through the gateway see the right events, can a client forge the identity that the service trusts, and does an outage of the broker lose or double an event. The decisions are in [ADR 0033](adr/0033-org-wide-end-to-end-suite.md) (the identifiers D1 to D27 below are its decisions); the plan is in `specs/25-org-e2e-suite/`.

The suite is test tooling. It is not a gate of `make ci`, it changes no production code and it is not part of the architecture model (`workspace.dsl` has no element for it). `make e2e-tests` is the in-process suite of the service with no gateway; `make e2e-org` is this suite. The two share the wire parsers of `tests/e2e/wire/`.

## What the suite proves and what it does not

Proved, when the run is green:

- A client that reaches the service through the gateway is authorised by IAM and sees only the events of its own scope, on SSE, WebSocket and GraphQL over SSE.
- The identity headers that a client sends are removed by the gateway, and the service reads the ones that the gateway writes (the recorder shows what the service would have received).
- The gateway answers the CORS preflight of the CRM origin and refuses another origin, and the security headers of the service reach the client.
- A client that reconnects reads exactly what it missed, by `Last-Event-ID` and by the notification cursor, and the REST catch-up agrees.
- A revoked session ends the streams of its user, by the service's own closure and by the gateway's re-authorization, and no other stream.
- A pause of the broker shorter than the gateway's freshness bound degrades readiness and loses and doubles no event.

Not proved:

- **No ACL.** The broker has no authorizer, so the Strimzi ACLs of the production cluster are out of scope.
- **No browser.** No page runs, so the content security policy of the CRM page is not tested (XR-6); the equal CSP values at the gateway and the service prove that the client sees the policy of the service, not which layer wrote it (D13).
- **The stand-in is not a real producer.** The events are written by a labelled stand-in over `SASL_SSL` with the settings of [`producer-contract.md`](producer-contract.md). It proves the contract and the behaviour of the service, not the exact envelopes of user-service or core-service. The report labels every scenario that used it with `producer=stand-in`, and a stand-in leg never turns a pending real-producer leg green (D9).
- **Pinned by source, not by digest.** The gateway is built from a pinned commit and the service from the checkout, because neither publishes an image (D3, XR-5). The third-party images are pinned by digest.
- **No repository gate runs the harness tests.** `make unit-tests`, `make tests-with-coverage` and the mutation run do not build the targets of the feature `org`; the `harness` job and `make e2e-org-check` run them (D26).
- **IAM runs with a dead SQS endpoint.** The control plane needs an SQS client for one health probe; the stack sets placeholder AWS credentials and an endpoint that never resolves, and no scenario reads IAM's `/api/health`, whose answer is 500 naming `message_broker`. The suite and the compose health check use `/ping` (D23).
- **The outage rule of D12 is measured on one stack.** See [the outage](#the-kafka-outage-scenario-7).

## Topology (D1)

One compose project, `notification-org-e2e`, split by role into files under `tests/e2e/org/compose/` (the names `compose.<role>.yml` are the ones that Dependabot recognises). The test runner is the host process: it reaches the stack on loopback ports, and the gateway reaches the recorder through `host.docker.internal`.

| File | Services | Role |
| --- | --- | --- |
| `compose.base.yml` | the network `org` | the shared network |
| `compose.kafka.yml` | `kafka-tls-setup`, `kafka-tls`, `kafka-init` | one KRaft node with TLS and SCRAM-SHA-512; `kafka-init` makes the topics `notifications`, `iam.events.v1` and `iam.policy.state.v1` and the SCRAM users `notification-service`, `org-producer`, `iam-control`, `iam-gateway`, `iam-gateway-bootstrap` and `user-service` (D5) |
| `compose.service.yml` | `notification-service` and the `valkey-*` nodes of the Valkey Cluster | the service built from the checkout (`--target prod`), with the event types of the registry |
| `compose.iam.yml` | `iam-control`, `iam-migrate`, `iam-endpoints`, `database` (PostgreSQL), `iam-valkey`, `loki`, `iam-gateway` | IAM's control plane, the gateway's data plane and what they need |
| `compose.real-producers.yml` | `user-service-database`, `user-service-redis`, `user-service`, `user-service-workers` (profile `real-producers`) | user-service as a real producer; started only under `ORG_E2E_REAL_PRODUCERS=1` |

The ports of the host (each overridable by the variable in the second column):

| Port | Variable | What |
| --- | --- | --- |
| 18443 | `ORG_E2E_GATEWAY_PORT` | the data plane of the gateway, the way every client reaches the service |
| 19090 | `ORG_E2E_GATEWAY_INTERNAL_PORT` | the internal listener of the gateway, which serves `/internal/freshness` (scenario 7) |
| 18082 | `ORG_E2E_IAM_PORT` | the control plane of IAM |
| 18083 | `ORG_E2E_USER_SERVICE_PORT` | user-service, only under `ORG_E2E_REAL_PRODUCERS=1` |
| 18081 | `ORG_E2E_SERVICE_PORT` | the service itself (scenario 6 opens one stream here directly) |
| 19097 | `ORG_E2E_KAFKA_PORT` | the TLS and SCRAM listener of the broker |
| 18095 | `ORG_E2E_RECORDER_PORT` | the recorder |

The run keeps its files in `target/e2e-org/run/<UTC timestamp>-<pid>/` (the last three runs are kept): the certificates, the SCRAM password, the key pair, the principals and the report. Nothing from there is ever published except the allowlist of the workflow.

### The recorder (D6)

The recorder runs inside the test process and is the upstream of the gateway. It records, for every request, the headers as the service would have received them, and forwards the bytes (SSE and WebSocket included) to the service. That is how scenario 3 tells a forged `X-IAM-Subject` from the gateway's own, and how scenario 8 shows which `Origin` reached the service.

**The bind address is a security setting.** A forwarder that accepts any peer and passes forged `X-IAM-*` headers would let any host on the network act as any user of the service. The recorder therefore keeps a peer allowlist (the subnets of the compose network and `ORG_E2E_RECORDER_ALLOW`, a comma-separated list of extra networks) and binds, by default, to the address that `host.docker.internal` resolves to: the gateway of the default Docker bridge on Linux, `127.0.0.1` elsewhere. `ORG_E2E_RECORDER_BIND` overrides the address; set it to `0.0.0.0` only on a machine that no untrusted host can reach, and prefer an exact address.

### The principals and the gateway seed (D7, D8)

`scripts/e2e-org-credentials.sh init` makes an RSA key pair per run. The suite has six principals: user A, user B, user C, the administrator (`org-admin`), the operator (`org-operator`) and a client without a role (`org-nobody`). User C exists only for scenario 6, which revokes its session; IAM keeps a revocation for the rest of the run, so no other scenario may use it (a harness test reads the other features for it). The ids of the three users are the lines `ORG_E2E_USER_A_ID`, `ORG_E2E_USER_B_ID` and `ORG_E2E_USER_C_ID` of `principals.env` in the run directory. A scenario mints fresh tokens of ten minutes (the gateway closes a stream at the token's expiry) and no token is written to a report.

The gateway is configured once per run through the API of IAM, in a fixed order: the administrator, the upstream (the recorder), the OpenAPI document and its activation, the GraphQL document and its activation, the route set (a dry run first) and the roles. The route fixture is `tests/e2e/org/routes/notification-service.json`; it is a stand-in for the production route file of the gateway (XR-2).

## The pins and how to bump them (D4)

`tests/e2e/org/images.lock` lists the versions that the suite runs: `[image.<name>]` entries (`name:tag@sha256:<64 hex>`) and `[source.<name>]` entries (a repository and a 40-hex commit; `self` for the service, which is the checkout under test). The entry `<name>` defines the variable `ORG_E2E_<NAME>_IMAGE` that a compose file uses. The pin checker `tests/e2e/org/pins.rs` fails a floating tag, a malformed digest or commit, a compose `image:` line that is neither a pinned literal nor a variable of the lock, and an entry that no compose file uses. It is the only guard of these compose files, because the invariants gate scans the root compose files only.

| Entry | Pin |
| --- | --- |
| `source.gateway` | api-gateway-service at a 40-hex commit, built with a Git URL context (12.7 minutes cold on four vCPU, 2.25 GB of disk, a 90 MB image) |
| `source.service` | `self`, the checkout under test |
| `source.user_service`, `source.user_service_workers` | user-service at one commit, for the profile `real-producers` only; no default run builds or asks for them |
| the third-party images | by digest in the compose files: `apache/kafka`, `valkey/valkey`, `postgres`, `grafana/loki`, and for the profile `mongo` and `redis` |

Bump one pin with `scripts/e2e-org-pins.sh --bump <name>` (a source takes the commit of `refs/heads/main` of its repository by `git ls-remote`, an image takes the digest of its tag with `docker buildx imagetools inspect`; exactly one line of the entry and the `bumped` date change) and `--print <name>` to read one. Dependabot opens the weekly pull request for the compose images (`package-ecosystem: docker-compose`, `/tests/e2e/org/compose`). After a bump run `make e2e-org-check` and then `make e2e-org`.

## How to run

```bash
make e2e-org-check     # no Docker daemon: the harness tests and `docker compose config --quiet`
make e2e-org           # the whole stack: build, start, run the 14 scenarios, tear down (about 2 minutes once the images are built: 113 to 121 s measured, 131 to 132 s with two runs side by side; about 3 minutes with the cached build)
make e2e-org-down      # remove the project and its volumes (a second call succeeds)
```

`make e2e-org` exits 2 with "This target needs a reachable container engine (docker)." and starts nothing when no daemon answers. The first run builds the gateway from source, which takes about 13 minutes on four vCPU and 2.3 to 6.5 GB of build cache; a later run reuses the cache. `docker image rm notification-org-e2e:<tag> org-gateway:<tag>` and `docker builder prune` free the space; nothing in the suite removes them.

The variables (all of them are described in [`make-targets-service.md`](make-targets-service.md)):

| Variable | Effect |
| --- | --- |
| `ORG_E2E_TAGS` | a tag expression: only the scenarios it selects run, the others are reported `skipped (filtered)`, for example `ORG_E2E_TAGS=@S1`; a malformed expression, or one that selects no runnable scenario, fails the run (no typo is a silent green); a `@pending` scenario never starts whatever the expression says |
| `ORG_E2E_KEEP=1` | keep the stack after the run, to read its logs or call it by hand; `make e2e-org-down` removes it |
| `ORG_E2E_PREBUILT=1` | build no image; `ORG_E2E_SERVICE_IMAGE` and `ORG_E2E_GATEWAY_IMAGE` must name loaded images (the workflow does this) |
| `ORG_E2E_OUTAGE` | the pause of the broker in scenario 7, in whole seconds, from 9 to 15 (default 10) |
| `ORG_E2E_RECORDER_BIND`, `ORG_E2E_RECORDER_ALLOW` | the address and the extra peer networks of the recorder, see above |
| `ORG_E2E_REAL_PRODUCERS=1` | add the profile `real-producers`; the caller names `ORG_E2E_USER_SERVICE_IMAGE` and `ORG_E2E_USER_SERVICE_WORKERS_IMAGE` |
| `ORG_E2E_GATEWAY_CONTEXT` | a local, clean checkout of the gateway at the pinned commit, used as the build context instead of the Git URL |
| `ORG_E2E_PROJECT`, `ORG_E2E_BASE`, `ORG_E2E_WAIT`, `ORG_E2E_POLL`, `ORG_E2E_BUILD_ARGS`, `ORG_E2E_GATEWAY_COMMIT` | the compose project, the directory of the runs, the wait for the project (360 s) and the poll (2 s), extra words for `docker build`, and the gateway commit that was built (for the report) |

A run builds the runner (`cargo test --no-run`, so that a cold compile does not keep the stack idle), asks it for its plan alone (`ORG_E2E_PLAN_ONLY=1`: the pins, the pending register, the tags, the options and the contract, so that a floating pin or a registry that disagrees with the kit fails before a container is pulled, built or started), then `up` (the run directory, which `run` already made before the plan pass so that a failed plan has a report of its own and `up` alone makes its own, the credentials, the images, the project, and a wait for every health check and every one-shot job), then the runner (`cargo test --test e2e_org`; every line of its output starts with the UTC time), then `down` on every exit path, a signal included (SIGINT ends the run with status 130, SIGTERM with 143), unless `ORG_E2E_KEEP=1`, which only unpauses a paused service; a run whose plan fails never reaches `up`, so it runs no `down` and no unpause and a stack that an earlier `ORG_E2E_KEEP=1` run kept is left as it is. The last three run directories are kept, and besides them the newest one whose scenarios ran to their end (green or red; it holds a `completed` file), so a typo in `ORG_E2E_TAGS` cannot delete the last real run. The logs of every service are saved, redacted of tokens and of the run's SCRAM password, in `<run dir>/logs` on every run, passed or failed. When the stack is removed (`down`, not under `ORG_E2E_KEEP=1`), the run directory loses its `kafka-password` and `jwt-private.pem`; the logs and the report stay. A service that does not come up is named by its component: `kafka`, `notification-service`, `gateway`, `iam` or `valkey`. `scripts/e2e-org.sh run` exits 0 on success, 1 when a scenario, a pin, the contract check or the harness failed, and 2 on a usage error; `make e2e-org` exits 2 for every failure, which is the status of `make` itself. Pending and filtered scenarios never change it. `ORG_E2E_BASE` must be an absolute path below a `target/` directory (the credentials script refuses any other run directory); `up` refuses another base with the component `harness` before it makes a directory.

On a machine with little memory, or under a Docker Desktop that does not give containers the host's loopback, the recorder is the first thing to look at: the run fails with the component `recorder` when the gateway cannot reach it (a 502 or 503 that the recorder never saw), and the message names `ORG_E2E_RECORDER_BIND` and `ORG_E2E_RECORDER_ALLOW`. A 502 while the recorder could not reach the service is named `notification-service`; a `503` of the gateway with the problem type `iam_stale` is named `kafka`, because the gateway proves its policy fresh through its Kafka reader.

## How to read `report.md`

The runner writes `report.json` (data first, D15) and `report.md` into the run directory and appends the markdown, and nothing else, to `$GITHUB_STEP_SUMMARY`. Sections of `report.md`, in order:

1. **The header.** The commit, the start time and duration, the leg (`lock` or `heads`), the `selection` line when `ORG_E2E_TAGS` is set, the counts (passed, failed, pending, skipped), the pins (the two first-party sources and, as `third-party`, the digest of every third-party image of the compose files) and the images with their ids (`sha256:...`).
2. **The table.** One row per scenario: the scenario number, the name, the status (`passed`, `failed`, `pending (<ids>)`, `skipped (filtered)`), the producer label (`producer=stand-in` for a scenario that used the stand-in), the duration and, for a failure, the component that failed.
3. **`## Failures`.** One section per failed scenario: the component, the step, the expected and the actual value and the last 60 lines of the log of the component, redacted. (A failure of a check, such as a pin or the contract, is a line of the console and of the table of checks.)
4. **`## Outage`.** The numbers of scenario 7: W, R and the peak proof age against the bound.
5. **`## Observations`.** One line for each free-text `notes` entry of a scenario (`notes` in `report.json`): scenario 6 says which line closed the streams, how long each took and with which close code; scenario 7 repeats W, R and the peak on one line. Each note is redacted like a failure and written on one escaped line.
6. **`## Pending`.** For each pending scenario: the register entry, its link and its flip text.
7. **`## Guard`.** Warnings, never failures: whether the dependency of a pending scenario is merged or closed (asked of `gh api`; a question that cannot be answered is a warning) and how many commits `main` is ahead of each pinned source (`lock is N commits behind`).

A component names who to ask: `gateway` (the gateway, its configuration), `iam` (IAM's control plane and its seed), `notification-service`, `kafka`, `valkey`, `recorder`, `client` (the suite's own headless clients), `producer` (the stand-in), `contract` (the preflight of the event registry) or `harness` (the suite itself, a pin or a malformed variable). The runtime faults are named from their evidence: a failure of `notification-service` whose log shows a failed call to the history store is `valkey`, one that shows a failed call to the broker is `kafka`, and a stand-in record that the broker never acknowledged is `kafka`. Under GitHub Actions every failure is also an `::error title=org-e2e <component> <scenario>::` annotation; the time stamp of the console leaves a line that starts with `::` unchanged, because GitHub reads a workflow command only at the start of a line (the same holds for the `::add-mask::` lines of the tokens). A failure that the log of the service explains is renamed only by the log lines written while its own scenario ran, never for a connection that the service itself refused or reset, and the log of the service stays in the excerpt next to the log of the new component. The gateway's own container tells when it was away: the runner subscribes to its `die` and `start` events (`docker events` with no end) as soon as the stack is up, so every stop and every start of the run is kept, and a gateway restarted twice has two outages, however busy the daemon is (the daemon keeps only its last 256 events for all containers, so a replay at report time would lose the first outage). At the report the subscription ends and `docker inspect` is merged in (the time the container last ended and last started again), so that an event the stream missed still gives an outage. When the subscription cannot start, the runner replays the events since the run began and, when they cannot be read, uses `docker inspect` alone; a signal ends the subscription with the run, so no `docker events` process stays behind. A stream that a client lost, and an `iam_stale` answer given in the warm-up after a restart, are named `gateway` only when the scenario ran in one of those intervals (a gateway that died more than 2 s after the scenario does not rename it, and neither does a window between two outages); a `/problems/` document in an asserted or refused answer of the gateway is named as when a stream opens (`iam_stale` is `kafka`); and a warning of the service that it rate-limited (`"suppressed":N`) stands for the 10 seconds after the previous line of its message.

## The scenarios

The runner starts the features under `tests/e2e/org/features/` one scenario at a time, in file order, each with fresh tokens and its own user, event and project ids (D19); the suite never deletes a topic or flushes the cluster. Fourteen scenarios run on fresh state in about 113 to 132 s in total (the run of the suite itself takes about 50 s; the rest is the start of the stack and, with the cached build, the compile).

| Scenario | Feature | What it proves | Status |
| --- | --- | --- | --- |
| S1 | `01_s1_broadcast.feature` | one broadcast reaches user A and user B on SSE, WebSocket and GraphQL over SSE, and no stream stays open | runs |
| S2 | `02_s2_owner_only.feature` | the password change of user A reaches user A and nobody else; the history replays it with a cursor | runs |
| S2 (owner check) | `02_s2_owner_only.feature` | the gateway refuses a stream that names another user's id | pending on XR-2 |
| S2 (real producer) | `02_s2_owner_only.feature` | user-service changes a password through its API and the same events arrive | pending on XR-1, XR-3 |
| S3 | `03_s3_forged_identity.feature` | forged `X-IAM-Subject`, `X_IAM_Subject`, `X-IAM-Session` and `X-Forwarded-For` do not reach the service; a request without a token is refused before the upstream | runs (two scenarios) |
| S4 | `04_s4_core_service.feature` | core-service creates a customer: one `crm.customer.created` envelope on the topic and one event on the stream | pending on XR-4 |
| S5 | `05_s5_resume.feature` | resume by `Last-Event-ID`, by cursor on all three transports and by REST, and the refusal of another owner's cursor | runs (four scenarios) |
| S6 | `06_s6_revocation.feature` | a revoked session ends the streams of user C and no stream of user A | runs |
| S7 | `99_s7_kafka_outage.feature` | the Kafka outage below | runs |
| S8 | `08_s8_cors_csp.feature` | preflight of the CRM origin and of another origin, the allowed origin and the security headers of a stream, the WebSocket handshake of both origins | runs (four scenarios) |
| S8 (CSP) | `08_s8_cors_csp.feature` | the `connect-src` of the CRM page allows the gateway origin | pending on XR-6 |

Scenario 6 tests both lines that close a stream: one SSE stream of user C is opened directly on the service with the `X-IAM-*` headers that the recorder captured, so the gateway cannot end it, and must end within 2 s of the answer of IAM with `notification_iam_streams_closed_total` risen; the three streams of user C through the gateway must end within 10 s of the request, which is the gateway's own re-authorization and a failure of the component `gateway` otherwise. The three streams of user A must stay open and deliver a marker.

A negative ("B receives nothing") is always fenced by a marker that B does receive (D14). Every wait polls to a deadline and names the component and the wanted condition when it fails; there is no sleep.

### The Kafka outage (scenario 7)

Scenario 7 is destructive: its file name sorts last, so nothing runs after it, and a drop guard unpauses the broker on a failure or a panic and waits for its health so that the logs are collected. It pauses and unpauses the container `kafka-tls`; it does not restart the broker, because the cold start of a TLS and SCRAM broker is unmeasured and could exceed the gateway's freshness bound (D12).

The timeline, with t0 the pause and W the window:

1. User A has an SSE, a WebSocket and a GraphQL stream open, and the stand-in writes E1, which all three deliver.
2. At t0 the harness pauses the broker. Every 500 ms until t0 + W it polls `GET /api/health` of the service (it must answer 500 with the event stream cause before t0 + W), reads `proofAgeMs` from `http://127.0.0.1:19090/internal/freshness` (it must stay below `FRESHNESS_HARD_BOUND`, 30 s), and serves one request with a valid token through the gateway (not 503). Each of the three streams must receive a keep-alive or ping inside the window.
3. At t0 + W the broker is unpaused. R is the time until `proofAgeMs` is below 1.5 s (deadline 20 s). The streams are watched until the unpause plus 6 s, and must still be open; the service's readiness must answer 204 within 60 s.
4. The stand-in writes E2 and E3: all three streams deliver them once each and in order, and a fourth client with the `Last-Event-ID` of E1 receives exactly E2 and E3.

W is `ORG_E2E_OUTAGE` seconds (default 10) and is accepted exactly from `EVENT_TAIL_STALE_AFTER + 3 s` to 15 s (9 s to 15 s with the 6 s of `compose.service.yml`); the file's `STREAM_KEEP_ALIVE` (2 s) must be at most W / 3 for the shortest W, because the keep-alive assertion depends on it. The unit tests read both values from the file, not from a literal.

Measured on one stack and one four-vCPU machine (the numbers are measurements, not guarantees): in the spike W of 10 s gave a peak proof age of 10.6 s, no fence and R of 0.34 to 0.49 s; W of 15 s gave 15.4 s, no fence and R of 0.52 s; the last full run measured W 10.2 s, R 0.4 s and a peak of 10.4 s against the bound of 30 s.

**An outage longer than the gateway's `FRESHNESS_HARD_BOUND` closes the streams through the gateway by design.** The spike's pause of 35 s fenced the gateway at exactly 30 s, and the clients saw EOF about 5 s after the unpause. The suite does not assert the opposite and never raises the bound: a scenario in which the gateway fenced itself (a 503 `iam_stale`, a close code 1013, an EOF inside the watch or a peak at or above the bound) fails with the component `gateway` and names W, R, the peak and the bound, and is not retried.

## How to add a scenario

1. **The feature.** Add `tests/e2e/org/features/<NN>_s<n>_<name>.feature` with a two-digit order prefix (a destructive scenario keeps the last name), tagged `@S<n> @org` (and `@destructive` when it pauses or removes something). Keep one component per step and prove every negative against a marker.
2. **The steps.** Add `tests/e2e/org/steps/s<n>.rs` and declare it in `steps/mod.rs`; its tests go in `steps/s<n>_tests.rs`, included by `org/harness.rs` with `#[path]`. Use the helpers of `steps/support.rs` (reads that stop at one deadline, the check that a stream stays silent) and the clients of `org/clients.rs`. A step that fails returns an error that names the component. A free-text observation goes through `World::report_note`.
3. **The producer.** Events come from the stand-in (`org/producer.rs`) with a registered type; a scenario that uses it is labelled `producer=stand-in` by the report.
4. **The tests of the harness.** Every bound is tested on both sides, every error branch is covered, every await sits inside a timeout, and a timer is tested on paused time (D26). They run with `make e2e-org-check`.
5. **A dependency on another repository.** Tag the scenario `@pending @dep_<ID>` (the register id with `-` written `_`) and add the entry to `tests/e2e/org/pending.toml` (`kind`, `repository`, `number`, `title`, `blocks`, `flip`, `proposal`). The runner never starts a pending scenario, and the report lists it with its flip text. When the dependency lands, remove the tags; the guard warns "dependency resolved, remove the tag" once it is merged or closed.
6. **The docs.** Add the row of the scenario to the table above.

The unit tests of the harness live under `tests/e2e/org/` as `*/tests.rs` or `*_tests.rs` files that `org/harness.rs` includes. A file that no `mod` or `#[path]` includes is reported by `make unused-dependencies` (cargo-shear) as unlinked, so every test file is linked from `harness.rs`.

## The pipeline (D17, D18, D25, D27)

[`.github/workflows/org-e2e.yml`](../.github/workflows/org-e2e.yml) has five jobs (the settings of each are in [`repository-settings-service.md`](repository-settings-service.md#org-e2eyml-org-e2e)):

| Job | Runs for | What |
| --- | --- | --- |
| `harness` | every action of a pull request, the label events included; the work is done only when the change touches a path that a harness test reads | `scripts/e2e-org.sh check`; always ends green or red, never skipped, so it can be a required check |
| `guard` | the nightly, a dispatch, and a pull request when the label `org-e2e` is added | decides `run` or `skip` and resolves the gateway commit once |
| `build-gateway` | when the guard says `run` | builds the pinned gateway commit and hands the image over as an artifact |
| `build-service` | when the guard says `run` | builds this checkout and hands the image over as an artifact |
| `suite` | when the guard says `run` | loads both images, runs `scripts/e2e-org.sh run` with `ORG_E2E_PREBUILT=1`, writes the summary and uploads `report.json`, `report.md` and the redacted `logs/` for 14 days (an allowlist: never the keystore, the CA material, the key pair, the SCRAM password or a token) |

A pull request starts `harness` and nothing else; a maintainer adds the label `org-e2e` to start the stack, and a later push does not rerun it (add the label again). The schedule is `17 2 * * *` (the lock leg, every night) and `47 3 * * 1` (the heads leg, Monday); `workflow_dispatch` takes `tags` (`ORG_E2E_TAGS`) and `pins` (`lock` or `heads`).

**The lock and heads legs (D27).** The lock leg runs the pinned versions of `images.lock`; the guard skips a nightly run when the last successful scheduled run had the same head commit, so it detects drift on this repository's side only. The heads leg resolves the `main` commit of the gateway once, builds exactly that commit and labels the run, so drift between repositories shows within a week. The `Guard` section of the report prints how far each pin lags its `main`.

**What is proved before the merge and what only after (D25).** Before the merge: the `harness` job, a local `make e2e-org` on a machine with Docker, and, when a maintainer adds the label, a run on a hosted runner. Only after the merge: the schedule trigger, the guard against a previous run, the dispatch inputs, the warm Actions cache of the default branch (the cache is written on `main` only, so a labelled pull request run is cold until `main` has written it) and the first heads leg. The cold gateway build on a hosted runner feeds back into the plan: above 35 minutes, a published gateway image (XR-5) becomes a prerequisite.

### What a maintainer sets up once

1. Add the repository secret `DOCKERHUB_TOKEN` (a read-only Docker Hub token) and the repository variable `DOCKERHUB_USERNAME`. The build jobs and `suite` log in with them when the secret exists; a fork has neither and pulls anonymously, which can meet Docker Hub's rate limit (the spike met a 429 on `postgres`). No mirror is used, because a mirror would change the digest references of the compose files.
2. Run the workflow once by hand with `workflow_dispatch` on `main`, to write the gateway and service build caches (`type=gha`, scopes `org-gateway` and `prod-image`) and to prove the inputs.
3. After the `harness` job has been green once, add it to the required status checks of the branch protection of `main`, as in [`repository-settings-service.md`](repository-settings-service.md). The other four jobs are not required: `suite` takes up to 45 minutes and the whole stack.

## Drift between the repositories

The suite found these differences and records each one; none is hidden:

- **Type names against the issue.** Issue #25 names `user.password_changed`; the pinned user-service writes `user.account.*` (seven types). The registry `event-types.yaml` lists the seven `user.account.*` types, with an empty history (`code` is a forbidden history parameter word), and the preflight compares the compose values of `EVENT_TYPES` and `HISTORY_EVENT_TYPES` with the registry on every run (D10).
- **The `crm.broadcast` payload.** The issue shows `{code: new_version}`; the registry schema requires `message` and allows only `message`, `title` and `level`. Scenario 1 writes the registered schema.
- **core-service's id format and event name.** core-service builds the event id as `customer_created_<hex>` and the event name `customer.created`; the contract wants a lowercase UUID and a registered type, and `crm.customer.created` is not registered because no producer exists (XR-4). The conformance kit holds the `prefix + hex` id as an invalid sample.
- **user-service's ids against the contract's.** user-service builds name-based UUID v5 ids (so a retried domain event keeps its id); [`producer-contract.md`](producer-contract.md) says version 7. The service accepts any UUID in the 36-character form, so nothing breaks, and the suite never compares the ids of the stand-in (v7) with those of user-service: a scenario that compares ids takes the id from the producer's event (XR-8).
- **The route file.** The production route file for notification-service does not exist in the gateway repository (gateway #17); the suite seeds the fixture `tests/e2e/org/routes/notification-service.json`, and the gateway of the pin does not check that the `userId` of a subscription is the caller's own (XR-2).
- **The unregistered types.** `crm.customer.*` is not registered, because core-service defines none yet.

## Pending scenarios and cross-repository dependencies

Constraint C1 of the plan: only notification-service is edited. Each item below is a missing piece in another repository. The register is `tests/e2e/org/pending.toml`; the proposed issue text of each is in `specs/25-org-e2e-suite/cross-repo-dependencies.md` (the anchor `#xr-<n>`). The plan files none of them (`number` is 0 for an unfiled entry). The dependent scenario or leg is pending in the report, never faked.

| Id | Repository | The missing piece | Blocks | The flip |
| --- | --- | --- | --- | --- |
| XR-1 | user-service | a GHCR image or a build recipe, and a seam that gives the gateway a confirmed user and a token without mail | S2, the real-producer leg | remove `@pending @dep_XR_1` (and `@dep_XR_3`) from the real-producer leg of scenario 2 and run `ORG_E2E_REAL_PRODUCERS=1 make e2e-org` |
| XR-2 | api-gateway-service | the owner check of `userId` and `projectId` on the subscription routes, and the production route file | S2 (the owner check) | remove `@pending @dep_XR_2` and switch the route fixture to the production file |
| XR-3 | user-service and api-gateway-service | one signing key pair shared by user-service and the gateway in a compose project | S2, the real-producer leg | remove `@dep_XR_3` together with XR-1 |
| XR-4 | core-service ([#396](https://github.com/VilnaCRM-Org/core-service/issues/396) and [#397](https://github.com/VilnaCRM-Org/core-service/issues/397)) | a Kafka publisher and `crm.customer.created` with an owner, a stable lowercase UUID id and a retried publish that reuses it; core-service's id is `customer_created_<hex>` and its event name `customer.created` today | S4 | implement `RealProducer` in `tests/e2e/org/steps/s4.rs` and remove `@pending @dep_XR_4`; notification-service then registers the type |
| XR-5 | api-gateway-service | a signed gateway image on GHCR with a digest (a saving and the fallback if a hosted runner's cold build exceeds 35 minutes) | the pin of the gateway image | change the `images.lock` entry from `source` to `image@sha256` and run the pin check |
| XR-6 | crm-infrastructure ([#61](https://github.com/VilnaCRM-Org/crm-infrastructure/issues/61)) | the gateway origin in the CRM page's `connect-src`, and a headless page check | S8 (the CSP half) | remove `@pending @dep_XR_6` from the CSP scenario |
| XR-7 | every producer repository | a runnable conformance producer that writes the samples of `producer-kit/` with the settings of the contract | the stand-in | replace the stand-in in the `real-producers` profile and drop the label |
| XR-8 | user-service and notification-service (the contract) | one rule for the envelope id, name-based UUID v5 or version 7 | the claim that the stand-in equals the real producer's envelopes | the contract and user-service name one rule; the preflight of the real leg checks it and the drift entry above is removed |
| PR-57 | notification-service | closing a revoked user's streams on the IAM session-revocation event (issue #24) | S6 | merged on 2026-12-07 (13d1570): scenario 6 runs with no tag to remove, and `IAM_EVENTS_ENABLED=false` is gone from `compose.service.yml`; the entry stays as the record of the flip |

The proposed text of XR-4 (`cross-repo-dependencies.md#xr-4`): land #396 and #397: publish `crm.customer.created` to Kafka with an owner, a lowercase UUID id that is stable per domain event (today `customer_created_<hex>`), an event name that the producer contract accepts (today `customer.created`), and a retried publish that reuses the id; notification-service then registers the type.

### The real leg of scenario 2

The profile `real-producers` (`compose.real-producers.yml`) defines user-service (the application and the workers from `ORG_E2E_USER_SERVICE_IMAGE` and `ORG_E2E_USER_SERVICE_WORKERS_IMAGE`, built by the caller from the pinned commit), its MongoDB and Redis, `ACCOUNT_NOTIFICATIONS_ENABLED=true` and the `KAFKA_*` settings of the org broker with its own SCRAM user `user-service`. Three conditions turn the real leg on:

1. an image or a recipe for user-service and its workers (XR-1);
2. a seam that gives the gateway a confirmed user and a token for it (XR-1);
3. a signing key pair shared between IAM and user-service (XR-3).

Before the profile is enabled, give MongoDB its own password (it reuses the SCRAM password today) from `scripts/e2e-org-credentials.sh init`, add that password to the redactor, and try `cap_drop: [ALL]` with `cap_add: [CHOWN, SETUID, SETGID]` on MongoDB and Redis (their entry scripts need those three; MongoDB may also need `DAC_OVERRIDE`). Then remove the three tags `@pending`, `@dep_XR_1` and `@dep_XR_3` from the real-producer leg of scenario 2, run `ORG_E2E_REAL_PRODUCERS=1 make e2e-org`, and read the `Pending` section of the report: it confirms the flip when the leg no longer appears there. The profile was not started in the run that wrote this page (user-service publishes no image and the run had no machine with the memory for MongoDB, Redis and a PHP service beside the stack), so the user-service environment beyond the Kafka, MongoDB and Redis variables is unproved, and user-service has no setting for a CA file, so the TLS trust of its Kafka client is an open point of XR-1 (the directory of the run's CA is mounted for it). Mind the drift above: user-service's ids are UUID v5 (XR-8), so a scenario takes the id from the producer's event.
