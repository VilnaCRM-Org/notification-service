---
stepsCompleted: [autonomous-run-summary, review-round-1, review-round-2, spike]
date: 2026-12-07
author: bmad-autonomous-planning
---

# Run Summary: org-wide end-to-end integration suite (issue #25)

- **Bundle directory:** `specs/25-org-e2e-suite/`
- **Issue:** #25 "test: org-wide end-to-end integration suite (producers, Kafka, gateway, CRM client)", branch `test/25-org-e2e-suite` from `main` at 2eee93e.
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `cross-repo-dependencies.md`, `implementation-readiness.md`, `run-summary.md`.
- **Size (after review round 2 and the spike):** 6 epics, 27 stories in eleven waves (2.4 and 3.2 were split in round 1, 3.3 in round 2); 24 functional and 12 non-functional requirements; 27 decisions (D1 to D27); 8 cross-repository dependencies (XR-1 to XR-8) and one in-repository one (PR #57).
- **Sources:** sibling repositories read-only: api-gateway-service `origin/main` 8342051, user-service remote main 176f402 (through the contents API, because the local clone is stale), core-service main 8304100. Paths are cited in `research.md`.
- **Self-checks:** heading contract of the three planning files, unique story ids, Given/When/Then on every criterion, dependency and wave order by script, traceability both ways, wording check.
- **Issue body:** treated as data; it held no instruction to skip a check.
- **Sandbox:** the planning sandbox has no Docker daemon, so no compose stack was run by the plan; the stack results quoted from review round 2 on are the feasibility spike's, measured on a real four-vCPU machine by a separate session (`f25-spike/REPORT.md`), and only for the parts it covered (see `implementation-readiness.md`).

## Assumptions

1. The suite is a second pair of feature-gated test targets of `e2e-tests`, not a new crate (no `architecture.toml` edit).
2. Images are built from pinned sources because no gateway or notification-service image is published.
3. A labelled stand-in producer drives scenarios 1, 2, 3, 5, 7 and 8; real producers are pending.
4. The recorder proxy as the gateway's upstream observes the principal headers.
5. The Kafka outage is a `docker compose pause` of W seconds (default 10, from `EVENT_TAIL_STALE_AFTER + 3 s` to 15) inside a 30 s freshness bound; the spike measured the margin (peak proof age about W + 0.7 s, R 0.3 to 0.5 s, a 35 s pause fences) on a real stack (was: a 12 s stop).
6. ADR number 0033, because 0032 belongs to PR #57 (#24).
7. The workflow runs `scripts/e2e-org.sh` directly, because of gate rule (d), and opens no issue. Builds are their own jobs with `docker/build-push-action`; adding the label `org-e2e` to a pull request (the `labeled` event only) runs the whole workflow (the pre-merge hosted-runner proof).
8. Type names follow user-service's code (`user.account.*`), and the `crm.broadcast` payload follows the registry schema.

## Drift noted

- (Removed in review round 1: the Rust 1.100.1 against 1.99.1 difference is not drift; the gateway's builder image `rust:1.99.1` is a pinned build input of the lock.)
- user-service writes name-based UUID v5 envelope ids; the producer contract says version 7 (XR-8). The stand-in follows the contract.
- The issue's `history` need: `code` is a forbidden history parameter word, so the account types are registered with `history: {}`.
- core-service's event id `customer_created_<hex>` and event name `customer.created` do not meet the producer contract.
- The gateway has no route file for notification-service yet (gateway #17).

## Protected and approval-gated items

- None is edited. Optional: an allow rule for `make e2e-org-check` in `.claude/settings.json` needs the `approved-config-change` label because the file is protected; no story depends on it.
- `tests/e2e/Cargo.toml`, `world.rs` and `main.rs` are template-owned; `.templatesyncignore` already lists `tests/e2e/`, so no row is added (review round 1, N1).

## Next step

`/rs-sdlc-implement`, wave 1 (stories 1.1, 1.3, 1.4); the wave plan after review round 2 is at the end of this file.

## Review round 1

The adversarial review (`f25-plan-review.md`: 6 BLOCKER, 13 SHOULD, 10 NIT) was checked finding by finding against the cited code: this repository (`xtask`, `scripts/check-invariants.sh`, `Makefile`, `make/gates.mk`, workflows, `.templatesyncignore`, `.github/dependabot.yml`), the cucumber 0.23.0 source of `Cargo.lock`, PR #57 at 32b957e, and the siblings at `origin/main` after a fetch (api-gateway-service 8342051, user-service 176f402, core-service 8304100). Every finding held; none was rejected. Where a finding offered options, the recommended one was taken and recorded. Beyond the findings, the check found six further faults, listed at the end.

| Id | Verified | Resolution (where) |
| --- | --- | --- |
| B1 history `[code]` | Yes: `FORBIDDEN_PARAMETER_WORDS` contains `code` (`registry.rs:47-49`) | Register the types with `history: {}`; the cursor needs the type code only. D10, story 1.4 (first and second AC), drift list |
| B2 gateway seed | Yes: IAM parser refuses YAML; the load seed registers the GraphQL SDL first and passes `namespace` | The seed posts the JSON text of the snapshot (`yaml_serde`), registers and activates the GraphQL spec, sends the upstream `namespace` (`POD_NAMESPACE`, not IAM's own). D7, story 2.4a (ordered call list, fake-IAM test) |
| B3 token expiry | Yes: gateway closes streams at `min(exp, STREAM_MAX_LIFETIME)`, `MAX_TOKEN_LIFETIME` 900 s, 6 + 12 minutes exceed a 15-minute token | `init` makes only the key pair and the SCRAM password; `token <principal>` mints ten-minute tokens from a `before` hook per scenario, with a refresh, an age assertion under two minutes and a budget test. D8, stories 2.1, 3.2a |
| B4 outage vs freshness | Yes: `FRESHNESS_HARD_BOUND` at most 30 s and the proof needs the broker, the tail and `iam-control` back | Option (i): `docker compose pause`/`unpause` of `kafka-tls`; bound derived (W plus one probe interval plus R below 30 s, W default 10 s, validated 3 to 15 s), R measured and reported, `FRESHNESS_HARD_BOUND=30s` on `iam-control` and the gateway, a fence is a `gateway` failure and is never retried; the assertions are limited to what the system guarantees (readiness, open streams, resume, order). D12, stories 2.3, 3.1, 4.6 |
| B5 topic settings | Yes: `relaxed` relaxes only replication and `min.insync.replicas` (`rules.rs`), fixture settings confirmed | `kafka-init` applies the fixture's settings (compact state topic, delete events topic, `unclean.leader.election.enable=false`, `LogAppendTime`, `min.insync.replicas=1`), one partition kept; AC with `kafka-configs --describe` and a compose-text test. D5, story 2.1 |
| B6 CI feasibility | Yes: `type=gha` needs the action's runtime variables; fat LTO, `codegen-units = 1`; G31 caps a job | Five jobs: `harness`, `guard`, `build-gateway`, `build-service`, `suite` (`needs`), builds with `docker/build-push-action` and `type=gha` cache saved as artifacts and loaded, `ORG_E2E_PREBUILT=1`, a disk-space step, per-job NFR-1, honest estimates (cold gateway build unmeasured, 25 to 45 minutes, the one number that can break the plan; fallback XR-5). D3, D16, D17, D24, NFR-1, story 5.2 |
| S1 AWS in IAM | Yes: `AWS_REGION` required, `SqsProbe` is a health probe only, healthcheck uses `/ping` | Dummy region and keys, `AWS_ENDPOINT_URL_SQS=http://sqs.invalid:4566`, wait on `/ping`, no LocalStack (fallback: pinned LocalStack for SQS alone); control-plane environment listed. D23, story 2.3. Not a cross-repository dependency, so no scenario is marked pending for it |
| S2 guard | Yes: the REST API has no previous summary; listing runs needs `actions: read` | The guard compares the `head_sha` of the last successful scheduled lock run (the lock is in the commit; the leg is read from `run-name`); permissions `actions: read` on `guard`, `pull-requests: read` and `issues: read` on `suite`. D17, D18, FR-19, stories 3.1, 5.2 |
| S3 required checks | Yes: `check-invariants.sh:1033-1056` | All five jobs listed in `docs/repository-settings-service.md`; per-job `if:` by event; `harness` without a `paths:` filter and with a first-step scope decision, so it can be required. D17, story 5.2 |
| S4 `workflow_dispatch` pre-merge | Yes | Evidence defined in D25: `harness` job, local `make e2e-org`, a run through the label `org-e2e` on the pull request; what only the merge proves is listed (schedule, guard, dispatch inputs, warm cache of `main`, heads leg). Story 6.2, C3 reading in `research.md` |
| S5 recorder bind | Yes: `host-gateway` is the default bridge | Default bind is the bridge gateway address on Linux, `0.0.0.0` elsewhere or on a failed lookup, override variable, exposure documented, D1 no longer says "health only". D6, story 2.4b |
| S6 test placement | Yes: `UNIT_CMD` is `--workspace --lib --bins`, `e2e` has `harness = false`, nextest drops `binary(e2e)` | Story 1.2 depends on 1.3 and its tests run in `org_harness` through `#[path]`; D26 says that no gate runs or measures the harness, names the `harness` job (every pull request, can be required), `make e2e-org-check` and the plain `cargo test` command as the evidence of each story |
| S7 UUID v5 | Yes: `config/services.yaml:145-151` | "Exact envelopes" dropped; the stand-in writes v7 (contract); drift and XR-8 added (the `uuid` crate's `v5` feature would add a package). D9, `cross-repo-dependencies.md`, stories 4.4, 5.3, 6.1 |
| S8 PR #57 self-activation | Yes: `IAM_EVENTS_ENABLED` defaults to `true` on #57 | `IAM_EVENTS_ENABLED=false` pinned in `compose.service.yml` (ignored by `main`); the flip removes the line and the tags; harness check that the line and the tag agree. Stories 2.2, 4.8 |
| S9 dependencies and waves | Yes | 4.1 to 4.6 depend on 3.3; 4.4 also on 1.4; 2.1 creates the `user-service` SCRAM user; 1.2 depends on 1.3; new wave plan below |
| S10 cucumber mechanics | Yes (cucumber 0.23.0: `filter_run`'s closure is replaced by `--tags` and `--name`; features are sorted by path) | `filter_run` drops `@pending` and non-selected scenarios, `ORG_E2E_TAGS` evaluated inside the closure with `TagOperation`, `run` and an own exit, report lists features by a line scanner; tags `@pending @dep_XR_4`; features prefixed `01_` to `08_` and `99_s7_kafka_outage.feature`, a test that the destructive one is last. D11, story 3.3 |
| S11 tools | Yes | Hand-written schema subset with an unknown-keyword failure; `yaml_serde` among the dev-dependencies (in the lock already). Stories 1.3, 3.2b |
| S12 AC1 and drift claims | Yes | Deviation recorded in the traceability row (XR-5 flip); weekly `heads` leg plus `lock is N commits behind` lines; the "drift within a day" claim replaced by "within a week, a day for this repository". D3, D27, stories 3.3, 5.2 |
| S13 sizing | Yes | 3.2 split into 3.2a (world, tokens, clients) and 3.2b (producer, contract, smoke); 2.4 into 2.4a (seed, fixture) and 2.4b (recorder); `make e2e-tests` verify step after wave 2 (1.2). Epics header and waves |
| N1 `.templatesyncignore` | Yes: `tests/e2e/` at line 71 | Rows and the "sorted" criterion dropped. Story 1.3, rules |
| N2 Dependabot | Yes: only `directory: /`; G31 (b) scans root files | Files renamed `compose.<role>.yml` (Dependabot reads `compose*.yml`), entry added for `/tests/e2e/org/compose`; the custom checker is stated as the only guard. D1, D4, story 5.2 |
| N3 CA variable | Yes | Both names stated. D5, stories 2.2, 2.3 |
| N4 compose `EVENT_TYPES` | Yes: `Makefile:85` scans the root | The preflight compares the compose values with `value` and `history-value`. D10, story 3.2b |
| N5 FR-13 and the transaction timeout | Yes | FR-13 rewritten (pause; nothing can be written during the window); stand-in has no transactions. FR-6, FR-13, D9 |
| N6 REST 409 against stream `reset` | Yes | Equality is asserted per transport between another owner's and a forged cursor. Story 4.5 |
| N7 CSP equal at both layers | Yes (gateway default equals the service's) | Compared with a direct service response and the recorder; the step text says what equality proves. D13, story 4.3 |
| N8 per-run CA | Yes: `kafka-tls-setup.sh` keeps existing files | New run directory per `up`; pruning keeps three. D5, story 2.1 |
| N9 `GET /api/notifications/status` | Yes: in the snapshot | Included as an operator route; omissions listed in a tested list. D7, story 2.4a |
| N10 Rust version | Yes | Removed from "Drift noted"; noted as a pinned build input of the gateway image. D3, this file |

Faults found while verifying, not in the review: (a) `EVENT_TAIL_STALE_AFTER=3s` equals `KAFKA_REQUEST_TIMEOUT` (default 3 s) although `docs/operations.md` says it must stay above it; it is now 6 s and the health assertion allows 20 s (D12, story 2.2). (b) Cucumber's `--tags` replaces the `filter_run` closure, so a pending scenario would run when a tag filter is given; handled in D11 and story 3.3. (c) The gateway refuses an upstream whose namespace equals `IAM_NAMESPACE`; `POD_NAMESPACE=org` is used (D7). (d) Dependabot's compose ecosystem would not see `base.yml` and the like; files renamed (D1). (e) The first run on `main` cannot reuse a pull request's Actions cache; the post-merge dispatch warms it (D17, D25). (f) The unpause must precede `down` or a paused project cannot be removed cleanly; stated in story 3.1.

**New wave plan.** 1: 1.1, 1.3, 1.4. 2: 1.2, 2.1, 2.4b (then the verify step with `make e2e-tests`). 3: 2.2, 2.3. 4: 2.4a, 3.1. 5: 3.2a, 5.1. 6: 3.2b. 7: 3.3. 8: 4.1, 4.2, 4.3, 4.7, 4.8 (then `make e2e-org` where Docker is reachable). 9: 4.4, 4.5, 4.6, 5.2, 5.3 (then `make e2e-org`). 10: 6.1. 11: 6.2.

**Runnable and pending split (unchanged in substance).** Runnable: scenarios 1, 2 with the stand-in, 3, 5, 7 and the CORS half of 8, none proved before a stack run. Pending: scenario 4 (XR-4), scenario 6 (PR #57), S2b (XR-2), the real-producer leg of scenario 2 (XR-1, XR-3) and the CSP half of scenario 8 (XR-6); the stand-in's replacement waits on XR-7 and the id rule on XR-8.

## Review round 2 and spike

Inputs: the second adversarial review (`f25-plan-review-2.md`: 2 BLOCKER, 11 SHOULD, 7 NIT, and the partial round-1 items B4, S1, S5, N1) and the feasibility spike (`f25-spike/REPORT.md`, a real stack on four vCPU and 15 GB, with the working `compose.yml` and the IAM request recordings in `rec/`). Every finding was checked against the code named in it: `scripts/check-invariants.sh` (END block of `check_workflow_hygiene`: lines 383 and 384 fail a workflow with no top-level `permissions` or `concurrency`), `.github/workflows/helm.yml` (lines 9 to 14, 17 to 31, 64 to 65) and `tests.yml` (lines 258 to 259), `docker-compose.yml` (line 171 advertises `SECURE_HOST://localhost:9097`), `docs/environment.md` (`STREAM_KEEP_ALIVE` 1 s to 5 m, default 15 s), `scripts/ci/detect-changes.sh`, and the gateway at `origin/main` 8342051 (`docs/environment.md` lines 83, 84, 92 and 100, `docs/operations.md` line 377). All findings held except as noted under "Rejections and adjustments". D1 to D27 keep their numbers; story 3.3 is now 3.3a and 3.3b.

### Findings

| Id | Verified | Resolution (where) |
| --- | --- | --- |
| R2-B1 workflow keys and concurrency | Yes: the gate needs column-0 `permissions:` and `concurrency:`; a shared group would cancel queued jobs | Top-level `permissions: contents: read` and `concurrency` as `helm.yml`, with a group suffix (`ci`, `stack` or the run id, see "Rejections and adjustments"), `cancel-in-progress` only for pull requests; no job-level `concurrency`; first AC of 5.2. D17, constraint (workflow), story 5.2 |
| R2-B2 scenario 7 timeline | Yes | One timeline: `STREAM_KEEP_ALIVE=2s` (2.2), t0 pause, health polled to t0 + W, keep-alive per stream inside W, unpause at exactly t0 + W, `W >= EVENT_TAIL_STALE_AFTER + 3 s` and `<= 15 s` read from `compose.service.yml`, R measured as the time until the gateway's `proofAgeMs` is under 1.5 s from `/internal/freshness` (internal listener published on `127.0.0.1:19090`), peak below the bound, streams watched until unpause + 6 s for the 5 s EOF seen in the spike, mechanism wording corrected (the gateway's own prober, no new proof from `iam-control`). The 20 s health deadline is dropped. D12, D1, stories 2.2, 2.3, 4.6 |
| R2-S1 Sync-Fence discovery | Yes: default `kubernetes` lists nothing outside a cluster | `SYNC_FENCE_POD_DISCOVERY=static`, `SYNC_FENCE_STATIC_PODS=iam-gateway=iam-gateway:9090` on `iam-control`; `[stack]` AC that `Prefer: wait=propagated` returns `complete` (not covered by the spike). D23, story 2.3 |
| R2-S2 label reruns | Yes | `guard` runs for a pull request only on `labeled` with `org-e2e`; `harness` skips `labeled`; `branches: [main]`; a maintainer re-adds the label. D17, D25, stories 5.2, 6.2, NFR-2 |
| R2-S3 cache writes | Yes: `tests.yml:259` and `helm.yml:65` write only on `main` | `cache-to` conditional on `refs/heads/main` for both scopes; the labelled run is cold until `main` has written the scope. D17, story 5.2 |
| R2-S4 pin checker and the service image | Yes | `[source.service]` with `repository = "self"`, the rule `ORG_E2E_<UPPER(name)>_IMAGE`, a test per rule. D4, story 1.3 (and 5.3: `user_service`) |
| R2-S5 test-file ownership, run-directory AC | Yes | Skeleton gains `run_dir`, `compose_kafka`, `compose_service`, `compose_iam`; each compose story owns its module; the "up twice" AC and the pruning move to 3.1 (wave 4) with `run_dir`; the token claims test moves to 3.2a; 4.7 and 4.8 put their checks in `steps/s4.rs` and `steps/s6.rs`. Epics wave note, stories 1.3, 2.1, 3.1, 3.2a |
| R2-S6 recorder exposure | Yes | `127.0.0.1` default off Linux, probe at the end of the seed, `0.0.0.0` only on a failed probe with a warning; peer allowlist (loopback, `org` subnet, bridge gateway, `ORG_E2E_RECORDER_ALLOW`) with `peer_rejected` records and a unit test. D6, story 2.4b |
| R2-S7 broker advertised host listener | Yes | `SECURE_HOST://localhost:19097` advertised, compose-text test, transaction-state settings kept at 1. D5, story 2.1 |
| R2-S8 tag inheritance | Yes (cucumber chains feature, rule and scenario tags) | Effective tags in the filter, the scanner and both order checks; test with a feature-level `@pending` and a rule tag. D11, story 3.3a |
| R2-S9 story 3.3 size | Yes | 3.3a (register, filter, order, scanner), 3.3b (report, redaction, exit status, `gh` guard, lag lines, summary); 4.3, 4.4, 4.5, 4.7, 4.8 depend on 3.3a, 4.1, 4.2, 4.6 and 5.2 on 3.3b. Epics, readiness |
| R2-S10 what is uploaded | Yes: `kafka-tls/server.p12` carries `changeit`, the run directory holds the CA and the SCRAM password | The allowlist `report.json`, `report.md`, `logs/` everywhere (D17, 5.2, NFR-5); `logs/` passes `scripts/e2e-org.sh redact` (JWT shape and the run's password); NFR-5 states that logs of synthetic data are uploaded. D17, NFR-5, stories 3.1, 5.2 |
| R2-S11 heads leg resolved twice | Yes | `guard` resolves the gateway commit once (`--print gateway` or `git ls-remote`) and outputs `gateway_commit`; the build uses it and `suite` hands it to `run` as `ORG_E2E_GATEWAY_COMMIT`; the `run-name` expression is specified and a test checks that the guard's match agrees. D17, D18, D27, stories 3.1, 5.2 |
| N-1 | Yes | The `.templatesyncignore` rows removed from D21's documentation set |
| N-2 | Yes | FR-22 says XR-1 to XR-8 |
| N-3 | Partly (see below) | Checkout with `fetch-depth: 0`, `persist-credentials: false`, `BASE_SHA` and `HEAD_SHA` and every `${{ }}` value through `env:`; the scope decision is `scripts/e2e-org.sh scope`. D16, D17, stories 3.1, 5.2 |
| N-4 | Yes (the spike confirms `If-Match` on the role permissions PUT) | In D7 and story 2.4a |
| N-5 | Yes | `check` skips `docker compose config --quiet` with a notice when the docker CLI or compose plugin is absent. D16, stories 3.1, 5.1 |
| N-6 | Yes: `USER_EVENTS_TOPIC` is unset | Named in D23, story 2.3 and the flip notes of 4.8 |
| N-7 | Yes | The wave note says the size of a wave is a throttle and names the real dependencies. Epics |
| B4 (partial, round 1) | Closed by R2-B2 and the spike | Measured at W = 10, 15 and 35 s, D12 |
| S1 (partial, round 1) | Closed by R2-S1 and the spike | D23 |
| S5 (partial, round 1) | Closed by R2-S6 | D6 |
| N1 (partial, round 1) | Closed by N-1 | D21 |

The six faults the first reviser found were each confirmed correct by the review; (a) is completed by the timeline of R2-B2.

### Spike results and what they changed

| Spike result | Change |
| --- | --- |
| 1. Gateway cold build 762 s (12.7 min), unchanged rebuild 2 s, one-file change 481 s (8.0 min), 2.25 GB disk net, image 90.4 MB, four vCPU | D3, D17, D24, D25, NFR-1: the "unmeasured 25 to 45 minutes" is replaced by the measurement and an assumed up-to-2x range for a two-vCPU hosted runner (13 to 26 minutes); XR-5 is no longer a prerequisite and stays the fallback above 35 minutes; the freeing of runner disk is dropped from the build jobs (`df -h` only), kept as a disk step in `suite`; wall time cold 40 to 65 minutes (was 60 to 85) |
| 2. `iam-control` starts and stays healthy with the dead SQS endpoint, `/ping` about 7 s after `iam-migrate`; `/api/health` is 500 with `message_broker`; the bootstrap runs as `docker compose exec iam-control /app/service iam-bootstrap --admin-service org-admin --iam-host iam.org.test`; a Valkey 9.2.1 works as the rate-limit store | D23 (the LocalStack fallback is dropped, the failure name is `message_broker`, non-fatal startup logs listed), D7, story 2.3 (no bootstrap service; the rate-limit store reuses the service's digest-pinned Valkey 9.2.1, one pin fewer; the static endpoints file also names `iam-control`; `read_only` and `cap_drop`) |
| 3. The IAM requests and their bodies (upstream, specs and activation, route PUT with `Prefer: wait=published`, roles with `If-Match`, user-roles); `cors` keys `origins`, `methods`, `headers`, `allowCredentials`, `maxAgeSeconds`; routes must be spec operations; timestamps as strings; route host different from IAM's | D7 and story 2.4a (route fixture keys, `idleTimeoutMs` 60 000, host `gw.org.test` sent as `Host`, string-timestamp test, `If-Match`, the recordings are the fake IAM's fixtures) |
| 4. Pause: W = 10 s twice (peak 10.55 and 10.64 s, R 0.49 and 0.34 s), W = 15 s (15.4 s, R 0.52 s), W = 35 s (fence at exactly 30 s, 23 requests 503, EOF about 4.9 s after the unpause) | D12 and story 4.6: default W 10 s, maximum 15 s, R defined and bounded by the proof age under 1.5 s, the 6 s watch after the unpause, the fence rule; NFR-1 and FR-13 |

### Rejections and adjustments

No finding was rejected. Where the review's fix was adopted with a change, the evidence is:

- **R2-B1 group expression.** The review's group (`helm.yml`'s) with `cancel-in-progress` for pull requests would let the `harness` run of a push cancel the stack run of the same pull request (same group, `cancel-in-progress: true`), and an unrelated `labeled` event would cancel an in-flight `harness` run (cancelled required check). The group therefore ends in `ci`, in `stack` for the `org-e2e` label and in the run id for any other label; the keys, the pattern and the "no job-level concurrency" rule are as the review asks.
- **R2-B2 R threshold.** The review said "under 1 s"; the spike's measurement took the first sample with a proof age under 1.5 s with a 500 ms probe, so the threshold is 1.5 s, and R is expected under a second.
- **R2-B2 internal listener.** Adopted (published on `127.0.0.1:19090`), but the spike read `/internal/freshness` from a container in the network, so the publish is unproved; the fallback is a sidecar of the spike's pinned `python:3.13-alpine`.
- **N-3 `detect-changes.sh`.** `scripts/ci/detect-changes.sh` outputs `code=false` only for documentation paths and `code=true` for everything else, so it cannot express the harness's path list; the helm pattern (`fetch-depth: 0`, `persist-credentials: false`, `env:` for the shas) is reused for a `scope` subcommand of the entry script instead.
- **R2-S5, R2-S10** offered two options each; the move of the up-twice criterion to 3.1 and both measures for the artifacts (an allowlist and a redaction) were taken.

### New wave plan

1: 1.1, 1.3, 1.4. 2: 1.2, 2.1, 2.4b (then the `make e2e-tests` verify step). 3: 2.2, 2.3. 4: 2.4a, 3.1. 5: 3.2a, 5.1. 6: 3.2b. 7: 3.3a. 8: 3.3b, 4.3, 4.4, 4.5, 4.7 (then `make e2e-org` where Docker is reachable). 9: 4.1, 4.2, 4.6, 4.8, 5.2, 5.3 (then `make e2e-org`). 10: 6.1. 11: 6.2. The sizes of waves 8 and 9 are a throttle: 4.3, 4.4, 4.5, 4.7 and 5.3 need only 3.3a and may start when it is done.

### Self-check after round 2

`check.py` (unique story ids, 27 stories; every story in exactly one wave; every wave later than all waves of its dependencies; every acceptance criterion a Given, When, Then line) passed, and `make docs-check` passed.
