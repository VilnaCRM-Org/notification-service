---
stepsCompleted: [autonomous-implementation-readiness, review-round-1]
inputDocuments:
  - specs/25-org-e2e-suite/research.md
  - specs/25-org-e2e-suite/product-brief.md
  - specs/25-org-e2e-suite/prd.md
  - specs/25-org-e2e-suite/architecture.md
  - specs/25-org-e2e-suite/epics.md
  - specs/25-org-e2e-suite/cross-repo-dependencies.md
date: 2026-12-07
author: bmad-autonomous-planning (implementation-readiness stage, re-run after review round 1)
---

# Implementation Readiness: org-wide end-to-end integration suite (issue #25)

Verdict: ready to implement, conditional. The static layers (waves 1 to 7, and the scenario stories as far as unit tests and fakes go) are ready and each of their criteria is checkable without Docker. The stack layers are not proved by this plan and cannot be before the first stack run; four assumptions are known to be unverified and each has a stated fallback (see "Risks accepted"). The first plan said "ready" without these conditions; review round 1 found six blockers, all resolved in the documents, none yet observed on a stack.

## Cross-check findings

All findings are closed in the documents. Each names the artifact it implicated.

1. **Issue to PRD** (`prd.md`). Every bullet of the issue (compose suite, Kafka TLS and SCRAM, gateway with static discovery, producers, headless clients, scenarios 1 to 8, AC1 to AC3, constraints) has a row in the traceability table. AC1's "pinned image digests" is a recorded deviation (first-party components are pinned by source commit, XR-5 is the flip).
2. **PRD to stories** (`epics.md`). FR-1 by 2.1, 2.2, 2.3 and 3.1; FR-2 by 1.3; FR-3 by 2.4a; FR-4 by 2.1 and 3.2a; FR-5 by 1.2 and 3.2a; FR-6 by 2.1 and 3.2b; FR-7 by 1.4 and 4.1; FR-8 by 4.4; FR-9 by 2.4b and 4.2; FR-10 by 4.7; FR-11 by 4.5; FR-12 by 4.8; FR-13 by 4.6; FR-14 by 4.3; FR-15 and FR-16 by 3.3; FR-17 by 3.2b and 4.4; FR-18 by 3.1 and 5.1; FR-19 and FR-20 by 5.2; FR-21 by 6.1; FR-22 by 3.3, 5.3 and 6.1; FR-23 by 3.2a and 3.3; FR-24 by 1.1 and 1.3. NFR-1 by 3.1, 5.2 and 6.2; NFR-2 by 5.2; NFR-3 by 3.2a; NFR-4 and NFR-11 by 3.3; NFR-5 by 2.1, 2.4a and 3.3; NFR-6 and NFR-7 by the rules for every story; NFR-8 by 2.1 to 2.3; NFR-9 by 2.1 and 3.1; NFR-10 by 1.3 and 6.1; NFR-12 by 6.2.
3. **Architecture to stories** (`architecture.md`). D1 by 2.1 to 2.3; D2 and D4 by 1.3 and 5.2; D3 and D24 by 2.3, 3.1 and 5.2; D5 and D8 by 2.1 and 3.2a; D6 by 2.4b; D7 by 2.4a; D9 by 3.2b and 5.3; D10 by 1.4 and 3.2b; D11 and D15 by 3.3; D12 by 4.6; D13 by 4.3; D14 and D19 by 3.2a; D16 by 3.1 and 5.1; D17 by 5.2; D18 by 3.1 and 5.2; D20 by 6.1; D21 by 1.1; D22 and D25 by 6.2; D23 by 2.3; D26 by the rules for every story and 5.2; D27 by 3.3 and 5.2.
4. **Dependency order** (`epics.md`). Checked by script after the revision: all 26 story ids are unique, every story sits in a later wave than each story it depends on, and the wave table lists every story once. Closed.
5. **Acceptance criteria** (`epics.md`). Every acceptance criterion of every story is a Given, When, Then line (checked by script). Closed.
6. **Workflow gate** (`architecture.md` D17). The workflow calls `scripts/e2e-org.sh`, not a make target, because `scripts/check-invariants.sh` rule (d) lets a workflow run only gate or CI-only targets; the workflow has a `pull_request` trigger, so all five jobs are listed in `docs/repository-settings-service.md`; permissions are `contents: read` plus read scopes only, concurrency is declared, every timeout is at most 45 minutes, actions are pinned by SHA, no job writes. Closed.
7. **Protected files** (`architecture.md`). None changes. The second test targets live in the existing crate `e2e-tests` behind a feature, so `architecture.toml`, `deny.toml`, `.config/nextest.toml` and `clippy.toml` stay; `.github/dependabot.yml` is not protected (checked against `protected-config.toml`). The one optional gated item is an allow rule for `make e2e-org-check` in `.claude/settings.json`; no story depends on it.
8. **Pending is not faked** (`prd.md` FR-15, NFR-4, `epics.md` 3.3, 4.7, 4.8). Scenarios 4 and 6, the real-producer leg of scenario 2, S2b and the CSP half of scenario 8 are tagged `@pending @dep_<id>` with a register entry, a flip and a proposal; the runner's filter drops them before they start, the report lists them as pending, and the harness check ties the configuration of scenario 6 to its tag.
9. **Payload and type drift** (`research.md`, `epics.md` 1.4). The issue's `{code: new_version}` and `user.password_changed` differ from the registry schema and from user-service's `user.account.*`; the registered history is `{}` because `code` is a forbidden history parameter; user-service's UUID v5 ids differ from the contract's v7 (XR-8). Each is recorded.
10. **Sandbox honesty** (`architecture.md` D22, D25, `prd.md` NFR-12). The sandbox has no Docker daemon; stories mark each criterion `[stack]` when only a run proves it, and story 6.2 separates the evidence before the merge (local run, labelled pull-request run) from what only the merge proves.
11. **Gate reachability of the harness tests** (`architecture.md` D26). No repository gate runs `org_harness`; the plan says so, names the job and commands that do, and does not claim coverage or mutation for it.

## Risks accepted

- **Unmeasured cold gateway build (D17, D25).** Fat LTO with one codegen unit over 13 crates, 25 to 45 minutes estimated against a 45-minute job cap. A job cut off saves no cache. The labelled pull-request run measures it before the merge; above 40 minutes the plan stops and XR-5 (a published gateway image) becomes a prerequisite of a nightly.
- **Pause bound (D12).** The outage is shorter than the freshness bound by a margin derived from the gateway's documentation, not measured; the first run measures R, and a fence is reported as a `gateway` failure, never retried.
- **IAM with a dead SQS endpoint (D23).** From the source, the SQS client is used by one health probe only; that `iam-control` starts and serves with it is proved by the first run. Fallback: a pinned LocalStack for SQS alone.
- **IAM's formats (D7).** The seed follows the gateway's own load seed and the documented JSON-only OpenAPI parser; the exact request bodies are proved by the first run against the real IAM.
- The first stack run happens only after implementation; the compose files may need a repair round. Story 6.2 is built for that.
- Pinned first-party sources (gateway, user-service) can drift from their main; the weekly heads leg and the lag lines of the lock leg catch it (D27), the daily lock leg only detects drift on this repository's side.
- A stand-in producer proves the service and the gateway, not the real producers; this is labelled in every report.

## Result

The bundle is ready for `/rs-sdlc-implement` on wave 1 (stories 1.1, 1.3, 1.4), with the conditions above. No claim about the stack is made or implied until story 6.2 names a run that observed it.
