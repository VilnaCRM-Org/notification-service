---
stepsCompleted: [autonomous-implementation-readiness]
inputDocuments:
  - specs/25-org-e2e-suite/research.md
  - specs/25-org-e2e-suite/product-brief.md
  - specs/25-org-e2e-suite/prd.md
  - specs/25-org-e2e-suite/architecture.md
  - specs/25-org-e2e-suite/epics.md
  - specs/25-org-e2e-suite/cross-repo-dependencies.md
date: 2026-12-07
author: bmad-autonomous-planning (implementation-readiness stage, plan iteration 1)
---

# Implementation Readiness: org-wide end-to-end integration suite (issue #25)

Verdict: ready

## Cross-check findings

All findings are closed. Each names the artifact it implicated.

1. **Issue to PRD** (`prd.md`). Every bullet of the issue (compose suite, Kafka TLS and SCRAM, gateway with static discovery, producers, headless clients, scenarios 1 to 8, AC1 to AC3, constraints) has a row in the traceability table.
2. **PRD to stories** (`epics.md`). FR-1 by 2.1, 2.2, 2.3 and 3.1; FR-2 by 1.3; FR-3 by 2.4; FR-4 by 2.3 and 2.4; FR-5 by 1.2 and 3.2; FR-6 by 2.1 and 3.2; FR-7 by 1.4 and 4.1; FR-8 by 4.4; FR-9 by 2.4 and 4.2; FR-10 by 4.7; FR-11 by 4.5; FR-12 by 4.8; FR-13 by 4.6; FR-14 by 4.3; FR-15 and FR-16 by 3.3; FR-17 by 3.2 and 4.4; FR-18 by 3.1 and 5.1; FR-19 and FR-20 by 5.2; FR-21 by 6.1; FR-22 by 3.3, 5.3 and 6.1; FR-23 by 3.2; FR-24 by 1.1 and 1.3. NFR-1 by 3.1 and 6.2; NFR-2 by 5.2; NFR-3 by 3.2; NFR-4 and NFR-11 by 3.3; NFR-5 by 2.4 and 3.3; NFR-6 and NFR-7 by the rules for every story; NFR-8 by 2.1 to 2.3; NFR-9 by 2.1 and 3.1; NFR-10 by 1.3 and 6.1; NFR-12 by 6.2.
3. **Architecture to stories** (`architecture.md`). D1 by 2.1 to 2.3; D2 and D4 by 1.3; D3 by 2.2, 2.3 and 5.3; D5 and D8 by 2.1; D6 and D7 by 2.4; D9 by 3.2 and 5.3; D10 by 1.4; D11 and D15 by 3.3; D12 by 4.6; D13 by 4.3; D14 and D19 by 3.2; D16 by 3.1 and 5.1; D17 by 5.2; D18 by 3.1; D20 by 6.1; D21 by 1.1; D22 by 6.2.
4. **Dependency order** (`epics.md`). Checked by script: all 24 story ids are unique, every story sits in a later wave than each story it depends on, and the wave table lists every story once. Closed.
5. **Acceptance criteria** (`epics.md`). Every acceptance criterion of every story is a Given, When, Then line. Closed.
6. **Workflow gate** (`architecture.md` D17). The workflow calls `scripts/e2e-org.sh`, not a make target, because `scripts/check-invariants.sh` rule (d) lets a workflow run only gate or CI-only targets; permissions are `contents: read`, concurrency is declared, timeout is at most 45 minutes, actions are pinned by SHA, and no job writes. Closed.
7. **Protected files** (`architecture.md`). None changes. The second test targets live in the existing crate `e2e-tests` behind a feature, so `architecture.toml`, `deny.toml`, `.config/nextest.toml` and `clippy.toml` stay. The one optional gated item is an allow rule for `make e2e-org-check` in `.claude/settings.json`, which needs the `approved-config-change` label with its reason; no story depends on it. Closed.
8. **Pending is not faked** (`prd.md` FR-15, NFR-4, `epics.md` 3.3, 4.7, 4.8). Scenarios 4 and 6, the real-producer leg of scenario 2, S2b and the CSP half of scenario 8 are tagged pending with a register entry, a flip and a proposal; the report never counts them as passed. Closed.
9. **Payload and type drift** (`research.md`, `epics.md` 1.4). The issue's `{code: new_version}` and `user.password_changed` differ from the registry schema and from user-service's `user.account.*`; the code wins and each is recorded. Closed.
10. **Sandbox honesty** (`architecture.md` D22, `prd.md` NFR-12). The sandbox has no Docker daemon; stories mark each acceptance criterion `[stack]` when only a run proves it, and story 6.2 ends with a manual dispatch as the stack evidence. Closed.

## Risks accepted

- The first stack run happens only after implementation, in CI; the compose files may need one repair round. Story 6.2 is built for that.
- Pinned first-party sources (gateway, user-service) can drift from their main; the bump script and the nightly run catch it.
- A stand-in producer proves the service and the gateway, not the real producers; this is labelled in every report.

## Result

The bundle is ready. Next step: `/rs-sdlc-implement` on wave 1 (stories 1.1 to 1.4).
