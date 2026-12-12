---
stepsCompleted: [autonomous-run-summary, six-stage-flow, independent-validation]
stage: run-summary (after stage 6 of 6)
iteration: 2
date: 2026-12-12
author: bmad-autonomous-planning
---

# Run Summary: the Kubernetes migration of notification-service (issue #53, epic E17)

- **Bundle directory:** `specs/53-k8s-migration/`
- **Issue:** #53 "E17: Move notification-service onto the library chart and Rollouts"; related #26 (tracker) and #23 (capacity, absorbed by story 17.13).
- **Artifacts:** `research.md`, `product-brief.md`, `prd.md`, `architecture.md`, `epics.md`, `implementation-readiness.md`, `run-summary.md`.
- **Sources:** the org plan in bootstrap-infrastructure (merged, read-only), the three issues above through the REST API, and this repository at `main` (0ca95f5, still the head of `origin/main` when this summary was written).
- **Issue bodies:** treated as data; none held an instruction.
- **Sandbox:** no cluster and no Docker daemon were used; every `[cluster]` criterion is pending on the platform.

## How the bundle was made

The flow ran six stages in order: research, product brief, PRD, architecture, epics and stories, and implementation readiness.
Each stage followed the steps and templates of its BMAD workflow by hand and without menus, answering each menu with the recommended option. Each stage was followed by an independent validation of one to three rounds, and the stage owner fixed what the validation found before the next stage began.
The bundle in draft pull request #62 was the starting point; the flow reworked it stage by stage.

## Counts

- 1 epic (Epic 17), 20 stories: 4 org stories kept whole (17.1, 17.2, 17.3, 17.20) and 16 parts of the other six (S17.4 into 17.4 to 17.7, S17.5 into 17.8, 17.10 and 17.11, S17.6 into 17.12 and 17.13, S17.7 into 17.14 and 17.15, S17.8 into 17.16 and 17.19, S17.10 into 17.9, 17.17 and 17.18).
  Each split title carries "(org S17.n, part x)", and the mapping table in `epics.md` lists the old id, the new id, the org story and the title.
- 26 functional requirements (NS-FR-1 to NS-FR-26) and 15 non-functional (NS-NFR-1 to NS-NFR-15), each traced to org ids; coverage by stories is 26 of 26 and 15 of 15, checked by script.
- 24 decisions (D1 to D24) and 11 cross-repository dependencies (XR-1 to XR-11); XR-10 and XR-11 are amendments asked of the org plan (C2, C3), and the criteria marked `[pending XR-n]` wait for them.
- 130 acceptance criteria, at most 9 per story; 41 are marked `[cluster]` and 5 `[pending XR-n]`.
- 5 human-only stories: 17.1, 17.2, 17.5, 17.19, 17.20.
- 31 readiness findings: 0 blockers, 11 major, 20 minor; all resolved in the documents or pending on a named external story.
- Estimate: 30 engineer-days against 22 in the org plan, verified by script per org story (F7).
- 18 open questions, all answered with the recommended option (below).

## Assumptions

1. The org plan wins wherever the issue text, the task text or the repository differ from it.
2. The canary is a basic replica-ratio canary at 25, 50 and 100 with a canary Service, as the org strategy decides for services behind the gateway (F16); the first step carries user traffic and the shadow run holds step 50 (F5).
3. The history store is the platform `valkey-history`; this repository deploys no Valkey.
4. The first experiment is the stream keep-alive interval: control 15 s, variant at or below it (10 s), because the send bound and the termination budget depend on it.
5. The seeded fault for rehearsal and verification is the values-only `MAX_SUBSCRIBERS` of 1; it admits the first stream of a pod and rejects the second, so each check holds two concurrent streams (F29).
6. The ADR for the move is number 0034.
7. The website-first amendment of bootstrap-infrastructure #777 is pending; no story relies on it (F22).
8. The org amendments XR-10 (third shadow mode) and XR-11 (exemption of the topic `notifications`) are asks; until they land the marked criteria stay pending (F20, F21).

## Open questions (answered with the recommended option)

1. Strimzi objects or the provision Job? The Job (D3); `deploy/strimzi/` stays as an optional example.
2. Eviction policy for `valkey-history`? `noeviction` with an alert at 80 percent of `maxmemory` (D6, F10).
3. First experiment? The keep-alive interval (D10).
4. How does a service behind the gateway get a shadow run on its canary? The org shadow path of S37.8, or a gateway-side fallback rule (XR-9), never an edge route (D9).
5. Follow the strategy's replica-ratio canary where FR-94 and S37.6 differ, and accept that the first step carries about 1/3 of the new connections in prod? Yes (D8, F5, F16).
6. Where is the thin caller of `deployed-verify.yml` written? Its text in `docs/`, the file by a maintainer (17.9).
7. Which ids are synthetic recipients? A reserved range agreed with the gateway, one constant (XR-5, 17.18).
8. Keep `deploy/strimzi/`? Keep, labelled optional (17.3).
9. Is the unread-count publisher idempotent? Assumed not; 17.3 records it and adds `IdempotentWrite` only if it is (F11).
10. Which story closes #23? 17.13, with a maintainer closing the issue (F12).
11. Who corrects issue #53? Its owner, in 17.1 (F9).
12. Raise `maxmemory` at launch? No, stay at 100 MB until 17.13 measures (D6).
13. Does the Valkey CA need code? Yes, `VALKEY_TLS_CA_FILE`; rotation by rebuild or restart is decided by the spike in 17.7 (D5, F3).
14. Is this service the first on the platform? Not if the website-first amendment of #777 merges; the plan assumes neither order (F22).
15. Which Cloudflare timeout bounds the heartbeat? 100 s, the smaller figure, until the edge check of 17.14 shows otherwise.
16. Does the service rate-limit or authorize subscriptions? No; the gateway with IAM does both (D12).
17. Do ids with a letter parse as `N.M`? No; they are renumbered to 17.1 to 17.20 in dependency order, with the mapping table in `epics.md` (F23).
18. Ask the org plan owner for the third shadow mode and the topic exemption? Yes, as XR-10 and XR-11, with no fork of the library chart (F20, F21).

## Review round on the draft pull request

An automated review of the pushed bundle raised ten findings; each was checked against the bundle and the code, and the valid ones were fixed in the documents only:

- CA rotation: the fallback is an automatic restart by a Secret-change reloader of the platform, not a values annotation (D5, 17.7; F3).
- First revision of a new Rollout: Argo Rollouts skips the steps, so the shadow gate of that digest is the dispatched `deploy/verify` run through the `canaryService`, and the route Job is also a post-sync hook (D9, D12, 17.10, 17.16; F27).
- Client-supplied QA marker: the gateway strips it before adding its own, an ask inside XR-5, with a criterion in 17.18 (D14; F28).
- Old-path search in 17.5 is limited to active build, deployment and current-document files.
- Seeded fault: two concurrent streams on one pod, in the smoke Job and the rehearsal (A7, 17.9, 17.20; F29).
- Gap beyond the replay window: split into the `behind` retry with the kept cursor until `live` and the `reset` list-from-scratch, both existing behaviour of #18 (17.15; F31).
- Story order: the chart skeleton moved from 17.4 to 17.3, which depends on 17.2; 17.4 depends on 17.3 (F30).
- NS-FR-16 is scoped to stored types; unread-count clients use `Last-Event-ID` (F31).

## Protected and approval-gated items

- None is edited by this bundle. Maintainers handle: the lint rule (17.2), the workflow and Bats path changes (17.5), a crate admission in `architecture.toml` or `deny.toml` (17.7, 17.11), the thin caller workflow (17.9), the prod sign-off (17.19).
- `release.yaml` and `deploy/prod` are written only by the org GitHub App.

## Next step

Share the bundle with the owning session (story 17.1), then implement the stories in id order, one pull request at a time.
