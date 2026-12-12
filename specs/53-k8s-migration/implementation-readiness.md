---
stepsCompleted:
  [
    document-discovery,
    prd-analysis,
    epic-coverage-validation,
    ux-alignment,
    epic-quality-review,
    final-assessment,
  ]
inputDocuments:
  - specs/53-k8s-migration/research.md
  - specs/53-k8s-migration/product-brief.md
  - specs/53-k8s-migration/prd.md
  - specs/53-k8s-migration/architecture.md
  - specs/53-k8s-migration/epics.md
workflowType: implementation-readiness
stage: implementation-readiness (stage 6 of 6)
iteration: 2
date: 2026-12-12
author: bmad-autonomous-planning (implementation-readiness stage, plan iteration 2)
---

# Implementation Readiness Assessment Report: the Kubernetes migration of notification-service (issue #53, epic E17)

Verdict: ready to implement, conditional on the handshake of story 17.1 and on the platform stories named in `Depends on`.
There are 0 blockers, 11 majors (all resolved in the documents or recorded as pending on a named external story) and 20 minors.
The render, unit and document layers are ready, and each of their criteria is checkable on GitHub CI without a cluster.
The criteria marked `[cluster]` wait for the platform stories of bootstrap-infrastructure and for the gateway; the criteria marked `[pending XR-10]` or `[pending XR-11]` wait for two org amendments that are asks, not facts (F20, F21). Neither kind is ever faked.
The plan follows the org architecture decision (migration strategy line 271) of a replica-ratio canary behind the gateway; where the issue text or the repository differs from the org plan, the org plan wins and the finding says so. F16 and F20 are open for the plan owner.

## Document Discovery

| Document           | Form  | Lines | Role                                                        |
| ------------------ | ----- | ----- | ----------------------------------------------------------- |
| `research.md`      | whole | 269   | Findings Q, R, C1 to C8, G; six open questions              |
| `product-brief.md` | whole | 189   | Vision, users, goals M1 to M8, ten open questions           |
| `prd.md`           | whole | 312   | 26 NS-FR, 15 NS-NFR, traceability table, validation summary |
| `architecture.md`  | whole | 834   | Decisions D1 to D24, dependencies XR-1 to XR-11, conflicts  |
| `epics.md`         | whole | 940   | One epic, 20 stories, mapping table, coverage maps          |

- No duplicate and no sharded form exists. The bundle directory holds these five files, this report and `run-summary.md`.
- No UX document exists, by design (see UX Alignment). Nothing was written to `_bmad-output/`.
- The org plan (`specs/issue-307-k8s-native-platform/` on the org default branch) is the authority and was read, not copied.

## PRD Analysis

- **Functional requirements:** 26 (NS-FR-1 to NS-FR-26), each with an actor, a capability and a closing check. The PRD list and the list in `epics.md` match one for one (script, below).
- **Non-functional requirements:** 15 (NS-NFR-1 to NS-NFR-15), each with a metric and a method.
- **Parse headings:** `## Executive Summary`, `## Functional Requirements`, `## Non-Functional Requirements` and `## Product Scope` are present.
- **Constraints and assumptions:** the owner decisions hold (no AWS, no service-side rate limiting, gateway with IAM authorizes subscriptions, history in Valkey Cluster, Contabo, budget cap, release safety, human-only steps). Website-first is an assumption pending in bootstrap-infrastructure #777 (F22).
- **Completeness:** the PRD validation summary passes format, density, measurability, traceability and completeness; one warning (contract names in requirement text) is accepted as org-mandated.

## Epic Coverage Validation

Method: a script parses `epics.md` (requirement inventory, the `Covers` line of each story, the FR coverage map and the NFR coverage map) and `prd.md` (the traceability tables) and compares them.

- **FR coverage:** 26 of 26 requirements appear on the `Covers` line of at least one story: 100 percent. 0 missing, 0 requirements in the epics that are absent from the PRD.
- **NFR coverage:** 15 of 15: 100 percent. NS-FR-23 and NS-NFR-10 are carried by every story and named on the `Covers` line of the story that holds the main work.
- **Map agreement:** the FR and NFR coverage map of `epics.md` and the traceability table of `prd.md` list the same stories for every requirement as the `Covers` lines: 0 mismatches. The coverage map is in `epics.md` under "FR Coverage Map"; the traceability table is in `prd.md` under "Traceability".
- **Decision coverage:** D1 to D24 each appear on the `Decisions` line of at least one story and the decision map of `epics.md` matches the story lines: 0 mismatches.
- **Dependency coverage:** XR-1 to XR-11 each appear on the `XR links` line of at least one story and the dependency map matches: 0 mismatches.
- **Org coverage:** S17.1 to S17.10 each map to one story or a group (mapping table at the top of `epics.md`); the `(org S17.n, part x)` suffix of all 20 titles agrees with the table; per-org-story estimates sum to 30 (below).

### Story table (computed from `epics.md`)

| Story | Days | Human-only | Criteria | Cluster | Pending XR | Depends on (stories of this file) |
| ----- | ---- | ---------- | -------- | ------- | ---------- | --------------------------------- |
| 17.1  | 1    | yes        | 4        | 0       | 0          | none                              |
| 17.2  | 1    | yes        | 3        | 0       | 0          | 17.1                              |
| 17.3  | 2    | no         | 9        | 1       | 2          | 17.2                              |
| 17.4  | 2    | no         | 9        | 0       | 1          | 17.3                              |
| 17.5  | 0.5  | yes        | 5        | 1       | 0          | 17.1, 17.4                        |
| 17.6  | 1    | no         | 7        | 3       | 0          | 17.4                              |
| 17.7  | 1.5  | no         | 7        | 0       | 0          | 17.1                              |
| 17.8  | 3    | no         | 9        | 3       | 1          | 17.4                              |
| 17.9  | 1.5  | no         | 6        | 2       | 0          | 17.1, 17.4                        |
| 17.10 | 1.5  | no         | 9        | 3       | 1          | 17.8, 17.9                        |
| 17.11 | 3    | no         | 9        | 1       | 0          | 17.4                              |
| 17.12 | 1.5  | no         | 6        | 5       | 0          | 17.8                              |
| 17.13 | 1.5  | no         | 7        | 0       | 0          | 17.6, 17.7, 17.12                 |
| 17.14 | 1    | no         | 6        | 4       | 0          | 17.8                              |
| 17.15 | 1    | no         | 7        | 5       | 0          | 17.12, 17.14                      |
| 17.16 | 1    | no         | 5        | 2       | 0          | 17.13                             |
| 17.17 | 0.5  | no         | 4        | 0       | 0          | 17.4                              |
| 17.18 | 1.5  | no         | 8        | 2       | 0          | 17.9                              |
| 17.19 | 1    | yes        | 5        | 4       | 0          | 17.9, 17.16, 17.17, 17.18         |
| 17.20 | 3    | yes        | 5        | 5       | 0          | 17.10, 17.11, 17.13               |

Totals: 20 stories, 30.0 engineer-days, 130 criteria (maximum 9 per story), 41 `[cluster]` markers, 5 `[pending XR-n]` markers (XR-10 in 17.4, 17.8 and 17.10; XR-11 in 17.3).

## UX Alignment

No user interface is built or changed; the PRD and `epics.md` record "UX Design Requirements: none". The only API-visible change is the 403 problem of the synthetic guard (17.18), documented in the OpenAPI and GraphQL snapshots. Result: not applicable, no warning.

## Epic Quality Review

- **User value (epic level).** One epic. Its title is platform-shaped; the users are the service owner, SRE and release manager, QA agents and the end users of SSE streams, and the epic delivers the first pilot of the platform (F26, accepted).
- **Independence.** A single epic, so there is no cross-epic dependency. Org stories outside the file are named as `S<n>.<m>` or `XR-n` in each `Depends on` line.
- **Forward dependencies.** Script: for each of the 20 stories every dependency inside this file points to a lower id; 0 forward, 0 self dependencies, so the graph has no cycle (F24). The "Order" paragraph of `epics.md` is a valid topological order.
- **Story sizing.** 15 stories are 0.5 to 1.5 days. Five are 2 to 3 days (17.3, 17.4, 17.8, 17.11, 17.20); 17.8 and 17.11 are the largest repository stories and each carries an estimate note. 17.20 is rehearsal work in bootstrap-infrastructure and is human-only.
- **Human-only stories:** the script finds 17.1, 17.2, 17.5, 17.19 and 17.20, and no others, which matches the plan.
- **Acceptance criteria.** All 130 criteria are Given, When, Then lines (every `Given` has one `When` and one `Then`); the largest story has 9, the limit. Error branches are asserted: rejection by the schema, denial by the ACL, abort, refusal by the guard, drain and outage. Story 17.17 holds only positive rule checks (F25).
- **Database and entity timing.** No story creates storage ahead of need; Valkey is the platform store, and the history stays unchanged (ADR 0030).
- **Starter and brownfield checks.** The library chart is the starter (D2); 17.3 adds the dependency, `Chart.lock` and the validation target. This is a brownfield move: 17.3 starts the chart skeleton, 17.4 completes it and keeps the old chart, and the maintainer step 17.5 removes it (F30).
- **Parse contract.** `epics.md` has `## Epic 17` and 20 `### Story 17.n:` headings with plain ids (F23); a story has no other second or third level heading. `architecture.md` `## Tech Stack` names the Rust toolchain and crates only.

## Cross-check findings

Severity: Blocker (cannot start), Major (changes scope, order or ownership), Minor (wording, record or hygiene). There are no blockers; all eleven majors are resolved in the documents or recorded as pending on a named external story. F1 to F19 keep their numbers from the earlier draft because other files refer to them.

1. **F1, Major. Strimzi against the platform Kafka.** The task text and the repository speak of Strimzi; the org plan (ADR-6) runs plain Kafka and provisions with the `kafka-provision` Job. Resolved: D3 and story 17.3 declare topic, user and ACLs in values; `deploy/strimzi/` becomes an optional example; the #19 connection settings are unchanged.
2. **F2, Major. Missing Kafka grants.** `deploy/strimzi/kafkauser.yaml` has no Write on `notifications` and no Read on the group `notification-history`, but ADR 0030 needs both. Resolved in 17.3 with the exact list of S17.3.
3. **F3, Major. The service cannot trust a private Valkey CA.** `rediss://` verifies against the public roots only, while the platform issues Valkey certificates from its own CA and S36.42 requires TLS and AUTH. Not in the org story list.
   Resolved: D5 and story 17.7 add `VALKEY_TLS_CA_FILE`; a crate admission, if needed, goes to a maintainer under the label. If neither a re-read nor a rebuild is sound, the fallback is an automatic restart by a Secret-change reloader of the platform (asked with XR-2), because a values annotation changes only on a Helm render and cert-manager rotates the Secret without one.
4. **F4, Major. One-shard Valkey against the documents.** `docs/operations.md` asks for three masters or more; the platform runs one shard with a replica and a scripted promotion. Resolved: D7, 17.6, 17.7 (client tested against one shard) and the promotion drill in 17.20.
5. **F5, Major. The first canary step carries user traffic.** On two prod replicas the replica-ratio canary runs one canary pod next to two stable pods at step 25 (about 1/3 of the pods) and one next to one at step 50 (1/2), behind the one Service the gateway uses, so the canary pod receives its share of new connections as soon as it is ready.
   No valid replica-ratio configuration keeps a ready pod off that Service. The shadow analysis therefore holds step 50, not step 25; the pre-user guarantee rests on the same digest having passed the shadow run in test (D8, D9, 17.10).
6. **F6, Major. The shadow path for a service behind the gateway depends on platform work.** The canary-Service routing and token validation for services behind the gateway are S37.1, S37.3, S37.5 and S37.8 and gateway stories.
   Pending on XR-4, XR-5 and XR-9 (the gateway-side fallback); the schema test forces the S37.8 guard feature or the XR-9 fallback, so the step cannot be lost silently (17.10).
7. **F7, Major. The estimate grows from 22 to 30 engineer-days.** The script sums the `Estimate` lines per org story: S17.1 1, S17.2 1, S17.3 2, S17.4 5 (17.4 to 17.7), S17.5 7.5 (17.8, 17.10, 17.11), S17.6 3 (17.12, 17.13), S17.7 2 (17.14, 17.15), S17.8 2 (17.16, 17.19), S17.9 3 (17.20), S17.10 3.5 (17.9, 17.17, 17.18); total 30.0. The org plan sums to 22 (1+1+2+3+3+3+2+2+3+2).
   The additions are 17.6 (1), 17.7 (1.5), 17.10 (1.5), 17.11 (3, including the per-connection keep-alive code) and 17.18 (1.5), 8.5 days, less 0.5 saved in 17.4 and 17.5: net 8. Each follows an org requirement (FR-34, FR-92, FR-94, FR-43, FR-102). To be reflected in the org schedule by its owner.
8. **F8, Major. Workflow and protected-test edits.** The chart move touches `publish.yml`, `helm.yml` and `tests/CLI/bats/make_helm_chart.bats`, and the thin caller of `deployed-verify.yml` is a workflow. No agent edits these. Resolved: story 17.5 is human-only, 17.9 gives the caller text in `docs/`.
9. **F9, Minor. Issue #53 is stale.** It omits S17.10, states replication factor 1 only and lacks E36 in the dependencies. Corrected by its owner in 17.1 (third criterion).
10. **F10, Minor. Eviction policy is unspecified in the org plan.** D6 recommends `noeviction` with an alert at 80 percent; the platform owner (XR-2) confirms.
11. **F11, Minor. `IdempotentWrite`.** The org plan says "if used". Story 17.3 records whether the unread-count publisher is idempotent.
12. **F12, Minor. Issue #23 is partly done.** The shutdown defaults (60 s budget in the chart), the partition guard and the multi-partition ADR (0029) exist; only the target-platform baseline remains (17.13).
13. **F13, Minor. The synthetic range.** The org plan names synthetic tenants but no id range for a notification recipient. 17.18 and XR-5 fix one constant with the gateway.
14. **F14, Minor. S17.9 lives in bootstrap-infrastructure.** It is kept as a pointer story (17.20) with this repository's evidence (the seeded bad revision) and is human-only.
15. **F15, Minor. An ADR is needed.** The move supersedes parts of ADR 0028 (chart path and template names). Story 17.4 writes ADR 0034 and the row of the ADR list.
16. **F16, Major. The org plan is inconsistent on the canary (C1).** FR-94 and S37.6 prescribe a `trafficRouting` block with `setCanaryScale`, a managed header route, `matchTrafficWeight` and steps 5, 25, 50, 100;
    the migration strategy decides a replica-ratio canary for services behind the gateway and the Gateway API plugin only for edge-routed sites (line 271, repeated at lines 779 and 1246; org research line 192), and S17.5 and FR-56 say 25, 50, 100 by replica ratio.
    notification-service has no HTTPRoute on its hop, so the plugin cannot shift user traffic to it.
    The bundle follows the strategy (D8, 17.8, 17.10). Open for the org plan owner, who must amend FR-94 and S37.6 or the strategy. The text of S17.5 should be corrected in the org plan by its owner.
17. **F17, Minor. Story 17.19 is human-only.** This changes the scope of org S17.8 (which has no human-only mark), following the owner's decision that prod promotion and sign-offs are human-only. The ref itself is still moved only by the org GitHub App.
18. **F18, Minor. The experiment is bound by the shutdown budget.** `STREAM_KEEP_ALIVE` is also the stalled-send bound and must stay below `SHUTDOWN_GRACE_PERIOD`, so every variant is at or below the control (D10, 17.11); a per-connection keep-alive is new code, which F7 counts.
19. **F19, Minor. The Valkey port.** The org network rules list 16379 beside 6379 for `valkey-history`; 16379 is the cluster bus. The service opens only 6379 (D4, 17.6), which is tighter and contradicts nothing.
20. **F20, Major. The third shadow mode is an org ask, not a fact (C2, XR-10, D17).** The library chart fails its schema test unless the shadow mode is the plugin or the fallback, and both need an edge route; a service behind the gateway has none. The bundle asks for a third mode `gateway-guard` and does not fork the library chart (D2).
    Until XR-10 lands, the criteria marked `[pending XR-10]` wait: the values of 17.4, the Rollout render of 17.8 and the analysis step of 17.10. Their other criteria stay checkable. The owner of the org plan decides; story 17.1 sends the ask.
21. **F21, Major. The exemption of the topic `notifications` is an org ask, not a fact (C3, XR-11, D18).** S7.6 fails a topic or user without the service prefix, while the strategy (line 412) grandfathers `notifications` and S17.3 grants on it. The bundle asks for an exact, listed exemption for one pair in `platform/kafka-grants.yaml`.
    Until XR-11 lands, the two criteria marked `[pending XR-11]` in 17.3 wait, and the story records the answer. The other 17.3 criteria (the four grants, idempotence, the foreign ACL) are checkable now.
22. **F22, Minor. Website-first is an assumption pending in bootstrap-infrastructure #777.** The org plan puts the website first (WF-1, PA9); the amendment is not on the default branch. No story assumes the website proved a platform part, and each platform dependency is an XR line. If #777 merges, the pilot runs second, and nothing in the stories changes.
23. **F23, Minor. Two story renumbers.** The first draft used letter ids (17.4a, 17.5b and so on); the parser takes only plain `N.M`, so they became 17.1 to 17.20 in draft order, and then were reordered so every dependency points to a lower id (17.9 and 17.10 swapped places, and so on). The mapping table at the top of `epics.md` holds old id, new id, org story and title.
    Every title carries "(org S17.n, part x)"; the table agrees with all 20 titles (the table shortens the title of 17.20). A bare `17.<n>` in another file is a new id. Risk: a stale old id in an outside note; a search for `17.[0-9]+[a-d]` finds only the table and the explanation of it.
24. **F24, Minor. Ids are topological.** Script: every dependency inside the file points to a lower id (0 violations, 0 cycles), so implementation in id order is always valid and the "Order" paragraph, which runs 17.7 before 17.4, is a permitted parallel preparation order only.
25. **F25, Minor. Story 17.17 has no negative criterion.** All four criteria are positive. Add at implementation a rule test that an alert without a runbook link fails `make validate-alerts`; this is a test inside the story, not a scope change.
26. **F26, Minor. The epic is platform-shaped.** The BMAD review treats "infrastructure setup" epics as a red flag. Here the epic is one slice of an org epic (E17) fixed by the org plan, so a split into user-value epics would break the S17.n mapping. Accepted; the user value is stated per story as a service owner, SRE, release manager or end user.
27. **F27, Minor. The first revision of a new Rollout skips every step.** Argo Rollouts runs no step, analysis included, when there is no stable ReplicaSet, so the first digest in a namespace has no in-Rollout shadow analysis and the last-step route Job does not run.
    Resolved without runtime work: the dispatched `deploy/verify` run sends the shadow suite through the gateway guard to the `canaryService`, which then selects the only ReplicaSet, and promotion needs that status (D9, 17.10);
    the route Job is also a post-sync hook, idempotent, so the first install registers the routes (D12, 17.16).
28. **F28, Minor. A client-supplied QA marker must not pass the gateway.** The NetworkPolicy admits only the gateway, but a client can send the marker through it. The gateway strips the header and then adds its own for a valid QA token: an ask inside XR-5, sent in 17.1, with a `[cluster]` criterion through the gateway in 17.18 (D14).
29. **F29, Minor. The seeded fault needs two concurrent streams.** The hub admits a stream until the cap is reached, so `MAX_SUBSCRIBERS` of 1 admits the first stream and rejects the second (`hub.rs`, `Registry::admit`). The smoke Job (17.9), the shadow suite and the rehearsal (17.20) hold two concurrent streams on one pod (A7, D13).
30. **F30, Minor. Story 17.3 needed the chart that 17.4 creates.** The Kafka values and Helm tests render through `deploy/chart/`. The skeleton tasks moved from 17.4 to 17.3, which now depends on 17.2 and S7.11 (XR-1, D2); 17.4 depends on 17.3. The story ids and the estimates are unchanged: the skeleton is a few files, and 17.3 stays at 2 days and 17.4 at 2 days.
31. **F31, Minor. The no-loss promise of a notification cursor covers the stored types only.** The history never stores `notification.unread-count`, so NS-FR-16 is scoped to the types of `HISTORY_EVENT_TYPES`; a client that needs every unread-count update reconnects with `Last-Event-ID`.
    The gap case of 17.15 is split into the `behind` retry and the `reset` list-from-scratch, both existing behaviour of #18, with no service code added.

## Facts checked by script

| Check                                    | Result                                                                    |
| ---------------------------------------- | ------------------------------------------------------------------------- |
| Story count and ids                      | 20 stories, ids 17.1 to 17.20, unique and contiguous                      |
| FR and NFR in PRD and epics              | 26 and 15 in both; coverage 26 of 26 and 15 of 15                         |
| Coverage maps against `Covers` lines     | `epics.md` map and `prd.md` table: 0 mismatches                           |
| Decision and XR maps against story lines | D1 to D24 and XR-1 to XR-11: 0 mismatches                                 |
| Dependency order                         | every dependency points to a lower id; 0 forward, 0 cycles                |
| Estimate total                           | 30.0 days over 20 stories; 22 in the org plan; per-org sums in F7         |
| Human-only stories                       | 17.1, 17.2, 17.5, 17.19, 17.20 and no others                              |
| Criteria                                 | 130, all Given, When, Then; maximum 9 per story                           |
| Pending markers                          | 5: XR-10 in 17.4, 17.8, 17.10; XR-11 in 17.3                              |
| Line length and prose rules              | no line over 400 characters; no banned word; no forbidden verdict wording |
| Base commit                              | `origin/main` is still 0ca95f5                                            |

## Other checks made on the bundle

- **Owner decisions.** No AWS (NS-FR-21), no service-side rate limiting and gateway authorization (NS-FR-22, D12), history in Valkey Cluster with `{owner}` tags, the cluster-async client and no locks (D4 to D7, ADR 0030 unchanged), release safety (NS-FR-10, NS-FR-11, NS-FR-12), SSE specifics (NS-FR-15, NS-FR-16, D11).
- **Protected files.** No story edits protected configuration, `CODEOWNERS`, workflows, linter configuration, `AGENTS.md`, `CLAUDE.md` or `.claude/**`; each such change is an escalation block in a human-only story.
- **Budget.** No new paid component; `valkey-history` fits the memory table and a raise of `maxmemory` stays inside the 72 GB of the three fixed-price nodes (D6, D15).

## Summary and Recommendations

### Overall Readiness Status

Ready, conditional on the handshake (17.1) and on the named platform stories. No blocker.

### Critical Issues Requiring Immediate Action

None blocks the start. Two org amendments need an owner decision early because five criteria wait on them: XR-10 (F20) and XR-11 (F21). The FR-94 conflict (F16) needs the same owner.

### Recommended Next Steps

1. Run story 17.1: share the bundle with the owning session and send the amendment list (C1, C2, C3) and the XR-9 request.
2. Start the stack-free stories in id order, one pull request at a time: 17.2, 17.3, 17.4, 17.6, 17.7 as the dependencies allow.
3. Keep every `[cluster]` and `[pending XR-n]` criterion pending until the platform item exists; never fake it.
4. Ask the org plan owner to reflect the 30-day estimate (F7).

### Final Note

31 findings in 4 categories (governance, canary, Valkey, org plan); none blocks; address F16, F20 and F21 with the org plan owner first.

## Risks after this review

- The shadow path (F6) and the Valkey TLS stories of the platform (S36.42) are the longest external chains; the `[cluster]` criteria of 17.6, 17.10 and 17.14 wait on them.
- The measurement of 17.13 may show that 100 MB of `maxmemory` is too small; the lever is a platform values change, recorded in the story.
- On two replicas the canary is 1/3 and then 1/2 of the pods, and the first step reaches users before the shadow run ends in prod; the plan accepts this and relies on the test shadow run of the same digest.
