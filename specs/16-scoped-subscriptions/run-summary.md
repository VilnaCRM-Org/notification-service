# Run summary: scoped subscriptions (issue #16)

## Bundle

- Directory: `specs/16-scoped-subscriptions/`.
- Issue: #16 (VilnaCRM-Org/notification-service), "feat: scoped subscriptions: deliver events by type, user id and project id", labels `enhancement` and `release-blocker`; the issue comment moves notification history to #17.
- Branch: `claude/issue-16-scoped-subscriptions`, from `origin/main` at `69f7556`.
- Adopted, not created: the issue already existed; the profile `.claude/rust-sdlc.yml` and the governance block already existed.
- Producer references: user-service PR #549 (`docs/notification-events.md`), notification-service #22 (`docs/producer-contract.md`, in progress on its own branch).

## Artifacts

| File | Content |
| --- | --- |
| `research.md` | current state, the producer, the surface, risks, assumptions A1 to A5, open questions |
| `product-brief.md` | problem, users, goals, scope, success criteria SC1 to SC5 |
| `prd.md` | FR-1 to FR-11, NFR-1 to NFR-6, scope |
| `architecture.md` | Tech Stack, Constraints, scope model, index, replay, transports, matching table, tests |
| `epics.md` | 3 epics, 4 stories |
| `implementation-readiness.md` | cross-check, findings R1 to R3, verdict |
| `run-summary.md` | this file |

## Assumptions

- A1 lower-case hyphenated UUID for scope members on the envelope and the subscription.
- A2 invalid envelope scope rejects the record; invalid subscription scope is a 422.
- A3 matching by the members the event carries; global events reach everyone; a subscription without scope gets global events only.
- A4 the scope of a connection is fixed when it opens.
- A5 the gateway authorizes; the NetworkPolicy of the Helm chart belongs to the deployment repository.

## How this stage ran

The planning ran in one session without BMAD menus, by one agent, with the repository read first (hub, subscription, window, envelope, dto, handler, GraphQL subscription, protocol document, load scenario). The bundle was written before the code. Self-check rounds used: 1.

## Next step

Implement the stories in order, then open a draft pull request. Reviews, QA and the FR/NFR gate run later in a separate session and are not part of this run.
