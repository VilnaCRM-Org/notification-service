---
stepsCompleted: [autonomous-cross-repo-dependencies]
date: 2026-12-07
author: bmad-autonomous-planning
---

# Cross-repository dependencies: org-wide end-to-end suite (issue #25)

Constraint C1 says only notification-service is edited. Each item below is a missing piece in another repository, with a proposed issue text for a maintainer to file. The plan files nothing. Each blocked scenario is pending in `tests/e2e/org/pending.toml`, not faked. The in-repository dependency PR-57 (issue #24, scenario 6) is a pull request of this repository and needs no proposal: scenario 6 flips when it merges.

## XR-1

- **Repository:** user-service
- **Proposed title:** feat: GHCR image or build recipe and a no-mail confirmed-user token seam for the org-wide e2e suite
- **Scenario blocked:** S2 real leg
- **Flip test:** remove `@pending(XR-1)` from the real-producer leg of scenario 2 and run `make e2e-org-real`

Proposed body:

> Publish the application and worker image to GHCR with a digest (or document a build recipe that needs no AWS), and document how to create a confirmed user and get a token for it without mail, so notification-service's org e2e suite can drive real account events (`user.account.*`) with ACCOUNT_NOTIFICATIONS_ENABLED=true.
>
> Needed by notification-service issue #25 (org-wide end-to-end suite); see `specs/25-org-e2e-suite/architecture.md`.

## XR-2

- **Repository:** api-gateway-service
- **Proposed title:** feat: owner check of userId and projectId on subscription routes and notification-service route file
- **Scenario blocked:** S2b
- **Flip test:** remove `@pending(XR-2)` from S2b and switch the route fixture to the production file

Proposed body:

> Enforce that the `userId` and `projectId` query parameters of the notification subscription routes match the verified principal (tracker #26), and add `deploy/routes/notification-service.json` in the request format of `PUT /api/route-configurations/{host}` (gateway #17). Token B asking for user A's scope must be refused.
>
> Needed by notification-service issue #25 (org-wide end-to-end suite); see `specs/25-org-e2e-suite/architecture.md`.

## XR-3

- **Repository:** user-service and api-gateway-service
- **Proposed title:** docs: one signing key pair shared by user-service and the gateway in a compose project
- **Scenario blocked:** S2 real leg
- **Flip test:** remove `@pending(XR-3)` together with XR-1

Proposed body:

> Document the configuration so that user-service signs tokens with a key whose public half is the gateway's `JWT_PUBLIC_KEYS_FILE` (issuer, audience, `sid`, `jti`, `roles` as the gateway verifies).
>
> Needed by notification-service issue #25 (org-wide end-to-end suite); see `specs/25-org-e2e-suite/architecture.md`.

## XR-4

- **Repository:** core-service
- **Proposed title:** feat: Kafka publisher and crm.customer.created with an owner, stable id and retries
- **Scenario blocked:** S4
- **Flip test:** remove `@pending(XR-4)` from every step of scenario 4

Proposed body:

> Land #396 and #397: publish `crm.customer.created` to Kafka with an owner, a lowercase UUID id that is stable per domain event (today `customer_created_<hex>`), an event name that the producer contract accepts (today `customer.created`), and a retried publish that reuses the id. notification-service then registers the type.
>
> Needed by notification-service issue #25 (org-wide end-to-end suite); see `specs/25-org-e2e-suite/architecture.md`.

## XR-5

- **Repository:** api-gateway-service
- **Proposed title:** ci: publish a signed gateway image to GHCR with a digest
- **Scenario blocked:** D3 switch
- **Flip test:** change the `images.lock` entry from `source` to `image@sha256` and run the pin check

Proposed body:

> Publish the gateway image (run modes serve, gateway, migrate, iam-bootstrap) to GHCR, signed, with a release and a digest.
>
> Needed by notification-service issue #25 (org-wide end-to-end suite); see `specs/25-org-e2e-suite/architecture.md`.

## XR-6

- **Repository:** crm and crm-infrastructure
- **Proposed title:** fix: allow the gateway origin in connect-src and expose a headless page check
- **Scenario blocked:** S8 CSP half
- **Flip test:** remove `@pending(XR-6)` from the CSP steps of scenario 8

Proposed body:

> Allow the gateway origin in the CRM page's `connect-src` (crm-infrastructure#61) and give a way to load the page headlessly to read the effective policy.
>
> Needed by notification-service issue #25 (org-wide end-to-end suite); see `specs/25-org-e2e-suite/architecture.md`.

## XR-7

- **Repository:** all producer repositories
- **Proposed title:** feat: a runnable conformance producer
- **Scenario blocked:** stand-in
- **Flip test:** replace the stand-in in the `real-producers` profile and drop the label

Proposed body:

> Ship a tool or image that writes the samples of `producer-kit/` with the settings of the producer contract (SASL_SSL, SCRAM, key, headers), so that the org suite can replace its stand-in.
>
> Needed by notification-service issue #25 (org-wide end-to-end suite); see `specs/25-org-e2e-suite/architecture.md`.

