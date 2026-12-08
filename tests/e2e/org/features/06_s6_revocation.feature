@S6 @org
Feature: Revoking a session ends the streams of that session and no others
  In order to stop a revoked client from receiving notifications
  As a security reviewer
  I want the streams of a revoked user to end while the streams of the other users stay open

  # The administrator revokes the session of user B through IAM (`POST /api/session-revocations`). IAM keeps a session
  # revocation for the rest of the run, and the later features use user A, so user B is the user that is revoked.
  # The gateway's re-authorization ends the streams that pass through it and the service ends the streams that it
  # holds (issue 24, ADR 0032); the report says which of the two lines closed them, from the closure counter of the
  # service read before and after. The events are written by the stand-in producer (`producer=stand-in`).
  #
  # Flip notes (the dependency PR-57 of the register is merged and this scenario never carried its tags): the one change
  # that this scenario needed in `compose.service.yml` was to remove the line `IAM_EVENTS_ENABLED=false`, which PR #57
  # had made necessary because it defaults the setting to true. The topic default `iam.events.v1` equals the topic of
  # `compose.kafka.yml`, `IAM_EVENTS_REQUIRED` keeps its default, and the topic and the SCRAM users already exist.
  # `USER_EVENTS_TOPIC` stays unset in `compose.iam.yml`: the revocation of this scenario is an operator's call of IAM,
  # which writes `iam.session.revoked` itself, so no user-event consumer runs in `iam-control` and none is needed.

  Scenario: The streams of the revoked user end and the streams of the other user stay open
    Given user A and user B each have an SSE, a WebSocket and a GraphQL stream through the gateway for "crm.broadcast"
    And the IAM tail of the service is reading its topic
    When the administrator revokes the session of user B through IAM
    Then every stream of user B ends within the budget, and the report says which line closed them
    And the three streams of user A stay open and deliver a marker
