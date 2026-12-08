@S6 @org
Feature: Revoking a session ends the streams of that session and no others
  In order to stop a revoked client from receiving notifications
  As a security reviewer
  I want the streams of a revoked user to end while the streams of the other users stay open

  # The administrator revokes the session of user C through IAM (`POST /api/session-revocations`). IAM keeps a session
  # revocation for the rest of the run, so the revoked user is user C, a principal that no other scenario uses. Two
  # lines close a stream and the scenario tests both: the service (issue 24, ADR 0032, FR-12) closes a stream that it
  # holds directly, opened with the identity headers that the recorder captured on user C's request through the
  # gateway, so that the gateway cannot end it, within 2 s of the answer of IAM, and its closure counter rises; and the
  # gateway's re-authorization ends the three streams that pass through it. Every stream of user C is read as open
  # (a marker reaches it) before the revocation. The events are written by the stand-in producer (`producer=stand-in`).
  #
  # Flip notes (the dependency PR-57 of the register is merged and this scenario never carried its tags): the one change
  # that this scenario needed in `compose.service.yml` was to remove the line `IAM_EVENTS_ENABLED=false`, which PR #57
  # had made necessary because it defaults the setting to true. The topic default `iam.events.v1` equals the topic of
  # `compose.kafka.yml`, `IAM_EVENTS_REQUIRED` keeps its default, and the topic and the SCRAM users already exist.
  # `USER_EVENTS_TOPIC` stays unset in `compose.iam.yml`: the revocation of this scenario is an operator's call of IAM,
  # which writes `iam.session.revoked` itself, so no user-event consumer runs in `iam-control` and none is needed.

  Scenario: The streams of the revoked user end and the streams of the other user stay open
    Given user A and user C each have an SSE, a WebSocket and a GraphQL stream through the gateway for "crm.broadcast"
    And all six clients of the scenario are connected
    And user C also holds a stream directly on the service with the identity that the gateway wrote
    And the IAM tail of the service is reading its topic
    And a broadcast marker reaches all seven streams before anything is revoked
    When the administrator revokes the session of user C through IAM
    Then the stream of user C on the service ends within 2 s of the answer of IAM and the service counts the closure
    And every stream of user C through the gateway ends within the budget of the gateway
    And the three streams of user A stay open and deliver a marker
