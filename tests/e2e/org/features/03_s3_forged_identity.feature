@S3 @org
Feature: A client cannot choose its identity at the service
  In order to trust the principal headers behind the gateway
  As a security reviewer
  I want the gateway to remove the identity headers that a client sends and to write its own

  # The events are written by the stand-in producer; the report labels the scenario `producer=stand-in`.
  # The forged headers are `X-IAM-Subject` and `X_IAM_Subject` (user B), `X-IAM-Session: forged` and
  # `X-Forwarded-For: 203.0.113.9`. The recorder is the upstream of the gateway, so its record of the request is what
  # the service would have read. The delivery half proves that delivery follows the token (the service keys it on the
  # `userId` of the query, not on a header: ADR 0025), whatever the gateway forwards; the recorder half is the proof
  # that the identity is the gateway's. The 401 half watches every record of the scenario and not one path, and a
  # request with a token is the positive control that the watch sees the path.

  Scenario: Forged identity headers do not reach the service and delivery follows the token
    Given user A opens the event stream with forged identity headers and user B opens the event stream
    Then the recorder holds the identity of the gateway for the request of user A and no forged header
    When the stand-in producer writes a name change for user B and then for user A
    Then user A's stream receives only the name change of user A and user B's stream only that of user B

  Scenario: A request without a token is refused before the upstream
    When a request without a token asks for the notifications of user A
    Then the gateway answers 401 and the recorder holds no record of it
    And a request with the token of user A to the same route reaches the service on the path that was watched
