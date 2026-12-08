# Scenario 7 (story 4.6): a Kafka outage. This is the destructive feature: it pauses the broker, so its file name sorts
# last and nothing runs after it. The window W is ORG_E2E_OUTAGE seconds (default 10); it is valid from
# EVENT_TAIL_STALE_AFTER + 3 s to 15 s. An outage longer than the gateway's FRESHNESS_HARD_BOUND (30 s) fences the
# gateway by design and is not asserted here.
@S7 @org @destructive
Feature: A Kafka outage degrades readiness, not the streams, and loses nothing

  Scenario: The broker is paused and unpaused while three streams are open
    Given user A has an SSE, a WebSocket and a GraphQL stream open through the gateway for the outage
    When the stand-in producer writes the first broadcast E1
    Then all three streams deliver E1
    When the broker is paused for the window and unpaused
    Then the gateway did not fence itself
    And the readiness of the service failed inside the window with the event stream cause
    And every stream received a keep-alive inside the window
    And a request with a valid token was served through the gateway inside the window
    And the proof age stayed below the bound and fell below 1.5 s after the unpause
    And the readiness of the service answers 204 within 60 seconds
    When the stand-in producer writes the broadcasts E2 and E3
    Then all three streams deliver E2 and E3 once each and in order
    And a fourth client with the Last-Event-ID of E1 receives exactly E2 and E3
