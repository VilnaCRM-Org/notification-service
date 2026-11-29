Feature: Event stream over WebSocket
  In order to change the events I follow without reconnecting
  As a frontend developer
  I want to subscribe and unsubscribe event types on an open WebSocket

  Scenario: A WebSocket without types subscribes at run time and unsubscribes
    Given a ready node with a topic of its own
    And a WebSocket without types
    When the WebSocket subscribes to "order.paid"
    And an "order.paid" event is produced
    Then the WebSocket receives the produced "order.paid" events as JSON text frames
    When the WebSocket unsubscribes from "order.paid"
    And the WebSocket subscribes to "user.created"
    # The "user.created" event is written after the "order.paid" one, so a delivered
    # "order.paid" frame would arrive before it and break the comparison.
    And these events are produced:
      | type         |
      | order.paid   |
      | user.created |
    Then the WebSocket receives the produced "user.created" events as JSON text frames

  Scenario: A WebSocket of a user receives only the events of that user and the global ones
    Given a ready node with a topic of its own
    And a WebSocket of "user.created" for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55"
    When a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e66" is produced
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" is produced
    And a "user.created" event for the project "0195a5c2-9a40-7b2d-8e11-3c4f6a7b8d90" is produced
    And these events are produced:
      | type         |
      | user.created |
    Then the WebSocket receives the produced "user.created" events that its scope admits as JSON text frames
