Feature: Event stream
  In order to show live notifications without polling
  As a frontend developer
  I want to subscribe to the events of the topic over SSE and resume after a disconnect

  Scenario: The catalog lists the configured names in byte order over REST and GraphQL
    Given the event types "user.created,order.paid" are configured
    And a ready node with a topic of its own
    When GET request is sent to "/api/event-types"
    Then the response status code should be 200
    And the JSON response should be:
      """
      [{"name": "order.paid"}, {"name": "user.created"}]
      """
    When the GraphQL operation is sent:
      """
      { eventTypes { name } }
      """
    Then the response status code should be 200
    And the GraphQL response should have no errors
    And the JSON response should be:
      """
      {"data": {"eventTypes": [{"name": "order.paid"}, {"name": "user.created"}]}}
      """

  Scenario: A node on a topic of its own reports ready, a reachable broker and its position
    # Only a topic of its own makes the position known: the status feature reads the shared topic of
    # the stack, where other scenarios write.
    Given a ready node with a topic of its own
    When a "user.created" event is produced
    And the node has read every produced event
    And GET request is sent to "/api/events/status"
    Then the response status code should be 200
    And the JSON field "state" should equal "ready"
    And the response body should contain '"brokerReachable":true'
    And the JSON field "position" should equal "1"
    And the JSON field "windowFirst" should equal "0"
    And the JSON field "windowLast" should equal "1"

  Scenario: An SSE subscriber receives only the events of its type
    Given a ready node with a topic of its own
    And an SSE subscriber of "user.created"
    # The last "user.created" event is written after the "order.paid" one, so a delivered
    # "order.paid" frame would arrive before it and break the comparison.
    When these events are produced:
      | type         |
      | user.created |
      | order.paid   |
      | user.created |
    Then the SSE subscriber receives the produced "user.created" events with their id, event and data fields

  Scenario: A client resumes from the window with the last id it received
    Given a ready node with a topic of its own
    And an SSE subscriber of "user.created"
    When these events are produced:
      | type         |
      | user.created |
      | user.created |
    Then the SSE subscriber receives the produced "user.created" events with their id, event and data fields
    When the SSE subscriber disconnects
    And these events are produced:
      | type         |
      | user.created |
      | user.created |
    And the node has read every produced event
    And the SSE subscriber reconnects with the header Last-Event-ID of the last id it received
    And a "user.created" event is produced
    Then the SSE subscriber receives the produced "user.created" events with their id, event and data fields

  Scenario: A client below the window resumes from Kafka, then from the window
    # EVENT_WINDOW_MAX_BYTES cannot go below 2 MiB, so the count bound makes the window small.
    Given the environment variable "EVENT_WINDOW_MAX_EVENTS" is set to "10"
    And a ready node with a topic of its own
    When 25 "user.created" events are produced
    And the node has read every produced event
    Then the window of the node no longer holds the first produced event
    When an SSE subscriber of "user.created" resumes from the id "0" in the query parameter lastEventId
    # Event 26 arrives live, right after event 25: a gap or a duplicate between the replay and the
    # live events would break the comparison.
    And a "user.created" event is produced
    Then the SSE subscriber receives the produced "user.created" events with their id, event and data fields

  Scenario: An invalid record between two valid events is skipped and counted
    Given a ready node with a topic of its own
    And an SSE subscriber of "user.created"
    And the status of the node reports 0 rejected records
    When a "user.created" event is produced
    And a record that is not an event is produced
    And a "user.created" event is produced
    Then the SSE subscriber receives the produced "user.created" events with their id, event and data fields
    And the status of the node reports 1 rejected record

  Scenario: A node whose topic does not exist yet answers a subscription with the 503 problem
    Given a node whose topic does not exist yet
    # The node has looked for its topic, so the answer comes from the missing topic, not from a
    # node that has not read the broker yet.
    And the status of the node reports the state starting with the reason "topic-not-found"
    When GET request is sent to "/api/events/stream?types=user.created"
    Then the response status code should be 503
    And the response header "content-type" should contain "application/problem+json"
    And the response body should contain "the node is starting"

  Scenario: Two SSE subscribers of one type receive only the events of their user
    Given a ready node with a topic of its own
    And an SSE subscriber of "user.created" for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55"
    # The events of the other user and of the project sit between the expected ones, so a delivered
    # one would arrive before the next expected frame and break the comparison.
    When these events are produced:
      | type         |
      | user.created |
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" is produced
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e66" is produced
    And a "user.created" event for the project "0195a5c2-9a40-7b2d-8e11-3c4f6a7b8d90" is produced
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" in the project "0195a5c2-9a40-7b2d-8e11-3c4f6a7b8d90" is produced
    And these events are produced:
      | type         |
      | user.created |
    Then the SSE subscriber receives the produced "user.created" events that its scope admits with their id, event and data fields

  Scenario: Two SSE subscribers of different users open at the same time each receive only their own events
    Given a ready node with a topic of its own
    And an SSE subscriber of "user.created" for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55"
    And a second SSE subscriber of "user.created" for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e66"
    # Both streams stay open while the events are produced, so a frame of the other user's scope
    # would arrive before the next expected frame of its subscriber and break the comparison.
    When these events are produced:
      | type         |
      | user.created |
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" is produced
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e66" is produced
    And a "user.created" event for the project "0195a5c2-9a40-7b2d-8e11-3c4f6a7b8d90" is produced
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" is produced
    And these events are produced:
      | type         |
      | user.created |
    Then the first SSE subscriber receives the produced "user.created" events that its scope admits with their id, event and data fields
    And the second SSE subscriber receives the produced "user.created" events that its scope admits with their id, event and data fields

  Scenario: An SSE subscriber of a project receives only the events of that project and the global ones
    Given a ready node with a topic of its own
    And an SSE subscriber of "user.created" for the project "0195a5c2-9a40-7b2d-8e11-3c4f6a7b8d90"
    When a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" is produced
    And a "user.created" event for the project "0195a5c2-9a40-7b2d-8e11-3c4f6a7b8d91" is produced
    And a "user.created" event for the project "0195a5c2-9a40-7b2d-8e11-3c4f6a7b8d90" is produced
    And these events are produced:
      | type         |
      | user.created |
    Then the SSE subscriber receives the produced "user.created" events that its scope admits with their id, event and data fields

  Scenario: A subscriber without a scope never receives an event of a user or a project
    Given a ready node with a topic of its own
    And an SSE subscriber of "user.created"
    When a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" is produced
    And a "user.created" event for the project "0195a5c2-9a40-7b2d-8e11-3c4f6a7b8d90" is produced
    And these events are produced:
      | type         |
      | user.created |
    Then the SSE subscriber receives the produced "user.created" events that its scope admits with their id, event and data fields

  Scenario: A client resumes with its scope and never replays the events of another user
    Given a ready node with a topic of its own
    When a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e66" is produced
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" is produced
    And a "user.created" event for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e66" is produced
    And these events are produced:
      | type         |
      | user.created |
    And the node has read every produced event
    And an SSE subscriber of "user.created" for the user "0195a5c2-7d52-7a11-9c3e-5b6d1f0a2e55" resumes from the id "0" in the query parameter lastEventId
    Then the SSE subscriber receives the produced "user.created" events that its scope admits with their id, event and data fields

  Scenario Outline: An invalid scope is refused with the validation problem
    Given a ready node with a topic of its own
    And the status of the node reports 0 subscribers
    When GET request is sent to "<path>"
    Then the response status code should be 422
    And the response body should contain '"propertyPath":"<member>"'
    And the response body should contain '"code":"format"'
    And the status of the node reports 0 subscribers

    Examples:
      | path                                                                                | member    |
      | /api/events/stream?types=user.created&userId=not-a-uuid                             | userId    |
      | /api/events/stream?types=user.created&userId=0195A5C2-7D52-7A11-9C3E-5B6D1F0A2E55   | userId    |
      | /api/events/stream?types=user.created&projectId=                                    | projectId |
      | /api/events/ws?types=user.created&projectId=project-1                               | projectId |

  Scenario Outline: A record with an invalid scope is rejected, counted and never delivered
    Given a ready node with a topic of its own
    And an SSE subscriber of "user.created"
    When a record with an invalid <member> is produced
    And these events are produced:
      | type         |
      | user.created |
    Then the SSE subscriber receives the produced "user.created" events with their id, event and data fields
    And the status of the node reports 1 rejected record

    Examples:
      | member    |
      | userId    |
      | projectId |
