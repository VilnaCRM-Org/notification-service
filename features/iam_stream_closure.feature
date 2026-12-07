Feature: Streams of revoked sessions and users are closed
  In order to stop delivering events to a principal whose access was revoked
  As an operator of the platform
  I want the streams of a revoked session, a cut-off user or a global cut-off to end within 2 seconds

  # The IAM topic of a scenario is its own, and its records are committed by a transactional
  # producer, as the relay of IAM writes them. The 2 seconds are counted from the acknowledgement
  # of the commit. A stream whose policy version is below the one of the record ends (the version
  # rule); a stream without a policy version ends when it opened at or before the effective time of
  # the closure plus IAM_CLOSE_GRACE (the time rule). A WebSocket ends with the close code 1008.

  Scenario: A revoked session ends its streams on every transport and nobody else's (AC1, AC2)
    Given the event types "order.paid" are configured
    And a ready node with a topic and an IAM topic of its own
    And these streams are open:
      | name    | transport | user | session | version |
      | a1-sse  | SSE       | A    | s1      | 6       |
      | a1-ws   | WebSocket | A    | s1      | 6       |
      | a1-gql  | GraphQL   | A    | s1      | 6       |
      | a1-old  | SSE       | A    | s1      |         |
      | a2-sse  | SSE       | A    | s3      | 6       |
      | b2-sse  | SSE       | B    | s2      | 6       |
      | b2-ws   | WebSocket | B    | s2      | 6       |
    When the revocation of the session "s1" with the policy version 7 is committed
    Then the streams "a1-sse, a1-ws, a1-gql, a1-old" end within 2 seconds of the commit
    When an "order.paid" event is produced
    Then the streams "a2-sse, b2-sse, b2-ws" receive the produced event

  Scenario: A cut-off of the tokens of a user ends every stream of that user (AC1, AC2)
    Given the event types "order.paid" are configured
    And a ready node with a topic and an IAM topic of its own
    And these streams are open:
      | name    | transport | user | session | version |
      | a1-sse  | SSE       | A    | s1      | 6       |
      | a1-ws   | WebSocket | A    | s1      | 6       |
      | a1-gql  | GraphQL   | A    | s1      | 6       |
      | a2-sse  | SSE       | A    | s3      | 6       |
      | a1-old  | SSE       | A    | s1      |         |
      | b2-sse  | SSE       | B    | s2      | 6       |
      | b2-gql  | GraphQL   | B    | s2      | 6       |
    When the cut-off of the tokens of the user "A" with the policy version 7 is committed
    Then the streams "a1-sse, a1-ws, a1-gql, a2-sse, a1-old" end within 2 seconds of the commit
    When an "order.paid" event is produced
    Then the streams "b2-sse, b2-gql" receive the produced event

  Scenario: A global cut-off ends every stream of the node (AC1)
    Given the event types "order.paid" are configured
    And a ready node with a topic and an IAM topic of its own
    And these streams are open:
      | name    | transport | user | session | version |
      | a1-sse  | SSE       | A    | s1      | 6       |
      | a1-ws   | WebSocket | A    | s1      | 6       |
      | b2-gql  | GraphQL   | B    | s2      | 6       |
      | b3-old  | SSE       | B    | s3      |         |
    When the cut-off of every token with the policy version 7 is committed
    Then the streams "a1-sse, a1-ws, b2-gql, b3-old" end within 2 seconds of the commit

  Scenario Outline: A role event of a user ends every stream of that user and nobody else's (T09, FR-1)
    Given the event types "order.paid" are configured
    And a ready node with a topic and an IAM topic of its own
    And these streams are open:
      | name    | transport | user | session | version |
      | a1-sse  | SSE       | A    | s1      | 6       |
      | a1-ws   | WebSocket | A    | s1      | 6       |
      | a1-gql  | GraphQL   | A    | s3      | 6       |
      | b2-sse  | SSE       | B    | s2      | 6       |
    When the role event "<type>" of the user "A" with the policy version 7 is committed
    Then the streams "a1-sse, a1-ws, a1-gql" end within 2 seconds of the commit
    When an "order.paid" event is produced
    Then the streams "b2-sse" receive the produced event

    Examples:
      | type                    |
      | iam.user_role.revoked   |
      | iam.user_role.updated   |

  Scenario: A role event of a service ends no stream (T08)
    Given the event types "order.paid" are configured
    And a ready node with a topic and an IAM topic of its own
    And these streams are open:
      | name   | transport | user | session | version |
      | a1-sse | SSE       | A    | s1      | 6       |
    When the role event "iam.user_role.revoked" of the service "A" with the policy version 7 is committed
    And the IAM tail has applied the last committed record
    And an "order.paid" event is produced
    Then the streams "a1-sse" receive the produced event

  # A record that is not an envelope is skipped with a count; it closes nothing, and the tail goes on
  # with the records after it, over a real broker.

  Scenario: A rejected record is counted, closes nothing and leaves the IAM tail running (T20, AC3)
    Given the event types "order.paid" are configured
    And a ready node with a topic and an IAM topic of its own
    And these streams are open:
      | name   | transport | user | session | version |
      | a1-sse | SSE       | A    | s1      | 6       |
    When a record that is not an envelope is committed to the IAM topic
    And the IAM tail has applied the last committed record
    Then the status of the node reports 1 rejected IAM record
    And the IAM tail of the node reports the state "running"
    When an "order.paid" event is produced
    Then the streams "a1-sse" receive the produced event
    When the revocation of the session "s1" with the policy version 7 is committed
    Then the streams "a1-sse" end within 2 seconds of the commit

  # More than one partition is a fault that is reported while partition 0 is still read: the records
  # of the other partitions are never applied, which the state must show.

  Scenario: An IAM topic of two partitions is reported down while partition 0 is still read (T44, D9)
    Given the event types "order.paid" are configured
    And a ready node with a topic of its own and an IAM topic of 2 partitions
    And these streams are open:
      | name   | transport | user | session | version |
      | a1-sse | SSE       | A    | s1      | 6       |
    Then the IAM tail of the node reports the state "down" with the reason "the topic must have exactly one partition, it has 2"
    When the revocation of the session "s1" with the policy version 7 is committed
    Then the streams "a1-sse" end within 2 seconds of the commit
    And the IAM tail of the node reports the state "down" with the reason "the topic must have exactly one partition, it has 2"

  # The four headers are read by the event-stream routes only; a plain JSON request of GraphQL ignores
  # them, so it counts no invalid header, and the same headers on a stream do.

  Scenario: A plain JSON request of GraphQL ignores the principal headers (T70, D8)
    Given the event types "order.paid" are configured
    And a ready node with a topic of its own
    When the GraphQL operation is sent as a plain JSON request with invalid principal headers:
      """
      { eventTypes { name } }
      """
    Then the response status code should be 200
    And the GraphQL response should have no errors
    When GET request is sent to "/metrics"
    Then the response body should contain 'notification_iam_identity_headers_invalid_total{header="subject"} 0'
    And the response body should contain 'notification_iam_identity_headers_invalid_total{header="subject_kind"} 0'
    And the response body should contain 'notification_iam_identity_headers_invalid_total{header="session"} 0'
    And the response body should contain 'notification_iam_identity_headers_invalid_total{header="policy_version"} 0'
    When an SSE subscriber of "order.paid" is opened with invalid principal headers
    And GET request is sent to "/metrics"
    Then the response body should contain 'notification_iam_identity_headers_invalid_total{header="subject"} 1'
    And the response body should contain 'notification_iam_identity_headers_invalid_total{header="subject_kind"} 1'
    And the response body should contain 'notification_iam_identity_headers_invalid_total{header="session"} 1'
    And the response body should contain 'notification_iam_identity_headers_invalid_total{header="policy_version"} 1'

  # The history keeps at most 100 notifications of an owner and a replay page holds 100, so a replay
  # never takes several pages, and the transport writes a whole page as one chunk. The two scenarios
  # below cut a catch-up stream at the two points where the end is observable: before its replay
  # started (the stream is registered when it opens, and its body is read on demand), and in its live
  # phase, after it showed notifications and their cursor.

  Scenario: A catch-up stream that is cut off before its replay starts ends without a frame and without its signal (D10)
    Given the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic and an IAM topic of its own
    When 5 "order.paid" notifications of the user "owner" are produced
    And the history of the user "owner" lists 5 notifications
    And an SSE stream is opened for the user "owner" in the session "s1" with the policy version 6 on "/api/events/stream?types=order.paid&notificationCursor=0"
    And the cut-off of the tokens of the user "owner" with the policy version 7 is committed
    # The stream is read on demand, so it has not started its replay until the step below reads it;
    # the IAM tail has revoked it by then.
    And the IAM tail has applied the last committed record
    Then the SSE stream ends within 2 seconds of the commit without a CatchUp signal
    When an SSE stream is opened for the user "owner" in the session "s2" with the policy version 7 on "/api/events/stream?types=order.paid&notificationCursor=0"
    Then the SSE stream receives exactly the notifications "1, 2, 3, 4, 5" once

  Scenario: A catch-up stream that is cut off after it showed notifications resumes from its last cursor without a loss (D10)
    Given the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic and an IAM topic of its own
    When 3 "order.paid" notifications of the user "owner" are produced
    And the history of the user "owner" lists 3 notifications
    And an SSE stream is opened for the user "owner" in the session "s1" with the policy version 6 on "/api/events/stream?types=order.paid&notificationCursor=0"
    Then the SSE stream receives the CatchUp signal with the status "live"
    When these notifications are produced:
      | number | type       | user  | data             |
      | 4      | order.paid | owner | {"orderId": "4"} |
    Then the SSE stream receives a notification whose cursor is stored as "last"
    When the cut-off of the tokens of the user "owner" with the policy version 7 is committed
    Then the SSE stream ends within 2 seconds of the commit without a CatchUp signal
    When these notifications are produced:
      | number | type       | user  | data             |
      | 5      | order.paid | owner | {"orderId": "5"} |
    And the history of the user "owner" lists 5 notifications
    And an SSE stream is opened for the user "owner" in the session "s2" with the policy version 7 on "/api/events/stream?types=order.paid&notificationCursor={cursor:last}"
    Then the SSE stream receives exactly the notifications "5" once

  Scenario: A stream of the policy version of the record stays open and one below it ends (D5)
    Given the event types "order.paid" are configured
    And a ready node with a topic and an IAM topic of its own
    And these streams are open:
      | name   | transport | user | session | version |
      | a-low  | SSE       | A    | s1      | 6       |
      | a-same | SSE       | A    | s2      | 7       |
      | a-more | SSE       | A    | s3      | 8       |
    When the cut-off of the tokens of the user "A" with the policy version 7 is committed
    Then the streams "a-low" end within 2 seconds of the commit
    When an "order.paid" event is produced
    Then the streams "a-same, a-more" receive the produced event

  # The grace is 120 s, so that the case does not depend on the default of 30 s or on the start-up time
  # of a slow runner. Only the streams that are registered when a record is applied are reached, which
  # is why the stream opens before the topic exists. The scenario proves the time rule for a record
  # dated before the boot (t0 <= B because the step takes t0 before the node starts) and within the
  # grace of the stream; that the lookup is made for the boot instant B is proven by the test
  # `the_boot_instant_is_read_once_from_the_clock_of_the_adapters_in_application`. The step waits for
  # the tail to run before it commits, so the 2 s start from a tail that reads.

  Scenario: A record from before the boot, within the grace of the stream, ends a stream without a policy version (D6, FR-2)
    Given the environment variable "IAM_CLOSE_GRACE" is set to "120s"
    And the event types "order.paid" are configured
    And the instant t0 is taken before the node starts
    And a ready node with a topic of its own and an IAM topic that does not exist yet
    And these streams are open:
      | name | transport | user | session | version |
      | late | SSE       | A    | s1      |         |
    And the stream was opened before t0 plus 119 seconds
    When the IAM topic is created
    And the revocation of the session "s1" with the policy version 7 is committed with a time 1 seconds before t0
    Then the streams "late" end within 2 seconds of the commit

  Scenario: A record from before the boot and older than the grace of the stream leaves it open (D6, D5)
    Given the environment variable "IAM_CLOSE_GRACE" is set to "120s"
    And the event types "order.paid" are configured
    And the instant t0 is taken before the node starts
    And a ready node with a topic of its own and an IAM topic that does not exist yet
    And these streams are open:
      | name | transport | user | session | version |
      | late | SSE       | A    | s1      |         |
    And the stream was opened before t0 plus 119 seconds
    When the IAM topic is created
    And the revocation of the session "s1" with the policy version 7 is committed with a time 125 seconds before t0
    And the IAM tail has applied the last committed record
    And an "order.paid" event is produced
    Then the streams "late" receive the produced event

  Scenario: A missing IAM topic leaves the health answer and the delivery alone (AC3, default reading)
    Given the event types "order.paid" are configured
    And a ready node with a topic of its own and an IAM topic that does not exist yet
    And these streams are open:
      | name | transport | user | session | version |
      | a1   | SSE       | A    | s1      | 6       |
    Then the IAM tail of the node reports the state "down" with the reason "the topic does not exist"
    When GET request is sent to "/api/health"
    Then the response status code should be 204
    When an "order.paid" event is produced
    Then the streams "a1" receive the produced event

  Scenario: A missing IAM topic fails the health answer when the IAM tail is required (AC3, opt-in reading)
    Given the environment variable "IAM_EVENTS_REQUIRED" is set to "true"
    And the event types "order.paid" are configured
    And a ready node with a topic of its own and an IAM topic that does not exist yet
    Then the IAM tail of the node reports the state "down" with the reason "the topic does not exist"
    When GET request is sent to "/api/health"
    Then the response status code should be 500
    And the response body should contain "iam_events"
