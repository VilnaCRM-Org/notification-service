Feature: Notification catch-up
  In order to show what a user missed while they were away
  As a frontend developer
  I want to resume the notifications of an owner after a cursor over REST, GraphQL and a stream

  # The users of a scenario get a suffix of their own, because the scenarios share one Valkey Cluster.
  # A cursor is stored under a name, and {cursor:name} in a path or a document stands for it.

  Scenario: A client that was away reads exactly what it missed, oldest first, on either node (AC1)
    Given the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    And a second node reads the same topic with the same settings
    When 5 "order.paid" notifications of the user "owner" are produced
    And the history of the user "owner" lists 5 notifications
    And the user "owner" sends GET to "/api/notifications?limit=100"
    And the resume cursor of the response is stored as "c5"
    And these notifications are produced:
      | number | type       | user  | data             |
      | 6      | order.paid | owner | {"orderId": "6"} |
      | 7      | order.paid | owner | {"orderId": "7"} |
      | 8      | order.paid | owner | {"orderId": "8"} |
      | 9      | order.paid | owner | {"orderId": "9"} |
    And the history of the user "owner" lists 9 notifications
    And the user "owner" sends GET to "/api/notifications?after={cursor:c5}" on the first node
    Then the response status code should be 200
    And the listed notifications are the numbers "6, 7, 8, 9"
    When the user "owner" sends GET to "/api/notifications?after={cursor:c5}" on the second node
    Then the response status code should be 200
    And the listed notifications are the numbers "6, 7, 8, 9"
    And the JSON member "retentionGap" of the response is false

  Scenario: A stream opened with the cursor delivers every notification once, one produced during the replay too (AC2)
    Given the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When 5 "order.paid" notifications of the user "owner" are produced
    And the history of the user "owner" lists 5 notifications
    And the user "owner" sends GET to "/api/notifications?limit=100"
    And the resume cursor of the response is stored as "c5"
    And these notifications are produced:
      | number | type       | user  | data             |
      | 6      | order.paid | owner | {"orderId": "6"} |
      | 7      | order.paid | owner | {"orderId": "7"} |
      | 8      | order.paid | owner | {"orderId": "8"} |
      | 9      | order.paid | owner | {"orderId": "9"} |
    And the history of the user "owner" lists 9 notifications
    And an SSE stream is opened for the user "owner" on "/api/events/stream?types=order.paid&notificationCursor={cursor:c5}"
    And these notifications are produced:
      | number | type       | user  | data              |
      | 10     | order.paid | owner | {"orderId": "10"} |
    Then the SSE stream receives exactly the notifications "6, 7, 8, 9, 10" once

  Scenario: A time older than the memory window of the stream still returns every stored notification (AC3)
    Given the event types "order.paid,order.shipped" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And the environment variable "EVENT_WINDOW_MAX_EVENTS" is set to "5"
    And a ready node with a topic of its own
    When the notification 1 of type "order.paid" of the user "owner" is produced as if it occurred 10800 seconds ago
    And the notification 2 of type "order.paid" of the user "owner" is produced as if it occurred 10800 seconds ago
    And 12 "order.shipped" events are produced
    And these notifications are produced:
      | number | type       | user  | data             |
      | 3      | order.paid | owner | {"orderId": "3"} |
      | 4      | order.paid | owner | {"orderId": "4"} |
      | 5      | order.paid | owner | {"orderId": "5"} |
    And the history of the user "owner" lists 5 notifications
    Then the memory window of the node has passed the first 10 records
    When the user "owner" sends GET to "/api/notifications?since={since:3600}"
    Then the response status code should be 200
    And the listed notifications are the numbers "3, 4, 5"

  Scenario: Another user's cursor and a forged one are refused alike, on REST and on a stream (AC4)
    Given the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When these notifications are produced:
      | number | type       | user  | data             |
      | 1      | order.paid | owner | {"orderId": "A"} |
      | 2      | order.paid | other | {"orderId": "B"} |
    And the history of the user "owner" lists 1 notification
    And the history of the user "other" lists 1 notification
    And the user "owner" sends GET to "/api/notifications?limit=100"
    And the resume cursor of the response is stored as "owner"
    And the user "other" sends GET to "/api/notifications?after={cursor:owner}"
    Then the response status code should be 409
    When the user "other" sends GET to "/api/notifications?after=n1.00000000000000ff.1043"
    Then the response status code should be 409
    And the response body is the body of the response before
    When an SSE stream is opened for the user "other" on "/api/events/stream?types=order.paid&notificationCursor={cursor:owner}"
    Then the SSE stream receives the CatchUp signal with the status "reset"
    When an SSE stream is opened for the user "other" on "/api/events/stream?types=order.paid&notificationCursor=n1.00000000000000ff.1043"
    Then the SSE stream receives the CatchUp signal with the status "reset"

  Scenario: The state route answers 304 for the current tag and the tag follows every change (AC5)
    Given the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When these notifications are produced:
      | number | type       | user  | data             |
      | 1      | order.paid | owner | {"orderId": "A"} |
      | 2      | order.paid | owner | {"orderId": "B"} |
    And the history of the user "owner" lists 2 notifications
    And the user "owner" sends GET to "/api/notifications/state"
    Then the response status code should be 200
    When the ETag of the response is remembered
    And the user "owner" sends GET to "/api/notifications/state" with the remembered ETag
    Then the response status code should be 304
    And the response body is empty
    When these notifications are produced:
      | number | type       | user  | data             |
      | 3      | order.paid | owner | {"orderId": "C"} |
    And the history of the user "owner" lists 3 notifications
    And the user "owner" sends GET to "/api/notifications/state"
    Then the ETag of the response differs from the remembered one
    When the user "owner" sends PUT to "/api/notifications/<id:1>/read"
    And the user "owner" sends GET to "/api/notifications/state"
    Then the ETag of the response differs from the remembered one
    When the user "owner" sends DELETE to "/api/notifications/<id:2>"
    And the user "owner" sends GET to "/api/notifications/state"
    Then the ETag of the response differs from the remembered one

  Scenario: A cursor below what the cap kept, and a time older than the TTL, report a retention gap (AC6)
    Given the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And the environment variable "HISTORY_CAP" is set to "10"
    And the environment variable "HISTORY_TTL" is set to "1h"
    And a ready node with a topic of its own
    When 3 "order.paid" notifications of the user "owner" are produced
    And the history of the user "owner" lists 3 notifications
    And the user "owner" sends GET to "/api/notifications?limit=100"
    And the resume cursor of the response is stored as "c3"
    And these notifications are produced:
      | number | type       | user  | data              |
      | 4      | order.paid | owner | {"orderId": "4"}  |
      | 5      | order.paid | owner | {"orderId": "5"}  |
      | 6      | order.paid | owner | {"orderId": "6"}  |
      | 7      | order.paid | owner | {"orderId": "7"}  |
      | 8      | order.paid | owner | {"orderId": "8"}  |
      | 9      | order.paid | owner | {"orderId": "9"}  |
      | 10     | order.paid | owner | {"orderId": "10"} |
      | 11     | order.paid | owner | {"orderId": "11"} |
      | 12     | order.paid | owner | {"orderId": "12"} |
      | 13     | order.paid | owner | {"orderId": "13"} |
      | 14     | order.paid | owner | {"orderId": "14"} |
      | 15     | order.paid | owner | {"orderId": "15"} |
    And the history of the user "owner" lists exactly the numbers "15, 14, 13, 12, 11, 10, 9, 8, 7, 6"
    And the user "owner" sends GET to "/api/notifications?after={cursor:c3}&limit=100"
    Then the response status code should be 200
    And the JSON member "retentionGap" of the response is true
    And the listed notifications are the numbers "6, 7, 8, 9, 10, 11, 12, 13, 14, 15"
    When the user "owner" sends GET to "/api/notifications?since={since:7200}&limit=100"
    Then the response status code should be 200
    And the JSON member "retentionGap" of the response is true

  Scenario: REST and GraphQL answer alike for the same cursor and the same time, and a late notification is returned (AC7)
    Given the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When 3 "order.paid" notifications of the user "owner" are produced
    And the history of the user "owner" lists 3 notifications
    And the user "owner" sends GET to "/api/notifications?limit=100"
    And the resume cursor of the response is stored as "c3"
    And these notifications are produced:
      | number | type       | user  | data             |
      | 4      | order.paid | owner | {"orderId": "4"} |
      | 5      | order.paid | owner | {"orderId": "5"} |
    And the history of the user "owner" lists 5 notifications
    And the user "owner" sends GET to "/api/notifications?after={cursor:c3}&since={since:3600}"
    And the response is remembered as the REST page
    And the user "owner" sends the GraphQL query:
      """
      { notifications(userId: "{user}", after: "{cursor:c3}", since: "{since:3600}") { items { id } nextCursor resumeCursor retentionGap } }
      """
    Then the GraphQL page equals the REST page
    # A late notification: it occurred before the ones the client holds and arrives after them.
    When the user "owner" sends GET to "/api/notifications?after={cursor:c3}"
    And the resume cursor of the response is stored as "c5"
    And the notification 6 of type "order.paid" of the user "owner" is produced as if it occurred 600 seconds ago
    And the history of the user "owner" lists 6 notifications
    And the user "owner" sends GET to "/api/notifications?after={cursor:c5}"
    Then the listed notifications are the numbers "6"

  Scenario: A cursor read from a stream with a view returns, on REST and GraphQL, what matches that view and was not seen
    Given the event types "order.paid,order.shipped" are configured
    And the environment variable "HISTORY_EVENT_TYPES" is set to "order.paid:orderId,order.shipped:orderId"
    And a ready node with a topic of its own
    When these notifications of projects are produced:
      | number | type          | user  | project | data             |
      | 1      | order.paid    | owner | p1      | {"orderId": "1"} |
      | 2      | order.paid    | owner | p2      | {"orderId": "2"} |
      | 3      | order.paid    | owner | p1      | {"orderId": "3"} |
    And the history of the user "owner" lists 3 notifications
    And an SSE stream is opened for the user "owner" on "/api/events/stream?types=order.paid&projectId=p1&notificationCursor=0"
    Then the SSE stream receives the CatchUp signal with the status "live"
    When these notifications of projects are produced:
      | number | type          | user  | project | data             |
      | 4      | order.paid    | owner | p2      | {"orderId": "4"} |
      | 5      | order.paid    | owner | p1      | {"orderId": "5"} |
      | 6      | order.shipped | owner | p1      | {"orderId": "6"} |
      | 7      | order.paid    | owner | p1      | {"orderId": "7"} |
    And the history of the user "owner" lists 7 notifications
    And the user "owner" sends GET to "/api/notifications?after={cursor:stream}&types=order.paid&projectId=p1"
    And the response is remembered as the REST page
    Then the listed notifications are the numbers "5, 7"
    When the user "owner" sends the GraphQL query:
      """
      { notifications(userId: "{user}", after: "{cursor:stream}", types: ["order.paid"], projectId: "p1") { items { id } nextCursor resumeCursor retentionGap } }
      """
    Then the GraphQL page equals the REST page

  Scenario Outline: Parameters that are refused together answer the 409 problem, on REST and on a stream
    Given a ready node with a topic of its own
    When GET request is sent to "<path>"
    Then the response status code should be 409
    And the response header "content-type" should contain "application/problem+json"
    And the response body should contain '"title":"Conflict"'
    And the response body should contain '"type":"/problems/validation-failed"'
    And the response body should contain '"propertyPath":"<parameter>"'
    And the response body should contain '"code":"<code>"'

    Examples:
      | path                                                              | parameter | code     |
      | /api/notifications?userId=conflict-u&cursor=5&after=0             | after     | conflict |
      | /api/notifications?userId=conflict-u&types=order.paid             | types     | conflict |
      | /api/notifications?userId=conflict-u&after=0&projectId=p&withoutProject=true | withoutProject | conflict |
      | /api/events/stream?types=order.paid&notificationCursor=0          | userId    | required |

  Scenario Outline: The catch-up works for owners on each master of the cluster
    Given the owners "first, second, third" lie on three different masters
    And the event types "order.paid" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When 2 "order.paid" notifications of the user "<owner>" are produced
    And the history of the user "<owner>" lists 2 notifications
    And the user "<owner>" sends GET to "/api/notifications?limit=100"
    And the resume cursor of the response is stored as "known"
    And the notification 3 of type "order.paid" of the user "<owner>" is produced as if it occurred 0 seconds ago
    And the history of the user "<owner>" lists 3 notifications
    And the user "<owner>" sends GET to "/api/notifications?after={cursor:known}"
    Then the response status code should be 200
    And the listed notifications are the numbers "3"
    When the user "<owner>" sends GET to "/api/notifications/state"
    Then the response status code should be 200

    Examples:
      | owner  |
      | first  |
      | second |
      | third  |
