Feature: Notification history
  In order to show what a user missed while they were away
  As a frontend developer
  I want the scoped events of the topic stored per owner and read back over REST

  # The users of a scenario get a suffix of their own, because the scenarios share one Valkey Cluster.

  Scenario: An owner lists, counts, marks and deletes the notifications that are theirs
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When these notifications are produced:
      | number | type       | user  | data                |
      | 1      | order.paid | owner | {"orderId": "A"}    |
      | 2      | order.paid | owner | {"orderId": "B"}    |
      | 3      | order.paid | other | {"orderId": "C"}    |
    And the history of the user "other" lists 1 notification
    And the history of the user "owner" lists 2 notifications
    Then the listed notifications are the numbers "2, 1"
    And the unread count of the user "owner" is 2
    And the unread count of the user "other" is 1
    # Marking one read lowers the count of its owner.
    When the user "owner" sends PUT to "/api/notifications/<id:1>/read"
    Then the response status code should be 204
    And the unread count of the user "owner" is 1
    # A foreign id answers like an unknown one.
    When the user "owner" sends PUT to "/api/notifications/<id:99>/read"
    Then the response status code should be 404
    When the user "owner" sends PUT to "/api/notifications/<id:3>/read"
    Then the response status code should be 404
    And the response body is the body of the response before
    And the unread count of the user "other" is 1
    When the user "owner" sends DELETE to "/api/notifications/<id:2>"
    Then the response status code should be 204
    And the unread count of the user "owner" is 0
    And the history of the user "owner" lists 1 notification
    When the user "other" sends POST to "/api/notifications/mark-all-read"
    Then the response status code should be 204
    And the unread count of the user "other" is 0

  Scenario: The state of an owner is a tag, the newest cursor and the unread count, and the tag follows a change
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
    And the response header "ETag" should contain "d1."
    And the response header "Cache-Control" should contain "no-cache"
    And the response body should contain "newestCursor"
    And the unread count of the user "owner" is 2

  Scenario: The same record published twice is listed once
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When these notifications are produced:
      | number | type       | user  | data             |
      | 1      | order.paid | owner | {"orderId": "A"} |
      | 1      | order.paid | owner | {"orderId": "A"} |
      | 2      | order.paid | owner | {"orderId": "B"} |
    And the history of the user "owner" lists 2 notifications
    Then the listed notifications are the numbers "2, 1"
    And the unread count of the user "owner" is 2

  Scenario: A record that is replayed after its delete stays deleted
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When these notifications are produced:
      | number | type       | user  | data             |
      | 1      | order.paid | owner | {"orderId": "A"} |
    And the history of the user "owner" lists 1 notification
    And the user "owner" sends DELETE to "/api/notifications/<id:1>"
    Then the response status code should be 204
    # The replay is followed by a record that works as a barrier: the consumer reads the topic in order.
    When these notifications are produced:
      | number | type       | user  | data             |
      | 1      | order.paid | owner | {"orderId": "A"} |
      | 2      | order.paid | owner | {"orderId": "B"} |
    And the history of the user "owner" lists exactly the numbers "2"
    Then the listed notifications are the numbers "2"
    And the unread count of the user "owner" is 1

  Scenario: Only the allow-listed members of a record are listed as parameters
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When these notifications are produced:
      | number | type       | user  | data                                       |
      | 1      | order.paid | owner | {"orderId": "A", "card": "4111111111111111"} |
    And the history of the user "owner" lists 1 notification
    Then the first listed notification has the parameters '{"orderId": "A"}'
    And the response body should not contain "4111111111111111"

  Scenario: A client that was away sees every notification once, newest first
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When 35 "order.paid" notifications of the user "owner" are produced
    And the history of the user "owner" lists 35 notifications
    And the user "owner" sends GET to "/api/notifications?limit=30"
    Then the response status code should be 200
    When the listed notifications are collected
    And the user "owner" reads the next page of 30
    Then the response status code should be 200
    When the listed notifications are collected
    Then the collected notifications are the numbers 35 down to 1

  Scenario: An owner keeps the newest notifications up to the cap and none that is past the TTL
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And the environment variable "HISTORY_CAP" is set to "10"
    And the environment variable "HISTORY_TTL" is set to "1m"
    And a ready node with a topic of its own
    # The record that is two minutes old is past the TTL when it is read, so it is never stored.
    When the notification 98 of type "order.paid" of the user "owner" is produced as if it occurred 120 seconds ago
    And 12 "order.paid" notifications of the user "owner" are produced
    And the history of the user "owner" lists exactly the numbers "12, 11, 10, 9, 8, 7, 6, 5, 4, 3"
    Then the listed notifications are the numbers "12, 11, 10, 9, 8, 7, 6, 5, 4, 3"
    And the unread count of the user "owner" is 10

  Scenario: A notification is gone once its occurrence plus the TTL has passed
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And the environment variable "HISTORY_TTL" is set to "1m"
    And a ready node with a topic of its own
    When the notification 1 of type "order.paid" of the user "owner" is produced as if it occurred 50 seconds ago
    And the history of the user "owner" lists 1 notification
    # About ten seconds later the record is a minute old: the next read prunes it.
    And the history of the user "owner" lists 0 notifications
    Then the unread count of the user "owner" is 0

  Scenario: Owners whose keys lie on three different masters each see their own history
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And the owners "first, second, third" lie on three different masters
    And a ready node with a topic of its own
    When these notifications are produced:
      | number | type       | user   | data             |
      | 1      | order.paid | first  | {"orderId": "A"} |
      | 2      | order.paid | second | {"orderId": "B"} |
      | 3      | order.paid | third  | {"orderId": "C"} |
    And the history of the user "first" lists 1 notification
    And the history of the user "second" lists 1 notification
    And the history of the user "third" lists 1 notification
    Then the unread count of the user "first" is 1
    And the unread count of the user "second" is 1
    And the unread count of the user "third" is 1
    When the user "second" sends PUT to "/api/notifications/<id:2>/read"
    Then the response status code should be 204
    And the unread count of the user "second" is 0
    When the user "third" sends PUT to "/api/notifications/<id:1>/read"
    Then the response status code should be 404
    When the user "third" sends DELETE to "/api/notifications/<id:3>"
    Then the response status code should be 204
    And the history of the user "third" lists 0 notifications
    When the user "first" sends POST to "/api/notifications/mark-all-read"
    Then the response status code should be 204
    And the unread count of the user "first" is 0

  Scenario: A mark-all reaches the stream of its owner as an unread count of zero
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And a ready node with a topic of its own
    When these notifications are produced:
      | number | type       | user  | data             |
      | 1      | order.paid | owner | {"orderId": "A"} |
      | 2      | order.paid | owner | {"orderId": "B"} |
    And the history of the user "owner" lists 2 notifications
    And an SSE subscriber of "notification.unread-count" for the scenario user "owner"
    And the user "owner" sends POST to "/api/notifications/mark-all-read"
    Then the response status code should be 204
    And the SSE subscriber receives the unread count 0

  Scenario: A Valkey Cluster that is down leaves the stream and the health, and the history answers 503
    # The cluster is a URL that nothing listens on: the scenarios share the one cluster of the stack, so a scenario
    # cannot stop it.
    Given the event types "order.paid,notification.unread-count" are configured
    And the notification history keeps "order.paid" with the members "orderId"
    And the environment variable "VALKEY_URLS" is set to "redis://127.0.0.1:1"
    And the environment variable "VALKEY_COMMAND_TIMEOUT" is set to "300ms"
    And a ready node with a topic of its own
    And an SSE subscriber of "order.paid"
    When an "order.paid" event is produced
    Then the SSE subscriber receives the produced "order.paid" events with their id, event and data fields
    When GET request is sent to "/api/health"
    Then the response status code should be 204
    When the user "owner" sends GET to "/api/notifications"
    Then the response status code should be 503
    And the response body should contain "The notification history is unavailable."
