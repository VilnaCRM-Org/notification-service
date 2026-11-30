Feature: Metrics
  In order to operate the notification service without guessing
  As an operator
  I want the node to expose its metrics for Prometheus

  Scenario: A ready node serves the metrics of its event stream
    When GET request is sent to "/metrics"
    Then the response status code should be 200
    And the response header "content-type" should contain "text/plain; version=0.0.4"
    And the response header "cache-control" should contain "no-store"
    And the response body should contain "notification_event_stream_ready 1"
    And the response body should contain "notification_broker_reachable 1"
    And the response body should contain 'notification_subscribers{transport="sse"} 0'
    And the response body should contain "notification_retention_losses_total 0"
    And the response body should contain "notification_fan_out_duration_seconds_count"

  Scenario: The metrics route is not part of the API prefix
    When GET request is sent to "/api/metrics"
    Then the response status code should be 404
