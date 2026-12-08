@S8 @org
Feature: The edge answers the browser rules of the CRM origin
  In order to let a page of the CRM open a stream through the gateway
  As the CRM's maintainer
  I want the preflight, the CORS headers and the security headers proved from the CRM origin

  # The gateway's default CSP is the same string as the service's (`default-src 'none'; frame-ancestors 'none'`).
  # Equal values therefore prove that the client sees the policy of the service, and not which layer wrote it.
  # The recorder's record of the `Origin` that reached the service shows what the gateway forwarded.

  Scenario: The gateway answers the preflight of the CRM origin and nothing reaches the service
    When a page of the CRM origin sends the preflight of the event stream route
    Then the gateway answers 204 with the CRM origin, the methods and the headers of the route policy and a max age
    And no request reaches the service

  Scenario: A stream opened from the CRM origin has one allowed origin and the security headers of the service
    Given user A opens the event stream through the gateway from the CRM origin
    Then the response carries exactly one Access-Control-Allow-Origin equal to the origin and Vary Origin
    And the four security headers of the service reach the client, equal to those of a direct response of the service
    And the recorder shows the CRM origin on the request that reached the service

  Scenario: The preflight of another origin is refused and nothing reaches the service
    When a page of the other origin sends the preflight of the event stream route
    Then the gateway answers 403 with the problem type cors_rejected
    And no request reaches the service

  Scenario: A WebSocket handshake from the CRM origin opens and one from another origin is refused
    When a page of the CRM origin opens the WebSocket of the events through the gateway
    And a page of the other origin opens the WebSocket of the events through the gateway
    Then the handshake is answered 101 and the recorder shows the CRM origin on the request
    And the handshake of the other origin is refused with 403

  # The half of the CSP that belongs to the CRM page is another repository's file (XR-6).
  @pending @dep_XR_6
  Scenario: The connect-src of the CRM page allows the gateway origin
    Given the CRM page is served with its content security policy
    Then its connect-src allows the origin of the gateway
