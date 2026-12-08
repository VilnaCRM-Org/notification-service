@S2 @org
Feature: A notification of one user reaches that user and nobody else
  In order to keep account events private end to end
  As a CRM user
  I want my password-change notification to reach me through the gateway and nobody else

  # The events are written by the stand-in producer, and the report labels the scenario `producer=stand-in`.
  # The ids of the stand-in are UUID v7, the ids of user-service are v5 (XR-8): the suite never compares the two.
  # The streams are opened without a cursor, so the absence on a stream is fenced by the delivery of a marker.

  Scenario: The password change of user A reaches user A and nobody else, and the history keeps it
    Given user A and user B each have an SSE stream through the gateway for the password change
    Then the recorder shows the subject of each user on the request of that user
    When the stand-in producer writes the password change of user A
    And the stand-in producer then writes a marker password change of user B
    Then user A's stream receives the password change once with the code "password_changed"
    And user B's stream receives only the marker
    And user A's stream never receives the marker
    When user A opens a stream with the notification cursor 0
    Then the stored notification of the first event is replayed once with a cursor

  # The gateway of the pin does not check that the userId of a subscription is the caller's own (XR-2).
  @pending @dep_XR_2
  Scenario: The gateway refuses a stream that names another user's id
    When user B opens an SSE stream through the gateway with the userId of user A
    Then the gateway answers 403

  # user-service changes the password through its API and the same events are asserted (XR-1, XR-3).
  @pending @dep_XR_1 @dep_XR_3
  Scenario: The real producer user-service writes the same events
    Given user A and user B each have an SSE stream through the gateway for the password change
    And user-service is the producer of the scenario
    When user-service changes the password of user A through its API
    Then user A's stream receives the same events as with the stand-in
