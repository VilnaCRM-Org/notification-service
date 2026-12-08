@S5 @org
Feature: A client that was away reads exactly what it missed
  In order to show neither a gap nor a duplicate after a reconnect
  As a CRM client that was offline
  I want the events that I missed and no others, through the gateway

  # The types are registered with a history that keeps the type code only, so a replayed frame carries an empty
  # `data` and the checks go by the envelope id. The reads of one scenario share one deadline each. The Background
  # waits until REST lists the three events, so the stream, which waits for the history consumer, replays all three
  # before its `live` signal.

  Background:
    Given user A has a catch-up stream through the gateway from the cursor 0
    When the stand-in producer writes one notification event for user A
    And user A reads that event on the stream and stores its stream id and its cursor
    And user A disconnects
    And the stand-in producer writes three notification events for user A
    Then the harness knows the three ids
    And the history store lists the three events after the stored cursor

  Scenario: A reconnect with Last-Event-ID delivers the three events once each, in order
    When user A reconnects on SSE with the stored stream id as Last-Event-ID
    Then user A receives exactly the three events once each, in order, and none that she had before

  Scenario: A reconnect with the stored cursor replays the three notifications on every transport and then goes live
    When user A reconnects on SSE, WebSocket and GraphQL with the stored cursor
    Then each transport replays exactly the three notifications once with their cursors and then signals live
    When the stand-in producer writes a fourth notification event for user A
    Then each of the three streams receives the fourth event once

  Scenario: The REST catch-up through the gateway returns the same three notifications
    When user A reads the notifications after the stored cursor through the gateway
    Then the page lists the same three notifications and its resume cursor is the cursor of the last one

  # The documented 409 problem on REST and the `reset` signal on a stream differ in shape and are not compared with
  # each other (ADR 0031 D4): each pair is compared with itself.
  Scenario: The cursor of another user and a forged cursor are refused alike and reveal nothing
    Given user B has a stored notification and a cursor of that owner
    Then the REST answers for the cursor of user B and for a forged cursor are the same 409 problem
    And each stream transport answers the cursor of user B and a forged cursor alike and reveals nothing of the other owner
