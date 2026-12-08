@S1 @org
Feature: A broadcast reaches every connected client on every transport
  In order to never miss an announcement because of how a client is connected
  As a CRM user on any transport
  I want a broadcast to reach my SSE stream, my WebSocket and my GraphQL subscription

  # The events are written by the stand-in producer; the report labels the scenario `producer=stand-in`.
  # Supersedes the smoke feature of story 3.2b (one SSE stream), which story 4.1 deleted.

  Scenario: One broadcast reaches user A and user B on SSE, WebSocket and GraphQL over SSE, and nothing stays open
    Given user A and user B each have an SSE, a WebSocket and a GraphQL stream through the gateway for "crm.broadcast"
    Then all six clients are connected
    When the stand-in producer writes a broadcast with the message "A new version is available", the title "new_version" and the level "info"
    Then each of the six clients receives that broadcast once with the written id, type and data
    When the six clients are closed and the stand-in producer writes a second broadcast
    Then no client of the scenario is open and the service holds no stream of it
