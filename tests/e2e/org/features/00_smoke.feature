@org @S0
Feature: The stack delivers a written event through the gateway
  In order to know that the producer, the broker, the service and the gateway work together
  As the suite
  I want one event written by the stand-in producer to reach a stream that user A opened through the gateway

  Scenario: A broadcast written with the stand-in reaches user A on SSE
    Given user A has an SSE stream through the gateway for "crm.broadcast"
    When the stand-in producer writes a "crm.broadcast" event
    Then user A's stream shows the written event
