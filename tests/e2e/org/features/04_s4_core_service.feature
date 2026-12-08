@S4 @org @pending @dep_XR_4
Feature: core-service publishes a created customer exactly once
  In order to know that the first publish of core-service is already under test
  As the owner of the customer events
  I want a customer created through core-service to be one envelope on the topic and one event on the stream

  # The tags are on the feature: every scenario inherits them, the runner never starts the feature and never touches
  # the stack. The day core-service publishes (core-service#396 and #397), implement `RealProducer` in
  # `steps/s4.rs` and remove the two tags. core-service names its event id `customer_created_<hex>` and its event
  # `customer.created`; the agreed envelope has a lowercase UUID id and the type `crm.customer.created` (XR-4, XR-8).

  Scenario: A customer created through core-service is written once and delivered once
    Given the owner has an SSE stream through the gateway for the customer events
    And core-service creates a customer through its API with a token that the gateway accepts
    When the broker is paused for one publish attempt and core-service retries the publish
    Then exactly one envelope of the customer exists on the topic, counted by envelope id over the retained topic
    And the owner's stream receives it once
