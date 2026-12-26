workspace "Service architecture" "C4 model of the service: system context, containers and components." {
    !identifiers hierarchical
    model {
        properties {
            "structurizr.groupSeparator" "/"
        }
        apiClient = person "API client" "A person or program that calls the REST and GraphQL API and subscribes to events over Server-Sent Events, WebSocket, or GraphQL subscriptions over Server-Sent Events."
        kafka = softwareSystem "Kafka" "The VilnaCRM event bus; the notifications topic, the topic of the unread counts that this service owns (UNREAD_COUNT_TOPIC) and, from the IAM cluster, the IAM topic iam.events.v1 whose revocation events end the streams of a revoked session or user." {
            tags "External"
        }
        valkeyCluster = softwareSystem "Valkey Cluster" "The store of the notification history (one day, the newest 100 notifications of a user, with the arrival index of their catch-up and the progress mark of the consumer); optional, the delivery of events does not need it." {
            tags "External"
        }
        prometheus = softwareSystem "Prometheus" "The monitoring system that scrapes the metrics of the node and evaluates the alert rules of deploy/observability." {
            tags "External"
        }
        traceCollector = softwareSystem "OpenTelemetry collector" "Receives the traces of the node over OTLP/HTTP when OTEL_EXPORTER_OTLP_ENDPOINT is set." {
            tags "External"
        }
        system = softwareSystem "Service" "A VilnaCRM service built from the Rust service template." {
            service = container "Service binary" "Serves REST under /api, GraphQL at /api/graphql, with subscriptions over Server-Sent Events, the SSE and WebSocket event streams at /api/events/stream and /api/events/ws, /api/health, /ping and the Prometheus metrics at /metrics; runs the supervised tail of the Kafka topic; also exports the API contracts." "Rust, axum, tokio" {
                compositionRoot = component "service" "Composition root: CLI, configuration, wiring, router, middleware, OpenAPI document, GraphQL schema and its Server-Sent Events transport, the supervised tail loop and the supervised IAM tail (restarted after a panic, stopped before the hub closes), the readiness probe of the event stream, the metrics route and the OpenTelemetry trace export." "Rust crate"
                group "Shared" {
                    group "Shared/Domain" {
                        sharedDomain = component "shared-domain" "Aggregate root, domain event, bus ports, technical ports, UUID and page value objects." "Rust crate" {
                            tags "Domain"
                        }
                    }
                    group "Shared/Application" {
                        sharedApplication = component "shared-application" "Problem document, problem-aware extractors, fallbacks, request timeout, GraphQL error helpers." "Rust crate" {
                            tags "Application"
                        }
                    }
                    group "Shared/Infrastructure" {
                        sharedInfrastructure = component "shared-infrastructure" "In-process buses, cache adapter, clock, UUID generator." "Rust crate" {
                            tags "Infrastructure"
                        }
                    }
                }
                group "Internal/HealthCheck" {
                    group "Internal/HealthCheck/Domain" {
                        healthCheckDomain = component "health-check-domain" "HealthProbe port, Dependency and HealthReport value objects." "Rust crate" {
                            tags "Domain"
                        }
                    }
                    group "Internal/HealthCheck/Application" {
                        healthCheckApplication = component "health-check-application" "HealthService and the GET /api/health handler." "Rust crate" {
                            tags "Application"
                        }
                    }
                    group "Internal/HealthCheck/Infrastructure" {
                        healthCheckInfrastructure = component "health-check-infrastructure" "The cache probe." "Rust crate" {
                            tags "Infrastructure"
                        }
                    }
                }
                group "Notification/EventStream" {
                    group "Notification/EventStream/Domain" {
                        eventStreamDomain = component "event-stream-domain" "Event, cursor, offset and traceparent value objects, the catch-up cursor, the domain errors, the topic ports, the port OwnerNotifications of the catch-up and the metrics port of the event stream." "Rust crate" {
                            tags "Domain"
                        }
                    }
                    group "Notification/EventStream/Application" {
                        eventStreamApplication = component "event-stream-application" "Event catalog and the list event types query, the envelope parser, the memory window, the tail use case, the hub, the subscriptions with resume and replay, the node status, the GET /api/event-types and GET /api/events/status handlers, the SSE and WebSocket routes GET /api/events/stream and GET /api/events/ws, the GraphQL eventTypes and eventStreamStatus queries, and the GraphQL subscription field events, with the notificationCursor catch-up of the three streams (the feed in front of the subscription), the IAM tail use case that reads the IAM events and the closures it hands to the hub, which ends the SSE, WebSocket (close code 1008) and GraphQL streams of a revoked session or user, and the principal headers of the gateway that identify a stream." "Rust crate" {
                            tags "Application"
                        }
                    }
                    group "Notification/EventStream/Infrastructure" {
                        eventStreamInfrastructure = component "event-stream-infrastructure" "The Kafka adapter of the topic ports: metadata, watermarks, tail and replay readers, and the Kafka connection settings; the Prometheus registry that implements the metrics port." "Rust crate" {
                            tags "Infrastructure"
                        }
                    }
                }
                group "Notification/History" {
                    group "Notification/History/Domain" {
                        historyDomain = component "history-domain" "The history domain errors." "Rust crate" {
                            tags "Domain"
                        }
                    }
                    group "Notification/History/Application" {
                        historyApplication = component "history-application" "The application layer of the notification history." "Rust crate" {
                            tags "Application"
                        }
                    }
                    group "Notification/History/Infrastructure" {
                        historyInfrastructure = component "history-infrastructure" "The adapters of the notification history." "Rust crate" {
                            tags "Infrastructure"
                        }
                    }
                }
                compositionRoot -> sharedApplication "Uses fallbacks and middleware"
                compositionRoot -> sharedInfrastructure "Builds buses and cache"
                compositionRoot -> healthCheckApplication "Mounts the health route"
                compositionRoot -> healthCheckInfrastructure "Registers the probes"
                compositionRoot -> sharedDomain "Wires the bus, clock and UUID ports"
                compositionRoot -> healthCheckDomain "Collects the probes behind the HealthProbe port"
                compositionRoot -> eventStreamApplication "Builds the catalog, window, hub, tail use case, subscriptions and status; mounts the event-types, status, SSE and WebSocket routes and the GraphQL queries and subscription; supervises the tail loop and reads its state for readiness"
                compositionRoot -> eventStreamDomain "Parses EVENT_TYPES into event types, holds the topic readers behind the TopicProbe, TopicTail and TopicReplay ports and implements the OwnerNotifications port, with which a stream reads the owner's notifications for its catch-up"
                compositionRoot -> eventStreamInfrastructure "Parses the Kafka settings and builds the probe, tail and replay readers of the Kafka topic that feed the supervised tail and the replays"
                compositionRoot -> historyApplication "Builds the use cases of the notification history and the state of its routes (the status route and the owner operations, which answer the 503 problem while VALKEY_URLS is unset); supervises the history consumer apart from the tail, so that a Valkey fault never stops delivery"
                compositionRoot -> historyDomain "Holds the history ports (the store, the event source, the unread-count publisher and the metrics) and reports the readiness of the history through the status port"
                compositionRoot -> historyInfrastructure "Parses the history settings and builds the lazily connecting Valkey store, the consumer-group source and the producer of the unread count"
                sharedApplication -> sharedDomain "Uses bus errors"
                sharedInfrastructure -> sharedDomain "Implements bus, cache, clock and UUID ports"
                healthCheckDomain -> sharedDomain "Uses the shared error type"
                healthCheckApplication -> healthCheckDomain "Runs probes through the HealthProbe port"
                healthCheckApplication -> sharedApplication "Returns problem documents"
                healthCheckApplication -> sharedDomain "Formats the error chain of a failed probe"
                healthCheckInfrastructure -> healthCheckDomain "Implements HealthProbe"
                healthCheckInfrastructure -> sharedDomain "Uses the Cache port"
                eventStreamDomain -> sharedDomain "Uses the shared error type in the topic ports"
                eventStreamApplication -> eventStreamDomain "Pages the catalog of event types and reads the topic through the TopicProbe, TopicTail and TopicReplay ports into stored events by cursor"
                eventStreamApplication -> sharedDomain "Answers through the query bus ports, pages by PageRequest and reads the time from the Clock port"
                eventStreamApplication -> sharedApplication "Uses extractors, problem documents and the GraphQL error helper"
                eventStreamInfrastructure -> eventStreamDomain "Implements the topic ports"
                eventStreamInfrastructure -> sharedDomain "Uses the shared error type"
                historyApplication -> historyDomain "Turns event records into notifications and runs the owner operations through the ports of the history"
                historyApplication -> sharedApplication "Uses extractors, problem documents and the GraphQL error helper"
                historyApplication -> sharedDomain "Reads the time from the Clock port"
                historyInfrastructure -> historyDomain "Implements the NotificationRepository, EventSource and UnreadPublisher ports"
                historyInfrastructure -> sharedDomain "Reads the time and the identifiers of the unread count through the Clock and UuidGenerator ports"
            }
        }
        apiClient -> system.service "Calls the REST and GraphQL API and subscribes to events over SSE, WebSocket and GraphQL subscriptions over SSE" "HTTP, JSON, Server-Sent Events, WebSocket"
        system.service.eventStreamInfrastructure -> kafka "Reads the notifications topic, the IAM topic iam.events.v1 (the IAM tail) and the topic of the unread counts from" "Kafka protocol, krafka"
        system.service.historyInfrastructure -> kafka "Reads the notifications topic in a consumer group and commits its offsets after the notifications are stored" "Kafka protocol, krafka"
        system.service.historyInfrastructure -> kafka "Writes the unread count of an owner to the topic of the unread counts, or to the notifications topic while that is not set, as a notification.unread-count record, after every change of the history" "Kafka protocol, krafka"
        system.service.compositionRoot -> valkeyCluster "Reads the owner's notifications for the catch-up of a stream, through the OwnerNotifications port that it implements over the notification repository and the progress mark of the history consumer" "RESP over TCP, optionally TLS, redis crate cluster client"
        system.service.historyInfrastructure -> valkeyCluster "Stores and reads the notifications in, one hash slot for each owner, through Lua scripts, and probes with PING" "RESP over TCP, optionally TLS, redis crate cluster client"
        prometheus -> system.service "Scrapes the metrics of every node from" "HTTP, Prometheus text exposition format"
        system.service.compositionRoot -> traceCollector "Exports the spans of the node to" "OTLP/HTTP, protobuf, rustls"
    }
    views {
        systemContext system "SystemContext" "The service, its callers and the systems it depends on." {
            include *
            autolayout lr
        }
        container system "Containers" "The service binary." {
            include *
            autolayout lr
        }
        component system.service "Components" "One component per workspace crate, grouped by bounded context and layer." {
            include *
            autolayout tb
        }
        styles {
            element "Person" {
                shape Person
            }
            element "External" {
                background #999999
                color #ffffff
            }
            element "Domain" {
                background #2e7d32
                color #ffffff
            }
            element "Application" {
                background #1565c0
                color #ffffff
            }
            element "Infrastructure" {
                background #6a1b9a
                color #ffffff
            }
        }
    }
}
