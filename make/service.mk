# Targets of this service. The Makefile loads this file with `-include`; the template ships none, so a template
# sync never changes it. Every target here has a row in docs/make-targets-service.md.

.PHONY: ensure-kafka kafka-tls-dir

# Where the tests read the certificates of the TLS test broker. Absolute, so that a test run in a copy of the tree
# (cargo-mutants) finds them; the development container sets its own value (docker-compose.override.yml).
export KAFKA_TLS_TEST_DIR ?= $(CURDIR)/target/kafka-tls

kafka-tls-dir: ## Create target/kafka-tls, where the TLS test broker writes its certificates and the tests read them
	mkdir -p target/kafka-tls

ensure-kafka: kafka-tls-dir ## Start the Kafka brokers (plain and TLS) with their host listeners unless this shell is the development container
	[ "$(IN_DEV_CONTAINER)" = 1 ] || $(DOCKER_COMPOSE) -f docker-compose.yml -f docker-compose.override.yml -f docker-compose.kafka-host.yml up --detach --wait kafka kafka-tls

# The development environment starts the TLS test broker with the rest of it.
start: kafka-tls-dir

# The test targets that need services (integration, coverage, end-to-end, mutation) start the broker first.
ensure-deps: ensure-kafka
