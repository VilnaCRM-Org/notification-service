# Targets of this service. The Makefile loads this file with `-include`; the template ships none, so a template
# sync never changes it. Every target here has a row in docs/make-targets-service.md.

# The image of promtool, tag and digest (the digest was read from the registry on 2026-11-29). It is pinned here and
# not in make/tool-versions.mk, which is protected configuration.
export PROMTOOL_IMAGE := prom/prometheus:v3.5.0@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996

.PHONY: ensure-kafka ensure-valkey kafka-tls-dir validate-alerts ensure-database migrate migrate-rollback create-migration setup-test-db setup-load-test-db

# Where the tests read the certificates of the TLS test broker. Absolute, so that a test run in a copy of the tree
# (cargo-mutants) finds them; the development container sets its own value (docker-compose.override.yml).
export KAFKA_TLS_TEST_DIR ?= $(CURDIR)/target/kafka-tls
# The password of the SCRAM user `notification-service` of the TLS test broker: a local-only value that the broker
# (docker-compose.yml) and the tests read from here, so that no source file holds it.
export KAFKA_TLS_TEST_PASSWORD ?= local-dev-only

kafka-tls-dir: ## Create target/kafka-tls, where the TLS test broker writes its certificates and the tests read them
	mkdir -p target/kafka-tls

ensure-kafka: kafka-tls-dir ## Start the Kafka brokers (plain and TLS) with their host listeners unless this shell is the development container
	[ "$(IN_DEV_CONTAINER)" = 1 ] || $(DOCKER_COMPOSE) -f docker-compose.yml -f docker-compose.override.yml -f docker-compose.kafka-host.yml up --detach --wait kafka kafka-tls

ensure-valkey: ## Start the Valkey Cluster of the host tests (localhost:7001 to 7003) unless this shell is the development container
	[ "$(IN_DEV_CONTAINER)" = 1 ] || $(DOCKER_COMPOSE) -f docker-compose.valkey-host.yml up --detach --wait

# The development environment starts the TLS test broker with the rest of it.
start: kafka-tls-dir

# The test targets that need services (integration, coverage, end-to-end, mutation) start the brokers and the Valkey
# Cluster first.
ensure-deps: ensure-kafka ensure-valkey

# ---------------------------------------------------------------------------------------------------------------
# Database of the notification history (ADR 0030)
# ---------------------------------------------------------------------------------------------------------------
ensure-database: ## Start PostgreSQL with its host port unless this shell is the development container
	[ "$(IN_DEV_CONTAINER)" = 1 ] || $(DOCKER_COMPOSE) -f docker-compose.yml -f docker-compose.override.yml -f docker-compose.database-host.yml up --detach --wait database

migrate: ensure-database ## Apply all pending migrations to the development database
	$(EXEC) cargo run --locked --quiet -p service -- migrate

migrate-rollback: ensure-database ## Revert the most recently applied migration
	$(EXEC) cargo run --locked --quiet -p service -- migrate revert

create-migration: ## Create a reversible migration pair: name=<snake_case_description>
	@test -n "$(name)" || { echo 'Usage: make create-migration name=<snake_case_description>' >&2; exit 2; }
	@printf '%s\n' "$(name)" | grep -Eq '^[a-z][a-z0-9_]*$$' || { echo 'create-migration: name must match ^[a-z][a-z0-9_]*$$' >&2; exit 2; }
	@version=$$(date -u +%Y%m%d%H%M%S); \
	for kind in up down; do \
	  printf -- '-- Add the %s migration script here\n' "$$kind" > "migrations/$${version}_$(name).$$kind.sql"; \
	done; \
	echo "created migrations/$${version}_$(name).up.sql and migrations/$${version}_$(name).down.sql"

setup-test-db: ensure-database ## Drop, create and migrate the test database
	$(REQUIRE_DOCKER)
	$(TEST_ENV) scripts/setup-test-db.sh
	$(EXEC) $(TEST_ENV) cargo run --locked --quiet -p service -- migrate

setup-load-test-db: ## Drop, create and migrate the database of the isolated load-test environment
	$(REQUIRE_DOCKER)
	scripts/setup-load-test-db.sh

# The targets that run the integration tests (directly or through coverage and mutation testing) and the
# end-to-end suite use the test database, so a fresh one is prepared first.
integration-tests e2e-tests tests-with-coverage coverage-xml coverage-html mutation-tests mutation-tests-diff: setup-test-db

# ---------------------------------------------------------------------------------------------------------------
# Helm chart (deploy/helm/notification-service) and the Strimzi examples (deploy/strimzi)
# ---------------------------------------------------------------------------------------------------------------
.PHONY: validate-helm-chart

HELM_CHART_DIR ?= deploy/helm/notification-service
HELM_EXAMPLES_DIR ?= deploy/strimzi

# Not a gate of make ci: a gate target needs an allow rule in the protected .claude/settings.json. The pull-request
# job runs the script of this target (docs/make-targets.md, CI-only steps). The images of the script carry a tag
# and a digest, like those of make/tool-versions.mk.
validate-helm-chart: ## Lint, unit-test and schema-check the Helm chart and the Strimzi examples
	$(REQUIRE_DOCKER)
	scripts/validate-helm-chart.sh "$(HELM_CHART_DIR)" "$(HELM_EXAMPLES_DIR)"

validate-alerts: ## Check the alert rules of deploy/observability with promtool: rules, rule tests, runbook sections
	$(REQUIRE_DOCKER)
	scripts/validate-alerts.sh
