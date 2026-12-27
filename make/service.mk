# Targets of this service. The Makefile loads this file with `-include`; the template ships none, so a template
# sync never changes it. Every target here has a row in docs/make-targets-service.md.

# The image of promtool, tag and digest (the digest was read from the registry on 2026-11-29). It is pinned here and
# not in make/tool-versions.mk, which is protected configuration.
export PROMTOOL_IMAGE := prom/prometheus:v3.5.0@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996

.PHONY: ensure-kafka ensure-valkey kafka-tls-dir validate-alerts

# Where the tests read the certificates of the TLS test broker. Absolute, so that a test run in a copy of the tree
# (cargo-mutants) finds them; the development container sets its own value (docker-compose.override.yml).
export KAFKA_TLS_TEST_DIR ?= $(CURDIR)/target/kafka-tls
# The password of the SCRAM user `notification-service` of the TLS test broker: a local-only value that the broker
# (docker-compose.yml) and the tests read from here, so that no source file holds it.
export KAFKA_TLS_TEST_PASSWORD ?= local-dev-only

kafka-tls-dir: ## Create target/kafka-tls, where the TLS test broker writes its certificates and the tests read them
	mkdir -p target/kafka-tls

KAFKA_HOST_FILES := -f docker-compose.yml -f docker-compose.override.yml -f docker-compose.kafka-host.yml

ensure-kafka: kafka-tls-dir ## Start the Kafka brokers (plain and TLS) with their host listeners unless this shell is the development container
	[ "$(IN_DEV_CONTAINER)" = 1 ] || scripts/pull-images.sh $(KAFKA_HOST_FILES) -- kafka kafka-tls
	[ "$(IN_DEV_CONTAINER)" = 1 ] || $(DOCKER_COMPOSE) $(KAFKA_HOST_FILES) up --detach --wait kafka kafka-tls

ensure-valkey: ## Start the Valkey Cluster of the host tests (localhost:7001 to 7003) unless this shell is the development container
	[ "$(IN_DEV_CONTAINER)" = 1 ] || scripts/pull-images.sh -f docker-compose.valkey-host.yml
	[ "$(IN_DEV_CONTAINER)" = 1 ] || $(DOCKER_COMPOSE) -f docker-compose.valkey-host.yml up --detach --wait

# The development environment starts the TLS test broker with the rest of it.
start: kafka-tls-dir

# The test targets that need services (integration, coverage, end-to-end, mutation) start the brokers and the Valkey
# Cluster first.
ensure-deps: ensure-kafka ensure-valkey

# ---------------------------------------------------------------------------------------------------------------
# Helm chart (deploy/helm/notification-service) and the Strimzi examples (deploy/strimzi)
# ---------------------------------------------------------------------------------------------------------------
.PHONY: validate-helm-chart validate-service-chart platform-readiness

HELM_CHART_DIR ?= deploy/helm/notification-service
HELM_EXAMPLES_DIR ?= deploy/strimzi

# Not a gate of make ci: a gate target needs an allow rule in the protected .claude/settings.json. The pull-request
# job runs the script of this target (docs/make-targets.md, CI-only steps). The images of the script carry a tag
# and a digest, like those of make/tool-versions.mk.
validate-helm-chart: ## Lint, unit-test and schema-check the Helm chart and the Strimzi examples
	$(REQUIRE_DOCKER)
	scripts/validate-helm-chart.sh "$(HELM_CHART_DIR)" "$(HELM_EXAMPLES_DIR)"

# Not a gate either, for the same reason. The job `chart` of helm.yml runs the script.
validate-service-chart: ## Check deploy/chart, the route file and the requests to the platform
	$(REQUIRE_DOCKER)
	scripts/validate-service-chart.sh

# Fails until a maintainer has sealed the credentials of the environment, so it is no part of the check above.
PLATFORM_ENV ?= test

platform-readiness: ## Name what the values of PLATFORM_ENV (test or prod) still lack before a release of deploy/chart
	scripts/platform-readiness.py --env "$(PLATFORM_ENV)"

validate-alerts: ## Check the alert rules of deploy/observability with promtool: rules, rule tests, runbook sections
	$(REQUIRE_DOCKER)
	scripts/validate-alerts.sh

# ---------------------------------------------------------------------------------------------------------------
# The org-wide end-to-end suite (issue #25, ADR 0033): the real gateway, IAM, the service, Kafka and the Valkey Cluster
# ---------------------------------------------------------------------------------------------------------------
.PHONY: e2e-org e2e-org-down e2e-org-check

# Not gates of make ci: the list of gates is in the protected make/gates.mk. Each target is a one-line wrapper of
# scripts/e2e-org.sh, which holds the logic and names its variables in its header.
e2e-org: ## Run the org-wide end-to-end suite against the real gateway, IAM, service, Kafka and Valkey Cluster (needs Docker)
	$(REQUIRE_DOCKER)
	scripts/e2e-org.sh run

e2e-org-down: ## Remove the project of the org-wide end-to-end suite and its volumes (needs Docker)
	$(REQUIRE_DOCKER)
	scripts/e2e-org.sh down

e2e-org-check: ## Run the unit tests of the org suite and check its compose files without a Docker daemon
	scripts/e2e-org.sh check
