# Targets of this service. The Makefile loads this file with `-include`; the template ships none, so a template
# sync never changes it. Every target here has a row in docs/make-targets-service.md.

.PHONY: ensure-kafka

ensure-kafka: ## Start the Kafka broker with its host listener unless this shell is the development container
	[ "$(IN_DEV_CONTAINER)" = 1 ] || $(DOCKER_COMPOSE) -f docker-compose.yml -f docker-compose.override.yml -f docker-compose.kafka-host.yml up --detach --wait kafka

# The test targets that need services (integration, coverage, end-to-end, mutation) start the broker first.
ensure-deps: ensure-kafka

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
