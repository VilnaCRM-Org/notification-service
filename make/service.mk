# Targets of this service. The Makefile loads this file with `-include`; the template ships none, so a template
# sync never changes it. Every target here has a row in docs/make-targets-service.md.

# The image of promtool, tag and digest (the digest was read from the registry on 2026-11-29). It is pinned here and
# not in make/tool-versions.mk, which is protected configuration.
export PROMTOOL_IMAGE := prom/prometheus:v3.5.0@sha256:63805ebb8d2b3920190daf1cb14a60871b16fd38bed42b857a3182bc621f4996

.PHONY: ensure-kafka validate-alerts

ensure-kafka: ## Start the Kafka broker with its host listener unless this shell is the development container
	[ "$(IN_DEV_CONTAINER)" = 1 ] || $(DOCKER_COMPOSE) -f docker-compose.yml -f docker-compose.override.yml -f docker-compose.kafka-host.yml up --detach --wait kafka

# The test targets that need services (integration, coverage, end-to-end, mutation) start the broker first.
ensure-deps: ensure-kafka

validate-alerts: ## Check the alert rules of deploy/observability with promtool: rules, rule tests, runbook sections
	$(REQUIRE_DOCKER)
	scripts/validate-alerts.sh
