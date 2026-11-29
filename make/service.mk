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

# Tool images and the schema source of the chart gate, with tag and digest like the images of make/tool-versions.mk.
# helm-unittest ships Helm itself, so one image lints, tests and renders the chart.
export HELM_UNITTEST_IMAGE := helmunittest/helm-unittest:4.3.2-1.3.0@sha256:417b0cd795f7448a0489d4434997b032074a8c89268abc35f37a334621dd224e
export KUBECONFORM_IMAGE := ghcr.io/yannh/kubeconform:v0.8.0@sha256:faffaf43f95aa6425306e1ab8d6fcad72acb9049158f38e574c085ea1ec0f64e
# The Kubernetes version of the schemas, and the commit of datreeio/CRDs-catalog that holds the Strimzi and the
# Prometheus Operator schemas (a commit, not a branch, so that the check does not change on its own).
export KUBERNETES_SCHEMA_VERSION := 1.32.0
export CRD_CATALOG_COMMIT := b50f3fbc45169a14b6d2d3f767b32fd96ef4a3fa

validate-helm-chart: ## Lint, unit-test and schema-check the Helm chart and the Strimzi examples
	$(REQUIRE_DOCKER)
	scripts/validate-helm-chart.sh "$(HELM_CHART_DIR)" "$(HELM_EXAMPLES_DIR)"
