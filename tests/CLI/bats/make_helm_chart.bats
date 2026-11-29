#!/usr/bin/env bats
# Negative tests of the Helm chart check (`make validate-helm-chart`, whose script the job `chart` of helm.yml runs):
# each test breaks a copy of the chart or of the Strimzi examples, points the target at the copy with HELM_CHART_DIR
# and HELM_EXAMPLES_DIR, and expects the check to fail with the finding of the step that owns the rule. The passing
# run is the pull-request job `chart`; the check is no gate of `make ci` (docs/make-targets.md, CI-only steps). The
# copy lives below target/, which git ignores, inside the repository, because the check mounts the repository.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=repository

COPY=target/bats-helm-chart

setup() {
  _common_setup
  rm -rf -- "${COPY}"
  mkdir -p "${COPY}"
  cp -R deploy/helm/notification-service "${COPY}/chart"
  cp -R deploy/strimzi "${COPY}/strimzi"
}

teardown() {
  restore_planted
  rm -rf -- "${COPY}"
}

gate() {
  make --no-print-directory validate-helm-chart "HELM_CHART_DIR=${COPY}/chart" "HELM_EXAMPLES_DIR=${COPY}/strimzi"
}

@test "validate-helm-chart: a pod that runs as root fails the unit tests of the chart" {
  require_docker
  sed -i.bak 's/runAsUser: 65532/runAsUser: 0/' "${COPY}/chart/values.yaml"
  run gate
  assert_failure
  assert_output --partial 'runs as the non-root user of the image'
}

@test "validate-helm-chart: an image without a digest fails the lint of the chart" {
  require_docker
  sed -i.bak '/digest: sha256:/d' "${COPY}/chart/ci/minimal-values.yaml"
  run gate
  assert_failure
  assert_output --partial 'image.digest is required'
}

@test "validate-helm-chart: a value that the schema does not know fails the lint of the chart" {
  require_docker
  printf 'replicas: 3\n' >>"${COPY}/chart/ci/full-values.yaml"
  run gate
  assert_failure
  assert_output --partial 'replicas'
}

@test "validate-helm-chart: a Strimzi example that violates its schema fails kubeconform" {
  require_docker
  sed -i.bak 's/^  partitions: 1$/  partitions: one/' "${COPY}/strimzi/kafkatopic.yaml"
  run gate
  assert_failure
  assert_output --partial 'kafkatopic.yaml'
  assert_output --partial 'partitions'
}

@test "validate-helm-chart: a topic with more than one partition is refused" {
  require_docker
  sed -i.bak 's/^  partitions: 1$/  partitions: 3/' "${COPY}/strimzi/kafkatopic.yaml"
  run gate
  assert_failure
  assert_output --partial 'exactly one partition'
}
