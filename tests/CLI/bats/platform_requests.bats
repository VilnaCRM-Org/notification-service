#!/usr/bin/env bats
# Tests of what scripts/check-platform-requests.py compares inside deploy/chart, on a copy of the files that it reads.
# make_service_chart.bats tests the rest of the script through the make target.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=repository

setup() {
  _common_setup
  tree="${BATS_TEST_TMPDIR}/tree"
  mkdir -p "${tree}/deploy"
  (cd "${REPO_ROOT}" && cp -R --parents scripts/check-platform-requests.py deploy/chart deploy/platform deploy/routes \
    deploy/observability crates tests/e2e/org/routes .github/openapi-spec event-types.yaml "${tree}")
}

check() {
  run "${tree}/scripts/check-platform-requests.py"
}

@test "platform-requests: the tree is consistent" {
  check
  assert_success
}

@test "platform-requests: a right that only the chart declares is refused" {
  sed -i 's/operations: \[Read, Write, Describe\]/operations: [Read, Write, Describe, Delete]/' "${tree}/deploy/chart/values.yaml"
  check
  assert_failure
  assert_output --partial 'values.yaml: vilna-service.kafka is not deploy/platform/kafka.yaml, switched off'
}

@test "platform-requests: the shared values may not switch Kafka on for every environment" {
  python3 - "${tree}/deploy/chart/values.yaml" <<'PY'
import sys, yaml
values = yaml.safe_load(open(sys.argv[1], encoding="utf-8"))
values["vilna-service"]["kafka"]["enabled"] = True
yaml.safe_dump(values, open(sys.argv[1], "w", encoding="utf-8"))
PY
  check
  assert_failure
  assert_output --partial 'switched off'
}

@test "platform-requests: an environment may switch Kafka on and add passwords, but no right" {
  python3 - "${tree}/deploy/chart/values-prod.yaml" <<'PY'
import sys, yaml
values = yaml.safe_load(open(sys.argv[1], encoding="utf-8"))
values["vilna-service"]["kafka"] = {"enabled": True, "sealedUsers": {"platform": {"notification-service": "made-up"}}}
yaml.safe_dump(values, open(sys.argv[1], "w", encoding="utf-8"))
PY
  check
  assert_success
  sed -i 's/^    enabled: true$/&\n    acls: []/' "${tree}/deploy/chart/values-prod.yaml"
  check
  assert_failure
  assert_output --partial 'values-prod.yaml: vilna-service.kafka.acls belongs into values.yaml'
}

@test "platform-requests: the same change in both files cannot bring another key or a higher rate" {
  for file in chart/values.yaml platform/kafka.yaml; do
    sed -i 's/producerByteRate: 1048576/producerByteRate: 104857600/; s/^    topics:$/    legacyTopics: []\n&/' "${tree}/deploy/${file}"
  done
  check
  assert_failure
  assert_output --partial 'kafka.yaml: the declaration has the keys'
  assert_output --partial 'kafka.yaml: the user notification-service needs both rates'
  refute_output --partial 'switched off'
}

@test "platform-requests: alerts that differ from the tested ones are refused" {
  sed -i '0,/severity: critical/s//severity: warning/' "${tree}/deploy/chart/files/prometheusrule.yaml"
  check
  assert_failure
  assert_output --partial 'deploy/chart/files/prometheusrule.yaml: is no copy of deploy/observability/prometheusrule.yaml'
}

@test "platform-requests: routes of the chart that differ from the tested ones are refused" {
  sed -i '0,/"enforce"/s//"audit"/' "${tree}/deploy/chart/files/routes.json"
  check
  assert_failure
  assert_output --partial 'deploy/chart/files/routes.json: is no copy of deploy/routes/notification-service.json'
}
