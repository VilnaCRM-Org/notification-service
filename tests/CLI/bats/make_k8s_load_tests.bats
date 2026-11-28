#!/usr/bin/env bats
# Tests of `make k8s-load-tests` (the K6 Job of tests/Load/k8s). A stand-in for kubectl on PATH answers the calls of
# the runner and records them, so no cluster is needed: the tests cover the arguments, the rendered Job, the
# outcome of the Job and the cleanup. Make reports every failed recipe with its own status 2.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=load

RESULTS_DIR=tests/Load/results/k8s

setup() {
  _common_setup
  FAKE_BIN="${BATS_TEST_TMPDIR}/bin"
  KUBECTL_LOG="${BATS_TEST_TMPDIR}/kubectl.log"
  export KUBECTL_LOG JOB_FILE="${BATS_TEST_TMPDIR}/job.yaml"
  mkdir -p "${FAKE_BIN}"
  : >"${KUBECTL_LOG}"
  cat >"${FAKE_BIN}/kubectl" <<'STUB'
#!/usr/bin/env bash
# Records every call. FAKE_JOB_COUNTS is what `get job` reports as <succeeded>/<failed>.
echo "$*" >>"${KUBECTL_LOG}"
case "$*" in
  *"create configmap"*) echo "apiVersion: v1" ;;
  *"apply --filename -"*) cat >/dev/null ;;
  *"apply --filename "*) cp "${@: -1}" "${JOB_FILE}" ;;
  *"get job"*) printf '%s' "${FAKE_JOB_COUNTS:-1/}" ;;
  *"logs"*) echo "K6 SUMMARY http_req_duration p(99)=3ms" ;;
esac
STUB
  chmod +x "${FAKE_BIN}/kubectl"
  export KUBECTL="${FAKE_BIN}/kubectl"
}

teardown() {
  rm -rf -- "${RESULTS_DIR}"
}

@test "k8s-load-tests applies the ConfigMaps and the Job, prints the summary and deletes what it created" {
  run make --no-print-directory k8s-load-tests
  assert_success
  assert_output --partial 'scenario health, profile smoke, service notification-service:8081'
  assert_output --partial 'K6 SUMMARY http_req_duration p(99)=3ms'
  assert_output --partial 'The load test passed.'
  run grep -c -E '^create configmap k6-load-test-(scripts|utils|config) ' "${KUBECTL_LOG}"
  assert_output 3
  run grep -F -e '- /loadTests/scripts/health.js' -e '- run_smoke=true' -e '- run_average=false' "${JOB_FILE}"
  assert_success
  run grep -c -F 'K6_OUT' "${JOB_FILE}"
  assert_output 0
  assert_file_contains "${KUBECTL_LOG}" 'delete job k6-load-test-'
  assert_file_contains "${KUBECTL_LOG}" 'delete configmap k6-load-test-scripts k6-load-test-utils k6-load-test-config'
}

@test "k8s-load-tests passes the scenario, the profile, the namespace and the service to the Job" {
  run make --no-print-directory k8s-load-tests scenario=subscriptions profile=all namespace=perf api_host=gateway.edge api_port=8080
  assert_success
  assert_file_contains "${KUBECTL_LOG}" '^[-][-]namespace perf create configmap k6-load-test-scripts'
  run grep -F -e '- /loadTests/scripts/subscriptions.js' -e '- run_spike=true' -e "value: 'gateway.edge'" -e "value: '8080'" "${JOB_FILE}"
  assert_success
}

@test "k8s-load-tests reads a profile name as the profile of the health scenario" {
  run make --no-print-directory k8s-load-tests scenario=smoke
  assert_success
  assert_output --partial 'scenario health, profile smoke'
}

@test "k8s-load-tests exports to Prometheus remote write only when a URL is given" {
  run make --no-print-directory k8s-load-tests remote_write_url=http://prometheus:9090/api/v1/write
  assert_success
  run grep -F -e 'experimental-prometheus-rw' -e "value: 'http://prometheus:9090/api/v1/write'" "${JOB_FILE}"
  assert_success
  refute_output --partial 'prometheus-remote-write'
}

@test "k8s-load-tests fails when the Job fails, after printing the summary and cleaning up" {
  FAKE_JOB_COUNTS='/1' run make --no-print-directory k8s-load-tests
  assert_failure 2
  assert_output --partial 'K6 SUMMARY'
  assert_output --partial 'The load test failed'
  assert_file_contains "${KUBECTL_LOG}" 'delete job k6-load-test-'
}

@test "k8s-load-tests fails when the Job does not finish in time" {
  FAKE_JOB_COUNTS='/' run make --no-print-directory k8s-load-tests job_timeout=1
  assert_failure 2
  assert_output --partial 'did not finish within 1 seconds'
}

@test "k8s-load-tests keeps the Job and the ConfigMaps with keep_job=true" {
  run make --no-print-directory k8s-load-tests keep_job=true
  assert_success
  assert_output --partial 'Kept the Job k6-load-test-'
  run grep -c -E '^delete ' "${KUBECTL_LOG}"
  assert_output 0
}

@test "k8s-load-tests refuses an unknown scenario or profile before it calls the cluster" {
  run make --no-print-directory k8s-load-tests scenario=missing
  assert_failure 2
  assert_output --partial "unknown scenario 'missing'"
  run make --no-print-directory k8s-load-tests profile=huge
  assert_failure 2
  assert_output --partial "unknown profile 'huge'"
  run grep -c . "${KUBECTL_LOG}"
  assert_output 0
}

@test "k8s-load-tests refuses a host, a port, a namespace and a URL with unexpected characters" {
  run make --no-print-directory k8s-load-tests 'api_host=a b'
  assert_failure 2
  assert_output --partial 'is not a host name'
  run make --no-print-directory k8s-load-tests api_port=80a
  assert_failure 2
  assert_output --partial 'is not a port number'
  run make --no-print-directory k8s-load-tests 'namespace=Bad_NS'
  assert_failure 2
  assert_output --partial 'is not a namespace name'
  run make --no-print-directory k8s-load-tests 'remote_write_url=ftp://prometheus'
  assert_failure 2
  assert_output --partial 'is not an http or https URL'
}

@test "k8s-load-tests names the missing client when kubectl is not installed" {
  KUBECTL="${BATS_TEST_TMPDIR}/no-such-kubectl" run make --no-print-directory k8s-load-tests
  assert_failure 2
  assert_output --partial 'no-such-kubectl is not installed'
}
