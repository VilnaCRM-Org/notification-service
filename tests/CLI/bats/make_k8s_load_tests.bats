#!/usr/bin/env bats
# Tests of `make k8s-load-tests` (the K6 Job of tests/Load/k8s). A stand-in for kubectl on PATH answers the calls of
# the runner and records them, so no cluster is needed: the tests cover the arguments, the rendered Job, the
# outcome of the Job and the cleanup. Make reports every failed recipe with its own status 2.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=load

setup() {
  _common_setup
  RESULTS_DIR="${BATS_TEST_TMPDIR}/results"
  export K8S_LOAD_RESULTS_DIR="${RESULTS_DIR}"
  FAKE_BIN="${BATS_TEST_TMPDIR}/bin"
  KUBECTL_LOG="${BATS_TEST_TMPDIR}/kubectl.log"
  export KUBECTL_LOG JOB_FILE="${BATS_TEST_TMPDIR}/job.yaml"
  mkdir -p "${FAKE_BIN}"
  : >"${KUBECTL_LOG}"
  cat >"${FAKE_BIN}/kubectl" <<'STUB'
#!/usr/bin/env bash
# Records every call. FAKE_JOB_COUNTS is what `get job` reports as <succeeded>/<failed>; the first
# FAKE_GET_JOB_FAILURES calls of `get job` fail instead (an API-server blip).
echo "$*" >>"${KUBECTL_LOG}"
case "$*" in
  *"get job"*)
    seen="$(grep -c 'get job' "${KUBECTL_LOG}")"
    if [[ ${seen} -le ${FAKE_GET_JOB_FAILURES:-0} ]]; then
      echo "Unable to connect to the server" >&2
      exit 1
    fi
    printf '%s' "${FAKE_JOB_COUNTS:-1/}"
    exit 0
    ;;
esac
case "$*" in
  *"create configmap"*)
    if [[ -n ${FAKE_EXISTING_CONFIGMAP:-} && "$*" == *"${FAKE_EXISTING_CONFIGMAP}"* ]]; then
      echo "Error from server (AlreadyExists): configmaps already exists" >&2
      exit 1
    fi
    if [[ -n ${FAKE_TERM_ON_CONFIGMAP:-} && "$*" == *"${FAKE_TERM_ON_CONFIGMAP}"* ]]; then
      kill -TERM "${PPID}"
    fi
    ;;
  *"create --filename "*) cp "${@: -1}" "${JOB_FILE}" ;;
  *"logs"*) echo "K6 SUMMARY http_req_duration p(99)=3ms" ;;
esac
STUB
  chmod +x "${FAKE_BIN}/kubectl"
  export KUBECTL="${FAKE_BIN}/kubectl"
  export POLL_SECONDS=1
}

teardown() {
  rm -rf -- "${RESULTS_DIR}"
}

@test "k8s-load-tests creates the ConfigMaps and the Job, prints the summary and deletes what it created" {
  run make --no-print-directory k8s-load-tests
  assert_success
  assert_output --partial 'scenario health, profile smoke, service notification-service:8081'
  assert_output --partial 'K6 SUMMARY http_req_duration p(99)=3ms'
  assert_output --partial 'The load test passed.'
  run grep -c -E '^create configmap k6-load-test-[0-9]{14}-[0-9a-f]{6}-(scripts|utils|config) ' "${KUBECTL_LOG}"
  assert_output 3
  assert_file_contains "${JOB_FILE}" '^ *- /loadTests/scripts/health[.]js$'
  assert_file_contains "${JOB_FILE}" '^ *- run_smoke=true$'
  assert_file_contains "${JOB_FILE}" '^ *- run_average=false$'
  assert_file_contains "${JOB_FILE}" '^ *- run_stress=false$'
  assert_file_contains "${JOB_FILE}" '^ *- run_spike=false$'
  run grep -c -F 'K6_OUT' "${JOB_FILE}"
  assert_output 0
  run grep -c -e ' # prometheus-remote-write$' "${JOB_FILE}"
  assert_output 0
  assert_file_contains "${KUBECTL_LOG}" 'delete job k6-load-test-'
  assert_file_contains "${KUBECTL_LOG}" 'delete configmap k6-load-test-[0-9]\{14\}-[0-9a-f]\{6\}-scripts k6-load-test-[0-9]\{14\}-[0-9a-f]\{6\}-utils k6-load-test-[0-9]\{14\}-[0-9a-f]\{6\}-config'
}

@test "k8s-load-tests names the ConfigMaps after the Job so that runs in one namespace stay apart" {
  run make --no-print-directory k8s-load-tests
  assert_success
  job="$(sed -n -E 's/^Starting the Job (k6-load-test-[0-9]+-[0-9a-f]+):.*/\1/p' <<<"${output}")"
  [[ -n ${job} ]]
  assert_file_contains "${JOB_FILE}" "^  name: ${job}\$"
  assert_file_contains "${JOB_FILE}" "^ *name: ${job}-scripts\$"
  assert_file_contains "${JOB_FILE}" "^ *name: ${job}-utils\$"
  assert_file_contains "${JOB_FILE}" "^ *name: ${job}-config\$"
  run grep -c -E 'name: k6-load-test-(scripts|utils|config)$' "${JOB_FILE}"
  assert_output 0
}

@test "k8s-load-tests passes the scenario, the profile, the namespace and the service to the Job" {
  run make --no-print-directory k8s-load-tests scenario=subscriptions profile=all namespace=perf api_host=gateway.edge api_port=8080
  assert_success
  assert_file_contains "${KUBECTL_LOG}" '^[-][-]namespace perf create configmap k6-load-test-[0-9]\{14\}-[0-9a-f]\{6\}-scripts'
  assert_file_contains "${JOB_FILE}" '^ *- /loadTests/scripts/subscriptions[.]js$'
  assert_file_contains "${JOB_FILE}" '^ *- run_smoke=true$'
  assert_file_contains "${JOB_FILE}" '^ *- run_average=true$'
  assert_file_contains "${JOB_FILE}" '^ *- run_stress=true$'
  assert_file_contains "${JOB_FILE}" '^ *- run_spike=true$'
  assert_file_contains "${JOB_FILE}" "^ *value: 'gateway[.]edge'\$"
  assert_file_contains "${JOB_FILE}" "^ *value: '8080'\$"
}

@test "k8s-load-tests reads a profile name as the profile of the health scenario" {
  run make --no-print-directory k8s-load-tests scenario=smoke
  assert_success
  assert_output --partial 'scenario health, profile smoke'
}

@test "k8s-load-tests exports to Prometheus remote write only when a URL is given" {
  run make --no-print-directory k8s-load-tests remote_write_url=http://prometheus:9090/api/v1/write
  assert_success
  assert_file_contains "${JOB_FILE}" '^ *- name: K6_OUT$'
  assert_file_contains "${JOB_FILE}" '^ *value: experimental-prometheus-rw$'
  assert_file_contains "${JOB_FILE}" '^ *- name: K6_PROMETHEUS_RW_SERVER_URL$'
  assert_file_contains "${JOB_FILE}" "^ *value: 'http://prometheus:9090/api/v1/write'\$"
  run grep -c -e ' # prometheus-remote-write$' "${JOB_FILE}"
  assert_output 0
}

@test "k8s-load-tests fails when the Job fails, after printing the summary and cleaning up" {
  FAKE_JOB_COUNTS='/1' run make --no-print-directory k8s-load-tests
  assert_failure 2
  assert_output --partial 'K6 SUMMARY'
  assert_output --partial 'The load test failed'
  assert_file_contains "${KUBECTL_LOG}" 'delete job k6-load-test-'
}

@test "k8s-load-tests survives a failed poll of the Job and still reports the result" {
  FAKE_GET_JOB_FAILURES=2 run make --no-print-directory k8s-load-tests
  assert_success
  assert_output --partial 'The load test passed.'
  assert_output --partial 'K6 SUMMARY'
  run grep -c 'get job' "${KUBECTL_LOG}"
  assert_output 3
}

@test "k8s-load-tests stops waiting after repeated failed polls but still collects the log and cleans up" {
  FAKE_GET_JOB_FAILURES=100 run make --no-print-directory k8s-load-tests
  assert_failure 2
  assert_output --partial 'K6 SUMMARY'
  assert_output --partial '12 times in a row'
  assert_file_contains "${KUBECTL_LOG}" 'delete job k6-load-test-'
}

@test "k8s-load-tests fails when the Job does not finish in time" {
  FAKE_JOB_COUNTS='/' run make --no-print-directory k8s-load-tests job_timeout=1
  assert_failure 2
  assert_output --partial 'did not finish within 1 seconds'
}

@test "k8s-load-tests fails on a name collision and deletes only what it created" {
  FAKE_EXISTING_CONFIGMAP='-utils' run make --no-print-directory k8s-load-tests
  assert_failure 2
  assert_output --partial 'AlreadyExists'
  run grep -c -E '^create --filename' "${KUBECTL_LOG}"
  assert_output 0
  assert_file_contains "${KUBECTL_LOG}" 'delete configmap k6-load-test-[0-9]\{14\}-[0-9a-f]\{6\}-scripts --ignore-not-found$'
  run grep -c -E '^delete job|-utils$|-config$' "${KUBECTL_LOG}"
  assert_output 0
}

@test "k8s-load-tests deletes a ConfigMap whose creation a TERM interrupted" {
  FAKE_TERM_ON_CONFIGMAP='-scripts' run make --no-print-directory k8s-load-tests
  assert_failure 2
  run grep -c -E '^create (configmap k6-load-test-[0-9]{14}-[0-9a-f]{6}-(utils|config)|--filename)' "${KUBECTL_LOG}"
  assert_output 0
  assert_file_contains "${KUBECTL_LOG}" 'delete configmap k6-load-test-[0-9]\{14\}-[0-9a-f]\{6\}-scripts --ignore-not-found$'
}

@test "k8s-load-tests keeps the Job and the ConfigMaps with keep_job=true" {
  run make --no-print-directory k8s-load-tests keep_job=true
  assert_success
  assert_output --regexp 'Kept the Job k6-load-test-[0-9]{14}-[0-9a-f]{6} and the ConfigMaps k6-load-test-[0-9]{14}-[0-9a-f]{6}-scripts k6-load-test-[0-9]{14}-[0-9a-f]{6}-utils k6-load-test-[0-9]{14}-[0-9a-f]{6}-config'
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

@test "k8s-load-tests accepts an @ that is only in the query of the remote-write URL" {
  run make --no-print-directory k8s-load-tests 'remote_write_url=http://prometheus:9090?tenant=a@b'
  assert_success
  assert_file_contains "${JOB_FILE}" "^ *value: 'http://prometheus:9090[?]tenant=a@b'\$"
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
  run make --no-print-directory k8s-load-tests 'remote_write_url=http://user:secret@prometheus:9090/api/v1/write'
  assert_failure 2
  assert_output --partial 'must not carry credentials'
  run grep -c . "${KUBECTL_LOG}"
  assert_output 0
}

@test "k8s-load-tests names the missing client when kubectl is not installed" {
  KUBECTL="${BATS_TEST_TMPDIR}/no-such-kubectl" run make --no-print-directory k8s-load-tests
  assert_failure 2
  assert_output --partial 'no-such-kubectl is not installed'
}
