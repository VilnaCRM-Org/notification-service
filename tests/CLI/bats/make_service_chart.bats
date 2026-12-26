#!/usr/bin/env bats
# Tests of the check of the chart for the VilnaCRM clusters (`make validate-service-chart`): the passing run, which no
# workflow job repeats, and one negative test for each kind of step: the library, the chart, the requests.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=repository

setup() {
  _common_setup
}

teardown() {
  restore_planted
}

# Plants a copy of a tracked file, changed by a sed expression that must change something.
plant_sed() { # <file> <expression>
  local changed="${BATS_TEST_TMPDIR}/changed"
  sed "$2" "$1" >"${changed}"
  run ! cmp --silent "$1" "${changed}"
  plant_replace "$1" "${changed}"
}

@test "validate-service-chart: the chart, the route file and the requests of the tree are valid" {
  require_docker
  run make --no-print-directory validate-service-chart
  assert_success
  assert_output --partial 'everything is valid'
}

@test "validate-service-chart: a library with another digest than the signed one is refused" {
  require_docker
  plant_sed deploy/chart/vilna-service.digest 's/^sha256:.*/sha256:0000000000000000000000000000000000000000000000000000000000000000/'
  run make --no-print-directory validate-service-chart
  assert_failure
  assert_output --partial 'no signatures found'
  assert_output --partial 'the signature of the library does not verify'
}

@test "validate-service-chart: a weaker rollout fails the unit tests of the chart" {
  require_docker
  plant_sed deploy/chart/values.yaml 's/^minReadySeconds: 30$/minReadySeconds: 0/'
  run make --no-print-directory validate-service-chart
  assert_failure
  assert_output --partial 'helm unittest failed'
}

@test "validate-service-chart: a Kafka right that the service does not need is refused" {
  require_command python3
  plant_sed deploy/platform/kafka.yaml 's/operations: \[Read, Write, Describe\]/operations: [Read, Write, Describe, Alter]/'
  run python3 scripts/check-platform-requests.py
  assert_failure 1
  assert_output --partial 'kafka.yaml: the ACLs grant'
}

@test "validate-service-chart: an ACL with an unknown key is refused" {
  require_command python3
  plant_sed deploy/platform/kafka.yaml 's/^        name: iam.events.v1$/&\n        host: anywhere/'
  run python3 scripts/check-platform-requests.py
  assert_failure 1
  assert_output --partial 'kafka.yaml: an ACL has the keys'
}

@test "validate-service-chart: an ACL that covers more than its literal name is refused" {
  require_command python3
  plant_sed deploy/platform/kafka.yaml '/^        name: iam.events.v1$/,/pattern:/s/pattern: literal/pattern: prefixed/'
  run python3 scripts/check-platform-requests.py
  assert_failure 1
  assert_output --partial 'the ACL on iam.events.v1 covers more than its literal name'
}

@test "validate-service-chart: a write to the topic of another service is refused" {
  require_command python3
  plant_sed deploy/platform/kafka.yaml 's/operations: \[Read, Describe\]/operations: [Read, Write, Describe]/'
  run python3 scripts/check-platform-requests.py
  assert_failure 1
  assert_output --partial 'kafka.yaml: the ACLs grant'
}

@test "pull-service-library.sh: a package with another digest than the recorded one is refused" {
  local chart="${BATS_TEST_TMPDIR}/chart" stub="${BATS_TEST_TMPDIR}/bin"
  cp -R deploy/chart "${chart}"
  rm -rf -- "${chart}/charts"
  mkdir -p "${stub}"
  # A helm that writes the package and reports the digest in SERVED, as `helm pull` does.
  cat >"${stub}/helm" <<'STUB'
#!/usr/bin/env bash
while [[ $# -gt 0 ]]; do
  case "$1" in
    --version) version="$2" ;;
    --destination) directory="$2" ;;
  esac
  shift
done
touch "${directory}/vilna-service-${version}.tgz"
echo "Digest: ${SERVED}"
STUB
  chmod +x "${stub}/helm"

  SERVED="sha256:$(printf '0%.0s' {1..64})" PATH="${stub}:${PATH}" run scripts/pull-service-library.sh "${chart}"
  assert_failure 1
  assert_output --partial 'the registry serves another digest'
  assert_not_exists "${chart}/charts"

  SERVED="$(cat deploy/chart/vilna-service.digest)" PATH="${stub}:${PATH}" run scripts/pull-service-library.sh "${chart}"
  assert_success
  assert_exists "${chart}"/charts/vilna-service-*.tgz
}

# The check with a stand-in for every tool that reaches a registry or the network, for the answers of kubeconform:
# each argument is the answer of one call, the last one repeats. The number of calls is in ${calls}.
check_with_answers() {
  local bin="${BATS_TEST_TMPDIR}/bin" library="${BATS_TEST_TMPDIR}/library"
  calls="${BATS_TEST_TMPDIR}/calls"
  require_command python3
  mkdir -p "${bin}" "${library}"
  : >"${calls}"
  printf '%s\n' "$@" >"${BATS_TEST_TMPDIR}/answers"
  printf 'version: %s\n' \
    "$(awk '$3 == "vilna-service" { found = 1 } found && $1 == "version:" { print $2; exit }' deploy/chart/Chart.yaml)" \
    >"${library}/Chart.yaml"
  cat >"${bin}/docker" <<'EOF'
#!/usr/bin/env bash
[[ "$*" == *kubeconform* ]] || exit 0
echo call >>"${CALLS}"
line=$(wc -l <"${CALLS}")
answer=$(sed -n "${line}p" "${ANSWERS}")
case "${answer:-$(tail -n 1 "${ANSWERS}")}" in
  valid) echo 'Valid: 1' ;;
  invalid) echo 'Invalid: 1'; exit 1 ;;
  download) echo 'x failed validation: failed downloading schema at y'; exit 1 ;;
  broken) exit 125 ;;
esac
EOF
  # The other tools always succeed.
  printf '#!/usr/bin/env bash\nexit 0\n' | tee "${bin}/curl" "${bin}/sha256sum" >"${bin}/python3"
  chmod +x "${bin}"/*
  run env PATH="${bin}:${PATH}" CI= CALLS="${calls}" ANSWERS="${BATS_TEST_TMPDIR}/answers" SCHEMA_RETRY_SECONDS=0 \
    VILNA_SERVICE_CHART_DIR="${library}" DOCKER=docker scripts/validate-service-chart.sh
}

@test "validate-service-chart: a failed schema download is tried again and may recover" {
  check_with_answers download download valid
  assert_success
  assert_output --partial 'everything is valid'
  # Six rendered files, and two more calls for the first.
  assert_equal "$(wc -l <"${calls}")" 8
}

@test "validate-service-chart: a schema download that keeps failing fails the check after four tries" {
  check_with_answers download
  assert_failure 1
  assert_output --partial 'kubeconform failed'
  assert_equal "$(wc -l <"${calls}")" 4
}

@test "validate-service-chart: an invalid resource and a broken kubeconform fail the check at once" {
  local answer
  for answer in invalid broken; do
    check_with_answers "${answer}"
    assert_failure 1
    assert_output --partial 'kubeconform failed'
    assert_equal "$(wc -l <"${calls}")" 1
  done
  check_with_answers download invalid
  assert_failure 1
  assert_equal "$(wc -l <"${calls}")" 2
}
