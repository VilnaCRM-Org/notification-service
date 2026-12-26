#!/usr/bin/env bats
# Tests of the two scripts of the nightly run: nightly-plan.sh (run the mutation and Bats suites only when main
# changed since they passed) and nightly-alert.sh (one open issue for each failing scheduled run), and of the rule
# of check-invariants.sh that lets those two gates leave the pull-request workflows. A stand-in for gh answers from
# files and records its calls; nothing reads the network.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=repository

setup() {
  require_command jq
  _common_setup
  bin="${BATS_TEST_TMPDIR}/bin"
  calls="${BATS_TEST_TMPDIR}/calls"
  mkdir -p "${bin}"
  : >"${calls}"
  cat >"${bin}/gh" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${CALLS}"
case "$*" in
  *'/runs?'*) [ "${RUNS_STATUS:-0}" -eq 0 ] || exit "${RUNS_STATUS}"; answer=${RUNS:-'{"workflow_runs":[]}'} ;;
  *'/runs/8/jobs?'*) answer=${NEWER_JOBS-} ;;
  *'/jobs?'*) answer=${JOBS-} ;;
  'issue list'*) answer=${ISSUES:-[]} ;;
  *) exit 0 ;;
esac
# The filter of the script runs for real.
while [ "$1" != --jq ]; do shift; done
jq -r "$2" <<<"${answer}"
EOF
  chmod +x "${bin}/gh"
  runs='{"workflow_runs":[{"id":7}]}'
  passed="$(jobs_of success)"
  issues='[{"number":3,"title":"Scheduled run failed: Weekly verification"},{"number":12,"title":"Scheduled run failed: Nightly verification"}]'
  export CALLS="${calls}" PATH="${bin}:${PATH}"
  export GITHUB_REPOSITORY=o/r GITHUB_SHA=abc GITHUB_EVENT_NAME=schedule
  export RUN_NAME='Nightly verification' RUN_CONCLUSION=failure RUN_URL=https://example.org/run/1
}

teardown() {
  restore_planted
}

# The jobs of a run whose two suites ended with the given conclusion, under the names that scheduled.yml gives them.
jobs_of() {
  require_command jq
  sed -nE '/^  (mutation-tests|bats):$/,/^    name: /s/^    name: (.*)$/\1/p' "${REPO_ROOT}/.github/workflows/scheduled.yml" |
    jq -Rn --arg conclusion "$1" '{jobs: [inputs | {name: ., conclusion: $conclusion}]}'
}

plan() {
  run --separate-stderr env "$@" "${REPO_ROOT}/scripts/ci/nightly-plan.sh"
  assert_success
}

alert() {
  run env "$@" "${REPO_ROOT}/scripts/ci/nightly-alert.sh"
}

@test "nightly-plan: a commit whose suites passed is not tested again" {
  plan RUNS="${runs}" JOBS="${passed}"
  assert_output 'needed=false'
}

@test "nightly-plan: a green run without the suites, no run and an unreadable answer give needed=true" {
  plan RUNS="${runs}" JOBS="$(jobs_of skipped)"
  assert_output 'needed=true'
  plan RUNS=
  assert_output 'needed=true'
  plan RUNS_STATUS=1
  assert_output 'needed=true'
}

@test "nightly-plan: the latest run that ran the suites decides, and a run that skipped them does not" {
  local two='{"workflow_runs":[{"id":8},{"id":7}]}'
  plan RUNS="${two}" NEWER_JOBS="$(jobs_of failure)" JOBS="${passed}"
  assert_output 'needed=true'
  plan RUNS="${two}" NEWER_JOBS="$(jobs_of cancelled)" JOBS="${passed}"
  assert_output 'needed=true'
  plan RUNS="${two}" NEWER_JOBS="$(jobs_of skipped)" JOBS="${passed}"
  assert_output 'needed=false'
  plan RUNS="${two}" NEWER_JOBS='no answer' JOBS="${passed}"
  assert_output 'needed=true'
}

@test "nightly-plan: a run started by hand always runs the suites" {
  plan GITHUB_EVENT_NAME=workflow_dispatch RUNS="${runs}" JOBS="${passed}"
  assert_output 'needed=true'
}

@test "nightly-alert: a failure opens an issue, and the next one comments on it" {
  alert ISSUES='[]'
  assert_success
  run cat "${calls}"
  assert_output --partial 'issue create --title Scheduled run failed: Nightly verification'
  : >"${calls}"
  alert ISSUES="${issues}" RUN_CONCLUSION=cancelled
  assert_success
  run cat "${calls}"
  assert_output --partial 'issue comment 12 --body The run ended as cancelled'
  refute_output --partial 'issue create'
}

@test "nightly-alert: a success closes the open issue and does nothing without one" {
  alert ISSUES="${issues}" RUN_CONCLUSION=success
  assert_success
  run cat "${calls}"
  assert_output --partial 'issue close 12'
  : >"${calls}"
  alert ISSUES='[]' RUN_CONCLUSION=success
  assert_success
  run cat "${calls}"
  refute_output --regexp 'issue (create|close|comment)'
}

@test "nightly-alert: a missing variable fails" {
  alert -u RUN_NAME
  assert_failure
}

# A copy of the files the gate rule reads.
make_tree() {
  tree="${BATS_TEST_TMPDIR}/tree"
  mkdir -p "${tree}/.github" "${tree}/docs"
  cp -R "${REPO_ROOT}/.github/workflows" "${tree}/.github/workflows"
  cp -R "${REPO_ROOT}/make" "${REPO_ROOT}/Makefile" "${tree}/"
  cp "${REPO_ROOT}/docs/repository-settings.md" "${tree}/docs/"
}

gate_findings() {
  run bash -c '"$1" --root "$2" | grep -E "gate target|grants"' _ "${REPO_ROOT}/scripts/check-invariants.sh" "${tree}"
}

@test "invariants: the nightly gates must stay in the scheduled run, and only they may leave the pull request" {
  make_tree
  gate_findings
  assert_output ''
  sed -i 's/make bats /echo bats /; s/make mutation-tests /echo mutation /' "${tree}/.github/workflows/scheduled.yml"
  sed -i 's/make crate-isolation\|make check-crate-isolation/echo/' "${tree}/.github/workflows/quality.yml"
  gate_findings
  assert_line '(d) gate target bats of make ci-list is run by no pull-request workflow'
  assert_line '(d) gate target mutation-tests-diff of make ci-list is run by no pull-request workflow'
  assert_line '(d) gate target check-crate-isolation of make ci-list is run by no pull-request workflow'
}

@test "invariants: only the job nightly-alert may write issues, and only outside pull requests" {
  make_tree
  sed -i 's/^  nightly-alert:/  other:/' "${tree}/.github/workflows/nightly-alert.yml"
  gate_findings
  assert_output '(a) .github/workflows/nightly-alert.yml: job other grants issues: write'
  sed -i 's/^  other:/  nightly-alert:/; s/^  workflow_run:.*/  pull_request:/; /^    workflows: /d; /^    types: /d' \
    "${tree}/.github/workflows/nightly-alert.yml"
  gate_findings
  assert_output '(a) .github/workflows/nightly-alert.yml: job nightly-alert grants issues: write'
}

# mutation-plan.sh with a stand-in cargo that lists $1 mutants; extra arguments are NAME=value settings.
mutation_shards() {
  mkdir -p "${BATS_TEST_TMPDIR}/plan-bin"
  printf '#!/usr/bin/env bash\nseq %s\n' "$1" >"${BATS_TEST_TMPDIR}/plan-bin/cargo"
  chmod +x "${BATS_TEST_TMPDIR}/plan-bin/cargo"
  shift
  run --separate-stderr env PATH="${BATS_TEST_TMPDIR}/plan-bin:${PATH}" EVENT_NAME=schedule "$@" \
    "${REPO_ROOT}/scripts/ci/mutation-plan.sh"
}

@test "mutation-plan: MUTATION_MAX_SHARDS raises the limit, and 3336 mutants give 23 shards" {
  mutation_shards 3336 MUTATION_MAX_SHARDS=30
  assert_success
  assert_line 'count=3336'
  assert_output --partial '{"index":23,"shard":"22/23"}]'
  mutation_shards 9000 MUTATION_MAX_SHARDS=30
  assert_output --partial '"29/30"}]'
  mutation_shards 3336
  assert_output --partial '"7/8"}]'
}

@test "mutation-plan: a MUTATION_MAX_SHARDS that is no number from 1 to 256 fails" {
  local value
  for value in 0 257 eight 8x -1; do
    mutation_shards 10 MUTATION_MAX_SHARDS="${value}"
    assert_failure 2
    assert_output ''
  done
}

@test "mutation-plan: the settings of the nightly run together give 46 shards for 3426 mutants" {
  mutation_shards 3426 MUTATION_PER_SHARD=75 MUTATION_MAX_SHARDS=60
  assert_success
  assert_line 'count=3426'
  assert_output --partial '{"index":46,"shard":"45/46"}]'
}
