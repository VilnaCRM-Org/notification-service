#!/usr/bin/env bats
# Tests of the setting MUTATION_PER_SHARD of scripts/ci/mutation-plan.sh. A stand-in for cargo lists the mutants;
# ci_scripts.bats holds the tests of the defaults.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=repository

setup() {
  _common_setup
  mkdir -p "${BATS_TEST_TMPDIR}/bin"
  printf '#!/usr/bin/env bash\nseq 121\n' >"${BATS_TEST_TMPDIR}/bin/cargo"
  chmod +x "${BATS_TEST_TMPDIR}/bin/cargo"
}

plan() {
  run --separate-stderr env PATH="${BATS_TEST_TMPDIR}/bin:${PATH}" EVENT_NAME=push "$@" \
    "${REPO_ROOT}/scripts/ci/mutation-plan.sh"
}

@test "mutation-plan: MUTATION_PER_SHARD sets the size of a shard, and 121 mutants at 50 give 3 shards" {
  plan MUTATION_PER_SHARD=50
  assert_success
  assert_output --partial '{"index":3,"shard":"2/3"}]'
  plan
  assert_output --partial '[{"index":1,"shard":"0/1"}]'
}

@test "mutation-plan: a MUTATION_PER_SHARD that is no number from 1 to 999 fails" {
  local value
  for value in 0 1000 fifty 5x -1; do
    plan MUTATION_PER_SHARD="${value}"
    assert_failure 2
    assert_output ''
  done
}
