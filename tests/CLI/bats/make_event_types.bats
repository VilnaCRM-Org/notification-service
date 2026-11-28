#!/usr/bin/env bats
# Negative tests of the event type registry gate G32 (check-event-types). The passing run is stage 2 of make ci.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=quality

setup() {
  _common_setup
  tmp="$(mktemp -d)"
}

teardown() {
  restore_planted
  [[ -z "${tmp:-}" ]] || rm -rf -- "${tmp}"
}

@test "G32: check-event-types fails and names a type in EVENT_TYPES that the registry does not list" {
  require_command cargo
  { cat .env.test; printf 'EVENT_TYPES=crm.broadcast,planted.unregistered\n'; } >"${tmp}/env"
  plant_replace .env.test "${tmp}/env"
  run make --no-print-directory check-event-types
  assert_failure 1
  assert_output --partial 'planted.unregistered'
  assert_output --partial 'is not in the registry'
}

@test "G32: check-event-types fails when the table of the producer contract differs from the registry" {
  require_command cargo
  sed 's/^| .crm.broadcast. |/| stale |/' docs/producer-contract.md >"${tmp}/contract.md"
  run ! cmp -s "${tmp}/contract.md" docs/producer-contract.md
  plant_replace docs/producer-contract.md "${tmp}/contract.md"
  run make --no-print-directory check-event-types
  assert_failure 1
  assert_output --partial 'differs from the registry'
}
