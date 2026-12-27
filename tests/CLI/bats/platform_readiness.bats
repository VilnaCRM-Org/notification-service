#!/usr/bin/env bats
# Tests of scripts/platform-readiness.py, which the prepared publish workflow runs before it builds, on a copy of the
# script and of the values.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=repository

setup() {
  _common_setup
  tree="${BATS_TEST_TMPDIR}/tree"
  mkdir -p "${tree}/scripts" "${tree}/deploy/chart"
  cp "${REPO_ROOT}/scripts/platform-readiness.py" "${tree}/scripts/"
  cp "${REPO_ROOT}"/deploy/chart/values*.yaml "${tree}/deploy/chart/"
  # What a maintainer has sealed since then goes out of the copy.
  python3 - "${tree}"/deploy/chart/values-{test,prod}.yaml <<'PY'
import sys, yaml
for path in sys.argv[1:]:
    v = yaml.safe_load(open(path, encoding="utf-8"))
    v.pop("sealedValkeyUrls", None)
    v["vilna-service"].pop("kafka", None)
    yaml.safe_dump(v, open(path, "w", encoding="utf-8"))
PY
}

# Fills the values of an environment in the copy, with a different made-up blob of the form of kubeseal for each value,
# and runs the check. A change is one line of Python on the environment's values `v`; `blob(n)` makes another blob.
check() { # <environment> [<change>]
  python3 - "${tree}/deploy/chart/values-$1.yaml" "${2:-pass}" <<'PY'
import base64, sys, yaml

def blob(number, size=33):
    return base64.b64encode((512).to_bytes(2, "big") + bytes([number]) * (512 + size)).decode()

path, change = sys.argv[1:]
v = yaml.safe_load(open(path, encoding="utf-8"))
v["sealedValkeyUrls"] = blob(1)
v["vilna-service"]["kafka"] = {
    "enabled": True,
    "sealedUsers": {"platform": {"notification-service": blob(2)}, "service": {"notification-service": blob(3)}},
}
exec(change)
yaml.safe_dump(v, open(path, "w", encoding="utf-8"))
PY
  run "${tree}/scripts/platform-readiness.py" --env "$1"
}

@test "platform-readiness: values without the credentials are refused, each one by name" {
  for environment in test prod; do
    run "${tree}/scripts/platform-readiness.py" --env "${environment}"
    assert_failure 1
    assert_output --partial "${environment}: vilna-service.kafka.enabled is not true"
    assert_output --partial "${environment}: sealedValkeyUrls is empty"
    assert_output --partial 'sealedUsers.platform.notification-service is empty'
    assert_output --partial 'sealedUsers.service.notification-service is empty'
  done
}

@test "platform-readiness: complete values pass, and one environment says nothing about the other" {
  check test
  assert_success
  assert_output 'platform-readiness: the values of test are complete'
  run "${tree}/scripts/platform-readiness.py" --env prod
  assert_failure 1
  check prod
  assert_success
}

@test "platform-readiness: a value that kubeseal did not make is refused and not printed" {
  for value in '"rediss://user:hunter2@example.test"' '"QUJDREVGRw=="' 'blob(1, 16)' '"AB" * 400' 7; do
    check test "v['sealedValkeyUrls'] = ${value}"
    assert_failure 1
    assert_output 'platform-readiness: test: sealedValkeyUrls is no output of kubeseal --raw'
  done
}

@test "platform-readiness: one blob in two places is refused, because each opens in one namespace only" {
  check test 'v["vilna-service"]["kafka"]["sealedUsers"]["service"]["notification-service"] = blob(2)'
  assert_failure 1
  assert_output --partial 'sealedUsers.service.notification-service is the same text as'
}

@test "platform-readiness: the password of another user does not count" {
  check test 'v["vilna-service"]["kafka"]["sealedUsers"]["platform"] = {"user-service": blob(2)}'
  assert_failure 1
  assert_output --partial 'sealedUsers.platform.notification-service is empty'
}

@test "platform-readiness: a placeholder in any setting is refused by the name of the setting" {
  check test 'v["vilna-service"].setdefault("config", {})["CORS_ALLOWED_ORIGINS"] = "https://<CRM-host>"'
  assert_failure 1
  assert_output 'platform-readiness: test: vilna-service.config.CORS_ALLOWED_ORIGINS holds a placeholder'
}

@test "platform-readiness: a file that cannot be read and an unknown environment are no findings" {
  printf 'vilna-service: [\n' >"${tree}/deploy/chart/values-test.yaml"
  run "${tree}/scripts/platform-readiness.py" --env test
  assert_failure 2
  assert_output 'platform-readiness: the values of test cannot be read: ParserError'
  printf 'vilna-service: \377\n' >"${tree}/deploy/chart/values-test.yaml"
  run "${tree}/scripts/platform-readiness.py" --env test
  assert_failure 2
  run "${tree}/scripts/platform-readiness.py" --env local
  assert_failure 2
  run "${tree}/scripts/platform-readiness.py"
  assert_failure 2
}
