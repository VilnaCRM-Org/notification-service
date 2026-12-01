#!/usr/bin/env bash
# Validate the alert rules of deploy/observability: promtool checks the rules, runs the rule tests that
# fire every alert under a simulated condition, and this script checks that every alert has a test that
# fires it and a runbook section in docs/operations.md.
#
# Usage: scripts/validate-alerts.sh
# Needs Docker. promtool runs from the pinned image PROMTOOL_IMAGE of make/service.mk.
# Exit status: 0 when every check passes, 1 when one fails, 2 when the environment lacks something.
set -euo pipefail

root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
cd "${root}"

rules_manifest=deploy/observability/prometheusrule.yaml
tests=deploy/observability/tests/alerts.test.yaml
runbook=docs/operations.md

image=${PROMTOOL_IMAGE:-$(sed -n 's/^export PROMTOOL_IMAGE[[:space:]]*:=[[:space:]]*//p' make/service.mk)}
if [[ -z "${image}" ]]; then
  echo "validate-alerts: PROMTOOL_IMAGE is not set and make/service.mk does not define it" >&2
  exit 2
fi
if ! command -v docker >/dev/null 2>&1; then
  echo "validate-alerts: docker is required to run promtool" >&2
  exit 2
fi

work=$(mktemp -d)
trap 'rm -rf "${work}"' EXIT

# `spec` is the last key of the manifest: its body, without the two spaces of its indentation, is a rule
# file in the format promtool reads.
sed -n '/^spec:/,$p' "${rules_manifest}" | sed '1d; s/^  //' >"${work}/alerts.rules.yaml"
cp "${tests}" "${work}/alerts.test.yaml"
# The image runs promtool as an unprivileged user, which must read the mounted directory.
chmod -R a+rX "${work}"

promtool() {
  docker run --rm --entrypoint promtool -v "${work}:/work:ro" -w /work "${image}" "$@"
}

failures=0
fail() {
  echo "validate-alerts: $1" >&2
  failures=$((failures + 1))
}

promtool check rules alerts.rules.yaml || fail "promtool check rules failed"
promtool test rules alerts.test.yaml || fail "promtool test rules failed"

alerts=$(sed -n 's/^[[:space:]]*-[[:space:]]*alert:[[:space:]]*//p' "${work}/alerts.rules.yaml")
if [[ -z "${alerts}" ]]; then
  fail "${rules_manifest} defines no alert"
fi

# GitHub's anchor of a heading: lower case, punctuation but - and _ dropped, spaces as -.
anchors=$(sed -n 's/^#\{1,6\}[[:space:]]*//p' "${runbook}" | tr '[:upper:]' '[:lower:]' | sed 's/[^a-z0-9 _-]//g; s/ /-/g')

# The alerts that a rule test expects to fire: parsed as YAML, so that a comment or an empty `exp_alerts: []`
# does not count.
if ! python3 -c 'import yaml' >/dev/null 2>&1; then
  echo "validate-alerts: python3 with the yaml module (PyYAML) is required to read ${tests}" >&2
  exit 2
fi
firing_tests=$(python3 - "${tests}" <<'PY'
import sys
import yaml

with open(sys.argv[1], encoding="utf-8") as handle:
    document = yaml.safe_load(handle)
for test in document.get("tests") or []:
    for case in test.get("alert_rule_test") or []:
        if case.get("exp_alerts"):
            print(case["alertname"])
PY
)

for alert in ${alerts}; do
  # A test fires the alert: a rule test of that alertname with a non-empty `exp_alerts` list.
  if ! grep -qxF -- "${alert}" <<<"${firing_tests}"; then
    fail "no rule test fires the alert ${alert}"
  fi
  # Its runbook: the annotation points at a section of docs/operations.md that exists.
  url=$(awk -v name="${alert}" '
      $0 ~ "alert:[[:space:]]*" name "$" { inside = 1; next }
      inside && /^[[:space:]]*-[[:space:]]*alert:/ { inside = 0 }
      inside && /runbook_url:/ { print $2; exit }
    ' "${work}/alerts.rules.yaml")
  anchor=${url#*#}
  if [[ -z "${url}" || "${url}" != *"/${runbook}#"* ]]; then
    fail "the alert ${alert} has no runbook_url that points at ${runbook}"
  elif ! grep -qxF -- "${anchor}" <<<"${anchors}"; then
    fail "the runbook_url of ${alert} names the section #${anchor}, which ${runbook} does not have"
  fi
done

if ((failures > 0)); then
  echo "validate-alerts: ${failures} check(s) failed" >&2
  exit 1
fi
echo "validate-alerts: $(wc -w <<<"${alerts}") alerts checked, rules, tests and runbooks agree"
