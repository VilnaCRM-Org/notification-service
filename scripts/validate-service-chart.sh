#!/usr/bin/env bash
# Check the chart on the library chart `vilna-service`, the route file and the requests to the platform.
#
# Usage: scripts/validate-service-chart.sh
#
# Steps, all but the last two in containers, so that no Helm is needed on the host:
#   1. pull the library chart from GHCR at the version of deploy/chart/Chart.yaml, compare its digest with
#      deploy/chart/vilna-service.digest and verify its keyless signature (cosign);
#   2. `helm unittest --strict` of the suites in deploy/chart/tests, also with every value of test and prod filled in:
#      a maintainer who seals a password must not have to change a test;
#   3. for test, prod and local, once with the committed values and once with every optional object on:
#      `helm lint --strict`, `helm template`, kubeconform and the admission rules of the platform, which are one file
#      of bootstrap-infrastructure at the pinned commit, checked against its SHA-256; then the second installation,
#      in the namespace of Kafka, for test and prod: it renders the declaration, its password and its Job only;
#   4. scripts/check-platform-requests.py: the route file, the Kafka declaration, the alerts and the event types.
# The templates of the chart end in .yaml.txt for the reason in docs/deployment.md ("The chart files"); the unit tests
# run on a copy without the .txt.
# Environment: SCHEMA_RETRY_SECONDS (default 15), the pause before a failed schema download is tried again. VILNA_SERVICE_CHART_DIR takes an unpacked library instead of GHCR, for local work without access to the
# registry; the run then says that it did not test the published library, and CI refuses it. DOCKER (default docker).
# Needs Docker, curl and python3 with PyYAML, and network access.
# Exit status: 0 everything is valid; 1 a check failed; 2 usage error or a missing tool.
set -euo pipefail

if [[ $# -eq 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed -e '$d' -e 's/^# \{0,1\}//' >&2
  exit 0
fi
if [[ $# -ne 0 ]]; then
  echo "usage: scripts/validate-service-chart.sh" >&2
  exit 2
fi

helm_image=alpine/helm:3.22.1@sha256:8191701ad1f82ee3695c87211fcbfe6d7b1bb7df92ac1c8de9ccdb0995a6a2c1
unittest_image=helmunittest/helm-unittest:4.3.2-1.3.0@sha256:417b0cd795f7448a0489d4434997b032074a8c89268abc35f37a334621dd224e
kubeconform_image=ghcr.io/yannh/kubeconform:v0.8.0@sha256:faffaf43f95aa6425306e1ab8d6fcad72acb9049158f38e574c085ea1ec0f64e
cosign_image=ghcr.io/sigstore/cosign/cosign:v3.1.6@sha256:7d08ec40d6f6fd9ced81a498c367ee6d4dd90d73218f58a791f78661bdbef769
registry=ghcr.io/vilnacrm-org/charts
# The commit and the file move together with the version of the library.
rules_commit=dbe003d9ea6cbd1a5eb1e70bb29a1b111abf03ba
rules_sha256=a5c1809abb8f5d698858bfe5a1430449a3c48d71695ffffe9b2bf9d8c5b9588a
rules_url="https://raw.githubusercontent.com/VilnaCRM-Org/bootstrap-infrastructure/${rules_commit}/scripts/platform_chart_admission.py"
kubernetes_version=1.34.1
catalog_commit=b50f3fbc45169a14b6d2d3f767b32fd96ef4a3fa
catalog="https://raw.githubusercontent.com/datreeio/CRDs-catalog/${catalog_commit}/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"

docker_cmd="${DOCKER:-docker}"
for tool in "${docker_cmd}" curl python3; do
  if ! command -v "${tool}" > /dev/null 2>&1; then
    echo "validate-service-chart: ${tool} is not on PATH" >&2
    exit 2
  fi
done
if ! python3 -c 'import yaml' 2> /dev/null; then
  echo "validate-service-chart: python3 has no PyYAML" >&2
  exit 2
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${root}"
source_chart=deploy/chart
work="$(mktemp -d)" || exit 2
trap 'rm -rf -- "${work}"' EXIT

fail() {
  echo "validate-service-chart: $*" >&2
  exit 1
}
step() {
  echo "validate-service-chart: $*"
}

container=("${docker_cmd}" run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "${work}:/work" -w /work)
helm=("${container[@]}" "${helm_image}")

# Validates one rendered file. The schemas come from raw.githubusercontent.com, which answers 503 at times: only a
# failed download is tried again, and the cache keeps what the earlier tries loaded.
schemas() {
  local try status
  mkdir -p "${work}/schemas"
  for try in 1 2 3 4; do
    status=0
    "${container[@]}" "${kubeconform_image}" -strict -summary -kubernetes-version "${kubernetes_version}" \
      -cache /work/schemas -schema-location default -schema-location "${catalog}" "$1" > "${work}/schemas.log" 2>&1 \
      || status=$?
    if ((try == 4)) || ! grep -q 'failed downloading schema' "${work}/schemas.log"; then
      break
    fi
    sleep "$((try * ${SCHEMA_RETRY_SECONDS:-15}))"
  done
  cat "${work}/schemas.log"
  return "${status}"
}

version="$(awk '$1 == "-" && $2 == "name:" { found = ($3 == "vilna-service") } found && $1 == "version:" { print $2; exit }' "${source_chart}/Chart.yaml")"
[[ "${version}" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || fail "Chart.yaml must pin an exact version of vilna-service, not '${version}'"

chart="${work}/notification-service"
cp -R "${source_chart}" "${chart}"
# Tilt resolves the library in the checkout; the check takes its own.
rm -rf -- "${chart}/charts"
mkdir -p "${chart}/charts"
if [[ -n "${VILNA_SERVICE_CHART_DIR:-}" ]]; then
  [[ "${CI:-}" != true ]] || fail "VILNA_SERVICE_CHART_DIR is for local work; CI tests the published library"
  local_version="$(awk '$1 == "version:" { print $2; exit }' "${VILNA_SERVICE_CHART_DIR}/Chart.yaml")"
  [[ "${local_version}" == "${version}" ]] || fail "the local library is ${local_version}, Chart.yaml pins ${version}"
  cp -R "${VILNA_SERVICE_CHART_DIR}" "${chart}/charts/vilna-service"
  step "NOT the published library: vilna-service ${version} from ${VILNA_SERVICE_CHART_DIR}"
else
  digest="$(cat "${source_chart}/vilna-service.digest")"
  [[ "${digest}" =~ ^sha256:[0-9a-f]{64}$ ]] || fail "vilna-service.digest holds no digest"
  step "vilna-service ${version}: digest and signature"
  "${container[@]}" "${cosign_image}" verify \
    --certificate-oidc-issuer https://token.actions.githubusercontent.com \
    --certificate-identity https://github.com/VilnaCRM-Org/bootstrap-infrastructure/.github/workflows/library-chart-publish.yml@refs/heads/main \
    "${registry}/vilna-service@${digest}" > /dev/null || fail "the signature of the library does not verify"
  "${helm[@]}" pull "oci://${registry}/vilna-service" --version "${version}" --destination /work > "${work}/pull.log" 2>&1 \
    || { cat "${work}/pull.log" >&2; fail "cannot pull vilna-service ${version}"; }
  grep -qx "Digest: ${digest}" "${work}/pull.log" || { cat "${work}/pull.log" >&2; fail "the registry serves another digest than ${digest}"; }
  # Checks Chart.lock against Chart.yaml; the package must be the one with the recorded digest.
  "${helm[@]}" dependency build /work/notification-service
  cmp "${work}/vilna-service-${version}.tgz" "${chart}/charts/vilna-service-${version}.tgz" \
    || fail "helm dependency build fetched another package than the recorded digest"
fi

# Once the lint rule of docs/kubernetes.md ("Requests to the maintainers") is there, the .txt has no reason left.
if grep -q 'deploy/chart/templates/' .yamllint.yml && compgen -G "${source_chart}/templates/*.yaml.txt" > /dev/null; then
  fail "yamllint ignores deploy/chart/templates now; rename its .yaml.txt files to .yaml"
fi

step "helm unittest"
cp -R "${chart}" "${work}/unittest"
for template in "${work}"/unittest/templates/*.yaml.txt; do
  [[ -e "${template}" ]] || continue
  mv -- "${template}" "${template%.txt}"
done
"${container[@]}" "${unittest_image}" --strict /work/unittest || fail "helm unittest failed"

# Stands in for what kubeseal prints: the values here hold no sealed value until a maintainer has made one.
sealed="Ag$(printf 'AB%.0s' $(seq 360))"
step "helm unittest, with every value of test and prod filled in"
SEALED="${sealed}" python3 - "${work}/unittest" << 'PY'
import os
import sys

import yaml

for environment in ("test", "prod"):
    path = f"{sys.argv[1]}/values-{environment}.yaml"
    with open(path, encoding="utf-8") as file:
        values = yaml.safe_load(file)
    password = {"notification-service": os.environ["SEALED"]}
    values["sealedValkeyUrls"] = os.environ["SEALED"]
    values["monitoring"] = {"serviceMonitor": True, "alerts": True}
    values["canaryAnalysis"] = {"enabled": True}
    values["vilna-service"]["kafka"] = {"enabled": True, "sealedUsers": {"platform": password, "service": password}}
    with open(path, "w", encoding="utf-8") as file:
        yaml.safe_dump(values, file)
PY
"${container[@]}" "${unittest_image}" --strict /work/unittest || fail "helm unittest failed with the filled values"

curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 --retry 5 --retry-delay 10 --output "${work}/admission.py" "${rules_url}"
echo "${rules_sha256}  ${work}/admission.py" | sha256sum --check --status - || fail "the admission rules are not the pinned file"

# Stands in for the digest that a release provides.
image="vilna-service.image.digest=sha256:$(printf 'ab%.0s' $(seq 32))"
for environment in test prod local; do
  namespace=notification-service
  [[ "${environment}" == prod ]] || namespace=notification-service-test
  for optional in false true; do
    name="${environment}, optional objects ${optional}"
    render="${work}/${environment}-${optional}.yaml"
    values=(--namespace "${namespace}" --values "/work/notification-service/values-${environment}.yaml" --set "${image}"
      --set "monitoring.serviceMonitor=${optional},monitoring.alerts=${optional},canaryAnalysis.enabled=${optional}")
    if [[ "${optional}" == true ]]; then
      values+=(--set "sealedValkeyUrls=${sealed},vilna-service.kafka.enabled=true"
        --set "vilna-service.kafka.sealedUsers.platform.notification-service=${sealed}"
        --set "vilna-service.kafka.sealedUsers.service.notification-service=${sealed}")
      # A local cluster has no gateway.
      [[ "${environment}" == local ]] || values+=(--set vilna-service.routeRegister.enabled=true)
    fi
    step "${name}: lint, render, schemas and admission rules"
    "${helm[@]}" lint --strict /work/notification-service "${values[@]}" > "${work}/lint.log" 2>&1 || { cat "${work}/lint.log" >&2; fail "${name}: helm lint failed"; }
    "${helm[@]}" template notification-service /work/notification-service "${values[@]}" > "${render}" || fail "${name}: helm template failed"
    schemas "/work/${environment}-${optional}.yaml" || fail "${name}: kubeconform failed"
    python3 -I "${work}/admission.py" check "${render}" --namespace "${namespace}" || fail "${name}: the platform would refuse the chart"
  done
done

for environment in test prod; do
  namespace=kafka
  [[ "${environment}" == prod ]] || namespace=kafka-test
  render="${work}/kafka-${environment}.yaml"
  step "${environment}, in the namespace ${namespace}: render, schemas and the kinds"
  "${helm[@]}" template notification-service /work/notification-service --namespace "${namespace}" \
    --values "/work/notification-service/values-${environment}.yaml" --set "${image}" \
    --set "vilna-service.kafka.enabled=true,vilna-service.kafka.sealedUsers.platform.notification-service=${sealed}" \
    > "${render}" || fail "${namespace}: helm template failed"
  schemas "/work/kafka-${environment}.yaml" || fail "${namespace}: kubeconform failed"
  [[ "$(sed -n 's/^kind: //p' "${render}" | sort | tr '\n' ' ')" == 'ConfigMap Job SealedSecret ' ]] \
    || fail "${namespace}: the chart renders more or less than the declaration, its password and its Job"
done

step "the smoke Job has another name in another release"
smoke_name() { # <digest of the image>
  "${helm[@]}" template notification-service /work/notification-service --namespace notification-service \
    --values /work/notification-service/values-prod.yaml --set "vilna-service.image.digest=$1" \
    | sed -n 's/^  name: \(notification-service-smoke-[0-9a-f]*\)$/\1/p'
}
one="$(smoke_name "${image#*=}")"
other="$(smoke_name "sha256:$(printf 'cd%.0s' $(seq 32))")"
[[ -n "${one}" && "${one}" != "${other}" && "${one}" == "$(smoke_name "${image#*=}")" ]] \
  || fail "the name of the smoke Job does not follow the release: ${one}, ${other}"

step "the route file and the requests to the platform"
python3 scripts/check-platform-requests.py || exit 1
step "everything is valid"
