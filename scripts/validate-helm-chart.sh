#!/usr/bin/env bash
# Check the Helm chart and the Strimzi examples (`make validate-helm-chart` and the job `chart` of helm.yml).
#
# Usage: scripts/validate-helm-chart.sh <chart-dir> [<examples-dir>]
#
# Steps, all in containers so that no Helm or kubeconform is needed on the host:
#   1. `helm lint --strict` of the chart with each values file of <chart-dir>/ci/;
#   2. `helm unittest --strict` of the suites in <chart-dir>/tests/;
#   3. `helm template` with each values file of <chart-dir>/ci/, piped into kubeconform with the schemas of
#      Kubernetes and, for the Strimzi and Prometheus Operator objects, the schemas of the CRD catalog at the
#      pinned commit;
#   4. kubeconform over the manifests of <examples-dir>, when it is given, and a check that every KafkaTopic there
#      has `spec.partitions: 1` (ADR 0015).
# Both directories are relative to the repository root; the repository is mounted read-only.
# Environment, each with the default below: HELM_UNITTEST_IMAGE (helm-unittest ships Helm itself, so one image lints,
# tests and renders the chart), KUBECONFORM_IMAGE, KUBERNETES_SCHEMA_VERSION, CRD_CATALOG_COMMIT (the commit of
# datreeio/CRDs-catalog that holds the Strimzi and the Prometheus Operator schemas: a commit, not a branch, so that
# the check does not change on its own) and DOCKER (default docker). Images carry a tag and a digest.
# kubeconform downloads the schemas, so the step needs network access.
# Exit status: 0 the chart is valid; 1 a check failed; 2 usage error or a tool that could not run.
set -euo pipefail

usage() {
  echo "usage: scripts/validate-helm-chart.sh <chart-dir> [<examples-dir>]" >&2
}

if [[ $# -eq 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
  usage
  exit 0
fi
if [[ $# -lt 1 || $# -gt 2 ]]; then
  usage
  exit 2
fi
chart="${1%/}"
examples="${2:-}"
examples="${examples%/}"

docker_cmd="${DOCKER:-docker}"
: "${HELM_UNITTEST_IMAGE:=helmunittest/helm-unittest:4.3.2-1.3.0@sha256:417b0cd795f7448a0489d4434997b032074a8c89268abc35f37a334621dd224e}"
: "${KUBECONFORM_IMAGE:=ghcr.io/yannh/kubeconform:v0.8.0@sha256:faffaf43f95aa6425306e1ab8d6fcad72acb9049158f38e574c085ea1ec0f64e}"
: "${KUBERNETES_SCHEMA_VERSION:=1.32.0}"
: "${CRD_CATALOG_COMMIT:=b50f3fbc45169a14b6d2d3f767b32fd96ef4a3fa}"
if ! command -v "${docker_cmd}" > /dev/null 2>&1; then
  echo "validate-helm-chart: ${docker_cmd} is not available" >&2
  exit 2
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${root}"
if [[ ! -f "${chart}/Chart.yaml" ]]; then
  echo "validate-helm-chart: ${chart} is not a chart directory (no Chart.yaml)" >&2
  exit 2
fi
if [[ -n "${examples}" && ! -d "${examples}" ]]; then
  echo "validate-helm-chart: ${examples} is not a directory" >&2
  exit 2
fi
shopt -s nullglob
values_files=("${chart}"/ci/*-values.yaml)
if [[ ${#values_files[@]} -eq 0 ]]; then
  echo "validate-helm-chart: ${chart}/ci holds no *-values.yaml file" >&2
  exit 2
fi

# helm-unittest creates a __snapshot__ directory next to the suites, so it runs on a copy of the chart. The
# templates of the chart are named *.yaml.txt: Helm renders and lints them, and neither yamllint nor prettier
# reads Go-template text as YAML (their configuration is protected). helm-unittest reads the rendered text as
# structured YAML only for a template that ends in .yaml, so the copy drops the .txt, in the file names, in the
# templates that name each other and in the suites.
copy_dir="$(mktemp -d)" || { echo "validate-helm-chart: could not create a temporary directory" >&2; exit 2; }
trap 'rm -rf "${copy_dir}"' EXIT
cp -R "${chart}" "${copy_dir}/chart"
for template in "${copy_dir}"/chart/templates/*.yaml.txt; do
  mv -- "${template}" "${template%.txt}"
done
for file in "${copy_dir}"/chart/templates/* "${copy_dir}"/chart/tests/*.yaml; do
  [[ -f "${file}" ]] && sed -i.bak 's/\.yaml\.txt/.yaml/g' "${file}" && rm -f -- "${file}.bak"
done

common=("${docker_cmd}" run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "${root}:/repo:ro" -w /repo)
helm=("${common[@]}" --entrypoint helm "${HELM_UNITTEST_IMAGE}")
unittest=("${docker_cmd}" run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "${copy_dir}/chart:/chart" -w /chart "${HELM_UNITTEST_IMAGE}")
kubeconform=("${common[@]}" -i "${KUBECONFORM_IMAGE}")
catalog="https://raw.githubusercontent.com/datreeio/CRDs-catalog/${CRD_CATALOG_COMMIT}/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json"
kubeconform_args=(-strict -summary -kubernetes-version "${KUBERNETES_SCHEMA_VERSION}" -schema-location default -schema-location "${catalog}")

status=0
for values in "${values_files[@]}"; do
  echo "validate-helm-chart: helm lint --strict with ${values}"
  "${helm[@]}" lint "${chart}" --strict --values "${values}" || status=1
done

echo "validate-helm-chart: helm unittest"
"${unittest[@]}" --strict /chart || status=1

for values in "${values_files[@]}"; do
  echo "validate-helm-chart: kubeconform over the manifests rendered with ${values}"
  "${helm[@]}" template release "${chart}" --namespace default --values "${values}" \
    | "${kubeconform[@]}" "${kubeconform_args[@]}" - || status=1
done

if [[ -n "${examples}" ]]; then
  echo "validate-helm-chart: kubeconform over ${examples}"
  "${common[@]}" "${KUBECONFORM_IMAGE}" "${kubeconform_args[@]}" "${examples}" || status=1
  # The schema accepts any partition count; the topic of the service has exactly one (ADR 0015).
  for manifest in "${examples}"/*.yaml; do
    if grep -q '^kind: KafkaTopic$' "${manifest}" && ! grep -q '^  partitions: 1$' "${manifest}"; then
      echo "validate-helm-chart: ${manifest}: a KafkaTopic of the service has exactly one partition (spec.partitions: 1)" >&2
      status=1
    fi
  done
fi

if [[ "${status}" -eq 0 ]]; then
  echo "validate-helm-chart: the chart is valid"
else
  echo "validate-helm-chart: the chart has findings" >&2
fi
exit "${status}"
