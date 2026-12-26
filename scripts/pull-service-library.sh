#!/usr/bin/env bash
# Put the library chart `vilna-service` into a copy of deploy/chart, and refuse any package but the recorded one.
#
# Usage: scripts/pull-service-library.sh <directory of the chart>
#
# `helm dependency build` trusts the tag: Chart.lock records no digest of the package. So this pulls the version of
# Chart.yaml and compares the digest that the registry served with vilna-service.digest, whose signature
# scripts/validate-service-chart.sh verifies. Used by deploy/Tiltfile and scripts/ci/chart-canary.sh; needs helm.
# Exit status: 0 the library is in <chart>/charts; 1 it is not the recorded one; 2 usage error or a missing tool.
set -euo pipefail

if [[ $# -ne 1 || ! -f "$1/Chart.yaml" ]]; then
  echo "usage: scripts/pull-service-library.sh <directory of the chart>" >&2
  exit 2
fi
command -v helm > /dev/null 2>&1 || { echo "pull-service-library: helm is not on PATH" >&2; exit 2; }

chart="$1"
digest="$(cat "${chart}/vilna-service.digest")"
version="$(awk '$1 == "-" && $2 == "name:" { found = ($3 == "vilna-service") } found && $1 == "version:" { print $2; exit }' "${chart}/Chart.yaml")"
work="$(mktemp -d)"
trap 'rm -rf -- "${work}"' EXIT
if ! helm pull oci://ghcr.io/vilnacrm-org/charts/vilna-service --version "${version}" --destination "${work}" > "${work}/pull.log" 2>&1; then
  cat "${work}/pull.log" >&2
  exit 1
fi
if ! grep -qx "Digest: ${digest}" "${work}/pull.log"; then
  cat "${work}/pull.log" >&2
  echo "pull-service-library: the registry serves another digest than ${digest}" >&2
  exit 1
fi
rm -rf -- "${chart}/charts"
mkdir -p "${chart}/charts"
mv -- "${work}/vilna-service-${version}.tgz" "${chart}/charts/"
