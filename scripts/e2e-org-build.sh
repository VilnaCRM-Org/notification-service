#!/usr/bin/env bash
# Build one first-party image of the org-wide end-to-end stack and print its name (ADR 0033, D3).
#
# Usage: scripts/e2e-org-build.sh service|gateway
#
#   service  the checkout under test, built with `docker build --target prod` and tagged notification-org-e2e:<commit>
#            (the lock entry [source.service] has repository "self", so the image is the checkout). The tag is
#            <short commit>-dirty when the working tree has uncommitted changes, so a dirty build never takes the
#            name of a commit;
#   gateway  api-gateway-service at the commit of [source.gateway] of tests/e2e/org/images.lock, built with `--target
#            prod` from the Git URL context <repository>#<commit> and tagged org-gateway:<commit>. The repository is
#            public, so no credential is needed, and no tracked file of the gateway is changed.
# The name that is printed on standard output is the value of ORG_E2E_SERVICE_IMAGE or ORG_E2E_GATEWAY_IMAGE for the
# compose files. Progress and the build output go to standard error. There is no cache argument: a local run builds
# with the cache of the daemon, and CI loads the image that its own job built (ORG_E2E_PREBUILT=1).
#
# Environment:
#   ORG_E2E_GATEWAY_COMMIT    the gateway commit to build instead of the lock's (the heads leg of the workflow, D27);
#   ORG_E2E_PREBUILT=1        build nothing: succeed when the image is loaded, else fail with the component `harness`;
#   ORG_E2E_BUILD_ARGS        more words for `docker build`, split on blanks, for a network behind a TLS-intercepting
#                             proxy. Build a base image that carries the certificate authority, then replace the
#                             pinned builder for the one build with a named build context (docs/troubleshooting.md):
#                             ORG_E2E_BUILD_ARGS="--network host --build-context <builder reference of the Dockerfile>=docker-image://<derived image>"
#                             No tracked file changes; the reference is the `FROM` line of the Dockerfile that builds;
#   ORG_E2E_GATEWAY_CONTEXT   a local checkout of the gateway at the pinned commit, used as the build context instead of
#                             the Git URL (an offline build, or a daemon without access to the repository). The script
#                             refuses a checkout whose HEAD is not that commit or whose tree is not clean, because the
#                             image is tagged with the commit;
#   ORG_E2E_LOCK              the lock file (default tests/e2e/org/images.lock), DOCKER and GIT: the commands.
# Exit status: 0 success; 1 the image could not be built or is not loaded, or the lock has no usable entry; 2 usage.
set -euo pipefail

usage() {
  echo "usage: scripts/e2e-org-build.sh service|gateway" >&2
}

if [[ $# -eq 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
  usage
  exit 0
fi
if [[ $# -ne 1 || ( "$1" != "service" && "$1" != "gateway" ) ]]; then
  usage
  exit 2
fi
component="$1"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
lock="${ORG_E2E_LOCK:-${root}/tests/e2e/org/images.lock}"
docker_cmd="${DOCKER:-docker}"
git_cmd="${GIT:-git}"

# value <section> <key>: the quoted value of <key> in the table [<section>] of the lock, empty when there is none.
value() {
  awk -v header="[$1]" -v key="$2" '
    /^\[/ { in_table = ($0 == header); next }
    in_table && $1 == key && $2 == "=" { sub(/^[^=]*=[ \t]*"/, ""); sub(/"[ \t]*$/, ""); print; exit }
  ' "${lock}"
}

fail() {
  echo "e2e-org-build: harness: $*" >&2
  exit 1
}

[[ -f "${lock}" ]] || fail "${lock} does not exist"

case "${component}" in
  service)
    commit="$("${git_cmd}" -C "${root}" rev-parse --short=12 HEAD 2>/dev/null || echo local)"
    if [[ -n "$("${git_cmd}" -C "${root}" status --porcelain --untracked-files=no 2>/dev/null)" ]]; then
      commit="${commit}-dirty"
    fi
    image="notification-org-e2e:${commit}"
    context="${root}"
    ;;
  gateway)
    repository="$(value source.gateway repository)"
    commit="${ORG_E2E_GATEWAY_COMMIT:-$(value source.gateway commit)}"
    [[ -n "${repository}" && "${commit}" =~ ^[0-9a-f]{40}$ ]] || fail "the lock has no [source.gateway] with a repository and a commit"
    image="org-gateway:${commit:0:12}"
    context="${ORG_E2E_GATEWAY_CONTEXT:-${repository}#${commit}}"
    ;;
esac

if [[ "${ORG_E2E_PREBUILT:-}" == "1" ]]; then
  "${docker_cmd}" image inspect "${image}" >/dev/null 2>&1 || fail "the image ${image} is not loaded (ORG_E2E_PREBUILT=1)"
  echo "${image}"
  exit 0
fi

if [[ "${component}" == "gateway" && -n "${ORG_E2E_GATEWAY_CONTEXT:-}" ]]; then
  context_head="$("${git_cmd}" -C "${context}" rev-parse HEAD 2>/dev/null || true)"
  [[ "${context_head}" == "${commit}" ]] || fail "the local context ${context} is not at ${commit} (it is at ${context_head:-no commit})"
  [[ -z "$("${git_cmd}" -C "${context}" status --porcelain 2>/dev/null)" ]] || fail "the local context ${context} has uncommitted changes, and the image would not be the commit ${commit}"
fi

read -r -a extra <<<"${ORG_E2E_BUILD_ARGS:-}"
# ${extra[@]+...}: an empty array is an unbound variable under `set -u` in bash 3.2, the bash of macOS.
"${docker_cmd}" build --target prod --tag "${image}" ${extra[@]+"${extra[@]}"} "${context}" >&2 || fail "the build of ${image} failed"
echo "${image}"
