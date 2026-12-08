#!/usr/bin/env bash
# Print or bump one pin of the org suite (ADR 0033, D4).
#
# Usage: scripts/e2e-org-pins.sh --print <name>
#        scripts/e2e-org-pins.sh --bump <name>
#        scripts/e2e-org-pins.sh --repository <name>
#
# The pins are in tests/e2e/org/images.lock, as [source.<name>] (a repository and a 40-hex commit) or
# [image.<name>] (a reference <name>:<tag>@sha256:<64 hex>). The checker org/pins.rs validates the file.
#   --print <name>  prints the commit of a source or the reference of an image, and changes nothing;
#   --repository <name>  prints the repository of a source (the one place that names it, for `git ls-remote`);
#   --bump <name>   for a source, reads the commit of refs/heads/main of its repository with `git ls-remote` and
#                   writes it as the `commit` of the entry; for an image, reads the digest of its tag with
#                   `docker buildx imagetools inspect` and writes the reference with that digest. Exactly one line
#                   of the entry and the `bumped` date of [meta] change. It prints the new value and builds nothing.
# Neither mode downloads anything by URL. The source of the checkout under test (`self`) has nothing to bump.
# Environment: ORG_E2E_LOCK (the lock file, default tests/e2e/org/images.lock), GIT and DOCKER (the commands).
# Exit status: 0 success; 1 the entry is unknown, cannot be bumped or its remote answered nothing; 2 usage error.
set -euo pipefail

usage() {
  echo "usage: scripts/e2e-org-pins.sh --print <name> | --bump <name> | --repository <name>" >&2
}

if [[ $# -eq 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
  usage
  exit 0
fi
if [[ $# -ne 2 || ( "$1" != "--print" && "$1" != "--bump" && "$1" != "--repository" ) || ! "$2" =~ ^[a-z][a-z0-9_]*$ ]]; then
  usage
  exit 2
fi
mode="$1"
name="$2"

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
lock="${ORG_E2E_LOCK:-${root}/tests/e2e/org/images.lock}"
git_cmd="${GIT:-git}"
docker_cmd="${DOCKER:-docker}"
[[ -f "${lock}" ]] || { echo "e2e-org-pins: ${lock} does not exist" >&2; exit 1; }

# value <section> <key>: the quoted value of <key> in the table [<section>], empty when there is none.
value() {
  awk -v header="[$1]" -v key="$2" '
    /^\[/ { in_table = ($0 == header); next }
    in_table && $1 == key && $2 == "=" { sub(/^[^=]*=[ \t]*"/, ""); sub(/"[ \t]*$/, ""); print; exit }
  ' "${lock}"
}

tmp="" # the temporary file of `rewrite`, removed on every exit

# rewrite <section> <key> <new value>: change that one line and the `bumped` date, write the file in place.
rewrite() {
  local today
  today="$(date -u +%F)"
  tmp="$(mktemp "${lock}.XXXXXX")"
  # A failed awk must not leave the temporary file next to the lock.
  trap 'rm -f "${tmp}"' EXIT
  awk -v header="[$1]" -v key="$2" -v new="$3" -v today="${today}" '
    /^\[/ { in_table = ($0 == header); in_meta = ($0 == "[meta]") }
    in_table && $1 == key && $2 == "=" { print key " = \"" new "\""; next }
    in_meta && $1 == "bumped" && $2 == "=" { print "bumped = \"" today "\""; next }
    { print }
  ' "${lock}" >"${tmp}"
  cat "${tmp}" >"${lock}"
  rm -f "${tmp}"
}

if [[ "${mode}" == "--repository" ]]; then
  repository="$(value "source.${name}" repository)"
  [[ -n "${repository}" ]] || { echo "e2e-org-pins: the lock has no source '${name}'" >&2; exit 1; }
  echo "${repository}"
  exit 0
fi

if [[ -n "$(value "source.${name}" repository)" ]]; then
  kind=source
  key=commit
elif [[ -n "$(value "image.${name}" ref)" ]]; then
  kind=image
  key=ref
else
  echo "e2e-org-pins: the lock has no entry '${name}'" >&2
  exit 1
fi
current="$(value "${kind}.${name}" "${key}")"

if [[ "${mode}" == "--print" ]]; then
  if [[ -z "${current}" ]]; then
    echo "e2e-org-pins: the entry '${name}' has no ${key} (it is built from the checkout)" >&2
    exit 1
  fi
  echo "${current}"
  exit 0
fi

if [[ "${kind}" == source ]]; then
  repository="$(value "source.${name}" repository)"
  if [[ "${repository}" == self ]]; then
    echo "e2e-org-pins: the entry '${name}' is the checkout under test and has nothing to bump" >&2
    exit 1
  fi
  # `|| new=""`: under errexit a failed command substitution would end the script before the message below.
  new="$("${git_cmd}" ls-remote "${repository}" refs/heads/main | awk 'NR == 1 { print $1 }')" || new=""
  if [[ ! "${new}" =~ ^[0-9a-f]{40}$ ]]; then
    echo "e2e-org-pins: ${repository} gave no commit for refs/heads/main" >&2
    exit 1
  fi
else
  tag="${current%@*}"
  digest="$("${docker_cmd}" buildx imagetools inspect --format '{{.Manifest.Digest}}' "${tag}")" || digest=""
  if [[ ! "${digest}" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "e2e-org-pins: ${tag} gave no sha256 digest" >&2
    exit 1
  fi
  new="${tag}@${digest}"
fi
rewrite "${kind}.${name}" "${key}" "${new}"
echo "${new}"
