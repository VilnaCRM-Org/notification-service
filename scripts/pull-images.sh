#!/usr/bin/env bash
# Pull the missing images of compose services, and try a failed pull again: a registry answers 502 at times.
#
# Usage: pull-images.sh [-f <compose file>]... [-- <service>...]
# Without a service it takes every service of the files; compose adds the services that a named one depends on.
# An image that is present is never looked up in a registry. `docker compose pull --policy missing` is not used:
# older versions of compose look an image with a digest up every time.
# Environment: DOCKER (default `docker`), DOCKER_COMPOSE (default `docker compose`), PULL_RETRY_SECONDS (default 5),
# the pause after the first failure; the pause after the second is three times as long.
# Exit status: 0 when every image is present; the status of the third pull of an image when that fails too.
set -euo pipefail

read -r -a compose <<<"${DOCKER_COMPOSE:-docker compose}"
docker="${DOCKER:-docker}"
files=()
while (($# > 0)) && [ "$1" != -- ]; do
  files+=("$1")
  shift
done
(($# == 0)) || shift

pull() {
  local pause status
  for pause in 1 3 0; do
    status=0
    "${docker}" pull --quiet "$1" || status=$?
    if ((status == 0 || pause == 0)); then
      return "${status}"
    fi
    echo "pull-images.sh: the pull of $1 failed with status ${status}; trying again" >&2
    sleep "$((pause * ${PULL_RETRY_SECONDS:-5}))"
  done
}

images="$("${compose[@]}" "${files[@]}" config --images "$@" | sort -u)"
for image in ${images}; do
  "${docker}" image inspect "${image}" >/dev/null 2>&1 || pull "${image}"
done
