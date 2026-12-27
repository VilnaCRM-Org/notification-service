#!/usr/bin/env bats
# Tests of scripts/pull-images.sh with a stand-in for docker, and of its use in the targets that start the brokers
# and the Valkey Cluster. Nothing reads a registry.

bats_require_minimum_version 1.8.0
load test_helper

# bats file_tags=repository

# The stand-in notes its calls and those of sleep. It holds the image `present`, and its first FAILURES pulls end
# with status 18.
setup() {
  _common_setup
  bin="${BATS_TEST_TMPDIR}/bin"
  calls="${BATS_TEST_TMPDIR}/calls"
  mkdir -p "${bin}"
  : >"${calls}"
  cat >"${bin}/docker" <<'EOF'
#!/usr/bin/env bash
echo "$*" >>"${CALLS}"
case "$1" in
  compose) printf '%s\n' ${IMAGES} ;;
  image) [ "$3" = present ] ;;
  pull) [ "$(grep -c '^pull' "${CALLS}")" -gt "${FAILURES}" ] || exit 18 ;;
esac
EOF
  cat >"${bin}/sleep" <<'EOF'
#!/usr/bin/env bash
echo "sleep $*" >>"${CALLS}"
EOF
  chmod +x "${bin}/docker" "${bin}/sleep"
}

pull() {
  run env -u DOCKER -u DOCKER_COMPOSE -u PULL_RETRY_SECONDS PATH="${bin}:${PATH}" CALLS="${calls}" \
    IMAGES="${images}" FAILURES="$1" "${REPO_ROOT}/scripts/pull-images.sh" "${@:2}"
}

@test "pull-images: only the missing images are pulled, each once" {
  images='missing present missing'
  pull 0 -f one.yml -f two.yml -- kafka kafka-tls
  assert_success
  assert_equal "$(<"${calls}")" 'compose -f one.yml -f two.yml config --images kafka kafka-tls
image inspect missing
pull --quiet missing
image inspect present'
}

@test "pull-images: a pull that fails twice is tried again after 5 and 15 seconds and passes" {
  images=missing
  pull 2 -f one.yml
  assert_success
  assert_equal "$(tail -n +3 "${calls}")" 'pull --quiet missing
sleep 5
pull --quiet missing
sleep 15
pull --quiet missing'
}

@test "pull-images: the third failure ends the script with its status, and the next image is not tried" {
  images='missing other'
  pull 3 -f one.yml
  assert_failure 18
  assert_equal "$(grep -c '^pull' "${calls}")" 3
  refute grep -q other "${calls}"
}

@test "ensure-kafka and ensure-valkey pull the images before they start the services" {
  for target in ensure-kafka ensure-valkey; do
    run env IN_DEV_CONTAINER=0 make --no-print-directory -n "${target}"
    assert_success
    assert_regex "${output}" 'scripts/pull-images\.sh -f .* up --detach --wait'
  done
}
