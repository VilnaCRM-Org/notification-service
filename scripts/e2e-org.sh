#!/usr/bin/env bash
# The single entry of the org-wide end-to-end suite (ADR 0033, D16 to D18).
#
# Usage: scripts/e2e-org.sh up | run | down | check
#        scripts/e2e-org.sh guard <event> <leg> <head_sha> <last_success_sha>
#        scripts/e2e-org.sh scope
#        scripts/e2e-org.sh redact < log
#
#   up      makes a fresh run directory below target/e2e-org/run/ (named <UTC timestamp>-<pid>, recorded in
#           target/e2e-org/current; the last three are kept, and besides them the newest one whose scenarios ran to
#           their end (the file `completed`); one that cannot be removed is a warning; `run` makes its directory
#           before the plan pass, so a failed plan has a report of its own, and `up` then reuses it), the two
#           directories that containers write into (kafka-tls, endpoints), the credentials of the run, builds the
#           service and gateway images with scripts/e2e-org-build.sh (nothing under ORG_E2E_PREBUILT=1, which fails
#           with the component `harness` when an image is not loaded), starts the project (`compose up --detach`) and waits for every
#           health check and every one-shot job (not `up --wait`, which Compose fails when a job exits meanwhile), creates the administrator of IAM and prints the pins and the image ids. A service that
#           does not come up is named by its component: kafka, notification-service, gateway, iam or valkey.
#   run     compiles the runner, runs its plan alone before any container (`ORG_E2E_PLAN_ONLY=1`: pins, tags, options, contract),
#           then up, then the runner (`cargo test --test e2e_org`), then down in a trap on every exit path (also on SIGINT and
#           SIGTERM, with the status 130 and 143) unless ORG_E2E_KEEP=1, which only unpauses a paused service (a run that
#           fails before `up`, in its plan, removes and unpauses nothing: no container is its own yet); the logs of
#           every service are saved, redacted, in <run dir>/logs on every run, and the output of the runner is
#           stamped with the time of each line.
#   down    unpauses a paused service, removes the project and its volumes, then deletes the `kafka-password` and
#           `jwt-private.pem` of the runs (the logs and the report stay); a second call succeeds.
#   check   the harness unit tests and `docker compose config --quiet` of the compose files; the compose step is
#           skipped with a notice when the docker CLI or its compose plugin is absent (no daemon is needed).
#   guard   decides `run` or `skip` for the workflow and resolves the gateway commit once. Prints
#           `decision=<run|skip>` and `gateway_commit=<40 hex>`, the lines that a job appends to its outputs.
#           event: schedule | workflow_dispatch (alias dispatch) | pull_request; leg: lock | heads. A schedule of
#           the lock leg with the same head sha as the last successful run is skipped; every other case runs.
#           The commit is that of the lock for the lock leg and `git ls-remote` of the remote main for the heads
#           leg; a failed ls-remote fails the guard with the component `harness` and never falls back.
#   scope   prints `relevant=true` or `relevant=false` for the paths of the `harness` job, from BASE_SHA and
#           HEAD_SHA (unreadable shas count as relevant).
#   redact  replaces a JWT-shaped token and the SCRAM password of the run (ORG_E2E_KAFKA_PASSWORD) in standard
#           input and nothing else.
#
# Environment: ORG_E2E_PLAN_ONLY=1 (set by `run` for the runner's first call: the checks of the plan and the contract, no
# stack), ORG_E2E_BASE (the directory of the runs, an absolute path below a target/ directory, default target/e2e-org; the tests set it), ORG_E2E_PROJECT (default notification-org-e2e), ORG_E2E_PREBUILT, ORG_E2E_KEEP,
# ORG_E2E_REAL_PRODUCERS=1 (adds compose.real-producers.yml and its profile; ORG_E2E_USER_SERVICE_IMAGE and
# ORG_E2E_USER_SERVICE_WORKERS_IMAGE name the images, which the caller builds), ORG_E2E_GATEWAY_COMMIT, ORG_E2E_SERVICE_IMAGE and ORG_E2E_GATEWAY_IMAGE (named by `up` from the build script; an image that the caller names wins and is only checked under ORG_E2E_PREBUILT=1), HOST_UID and HOST_GID (the
# user of the containers that write the run directory; default: the caller's ids), ORG_E2E_WAIT (seconds to wait
# for the project, default 360), ORG_E2E_POLL (seconds between two looks, default 2), DOCKER, GIT and CARGO (the
# commands).
# Exit status: 0 success; 1 failure; 2 usage error.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
base="${ORG_E2E_BASE:-${root}/target/e2e-org}"
compose_dir="${root}/tests/e2e/org/compose"
project="${ORG_E2E_PROJECT:-notification-org-e2e}"
docker_cmd="${DOCKER:-docker}"
git_cmd="${GIT:-git}"
cargo_cmd="${CARGO:-cargo}"
compose_files=(compose.base.yml compose.kafka.yml compose.service.yml compose.iam.yml)
keep_runs=3
# Internal state of one invocation: set here, so that an exported variable of the same name cannot change what `finish_run`
# does (a typo plan would otherwise remove a kept stack, B30).
stack_touched=0
run_dir_ready=0
# The file that `run` writes into a run directory whose scenarios ran to their end, green or red.
completed_marker=completed

usage() {
  echo "usage: scripts/e2e-org.sh up | run | down | check | guard <event> <leg> <head_sha> <last_success_sha> | scope | redact" >&2
}

fail() {
  echo "e2e-org: $1: $2" >&2
  exit 1
}

# The containers that write the run directory run as the caller (a runner's uid is not 1000).
export_user() {
  HOST_UID="${HOST_UID:-$(id -u)}"
  HOST_GID="${HOST_GID:-$(id -g)}"
  export HOST_UID HOST_GID
}

# A port that goes into a file as a number (the endpoints file of the gateway, the published ports) must be one.
check_port() { # <variable name>
  local value="${!1:-}"
  [[ -z "${value}" ]] && return 0
  # No leading zero: bash reads `08` as a bad octal number and `010` as 8.
  [[ "${value}" =~ ^[1-9][0-9]{0,4}$ && "${value}" -le 65535 ]] || fail harness "$1 is not a port number (1 to 65535): ${value}"
}

compose() {
  local args=(compose -p "${project}") file
  for file in "${compose_files[@]}"; do
    args+=(-f "${file}")
  done
  # The real producers (story 5.3) are a profile of one more file; nothing starts them unless the caller asks.
  if [[ "${ORG_E2E_REAL_PRODUCERS:-}" == "1" ]]; then
    args+=(-f compose.real-producers.yml --profile real-producers)
  fi
  # Subshell: the COMPOSE_* variables of the caller (the root Makefile exports COMPOSE_PROJECT_NAME for the dev stack)
  # must not pick another project or other files when an interpolation fails, so they are removed for this call.
  (
    cd "${compose_dir}"
    for name in $(compgen -e); do
      case "${name}" in COMPOSE_*) unset "${name}" ;; esac
    done
    "${docker_cmd}" "${args[@]}" "$@"
  )
}

# The component that a compose service belongs to (D15).
component_of() {
  case "$1" in
    kafka-tls | kafka-tls-setup | kafka-init) echo kafka ;;
    notification-service) echo notification-service ;;
    iam-gateway) echo gateway ;;
    iam-control | iam-migrate | iam-endpoints | database | iam-valkey | loki) echo iam ;;
    valkey-*) echo valkey ;;
    *) echo harness ;;
  esac
}

# new_run_dir: makes target/e2e-org/run/<stamp>-<pid>, records it and prunes the older ones.
new_run_dir() {
  local dir
  dir="${base}/run/$(date -u +%Y%m%dT%H%M%SZ)-$$"
  mkdir -p "${dir}/kafka-tls" "${dir}/kafka-ca" "${dir}/endpoints"
  printf '%s\n' "${dir}" >"${base}/current"
  ORG_E2E_RUN_DIR="${dir}"
  export ORG_E2E_RUN_DIR
  prune_runs
}

# prune_runs: keeps the last three run directories and, besides them, the newest one whose scenarios ran to their
# end (`completed`): a typo in ORG_E2E_TAGS or an interrupted plan pass takes a slot, and must not delete the last
# green or red run. A failed removal is a warning (a container may own a file).
prune_runs() {
  local names=() name old path protected=""
  # Plain glob and loop: the bash of macOS is 3.2 and its find is BSD.
  for path in "${base}"/run/*/; do
    [[ -d "${path}" ]] || continue
    name="${path%/}"
    name="${name##*/}"
    names+=("${name}")
    if [[ -e "${path}${completed_marker}" ]]; then
      protected="${name}"
    fi
  done
  ((${#names[@]} > keep_runs)) || return 0
  for old in "${names[@]:0:${#names[@]}-keep_runs}"; do
    [[ "${old}" != "${protected}" ]] || continue
    rm -rf "${base}/run/${old}" 2>/dev/null || echo "e2e-org: warning: could not remove ${base}/run/${old}" >&2
  done
}

# load_run_dir: the run directory of the environment, else the one in `current`, else a placeholder that only lets
# the compose files parse.
load_run_dir() {
  if [[ -z "${ORG_E2E_RUN_DIR:-}" ]]; then
    if [[ -f "${base}/current" ]]; then
      ORG_E2E_RUN_DIR="$(<"${base}/current")"
    else
      ORG_E2E_RUN_DIR="${base}/run/none"
    fi
  fi
  if [[ -z "${ORG_E2E_KAFKA_PASSWORD:-}" ]]; then
    if [[ -f "${ORG_E2E_RUN_DIR}/kafka-password" ]]; then
      ORG_E2E_KAFKA_PASSWORD="$(<"${ORG_E2E_RUN_DIR}/kafka-password")"
    else
      ORG_E2E_KAFKA_PASSWORD="none"
    fi
  fi
  export ORG_E2E_RUN_DIR ORG_E2E_KAFKA_PASSWORD
}

# image_of <component> <variable>: an image that the caller names in <variable> wins (it is only checked under
# ORG_E2E_PREBUILT=1); otherwise the build script names it, and builds it unless the images are prebuilt.
image_of() {
  local name
  if [[ -n "${!2:-}" ]]; then
    if [[ "${ORG_E2E_PREBUILT:-}" == "1" ]]; then
      "${docker_cmd}" image inspect "${!2}" >/dev/null 2>&1 || fail harness "the image ${!2} is not loaded (ORG_E2E_PREBUILT=1)"
    fi
    return 0
  fi
  name="$(bash "${root}/scripts/e2e-org-build.sh" "$1")"
  printf -v "$2" '%s' "${name}"
}

# The directory of the runs: absolute and below a target/ directory, as scripts/e2e-org-credentials.sh requires of the
# run directory, so that a base that it would refuse is refused here, before a run directory is made.
check_base() {
  [[ "${base}" == /* ]] || fail harness "ORG_E2E_BASE must be an absolute path: ${base}"
  [[ "${base}/run/x" == /*/target/* ]] || fail harness "ORG_E2E_BASE must be below a target/ directory: ${base}"
}

up() {
  export_user
  check_base
  check_port ORG_E2E_RECORDER_PORT
  check_port ORG_E2E_KAFKA_PORT
  check_port ORG_E2E_SERVICE_PORT
  check_port ORG_E2E_GATEWAY_PORT
  check_port ORG_E2E_GATEWAY_INTERNAL_PORT
  check_port ORG_E2E_IAM_PORT
  mkdir -p "${base}/run"
  # `run` makes the directory before its plan pass, so that a failed plan has a report of its own: reuse it.
  [[ "${run_dir_ready:-}" == "1" ]] || new_run_dir
  bash "${root}/scripts/e2e-org-credentials.sh" init
  ORG_E2E_KAFKA_PASSWORD="$(<"${ORG_E2E_RUN_DIR}/kafka-password")"
  # Exported at once: every compose call after this point (also the ones of a failed image check) interpolates it.
  export ORG_E2E_KAFKA_PASSWORD
  image_of service ORG_E2E_SERVICE_IMAGE
  image_of gateway ORG_E2E_GATEWAY_IMAGE
  # The ids of the images go to the report (NFR-4): a tag can move, an id cannot.
  ORG_E2E_SERVICE_IMAGE_ID="$("${docker_cmd}" image inspect --format '{{.Id}}' "${ORG_E2E_SERVICE_IMAGE}")" \
    || fail harness "the image ${ORG_E2E_SERVICE_IMAGE} cannot be inspected"
  ORG_E2E_GATEWAY_IMAGE_ID="$("${docker_cmd}" image inspect --format '{{.Id}}' "${ORG_E2E_GATEWAY_IMAGE}")" \
    || fail harness "the image ${ORG_E2E_GATEWAY_IMAGE} cannot be inspected"
  export ORG_E2E_SERVICE_IMAGE ORG_E2E_GATEWAY_IMAGE ORG_E2E_SERVICE_IMAGE_ID ORG_E2E_GATEWAY_IMAGE_ID
  # Not `up --wait`: Compose fails it when a one-shot job (kafka-init) exits while it waits (measured).
  local output
  output="${ORG_E2E_RUN_DIR}/up.log"
  if ! compose up --detach 2>&1 | tee "${output}"; then
    poll_services || true
    report_unready
    report_start_error "${output}"
    return 1
  fi
  wait_project || return 1
  compose exec -T iam-control /app/service iam-bootstrap --admin-service org-admin --iam-host iam.org.test \
    || fail iam "the administrator could not be created"
  print_pins
}

# is_job <service>: the one-shot jobs of the project, the only services that may be ready by having exited 0.
is_job() {
  case "$1" in
    kafka-tls-setup | kafka-init | iam-migrate | iam-endpoints) return 0 ;;
    *) return 1 ;;
  esac
}

# poll_services: sets `unready` (what the first service that is not ready is doing) and `failed` (a job failed or a
# container died: waiting cannot help). Succeeds when the project has containers and every one is ready: running
# without a health check or healthy, or a one-shot job that exited 0.
poll_services() {
  local rows service state health code seen=0
  unready=""
  failed=0
  rows="$(compose ps --all --format '{{.Service}}|{{.State}}|{{.Health}}|{{.ExitCode}}' 2>/dev/null)" || rows=""
  while IFS='|' read -r service state health code; do
    [[ -n "${service}" ]] || continue
    seen=1
    if [[ "${state}" == exited && "${code}" == 0 ]] && is_job "${service}" || [[ "${state}" == running && ( -z "${health}" || "${health}" == healthy ) ]]; then
      continue
    fi
    if [[ "${state}" == exited || "${state}" == dead ]]; then
      unready="${service}|${service} is ${state} (exit code ${code})"
      failed=1
      return 1
    fi
    [[ -n "${unready}" ]] || unready="${service}|${service} is ${state} (${health:-no health check})"
  done <<<"${rows}"
  [[ "${seen}" -eq 1 && -z "${unready}" ]]
}

# report_unready: names the component of the service that poll_services found.
report_unready() {
  if [[ -n "${unready}" ]]; then
    echo "e2e-org: $(component_of "${unready%%|*}"): ${unready#*|}" >&2
  else
    echo "e2e-org: harness: the project did not start and no service reports a state" >&2
  fi
}

# report_start_error <file>: the container that Compose could not start, with the daemon's reason (the service that
# `poll_services` finds first may only be one that waits for it).
report_start_error() {
  local line service
  line="$(grep -m1 ' Error response from daemon' "$1" || true)"
  [[ -n "${line}" ]] || return 0
  service="${line#*Container "${project}"-}"
  service="${service%%-[0-9]* *}"
  echo "e2e-org: $(component_of "${service}"): ${service} did not start: ${line#*Error response from daemon: }" >&2
}

# wait_project: waits for every service (ORG_E2E_WAIT seconds, default 360, NFR-1) and names the one that is not up.
wait_project() {
  local deadline=$((SECONDS + ${ORG_E2E_WAIT:-360}))
  while ! poll_services; do
    if [[ "${failed}" -eq 1 || "${SECONDS}" -ge "${deadline}" ]]; then
      report_unready
      return 1
    fi
    sleep "${ORG_E2E_POLL:-2}"
  done
}

print_pins() {
  echo "pins: gateway $(bash "${root}/scripts/e2e-org-pins.sh" --print gateway)"
  echo "image: ${ORG_E2E_SERVICE_IMAGE} ${ORG_E2E_SERVICE_IMAGE_ID}"
  echo "image: ${ORG_E2E_GATEWAY_IMAGE} ${ORG_E2E_GATEWAY_IMAGE_ID}"
}

# unpause_all: every paused service of the project (scenario 7 pauses the broker; a signal can end it there).
unpause_all() {
  local service
  while read -r service; do
    [[ -n "${service}" ]] && compose unpause "${service}" >/dev/null 2>&1 || true
  done < <(compose ps --status paused --services 2>/dev/null || true)
}

down() {
  export_user
  load_run_dir
  : "${ORG_E2E_SERVICE_IMAGE:=notification-org-e2e:down}" "${ORG_E2E_GATEWAY_IMAGE:=org-gateway:down}"
  export ORG_E2E_SERVICE_IMAGE ORG_E2E_GATEWAY_IMAGE
  unpause_all
  compose down --volumes --remove-orphans
  # The stack is gone: so are the secrets of the run (the key that signs the tokens and the SCRAM password). The
  # logs and the report of the run stay, already redacted.
  # Every run directory of the base, not only the current one: a later failed plan moves `current`, and the stack that
  # it left alone (ORG_E2E_KEEP=1) belongs to an older directory.
  local dir
  for dir in "${ORG_E2E_RUN_DIR}" "${base}"/run/*/; do
    rm -f -- "${dir%/}/kafka-password" "${dir%/}/jwt-private.pem"
  done
}

# collect_logs: the logs of every service, redacted, in <run dir>/logs.
collect_logs() {
  local service
  mkdir -p "${ORG_E2E_RUN_DIR}/logs"
  # A project whose files do not interpolate (an early failure of `up`) has nothing to read: skip, never guess.
  compose config --quiet >/dev/null 2>&1 || return 0
  while read -r service; do
    [[ -n "${service}" ]] || continue
    compose logs --no-color --tail 500 "${service}" 2>&1 | redact >"${ORG_E2E_RUN_DIR}/logs/${service}.log" || true
  done < <(compose ps --all --services 2>/dev/null || true)
}

# stamp: standard input with the UTC time in front of every line (NFR-11), so that a step line says when it ran.
# A workflow command (a line whose first non-blank characters are `::`, such as ::error or ::add-mask::) passes
# unchanged: GitHub parses a command only at the start of the line, so a prefix would turn it into plain text.
stamp() {
  local line
  while IFS= read -r line || [[ -n "${line}" ]]; do
    if [[ "${line}" =~ ^[[:space:]]*:: ]]; then
      printf '%s\n' "${line}"
    else
      printf '[%s] %s\n' "$(date -u +%H:%M:%SZ)" "${line}"
    fi
  done
}

run() {
  local status=0
  # A signal ends the shell with $? = 0 in the EXIT trap, so the signals have their own traps and statuses (130 and 143):
  # the logs are saved and the exit status is not zero. A signal that reaches only the shell waits for the runner to end.
  trap 'finish_run $?' EXIT
  trap 'finish_run 130' INT
  trap 'finish_run 143' TERM
  # The runner is compiled before the stack starts, so that a cold debug build does not keep the containers idle
  # inside the timeout of the job.
  "${cargo_cmd}" test --locked -p e2e-tests --features org --test e2e_org --no-run
  # The run directory exists before the plan pass: a failed plan writes its report there (never into the previous
  # run's directory) and `current` already names it, so the workflow uploads it. `up` reuses the directory.
  check_base
  mkdir -p "${base}/run"
  new_run_dir
  run_dir_ready=1
  # The pins, the tags, the options and the contract are checked before a container is pulled, built or started: the
  # runner stops after its plan under ORG_E2E_PLAN_ONLY=1 (it also builds the registry tool, so that the full run
  # does not compile it while the stack idles).
  ORG_E2E_PLAN_ONLY=1 "${cargo_cmd}" test --locked -p e2e-tests --features org --test e2e_org 2>&1 | stamp
  # From here a container may exist: `finish_run` removes the project only after this point, so that a failed plan
  # never removes a stack that ORG_E2E_KEEP=1 kept from an earlier run of the same project.
  stack_touched=1
  # Plain call: a function on the left of `||` runs without errexit, so a failed step would not stop it.
  up
  "${cargo_cmd}" test --locked -p e2e-tests --features org --test e2e_org 2>&1 | stamp || status=$?
  # The scenarios ran to their end (green: 0, red: 1): `prune_runs` never removes the newest such run directory.
  if [[ "${status}" -eq 0 || "${status}" -eq 1 ]]; then
    : >"${ORG_E2E_RUN_DIR}/${completed_marker}"
  fi
  exit "${status}"
}

# finish_run <status>: the logs are saved on every run (the baseline of the artifact, NFR-11), then the project is
# removed, or only unpaused under ORG_E2E_KEEP=1, so that a kept stack never holds a paused broker.
finish_run() {
  local status="$1"
  trap - EXIT INT TERM
  if [[ "${stack_touched:-}" != "1" ]]; then
    # The plan pass or the compile failed (or was interrupted) before `up`: this run started no container, so it
    # collects no log of the project and removes or unpauses nothing (a kept stack of the project stays as it is, O6).
    [[ -n "${ORG_E2E_RUN_DIR:-}" && -d "${ORG_E2E_RUN_DIR}" ]] && mkdir -p "${ORG_E2E_RUN_DIR}/logs"
    exit "${status}"
  fi
  if [[ -n "${ORG_E2E_RUN_DIR:-}" && -d "${ORG_E2E_RUN_DIR}" ]]; then
    collect_logs
  fi
  if [[ "${ORG_E2E_KEEP:-}" != "1" ]]; then
    down || true
  else
    unpause_all
  fi
  exit "${status}"
}

check() {
  export_user
  "${cargo_cmd}" test --locked -p e2e-tests --features org --test org_harness
  if ! command -v "${docker_cmd}" >/dev/null 2>&1 || ! "${docker_cmd}" compose version >/dev/null 2>&1; then
    echo "e2e-org: notice: the docker CLI or its compose plugin is absent, so the compose files are not checked here" >&2
    return 0
  fi
  ORG_E2E_RUN_DIR="${base}/run/check"
  ORG_E2E_KAFKA_PASSWORD="check"
  ORG_E2E_SERVICE_IMAGE="notification-org-e2e:check"
  ORG_E2E_GATEWAY_IMAGE="org-gateway:check"
  export ORG_E2E_RUN_DIR ORG_E2E_KAFKA_PASSWORD ORG_E2E_SERVICE_IMAGE ORG_E2E_GATEWAY_IMAGE
  compose config --quiet
  # The profile of the real producers: no service of it starts by default, and its file parses with the others.
  ORG_E2E_USER_SERVICE_IMAGE="user-service:check" ORG_E2E_USER_SERVICE_WORKERS_IMAGE="user-service-workers:check" \
    ORG_E2E_REAL_PRODUCERS=1 compose config --quiet
}

guard() {
  [[ $# -eq 4 ]] || { usage; exit 2; }
  local event="$1" leg="$2" head_sha="$3" last_sha="$4" decision commit
  case "${event}" in
    schedule | workflow_dispatch | dispatch | pull_request) ;;
    *) echo "e2e-org: unknown event '${event}'" >&2; exit 2 ;;
  esac
  case "${leg}" in
    lock | heads) ;;
    *) echo "e2e-org: unknown leg '${leg}'" >&2; exit 2 ;;
  esac
  decision=run
  if [[ "${event}" == schedule && "${leg}" == lock && -n "${last_sha}" && "${head_sha}" == "${last_sha}" ]]; then
    decision=skip
  fi
  if [[ "${leg}" == heads ]]; then
    # The one place that names the repository of the gateway is the lock.
    repository="$(bash "${root}/scripts/e2e-org-pins.sh" --repository gateway)" || fail harness "the lock names no gateway repository"
    commit="$("${git_cmd}" ls-remote "${repository}" refs/heads/main | awk '{ print $1; exit }')" \
      || fail harness "git ls-remote of ${repository} failed"
    [[ "${commit}" =~ ^[0-9a-f]{40}$ ]] || fail harness "git ls-remote of ${repository} answered no commit"
  else
    commit="$(bash "${root}/scripts/e2e-org-pins.sh" --print gateway)"
  fi
  echo "decision=${decision}"
  echo "gateway_commit=${commit}"
}

scope() {
  local files path
  if [[ -z "${BASE_SHA:-}" || -z "${HEAD_SHA:-}" ]] \
    || ! files="$("${git_cmd}" diff --name-only "${BASE_SHA}" "${HEAD_SHA}" 2>/dev/null)"; then
    echo "e2e-org: notice: the change cannot be read, so the harness check runs" >&2
    echo "relevant=true"
    return 0
  fi
  while IFS= read -r path; do
    case "${path}" in
      tests/e2e/* | producer-kit/* | .github/openapi-spec/* | .github/graphql-spec/* | docker-compose.yml | Makefile | scripts/kafka-tls-setup.sh | scripts/valkey-cluster-node.sh | xtask/* | scripts/e2e-org*.sh | .github/workflows/org-e2e.yml | make/service.mk | event-types.yaml | Cargo.lock | crates/* | docs/org-e2e.md | specs/25-org-e2e-suite/* | rust-toolchain.toml | Cargo.toml | .cargo/*)
        echo "relevant=true"
        return 0
        ;;
    esac
  done <<<"${files}"
  echo "relevant=false"
}

# redact: standard input with every JWT-shaped token and the SCRAM password replaced.
redact() {
  local secret="${ORG_E2E_KAFKA_PASSWORD:-}" run_dir="${ORG_E2E_RUN_DIR:-}"
  # The run's own password file when there is one; never load_run_dir's placeholder.
  if [[ -z "${secret}" ]]; then
    [[ -z "${run_dir}" && -f "${base}/current" ]] && run_dir="$(<"${base}/current")"
    [[ -n "${run_dir}" && -f "${run_dir}/kafka-password" ]] && secret="$(<"${run_dir}/kafka-password")"
  fi
  awk -v secret="${secret}" '
    {
      line = $0
      while (match(line, /eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*/)) {
        line = substr(line, 1, RSTART - 1) "[redacted-token]" substr(line, RSTART + RLENGTH)
      }
      if (secret != "") {
        out = ""
        while ((at = index(line, secret)) > 0) {
          out = out substr(line, 1, at - 1) "[redacted-password]"
          line = substr(line, at + length(secret))
        }
        line = out line
      }
      print line
    }'
}

case "${1:-}" in
  up) [[ $# -eq 1 ]] || { usage; exit 2; }; up ;;
  run) [[ $# -eq 1 ]] || { usage; exit 2; }; run ;;
  down) [[ $# -eq 1 ]] || { usage; exit 2; }; down ;;
  check) [[ $# -eq 1 ]] || { usage; exit 2; }; check ;;
  guard) shift; guard "$@" ;;
  scope) [[ $# -eq 1 ]] || { usage; exit 2; }; scope ;;
  redact) [[ $# -eq 1 ]] || { usage; exit 2; }; redact ;;
  *) usage; exit 2 ;;
esac
