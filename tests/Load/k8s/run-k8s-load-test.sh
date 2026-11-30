#!/usr/bin/env bash
# Run one K6 scenario as a Kubernetes Job against the service that is deployed in a cluster, wait for the Job and
# print the K6 summary.
#
# Usage: run-k8s-load-test.sh [-s scenario] [-p profile] [-n namespace] [-H api_host] [-P api_port]
#                             [-r remote_write_url] [-t timeout_seconds] [-k]
#   -s  scenario script of tests/Load/scripts, without .js (default: health)
#   -p  smoke, average, stress, spike or all (default: smoke); every profile named is run by the one Job
#   -n  namespace of the Job and of its ConfigMaps (default: the namespace of the current kubectl context)
#   -H  host name of the service as the pod resolves it (default: notification-service)
#   -P  port of the service (default: 8081)
#   -r  Prometheus remote-write URL: the Job then exports its metrics with K6's experimental-prometheus-rw output;
#       the URL is stored as plain text in the Job, so it must not carry credentials (no user:password@)
#   -t  seconds to wait for the Job (default: 900); the Job's own deadline is 60 seconds longer
#   -k  keep the Job and its ConfigMaps (default: delete them when the script ends)
# A scenario name that is a profile name and has no script of its own (`-s smoke`) means that profile of `health`.
# Environment: KUBECTL (default kubectl) is the client; KUBECONFIG and the current context select the cluster;
# POLL_SECONDS (default 5) is the pause between two polls of the Job; K8S_LOAD_RESULTS_DIR (default
# tests/Load/results/k8s) is where the log of the run is written.
# The ConfigMaps are named after the Job (<job>-scripts, <job>-utils, <job>-config), so runs that overlap in one
# namespace never share or delete each other's files. A failed poll (an API-server blip) is retried; after
# MAX_POLL_FAILURES (12) failures in a row the script stops waiting, still collects the log and reports failure.
# Exit status: 0 the Job succeeded; 1 K6 failed (a crossed threshold or a failed check) or the Job timed out;
# 2 usage error or a missing tool.
set -euo pipefail

LOAD_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPO_ROOT="$(cd "${LOAD_DIR}/../.." && pwd)"
TEMPLATE="${LOAD_DIR}/k8s/k6-job.yaml"
KUBECTL="${KUBECTL:-kubectl}"
JOB_PREFIX="k6-load-test"
PROFILES="smoke average stress spike"
POLL_SECONDS="${POLL_SECONDS:-5}"
MAX_POLL_FAILURES=12

scenario=""
profile=""
namespace=""
api_host="notification-service"
api_port="8081"
remote_write_url=""
timeout_seconds=900
keep=false

usage() {
  echo "Usage: run-k8s-load-test.sh [-s scenario] [-p smoke|average|stress|spike|all] [-n namespace] [-H api_host] [-P api_port] [-r remote_write_url] [-t timeout_seconds] [-k]" >&2
  exit 2
}

fail() {
  echo "Error: $*" >&2
  exit 2
}

while getopts ':s:p:n:H:P:r:t:kh' option; do
  case "${option}" in
    s) scenario="${OPTARG}" ;;
    p) profile="${OPTARG}" ;;
    n) namespace="${OPTARG}" ;;
    H) api_host="${OPTARG}" ;;
    P) api_port="${OPTARG}" ;;
    r) remote_write_url="${OPTARG}" ;;
    t) timeout_seconds="${OPTARG}" ;;
    k) keep=true ;;
    *) usage ;;
  esac
done
[[ $# -eq $((OPTIND - 1)) ]] || usage

scenarios="$("${LOAD_DIR}/get-load-test-scenarios.sh")"
[[ -n "${scenarios}" ]] || fail "No load test scenarios found."

# `-s smoke` is the form of the acceptance check of the issue: a profile name without a script selects `health`.
if [[ -n "${scenario}" && -z "${profile}" && " ${PROFILES} " == *" ${scenario} "* ]] \
  && ! grep -qxF -- "${scenario}" <<<"${scenarios}"; then
  profile="${scenario}"
  scenario="health"
fi
scenario="${scenario:-health}"
profile="${profile:-smoke}"

grep -qxF -- "${scenario}" <<<"${scenarios}" || fail "unknown scenario '${scenario}'; the scenarios are: $(tr '\n' ' ' <<<"${scenarios}")"
[[ ${scenario} =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]] || fail "the scenario name '${scenario}' is not a valid label value."
[[ ${profile} == all || " ${PROFILES} " == *" ${profile} "* ]] || fail "unknown profile '${profile}'; use smoke, average, stress, spike or all."
url_pattern='^https?://[A-Za-z0-9._~:/?#@!$&*+,=%-]+$'
# The values go into a YAML file and into environment variables of a container: plain characters only.
[[ ${api_host} =~ ^[A-Za-z0-9]([A-Za-z0-9.-]*[A-Za-z0-9])?$ ]] || fail "the API host '${api_host}' is not a host name."
[[ ${api_port} =~ ^[0-9]{1,5}$ ]] || fail "the API port '${api_port}' is not a port number."
[[ -z ${namespace} || ${namespace} =~ ^[a-z0-9]([a-z0-9-]*[a-z0-9])?$ ]] || fail "the namespace '${namespace}' is not a namespace name."
[[ -z ${remote_write_url} || ${remote_write_url} =~ ${url_pattern} ]] || fail "the remote-write URL is not an http or https URL."
# The URL becomes a literal environment value of the Job (readable by whoever can get jobs or pods) and K6 prints it.
[[ ! ${remote_write_url} =~ ^https?://[^/?#]*@ ]] || fail "the remote-write URL must not carry credentials (user:password@)."
[[ ${timeout_seconds} =~ ^[0-9]{1,6}$ && ${timeout_seconds} -gt 0 ]] || fail "the timeout '${timeout_seconds}' is not a number of seconds."
command -v "${KUBECTL}" >/dev/null 2>&1 || fail "${KUBECTL} is not installed or not on the PATH."

# The K6 image is pinned in make/tool-versions.mk (lines of the form `export NAME := value`).
k6_image="${K6_IMAGE:-$(sed -n 's/^export K6_IMAGE[[:space:]]*:=[[:space:]]*//p' "${REPO_ROOT}/make/tool-versions.mk" | head -n 1)}"
[[ -n ${k6_image} ]] || fail "K6_IMAGE is not set and not found in make/tool-versions.mk."

run_flag() {
  if [[ ${profile} == all || ${profile} == "$1" ]]; then echo true; else echo false; fi
}

kubectl_args=()
[[ -z ${namespace} ]] || kubectl_args+=(--namespace "${namespace}")
k() {
  "${KUBECTL}" ${kubectl_args[@]+"${kubectl_args[@]}"} "$@"
}

# The UTC time and 6 random hex characters keep two runs that start in the same second apart; the name stays a DNS-1123
# label of at most 63 characters with the longest ConfigMap suffix (-scripts).
run_id="$(date -u +%Y%m%d%H%M%S)-$(od -An -N3 -tx1 /dev/urandom | tr -d ' \n')"
job_name="${JOB_PREFIX}-${run_id}"
results_dir="${K8S_LOAD_RESULTS_DIR:-${LOAD_DIR}/results/k8s}"
log_file="${results_dir}/${job_name}.log"
mkdir -p "${results_dir}"

work="$(mktemp -d)"
# Only what this run created is deleted: a name that already exists makes `create` fail and stays untouched.
created_job=false
created_configmaps=()
cleanup() {
  rm -rf -- "${work}"
  if [[ ${keep} == true ]]; then
    echo "Kept the Job ${job_name} and the ConfigMaps ${created_configmaps[*]-}."
  else
    if [[ ${created_job} == true ]]; then
      k delete job "${job_name}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
    fi
    if ((${#created_configmaps[@]} > 0)); then
      k delete configmap "${created_configmaps[@]}" --ignore-not-found >/dev/null 2>&1 || true
    fi
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# The scenarios, the helpers and the profile settings of tests/Load, mounted by the Job as /loadTests/...
# (the K6 scripts import ../utils/... and read ../config.json.dist).
# `create` fails when the name exists, so a run never overwrites the files of another run.
# A TERM that arrives while `create` runs is held until the resource is recorded as created, so that cleanup deletes it.
term_pending=false
hold_term() {
  term_pending=false
  trap 'term_pending=true' TERM
}
release_term() {
  trap 'exit 143' TERM
  if [[ ${term_pending} == true ]]; then exit 143; fi
}
create_configmap() {
  local name="$1" status
  shift
  hold_term
  if k create configmap "${name}" "$@" >/dev/null; then
    created_configmaps+=("${name}")
    release_term
  else
    status=$?
    trap 'exit 143' TERM
    exit "${status}"
  fi
}
create_configmap "${job_name}-scripts" --from-file="${LOAD_DIR}/scripts"
create_configmap "${job_name}-utils" --from-file="${LOAD_DIR}/utils"
create_configmap "${job_name}-config" --from-file="config.json.dist=${LOAD_DIR}/config.json.dist"

# Rendering: the lines tagged `# prometheus-remote-write` stay, without the tag, only with a remote-write URL.
# The URL is escaped for sed (`\`, `&` and the delimiter `|`).
escaped_url="$(printf '%s' "${remote_write_url}" | sed -e 's/[\\&|]/\\&/g')"
if [[ -n ${remote_write_url} ]]; then
  filter=(sed -e 's/ # prometheus-remote-write$//')
else
  filter=(sed -e '/# prometheus-remote-write$/d')
fi
"${filter[@]}" "${TEMPLATE}" | sed \
  -e "s|__JOB_NAME__|${job_name}|g" \
  -e "s|__SCENARIO__|${scenario}|g" \
  -e "s|__PROFILE__|${profile}|g" \
  -e "s|__ACTIVE_DEADLINE__|$((timeout_seconds + 60))|g" \
  -e "s|__K6_IMAGE__|${k6_image}|g" \
  -e "s|__RUN_SMOKE__|$(run_flag smoke)|g" \
  -e "s|__RUN_AVERAGE__|$(run_flag average)|g" \
  -e "s|__RUN_STRESS__|$(run_flag stress)|g" \
  -e "s|__RUN_SPIKE__|$(run_flag spike)|g" \
  -e "s|__API_HOST__|${api_host}|g" \
  -e "s|__API_PORT__|${api_port}|g" \
  -e "s|__REMOTE_WRITE_URL__|${escaped_url}|g" \
  -e "s|__CONFIGMAP_PREFIX__|${job_name}|g" >"${work}/job.yaml"

echo "Starting the Job ${job_name}: scenario ${scenario}, profile ${profile}, service ${api_host}:${api_port}"
hold_term
if k create --filename "${work}/job.yaml"; then
  created_job=true
  release_term
else
  status=$?
  trap 'exit 143' TERM
  exit "${status}"
fi

# Poll the Job: `kubectl wait` cannot wait for the first of two conditions. A failed poll is retried, so that one
# API-server blip does not drop the result of a long run; the script gives up after MAX_POLL_FAILURES in a row.
deadline=$((SECONDS + timeout_seconds))
outcome=timeout
poll_failures=0
while ((SECONDS < deadline)); do
  if ! counts="$(k get job "${job_name}" --output 'jsonpath={.status.succeeded}/{.status.failed}' 2>/dev/null)"; then
    poll_failures=$((poll_failures + 1))
    if ((poll_failures >= MAX_POLL_FAILURES)); then
      outcome=unreachable
      break
    fi
    sleep "${POLL_SECONDS}"
    continue
  fi
  poll_failures=0
  succeeded="${counts%%/*}"
  failed="${counts##*/}"
  if [[ ${succeeded:-0} -ge 1 ]]; then
    outcome=succeeded
    break
  fi
  if [[ ${failed:-0} -ge 1 ]]; then
    outcome=failed
    break
  fi
  sleep "${POLL_SECONDS}"
done

# Collect the K6 output, which ends with the summary, also after a failure; keep a copy in the results directory.
if ! k logs "job/${job_name}" --container k6 >"${log_file}" 2>&1; then
  echo "Could not read the logs of the Job ${job_name}." >>"${log_file}"
fi
cat "${log_file}"
echo "The log of the run is in ${log_file#"${REPO_ROOT}"/}."

case "${outcome}" in
  succeeded)
    echo "The load test passed."
    ;;
  failed)
    echo "The load test failed: a threshold was crossed, a check failed or K6 could not run (see the summary above)." >&2
    exit 1
    ;;
  unreachable)
    echo "Could not read the status of the Job ${job_name} ${MAX_POLL_FAILURES} times in a row; the result is unknown." >&2
    exit 1
    ;;
  *)
    echo "The Job ${job_name} did not finish within ${timeout_seconds} seconds." >&2
    k get pods --selector "job-name=${job_name}" >&2 || true
    exit 1
    ;;
esac
