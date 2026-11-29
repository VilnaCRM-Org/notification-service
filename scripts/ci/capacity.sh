#!/usr/bin/env bash
# Capacity measurement of the service on a Kubernetes cluster (the kind job of .github/workflows/capacity.yml, issue #23).
#
# Usage: scripts/ci/capacity.sh
#
# Installs the Strimzi operator, the single-node cluster, the topic (one partition) and the users, the chart
# deploy/helm/notification-service with tests/Load/k8s/capacity/values.yaml and the publisher of
# tests/Load/k8s/capacity/publisher.yaml, in the namespace notification-capacity. Then it
#   1. runs the K6 scenarios `health` and `subscriptions` with the profiles average, stress and spike, each as a
#      Kubernetes Job (tests/Load/k8s/run-k8s-load-test.sh), while it samples the CPU, the memory and the subscribers
#      of the pod of the service;
#   2. runs the `subscriptions` average profile again at each rate of CAPACITY_CEILING_RATES (events per second of the
#      publisher): the highest rate whose delivery p99 stays within the budget is the event-rate ceiling of one pod;
#   3. restarts the Deployment (two replicas) under load, with a client that resumes through Last-Event-ID, and checks
#      that every old pod exited with status 0 and that the client lost no event.
# The results, the samples and a summary go to CAPACITY_RESULTS (default tests/Load/results/capacity).
# It needs deploy/helm/notification-service, deploy/strimzi and tests/Load/k8s, which arrive with the pull requests of
# issues #27 and #28, and kubectl, helm, jq, curl and awk on PATH, a disposable cluster as the current context and the
# image CAPACITY_IMAGE_REPOSITORY:CAPACITY_IMAGE_TAG (default notification-service:capacity) on its nodes
# (`kind load docker-image notification-service:capacity`). It changes the cluster and removes nothing: run it on a
# cluster that is thrown away afterwards.
# Environment: CAPACITY_PROFILES (default "average stress spike"), CAPACITY_CEILING_RATES (default "10 100 500 1000"),
# CAPACITY_RESULTS. A step of the run that fails is recorded and the run goes on; the exit status is 1 when any
# assertion of the rolling restart failed, 0 when it held, and 2 for a usage error, a missing tool or a missing file.
# The K6 thresholds of a profile are results, not assertions: a crossed threshold is written to the summary.
set -euo pipefail

if [[ $# -eq 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed -e '$d' -e 's/^# \{0,1\}//' >&2
  exit 0
fi
if [[ $# -ne 0 ]]; then
  echo "usage: scripts/ci/capacity.sh" >&2
  exit 2
fi

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${root}"

for tool in kubectl helm jq curl awk; do
  if ! command -v "${tool}" > /dev/null 2>&1; then
    echo "capacity: ${tool} is not on PATH" >&2
    exit 2
  fi
done

chart=deploy/helm/notification-service
runner=tests/Load/k8s/run-k8s-load-test.sh
for path in "${chart}" deploy/strimzi/kafka.yaml deploy/strimzi/kafkatopic.yaml deploy/strimzi/kafkauser.yaml "${runner}" \
  tests/Load/k8s/capacity/values.yaml tests/Load/k8s/capacity/publisher.yaml; do
  if [[ ! -e "${path}" ]]; then
    echo "capacity: ${path} does not exist; the run needs the Helm chart (issue #27) and the K6 Job (issue #28)" >&2
    exit 2
  fi
done

namespace=notification-capacity
release=notification-service
strimzi_chart=oci://quay.io/strimzi-helm/strimzi-kafka-operator
strimzi_version=1.3.1
profiles="${CAPACITY_PROFILES:-average stress spike}"
ceiling_rates="${CAPACITY_CEILING_RATES:-10 100 500 1000}"
results="${CAPACITY_RESULTS:-${root}/tests/Load/results/capacity}"
for profile in ${profiles}; do
  [[ "${profile}" =~ ^(average|stress|spike)$ ]] || { echo "capacity: unknown profile ${profile}" >&2; exit 2; }
done
for rate in ${ceiling_rates}; do
  [[ "${rate}" =~ ^[1-9][0-9]{0,5}$ ]] || { echo "capacity: ${rate} is not an event rate" >&2; exit 2; }
done
kube=(kubectl --namespace "${namespace}")
service_path="/api/v1/namespaces/${namespace}/services/${release}:http/proxy"

mkdir -p "${results}"
samples="${results}/samples.tsv"
phases="${results}/phases.tsv"
outcomes="${results}/outcomes.tsv"
: > "${samples}"
: > "${phases}"
: > "${outcomes}"
background_pids=()

step() {
  echo "capacity: $*"
}

# Records one result of the run: a name and what it came to.
record() {
  printf '%s\t%s\n' "$1" "$2" >> "${outcomes}"
  echo "capacity: $1: $2"
}

cleanup() {
  local status=$?
  local pid
  for pid in "${background_pids[@]+"${background_pids[@]}"}"; do
    kill "${pid}" 2> /dev/null || true
  done
  if [[ "${status}" -ne 0 ]]; then
    "${kube[@]}" get pods,deployments,jobs -o wide >&2 || true
    "${kube[@]}" logs --selector "app.kubernetes.io/name=notification-service" --all-containers --tail=100 --prefix >&2 || true
  fi
  exit "${status}"
}
trap cleanup EXIT

# Waits until the command succeeds, at most the given number of seconds ($1), one try a second.
retry() {
  local seconds=$1 i
  shift
  for ((i = 0; i < seconds; i++)); do
    if "$@" > /dev/null 2>&1; then
      return 0
    fi
    sleep 1
  done
  return 1
}

# Samples the pods of the service every five seconds into samples.tsv: time, pod, CPU in nanocores, working set in
# bytes and subscribers. The CPU and the memory come from the stats summary of the kubelet through the API server (no
# metrics server is needed), the subscribers from the status route of the pod.
sample_loop() {
  local now node pod
  while true; do
    now="$(date +%s)"
    node="$("${kube[@]}" get pods --selector "app.kubernetes.io/name=notification-service" --output 'jsonpath={.items[0].spec.nodeName}' 2> /dev/null || true)"
    if [[ -n "${node}" ]]; then
      kubectl get --raw "/api/v1/nodes/${node}/proxy/stats/summary" 2> /dev/null \
        | jq -r --arg ns "${namespace}" --arg now "${now}" \
          '.pods[] | select(.podRef.namespace == $ns and (.podRef.name | startswith("notification-service"))) | [$now, .podRef.name, (.cpu.usageNanoCores // 0), (.memory.workingSetBytes // 0)] | @tsv' \
        2> /dev/null | while IFS=$'\t' read -r at pod_name cpu memory; do
          pod="${pod_name}"
          subscribers="$(kubectl get --raw "/api/v1/namespaces/${namespace}/pods/${pod}:8081/proxy/api/events/status" 2> /dev/null | jq -r '.subscribers // 0' 2> /dev/null || echo 0)"
          printf '%s\t%s\t%s\t%s\t%s\n' "${at}" "${pod}" "${cpu}" "${memory}" "${subscribers}" >> "${samples}"
        done || true
    fi
    sleep 5
  done
}

start_sampling() {
  sample_loop &
  sampler_pid=$!
  background_pids+=("${sampler_pid}")
}

stop_sampling() {
  kill "${sampler_pid}" 2> /dev/null || true
  wait "${sampler_pid}" 2> /dev/null || true
}

# Runs one K6 scenario and profile as a Job, copies its log to the results and records the outcome and the phase.
run_k6() {
  local scenario=$1 profile=$2 label=$3 started status=0
  started="$(date +%s)"
  step "K6 ${scenario} ${profile} (${label})"
  "${runner}" -s "${scenario}" -p "${profile}" -n "${namespace}" -t 1500 > "${results}/k6-${label}.log" 2>&1 || status=$?
  printf '%s\t%s\t%s\n' "${label}" "${started}" "$(date +%s)" >> "${phases}"
  if [[ "${status}" -eq 0 ]]; then
    record "${label}" "passed its thresholds"
  else
    record "${label}" "K6 exited ${status} (a crossed threshold or a failed check: see k6-${label}.log)"
  fi
  return 0
}

step "creating the namespace and installing the Strimzi operator ${strimzi_version}"
kubectl create namespace "${namespace}" --dry-run=client --output yaml | kubectl apply --filename -
helm upgrade --install strimzi "${strimzi_chart}" --version "${strimzi_version}" --namespace "${namespace}" --wait --timeout 5m

step "creating the Kafka cluster, the topic and the users"
"${kube[@]}" apply --filename deploy/strimzi/kafka.yaml
"${kube[@]}" wait kafkas.kafka.strimzi.io/kafka --for=condition=Ready --timeout=10m
# A single broker cannot hold three replicas: the example topic is applied with one.
sed -e 's/^  replicas: 3$/  replicas: 1/' -e 's/^    min.insync.replicas: 2$/    min.insync.replicas: 1/' deploy/strimzi/kafkatopic.yaml \
  | "${kube[@]}" apply --filename -
"${kube[@]}" apply --filename deploy/strimzi/kafkauser.yaml
"${kube[@]}" wait kafkatopics.kafka.strimzi.io/notifications --for=condition=Ready --timeout=5m
"${kube[@]}" wait kafkausers.kafka.strimzi.io/notification-service --for=condition=Ready --timeout=5m

step "installing the chart and the publisher"
helm upgrade --install "${release}" "${chart}" --namespace "${namespace}" --values tests/Load/k8s/capacity/values.yaml --wait --timeout 5m
"${kube[@]}" apply --filename tests/Load/k8s/capacity/publisher.yaml
"${kube[@]}" wait kafkausers.kafka.strimzi.io/capacity-publisher --for=condition=Ready --timeout=5m
"${kube[@]}" rollout status deployment/capacity-publisher --timeout=180s

window_filled() {
  kubectl get --raw "${service_path}/api/events/status" | jq -e '.state == "ready" and .windowLast != null'
}
retry 180 window_filled || { echo "capacity: the node never became ready with an event in its window" >&2; exit 1; }

start_sampling

for scenario in health subscriptions; do
  for profile in ${profiles}; do
    run_k6 "${scenario}" "${profile}" "${scenario}-${profile}"
  done
done

for rate in ${ceiling_rates}; do
  step "publisher at ${rate} events per second"
  "${kube[@]}" set env deployment/capacity-publisher "EVENT_RATE=${rate}"
  "${kube[@]}" rollout status deployment/capacity-publisher --timeout=180s
  retry 120 window_filled || true
  run_k6 subscriptions average "ceiling-${rate}-events-per-second"
done
"${kube[@]}" set env deployment/capacity-publisher EVENT_RATE=10
"${kube[@]}" rollout status deployment/capacity-publisher --timeout=180s

step "two replicas for the rolling restart"
helm upgrade --install "${release}" "${chart}" --namespace "${namespace}" --values tests/Load/k8s/capacity/values.yaml \
  --set replicaCount=2 --wait --timeout 5m
retry 120 window_filled || { echo "capacity: the node never became ready again" >&2; exit 1; }

step "a client that resumes through Last-Event-ID, then the rolling restart under load"
client_log="${results}/restart-client.tsv"
client_connections="${results}/restart-connections.log"
client_stop="${results}/restart-client.stop"
: > "${client_log}"
: > "${client_connections}"
rm -f "${client_stop}"

# Connects through a port-forward to the Service, reads the event stream and, when the connection ends (the pod went
# away), connects again with the last id it received. One line for each event: the event id, a tab and the event.
client_loop() {
  local last=0 forward_pid header
  while [[ ! -e "${client_stop}" ]]; do
    "${kube[@]}" port-forward "service/${release}" 18081:8081 > /dev/null 2>&1 &
    forward_pid=$!
    if retry 30 curl --silent --fail --max-time 2 http://127.0.0.1:18081/ping; then
      header=()
      [[ "${last}" -eq 0 ]] || header=(--header "Last-Event-ID: ${last}")
      echo "connect ${last}" >> "${client_connections}"
      curl --silent --no-buffer --max-time 900 ${header[@]+"${header[@]}"} \
        'http://127.0.0.1:18081/api/events/stream?types=load.test' \
        | awk '/^id: / { id = substr($0, 5) } /^data: / { print id "\t" substr($0, 7); fflush() }' >> "${client_log}" || true
    fi
    kill "${forward_pid}" 2> /dev/null || true
    wait "${forward_pid}" 2> /dev/null || true
    last="$(awk -F'\t' 'BEGIN { m = 0 } $1 + 0 > m { m = $1 + 0 } END { print m }' "${client_log}")"
    sleep 1
  done
}
client_loop &
client_pid=$!
background_pids+=("${client_pid}")

# One line for each change of a pod: name, deletion time and exit status of the container, tab separated.
pods_log="${results}/restart-pods.tsv"
: > "${pods_log}"
"${kube[@]}" get pods --selector "app.kubernetes.io/name=notification-service" --watch \
  --output 'jsonpath={.metadata.name}{"\t"}{.metadata.deletionTimestamp}{"\t"}{.status.containerStatuses[0].state.terminated.exitCode}{"\n"}' \
  > "${pods_log}" 2> /dev/null &
watch_pid=$!
background_pids+=("${watch_pid}")

# Load while the pods are replaced: the K6 `subscriptions` average profile, whose own result is not an assertion here.
restart_started="$(date +%s)"
(
  run_k6 subscriptions average restart-under-load
) &
load_pid=$!
background_pids+=("${load_pid}")
sleep 30
"${kube[@]}" rollout restart "deployment/${release}"
"${kube[@]}" rollout status "deployment/${release}" --timeout=300s
no_terminating_pods() {
  [[ -z "$("${kube[@]}" get pods --selector "app.kubernetes.io/name=notification-service" \
    --output 'jsonpath={range .items[*]}{.metadata.deletionTimestamp}{end}')" ]]
}
restart_failed=0
retry 180 no_terminating_pods || { record "restart-pods" "a pod was still terminating three minutes after the rollout"; restart_failed=1; }
# The kubelet writes the terminated state of a pod before the pod object is deleted; the watch gets it first.
sleep 15
touch "${client_stop}"
wait "${load_pid}" 2> /dev/null || true
wait "${client_pid}" 2> /dev/null || true
stop_sampling
kill "${watch_pid}" 2> /dev/null || true
printf '%s\t%s\t%s\n' "restart" "${restart_started}" "$(date +%s)" >> "${phases}"

exits="$(awk -F '\t' '$3 != "" { print $1, $3 }' "${pods_log}" | sort -u)"
old_pods="$(awk '{ print $1 }' <<< "${exits}" | grep -c . || true)"
if [[ -z "${exits}" || "${old_pods}" -lt 2 ]]; then
  record "restart-exit-status" "FAILED: the watch saw ${old_pods} terminated pods, two were expected"
  restart_failed=1
elif grep -qv ' 0$' <<< "${exits}"; then
  record "restart-exit-status" "FAILED: a pod did not exit with status 0: $(tr '\n' ';' <<< "${exits}")"
  restart_failed=1
else
  record "restart-exit-status" "every one of the ${old_pods} old pods exited with status 0"
fi

connections="$(grep -c . "${client_connections}" || true)"
seqs="$(cut -f2 "${client_log}" | jq -r '.data.seq // empty' 2> /dev/null | sort -n -u)"
received="$(grep -c . <<< "${seqs}" || true)"
first="$(head -n 1 <<< "${seqs}")"
last_seq="$(tail -n 1 <<< "${seqs}")"
if [[ "${connections}" -lt 2 ]]; then
  record "restart-client" "FAILED: the client connected ${connections} time, so no reconnect was exercised"
  restart_failed=1
elif [[ -z "${first}" ]]; then
  record "restart-client" "FAILED: the client received no event"
  restart_failed=1
elif [[ $((last_seq - first + 1)) -ne "${received}" ]]; then
  record "restart-client" "FAILED: events ${first} to ${last_seq} hold $((last_seq - first + 1 - received)) gaps over ${connections} connections"
  restart_failed=1
else
  record "restart-client" "${received} events from ${first} to ${last_seq} over ${connections} connections, none lost"
fi

# The summary: one line for each phase with the peaks of the samples taken during it.
{
  echo '| Phase | Outcome | Peak CPU (cores) | Peak memory (MiB) | Peak subscribers |'
  echo '| --- | --- | --- | --- | --- |'
  while IFS=$'\t' read -r label begin end; do
    outcome="$(awk -F'\t' -v l="${label}" '$1 == l { print $2 }' "${outcomes}" | head -n 1)"
    awk -F'\t' -v l="${label}" -v b="${begin}" -v e="${end}" -v o="${outcome:-see the restart checks}" '
      $1 >= b && $1 <= e {
        if ($3 > cpu) cpu = $3
        if ($4 > mem) mem = $4
        if ($5 > subs) subs = $5
      }
      END { printf "| %s | %s | %.2f | %.0f | %d |\n", l, o, cpu / 1e9, mem / 1048576, subs }
    ' "${samples}"
  done < "${phases}"
  echo
  echo 'Restart checks:'
  awk -F'\t' '$1 ~ /^restart-(exit-status|client|pods)$/ { printf "- %s: %s\n", $1, $2 }' "${outcomes}"
} > "${results}/summary.md"
cat "${results}/summary.md"

# The exit status of the script: 0 when every assertion of the rolling restart held.
[[ "${restart_failed}" -eq 0 ]]
