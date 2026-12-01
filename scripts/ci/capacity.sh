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
#      publisher) and then, while the last rate stays within the budget, at double the rate up to
#      CAPACITY_CEILING_MAX_RATE: the delivery p99 of each run is read from its K6 log and compared with
#      CAPACITY_DELIVERY_BUDGET_MS (default 100, the budget of docs/load-testing.md; the thresholds of the profile are
#      another, looser budget), and the highest rate within the budget is the event-rate ceiling of one pod;
#   3. restarts the Deployment (two replicas) under load, with a client that resumes through Last-Event-ID, and checks
#      that the K6 load overlapped the restart, that every old pod exited with status 0 and that the client lost no
#      event. The load is the `subscriptions` average profile run back to back until the rollout is over.
# The results, the samples and a summary go to CAPACITY_RESULTS (default tests/Load/results/capacity).
# It needs deploy/helm/notification-service, deploy/strimzi and tests/Load/k8s, which arrive with the pull requests of
# issues #27 and #28, and kubectl, helm, jq, curl and awk on PATH, a disposable cluster as the current context and the
# image CAPACITY_IMAGE_REPOSITORY:CAPACITY_IMAGE_TAG (default notification-service:capacity) on its nodes
# (`kind load docker-image notification-service:capacity`). It changes the cluster and removes nothing: run it on a
# cluster that is thrown away afterwards.
# Environment: CAPACITY_PROFILES (default "average stress spike"), CAPACITY_CEILING_RATES (default "10 100 500 1000"),
# CAPACITY_CEILING_MAX_RATE (default 4000), CAPACITY_DELIVERY_BUDGET_MS (default 100), CAPACITY_RESULTS. The fixed
# profiles hold at most about 2 250 subscribers and the publisher is a shell producer, so a figure that no step pushed
# past the budget is written to the summary as a lower bound and not as a limit. A step of the run that fails is recorded and the run goes on; the exit status is 1 when any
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
# The operator chart by digest (the manifest of the tag 1.3.1, Helm 3.13 or later), like the other third-party artifacts of
# the run; the version is for the log only. Raise both together.
strimzi_version=1.3.1
strimzi_chart=oci://quay.io/strimzi-helm/strimzi-kafka-operator@sha256:f50e7cc433b2ba5e271798ff41f239b2dbbf1257d610580ff2fa1acd71a6fd80
profiles="${CAPACITY_PROFILES:-average stress spike}"
ceiling_rates="${CAPACITY_CEILING_RATES:-10 100 500 1000}"
ceiling_max_rate="${CAPACITY_CEILING_MAX_RATE:-4000}"
budget_ms="${CAPACITY_DELIVERY_BUDGET_MS:-100}"
results="${CAPACITY_RESULTS:-${root}/tests/Load/results/capacity}"
for profile in ${profiles}; do
  [[ "${profile}" =~ ^(average|stress|spike)$ ]] || { echo "capacity: unknown profile ${profile}" >&2; exit 2; }
done
for rate in ${ceiling_rates}; do
  [[ "${rate}" =~ ^[1-9][0-9]{0,5}$ ]] || { echo "capacity: ${rate} is not an event rate" >&2; exit 2; }
done
[[ "${ceiling_max_rate}" =~ ^[1-9][0-9]{0,5}$ ]] || { echo "capacity: ${ceiling_max_rate} is not an event rate" >&2; exit 2; }
[[ "${budget_ms}" =~ ^[1-9][0-9]{0,4}$ ]] || { echo "capacity: ${budget_ms} is not a budget in milliseconds" >&2; exit 2; }
kube=(kubectl --namespace "${namespace}")
service_path="/api/v1/namespaces/${namespace}/services/${release}:http/proxy"

mkdir -p "${results}"
samples="${results}/samples.tsv"
phases="${results}/phases.tsv"
outcomes="${results}/outcomes.tsv"
latencies="${results}/delivery-p99.tsv"
: > "${samples}"
: > "${phases}"
: > "${outcomes}"
: > "${latencies}"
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

# The delivery p99 in milliseconds of a K6 log, from the summary line of the metric event_delivery_latency (the
# statistics avg,min,med,max,p(95),p(99) of the load runners); empty when the log has none.
delivery_p99_ms() {
  sed -e 's/\x1b\[[0-9;]*m//g' "$1" 2> /dev/null | awk '
    /^[^a-z]*event_delivery_latency\.+:/ && !found {
      if (match($0, /p\(99\)=[0-9.]+[^ ]*/)) {
        value = substr($0, RSTART + 6, RLENGTH - 6)
        number = value
        sub(/[^0-9.].*$/, "", number)
        unit = substr(value, length(number) + 1)
        scale = 1
        if (unit == "s") scale = 1000
        else if (unit == "µs" || unit == "us") scale = 0.001
        else if (unit == "ns") scale = 0.000001
        printf "%.1f\n", number * scale
        found = 1
      }
    }
  '
}

# Runs one K6 scenario and profile as a Job, copies its log to the results and records the outcome, the delivery p99 and
# the phase.
run_k6() {
  local scenario=$1 profile=$2 label=$3 started status=0 p99
  started="$(date +%s)"
  step "K6 ${scenario} ${profile} (${label})"
  "${runner}" -s "${scenario}" -p "${profile}" -n "${namespace}" -t 1500 > "${results}/k6-${label}.log" 2>&1 || status=$?
  printf '%s\t%s\t%s\n' "${label}" "${started}" "$(date +%s)" >> "${phases}"
  p99="$(delivery_p99_ms "${results}/k6-${label}.log")"
  if [[ -n "${p99}" ]]; then
    printf '%s\t%s\n' "${label}" "${p99}" >> "${latencies}"
  fi
  if [[ "${status}" -eq 0 ]]; then
    record "${label}" "passed its thresholds"
  else
    record "${label}" "K6 exited ${status} (a crossed threshold or a failed check: see k6-${label}.log)"
  fi
  return 0
}

step "creating the namespace and installing the Strimzi operator ${strimzi_version}"
kubectl create namespace "${namespace}" --dry-run=client --output yaml | kubectl apply --filename -
helm upgrade --install strimzi "${strimzi_chart}" --namespace "${namespace}" --wait --timeout 5m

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

# One run of the event-rate ceiling: the publisher at the rate, then the subscriptions average profile.
ceiling_run() {
  local rate=$1
  step "publisher at ${rate} events per second"
  "${kube[@]}" set env deployment/capacity-publisher "EVENT_RATE=${rate}"
  "${kube[@]}" rollout status deployment/capacity-publisher --timeout=180s
  retry 120 window_filled || true
  run_k6 subscriptions average "ceiling-${rate}-events-per-second"
}

# Succeeds when the run of the label has a delivery p99 within the budget.
within_budget() {
  local p99
  p99="$(awk -F'\t' -v l="$1" '$1 == l { print $2 }' "${latencies}" | head -n 1)"
  [[ -n "${p99}" ]] && awk -v p="${p99}" -v b="${budget_ms}" 'BEGIN { exit !(p <= b) }'
}

top_rate=0
for rate in ${ceiling_rates}; do
  ceiling_run "${rate}"
  [[ "${rate}" -le "${top_rate}" ]] || top_rate="${rate}"
done
# The listed rates may all be within the budget, and then they give a lower bound only: go on with double the rate until
# a run crosses the budget or the maximum is reached.
while within_budget "ceiling-${top_rate}-events-per-second" && [[ $((top_rate * 2)) -le "${ceiling_max_rate}" ]]; do
  top_rate=$((top_rate * 2))
  ceiling_run "${top_rate}"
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

# One line for each change of a pod: name, deletion time and exit status of the container, separated by `|`. Not by
# tabs: `kubectl get --watch` aligns its output and turns a tab into spaces.
pods_log="${results}/restart-pods.tsv"
: > "${pods_log}"
"${kube[@]}" get pods --selector "app.kubernetes.io/name=notification-service" --watch \
  --output 'jsonpath={.metadata.name}{"|"}{.metadata.deletionTimestamp}{"|"}{.status.containerStatuses[0].state.terminated.exitCode}{"\n"}' \
  > "${pods_log}" 2> /dev/null &
watch_pid=$!
background_pids+=("${watch_pid}")

# Load while the pods are replaced: the K6 `subscriptions` average profile, run back to back until the rollout is over;
# its own result is not an assertion here. The restart starts once the subscribers of the first run are connected, and
# the overlap of the runs with the rollout is asserted below.
load_stop="${results}/restart-load.stop"
rm -f "${load_stop}"
restart_load() {
  local run=0 started
  while [[ ! -e "${load_stop}" ]]; do
    run=$((run + 1))
    started="$(date +%s)"
    run_k6 subscriptions average "restart-under-load-${run}"
    [[ $(($(date +%s) - started)) -ge 5 ]] || sleep 5
  done
}
loaded() {
  kubectl get --raw "${service_path}/api/events/status" | jq -e '.subscribers >= 10'
}
restart_started="$(date +%s)"
restart_load &
load_pid=$!
background_pids+=("${load_pid}")
restart_failed=0
if retry 240 loaded; then
  sleep 10
else
  record "restart-load" "FAILED: no K6 subscribers connected within four minutes, the restart would not run under load"
  restart_failed=1
fi
# The rollout window in milliseconds (GNU date), for the publish times of the client check, and in seconds.
rollout_begin_ms="$(date +%s%3N)"
rollout_begin=$((rollout_begin_ms / 1000))
"${kube[@]}" rollout restart "deployment/${release}"
"${kube[@]}" rollout status "deployment/${release}" --timeout=300s
no_terminating_pods() {
  [[ -z "$("${kube[@]}" get pods --selector "app.kubernetes.io/name=notification-service" \
    --output 'jsonpath={range .items[*]}{.metadata.deletionTimestamp}{end}')" ]]
}
retry 180 no_terminating_pods || { record "restart-pods" "a pod was still terminating three minutes after the rollout"; restart_failed=1; }
rollout_end_ms="$(date +%s%3N)"
rollout_end=$((rollout_end_ms / 1000))
# The kubelet writes the terminated state of a pod before the pod object is deleted; the watch gets it first.
sleep 15
touch "${load_stop}" "${client_stop}"
wait "${load_pid}" 2> /dev/null || true
wait "${client_pid}" 2> /dev/null || true
stop_sampling
kill "${watch_pid}" 2> /dev/null || true
printf '%s\t%s\t%s\n' "restart" "${restart_started}" "$(date +%s)" >> "${phases}"

# The K6 runs must have been under way during the rollout: the seconds of the rollout window (from the restart command to
# the last old pod gone) that the phases of the runs cover, at least 90%.
window=$((rollout_end - rollout_begin))
covered="$(awk -F'\t' -v b="${rollout_begin}" -v e="${rollout_end}" '
  $1 ~ /^restart-under-load-/ {
    from = $2 > b ? $2 : b
    to = $3 < e ? $3 : e
    if (to > from) total += to - from
  }
  END { print total + 0 }
' "${phases}")"
if [[ "${window}" -le 0 || $((covered * 100)) -lt $((window * 90)) ]]; then
  record "restart-load" "FAILED: the K6 runs covered ${covered} of the ${window} seconds of the rollout, it did not run under load"
  restart_failed=1
else
  record "restart-load" "the K6 runs covered ${covered} of the ${window} seconds of the rollout"
fi

exits="$(awk -F '|' '{ gsub(/[[:space:]]/, "") } $3 != "" { print $1, $3 }' "${pods_log}" | sort -u)"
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
# The publish times (publisher wall clock, milliseconds) of the earliest and the latest received event: with no gap in the
# seq they show that the received events span the rollout, so every event published during it was received.
sent_times="$(cut -f2 "${client_log}" | jq -r '.data.sentAtMs // empty' 2> /dev/null | sort -n)"
first_sent_ms="$(head -n 1 <<< "${sent_times}")"
last_sent_ms="$(tail -n 1 <<< "${sent_times}")"
if [[ "${connections}" -lt 2 ]]; then
  record "restart-client" "FAILED: the client connected ${connections} time, so no reconnect was exercised"
  restart_failed=1
elif [[ -z "${first}" ]]; then
  record "restart-client" "FAILED: the client received no event"
  restart_failed=1
elif [[ $((last_seq - first + 1)) -ne "${received}" ]]; then
  record "restart-client" "FAILED: events ${first} to ${last_seq} hold $((last_seq - first + 1 - received)) gaps over ${connections} connections"
  restart_failed=1
elif [[ -z "${first_sent_ms}" || -z "${last_sent_ms}" ]]; then
  record "restart-client" "FAILED: the received events carry no publish time, the rollout window cannot be checked"
  restart_failed=1
elif [[ "${first_sent_ms}" -gt "${rollout_begin_ms}" ]]; then
  record "restart-client" "FAILED: the earliest received event was published at ${first_sent_ms} ms, after the rollout began at ${rollout_begin_ms} ms, so earlier events may be lost"
  restart_failed=1
elif [[ "${last_sent_ms}" -lt "${rollout_end_ms}" ]]; then
  record "restart-client" "FAILED: the latest received event was published at ${last_sent_ms} ms, before the rollout ended at ${rollout_end_ms} ms, so later events may be lost"
  restart_failed=1
else
  record "restart-client" "${received} events from ${first} to ${last_seq} over ${connections} connections, none lost, covering the rollout"
fi

# The summary: one line for each phase with its delivery p99 and the peaks of the samples taken during it.
{
  echo '| Phase | Outcome | Delivery p99 (ms) | Peak CPU (cores) | Peak memory (MiB) | Peak subscribers |'
  echo '| --- | --- | --- | --- | --- | --- |'
  while IFS=$'\t' read -r label begin end; do
    outcome="$(awk -F'\t' -v l="${label}" '$1 == l { print $2 }' "${outcomes}" | head -n 1)"
    p99="$(awk -F'\t' -v l="${label}" '$1 == l { print $2 }' "${latencies}" | head -n 1)"
    awk -F'\t' -v l="${label}" -v b="${begin}" -v e="${end}" -v o="${outcome:-see the restart checks}" -v p="${p99:--}" '
      $1 >= b && $1 <= e {
        if ($3 > cpu) cpu = $3
        if ($4 > mem) mem = $4
        if ($5 > subs) subs = $5
      }
      END { printf "| %s | %s | %s | %.2f | %.0f | %d |\n", l, o, p, cpu / 1e9, mem / 1048576, subs }
    ' "${samples}"
  done < "${phases}"
  echo
  echo "Capacity figures (delivery p99 budget ${budget_ms} ms):"
  # The subscribers of the highest `subscriptions` profile within the budget; a lower bound unless a profile crossed it.
  awk -F'\t' -v budget="${budget_ms}" '
    FILENAME == ARGV[1] { p99[$1] = $2; next }
    FILENAME == ARGV[2] { begin[$1] = $2; end[$1] = $3; next }
    {
      for (label in begin) {
        if (label ~ /^subscriptions-(average|stress|spike)$/ && $1 >= begin[label] && $1 <= end[label] && $5 > peak[label]) peak[label] = $5
      }
    }
    END {
      best = 0; crossed = 0; seen = 0
      for (label in begin) {
        if (label !~ /^subscriptions-(average|stress|spike)$/ || !(label in p99)) continue
        seen = 1
        if (p99[label] + 0 <= budget) { if (peak[label] + 0 > best) best = peak[label] + 0 } else crossed = 1
      }
      if (!seen) print "- S_max: no delivery p99 was read from the K6 logs"
      else if (crossed) printf "- S_max: at least %d subscribers within the budget; a profile crossed it (see the p99 column)\n", best
      else printf "- S_max: at least %d subscribers (LOWER BOUND: no fixed profile crossed the budget; the pod is not saturated, raise the subscribers of the profiles)\n", best
    }
  ' "${latencies}" "${phases}" "${samples}"
  awk -F'\t' -v budget="${budget_ms}" '
    $1 ~ /^ceiling-[0-9]+-events-per-second$/ {
      rate = $1; sub(/^ceiling-/, "", rate); sub(/-events-per-second$/, "", rate); rate += 0
      if (rate > top) top = rate
      if ($2 + 0 <= budget) { if (rate > best) best = rate } else if (!crossed || rate < first_cross) { crossed = 1; first_cross = rate }
    }
    END {
      if (!top) print "- Event-rate ceiling: no delivery p99 was read from the K6 logs"
      else if (!best) printf "- Event-rate ceiling: below the lowest rate that ran (%d events per second crossed the budget)\n", first_cross
      else if (crossed) printf "- Event-rate ceiling: %d events per second (the lowest rate that crossed it is %d)\n", best, first_cross
      else printf "- Event-rate ceiling: at least %d events per second (LOWER BOUND: no rate crossed the budget, or the shell publisher could not go faster; raise CAPACITY_CEILING_MAX_RATE)\n", best
    }
  ' "${latencies}"
  echo
  echo 'Restart checks:'
  awk -F'\t' '$1 ~ /^restart-(exit-status|client|pods|load)$/ { printf "- %s: %s\n", $1, $2 }' "${outcomes}"
} > "${results}/summary.md"
cat "${results}/summary.md"

# The exit status of the script: 0 when every assertion of the rolling restart held.
[[ "${restart_failed}" -eq 0 ]]
