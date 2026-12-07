#!/usr/bin/env bash
# Smoke test of the Helm chart on a Kubernetes cluster (the kind job of .github/workflows/helm.yml, issue #27).
#
# Usage: scripts/ci/helm-smoke.sh
#
# Installs the Strimzi operator, the single-node cluster, the topic (one partition), the IAM topic iam.events.v1 (one
# partition, applied from the same manifest with the names replaced) and the user of deploy/strimzi
# in the namespace notification-smoke, then the chart with deploy/helm/notification-service/ci/smoke-values.yaml,
# and checks that
#   1. the Deployment becomes Ready against the single-partition topic (the readiness probe is /api/health);
#   2. /ping and /api/health answer with a success status (through the proxy of the API server), and the status
#      route reports a node that reads the broker;
#   3. a pod that carries the label of the API gateway reaches the service and a pod without it does not;
#   4. a rolling restart completes and every old pod exits with status 0;
#   5. the status route reports iamEvents.state running (the IAM tail reads the IAM topic through the literal ACL of the
#      user, and the empty topic keeps the readiness at 204).
# Needs kubectl, helm and jq on PATH, a disposable cluster as the current context and the image
# notification-service:smoke on its nodes (`kind load docker-image notification-service:smoke`). It changes the
# cluster and removes nothing: run it on a cluster that is thrown away afterwards.
# Environment: SMOKE_NETWORKPOLICY=skip leaves out check 3 on a cluster whose network plugin does not enforce
# NetworkPolicy (the default, `enforce`, fails when the unlabelled pod gets through).
# Exit status: 0 every check passed; 1 a check failed (the state of the namespace is printed); 2 usage error or a
# missing tool.
set -euo pipefail

usage() {
  echo "usage: scripts/ci/helm-smoke.sh" >&2
}

if [[ $# -eq 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
  usage
  exit 0
fi
if [[ $# -ne 0 ]]; then
  usage
  exit 2
fi

for tool in kubectl helm jq; do
  if ! command -v "${tool}" > /dev/null 2>&1; then
    echo "helm-smoke: ${tool} is not on PATH" >&2
    exit 2
  fi
done

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${root}"

namespace=notification-smoke
release=notification-service
# Releases of the operator: the chart is pulled from the registry of the Strimzi project by version.
strimzi_chart=oci://quay.io/strimzi-helm/strimzi-kafka-operator
strimzi_version=1.3.1
# The image of the two probe pods, by digest: agnhost of the Kubernetes end-to-end tests, whose `connect` command
# opens a TCP connection and exits with a status.
probe_image=registry.k8s.io/e2e-test-images/agnhost:2.61@sha256:101f3357d1ad890c3090e78ea6c6a47dc5137cbe19836796e13d5dcb2b84d2e6
networkpolicy="${SMOKE_NETWORKPOLICY:-enforce}"
if [[ "${networkpolicy}" != enforce && "${networkpolicy}" != skip ]]; then
  echo "helm-smoke: SMOKE_NETWORKPOLICY is enforce or skip, not ${networkpolicy}" >&2
  exit 2
fi
chart=deploy/helm/notification-service
kube=(kubectl --namespace "${namespace}")

work="$(mktemp -d)"
watch_pid=''

# Prints what a reader needs to find the failure, whatever the failing step was.
describe_failure() {
  echo "helm-smoke: the state of ${namespace}" >&2
  "${kube[@]}" get pods,deployments,services,networkpolicies,kafkas.kafka.strimzi.io,kafkatopics.kafka.strimzi.io,kafkausers.kafka.strimzi.io -o wide >&2 || true
  "${kube[@]}" describe pods >&2 || true
  "${kube[@]}" get events --sort-by=.lastTimestamp >&2 || true
  "${kube[@]}" logs --selector "app.kubernetes.io/name=notification-service" --all-containers --tail=200 --prefix >&2 || true
  "${kube[@]}" logs --selector "strimzi.io/kind=Kafka" --all-containers --tail=100 --prefix >&2 || true
}

cleanup() {
  local status=$?
  [[ -z "${watch_pid}" ]] || kill "${watch_pid}" 2> /dev/null || true
  if [[ "${status}" -ne 0 ]]; then
    describe_failure
  fi
  rm -rf -- "${work}"
  exit "${status}"
}
trap cleanup EXIT

fail() {
  echo "helm-smoke: $*" >&2
  exit 1
}

step() {
  echo "helm-smoke: $*"
}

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

step "creating the namespace and installing the Strimzi operator ${strimzi_version}"
kubectl create namespace "${namespace}" --dry-run=client --output yaml | kubectl apply --filename -
helm upgrade --install strimzi "${strimzi_chart}" --version "${strimzi_version}" --namespace "${namespace}" --wait --timeout 5m

step "creating the Kafka cluster, the topic and the user"
"${kube[@]}" apply --filename deploy/strimzi/kafka.yaml
"${kube[@]}" wait kafkas.kafka.strimzi.io/kafka --for=condition=Ready --timeout=10m
# A single broker cannot hold three replicas: the example topic is applied with one.
sed -e 's/^  replicas: 3$/  replicas: 1/' -e 's/^    min.insync.replicas: 2$/    min.insync.replicas: 1/' deploy/strimzi/kafkatopic.yaml \
  | "${kube[@]}" apply --filename -
# The IAM topic of the second tail: the example topic with the name of the IAM cluster's topic, one partition and one
# replica. The KafkaUser applied below holds the ACL for it, so the smoke test runs that entry against a real cluster.
sed -e 's/^  name: notifications$/  name: iam-events-v1/' -e 's/^  topicName: notifications$/  topicName: iam.events.v1/' \
  -e 's/^  replicas: 3$/  replicas: 1/' -e 's/^    min.insync.replicas: 2$/    min.insync.replicas: 1/' deploy/strimzi/kafkatopic.yaml \
  | "${kube[@]}" apply --filename -
"${kube[@]}" apply --filename deploy/strimzi/kafkauser.yaml
"${kube[@]}" wait kafkatopics.kafka.strimzi.io/notifications --for=condition=Ready --timeout=5m
"${kube[@]}" wait kafkatopics.kafka.strimzi.io/iam-events-v1 --for=condition=Ready --timeout=5m
"${kube[@]}" wait kafkausers.kafka.strimzi.io/notification-service --for=condition=Ready --timeout=5m
partitions="$("${kube[@]}" get kafkatopics.kafka.strimzi.io/notifications --output jsonpath='{.spec.partitions}')"
[[ "${partitions}" == 1 ]] || fail "the topic has ${partitions} partitions, the service needs exactly one"

step "installing the chart"
helm upgrade --install "${release}" "${chart}" --namespace "${namespace}" --values "${chart}/ci/smoke-values.yaml" --wait --timeout 5m
# The release name holds the chart name, so the objects are named like the release.
deployment="${release}"
"${kube[@]}" rollout status "deployment/${deployment}" --timeout=120s
ready="$("${kube[@]}" get "deployment/${deployment}" --output jsonpath='{.status.readyReplicas}')"
wanted="$("${kube[@]}" get "deployment/${deployment}" --output jsonpath='{.spec.replicas}')"
[[ "${ready}" == "${wanted}" ]] || fail "${ready} of ${wanted} pods are ready"

step "checking /ping, /api/health and the status route through the API server proxy"
# `kubectl get --raw` fails on any status outside 2xx, so the answers of the two probes are 200 and 204.
service_path="/api/v1/namespaces/${namespace}/services/${deployment}:http/proxy"
retry 60 kubectl get --raw "${service_path}/ping" || fail "GET /ping never answered"
kubectl get --raw "${service_path}/api/health" > /dev/null || fail "GET /api/health does not answer 204"
status_state="$(kubectl get --raw "${service_path}/api/events/status" | jq --raw-output '[.state, .brokerReachable] | join(" ")')"
[[ "${status_state}" == "ready true" ]] || fail "GET /api/events/status reports '${status_state}', expected 'ready true'"
# The IAM tail is on by default. It runs when the ACL of the KafkaUser lets it read iam.events.v1 without a group.
iam_running() {
  [[ "$(kubectl get --raw "${service_path}/api/events/status" | jq --raw-output '.iamEvents.state')" == running ]]
}
retry 30 iam_running || fail "GET /api/events/status does not report iamEvents.state running within 30 seconds: $(kubectl get --raw "${service_path}/api/events/status" | jq --compact-output '.iamEvents')"

# A pod that carries the label of the gateway, and one that does not, call the Service.
probe() {
  local name=$1
  shift
  "${kube[@]}" run "${name}" "$@" --image "${probe_image}" --restart=Never -- connect "${deployment}:8081" --timeout=5s > /dev/null
}
probe_phase() {
  "${kube[@]}" get "pod/$1" --output jsonpath='{.status.phase}' 2> /dev/null
}
# Waits until the pod has finished, one way or the other (at most two minutes).
wait_finished() {
  local pod=$1 i phase
  for ((i = 0; i < 120; i++)); do
    phase="$(probe_phase "${pod}")"
    if [[ "${phase}" == Succeeded || "${phase}" == Failed ]]; then
      return 0
    fi
    sleep 1
  done
  return 1
}
if [[ "${networkpolicy}" == enforce ]]; then
  step "checking that the NetworkPolicy admits the gateway and refuses another pod"
  probe gateway-probe --labels app.kubernetes.io/name=api-gateway-service
  probe stranger-probe
  wait_finished gateway-probe || fail "the probe pod with the label of the gateway never finished"
  [[ "$(probe_phase gateway-probe)" == Succeeded ]] || fail "a pod with the label of the gateway cannot reach the service"
  wait_finished stranger-probe || fail "the probe pod without the label of the gateway never finished"
  [[ "$(probe_phase stranger-probe)" == Failed ]] || fail "a pod without the label of the gateway reached the service: the NetworkPolicy is not enforced (SMOKE_NETWORKPOLICY=skip is for a cluster that does not enforce it)"
else
  step "leaving out the NetworkPolicy check (SMOKE_NETWORKPOLICY=skip)"
fi

step "restarting the Deployment and collecting the exit status of the old pods"
# Every change of a pod as a JSON watch event. JSON, not a jsonpath template: a template stops the
# watch on a pod that lacks one of its fields, and the errors are kept for the report.
"${kube[@]}" get pods --selector "app.kubernetes.io/name=notification-service" --watch \
  --output-watch-events --output json > "${work}/pods.json" 2> "${work}/watch.err" &
watch_pid=$!
sleep 2
"${kube[@]}" rollout restart "deployment/${deployment}"
"${kube[@]}" rollout status "deployment/${deployment}" --timeout=300s
# The rollout is complete when the new pods are ready; the old ones may still be in their preStop sleep and drain.
no_terminating_pods() {
  [[ -z "$("${kube[@]}" get pods --selector "app.kubernetes.io/name=notification-service" \
    --output 'jsonpath={range .items[*]}{.metadata.deletionTimestamp}{end}')" ]]
}
retry 180 no_terminating_pods || fail "a pod is still terminating three minutes after the rollout"
# The kubelet writes the terminated state of a pod before the pod object is deleted; the watch gets it first.
sleep 3
kill "${watch_pid}" 2> /dev/null || true
watch_pid=''
# One line for each terminated container seen: the pod name and the exit status.
exits="$(jq -r '.object as $pod | ($pod.status.containerStatuses // [])[]
  | select(.state.terminated != null) | "\($pod.metadata.name) \(.state.terminated.exitCode)"' \
  "${work}/pods.json" | sort -u)"
if [[ -z "${exits}" ]]; then
  echo "helm-smoke: the watch recorded $(grep -c '"type"' "${work}/pods.json" || true) event(s); its errors:" >&2
  cat "${work}/watch.err" >&2
  fail "the watch saw no terminated pod: nothing proves that the old pods exited with status 0"
fi
echo "${exits}"
if grep -qv ' 0$' <<< "${exits}"; then
  fail "a pod did not exit with status 0 during the rolling restart"
fi

echo "helm-smoke: the chart works on this cluster"
