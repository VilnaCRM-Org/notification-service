#!/usr/bin/env bash
# Test deploy/chart on a disposable kind cluster with Argo Rollouts: the Kafka user, a canary, a rolling restart, a
# bad revision and the streams of a client through all of them.
#
# Usage: scripts/ci/chart-canary.sh
#
# Installs the Rollouts controller and scripts/ci/chart-canary/stack.yaml (Kafka with TLS, SCRAM and an authorizer, a
# one-shard Valkey with TLS and ACLs, a metrics store, a proxy that cuts idle streams), then the chart with values-local.yaml and every
# optional object on, and checks that
#   1. the topic, the user and the ACLs of deploy/platform/kafka.yaml are made by a stand-in of the provision Job, a second run changes nothing, and the
#      user is refused on a foreign topic, as a writer and as a reader, and as a writer of the event and the IAM topic;
#   2. a stream with no event outlives two keep-alives behind a proxy with an idle timeout of 20 s, and the control
#      behind one of 10 s is cut;
#   3. a good revision passes both analyses and then the smoke Job, and a notification of a user makes the service store
#      it in Valkey and send the unread count to the stream of that user through its own topic;
#   4. a rolling restart replaces every pod;
#   5. a revision that is ready but cannot read the IAM topic is aborted by its analysis, and the stable pods stay;
#   6. the smoke Job rejects a revision whose pods accept one stream only, so that Job can fail;
#   7. through 3 to 6, with the K6 load `subscriptions` on at the start of 3, 4 and 5, a client that reconnects with Last-Event-ID misses no event,
#      and every pod that stopped exited with status 0.
# Needs kubectl, helm, jq, curl, openssl, docker and python3 with PyYAML on PATH, and a kind cluster as the current
# context with the image notification-service:smoke loaded; it refuses every other context. It changes the cluster and removes nothing: run it on a
# cluster that is thrown away afterwards.
# Environment: KIND_NODE (default notification-canary-control-plane) is the container of the node, where the script gives
# the image the digest reference that the chart demands; VILNA_SERVICE_CHART_DIR takes an unpacked library chart instead
# of GHCR; ROLLOUTS_IMAGE replaces the image of the controller, which must then be on the node; CANARY_RESULTS (default
# target/chart-canary, which every run empties; another directory must be empty) receives the logs; CANARY_LOAD=skip leaves out the K6 load.
# Exit status: 0 every check passed; 1 a check failed; 2 usage error or a missing tool.
set -euo pipefail

if [[ $# -eq 1 && ( "$1" == "-h" || "$1" == "--help" ) ]]; then
  sed -n '2,/^set -euo pipefail$/p' "${BASH_SOURCE[0]}" | sed -e '$d' -e 's/^# \{0,1\}//' >&2
  exit 0
fi
if [[ $# -ne 0 ]]; then
  echo "usage: scripts/ci/chart-canary.sh" >&2
  exit 2
fi
for tool in kubectl helm jq curl openssl docker python3; do
  if ! command -v "${tool}" > /dev/null 2>&1; then
    echo "chart-canary: ${tool} is not on PATH" >&2
    exit 2
  fi
done

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "${root}"

rollouts_version=v1.10.2
rollouts_sha256=b8280994791eaee7eb91c8b84450efcc6e0292fca5aafc18c1b0ebc5d18dbefe
rollouts_image="${ROLLOUTS_IMAGE:-quay.io/argoproj/argo-rollouts:v1.10.2@sha256:2a395642ea411ae7b09274a560c3934b16134dfe36f5ffaaa6054c8a21a2eecf}"
node="${KIND_NODE:-notification-canary-control-plane}"
load="${CANARY_LOAD:-run}"
results="${CANARY_RESULTS:-${root}/target/chart-canary}"
namespace=notification-service-test
name=notification-service
kube=(kubectl --namespace "${namespace}")
broker=(kubectl --namespace kafka-test exec --stdin kafka-0 -- env KAFKA_HEAP_OPTS=-Xmx128m)
bootstrap=(--bootstrap-server localhost:9094)
bin=/opt/kafka/bin

# The names below exist on the real clusters too, so only the kind cluster that owns the node is accepted. The run keeps
# its own copy of the context: a switch in another terminal does not move it.
context="$(kubectl config current-context 2> /dev/null || true)"
owner="$(docker inspect --format '{{ index .Config.Labels "io.x-k8s.kind.cluster" }}' "${node}" 2> /dev/null || true)"
if [[ -z "${owner}" || "${context}" != "kind-${owner}" ]]; then
  echo "chart-canary: the current context '${context}' is not the kind cluster of the node ${node}" >&2
  exit 2
fi
if [[ -z "${CANARY_RESULTS:-}" ]]; then
  rm -rf -- "${results:?}"
elif [[ -n "$(ls -A -- "${results}" 2> /dev/null)" ]]; then
  echo "chart-canary: CANARY_RESULTS is not empty: ${results}" >&2
  exit 2
fi
mkdir -p "${results}"
work="$(mktemp -d)"
pids=()

cleanup() {
  local status=$? pid
  touch "${work}/stop"
  for pid in "${pids[@]+"${pids[@]}"}"; do
    kill -- "-${pid}" 2> /dev/null || true
  done
  if [[ "${status}" -ne 0 ]]; then
    {
      kubectl get pods --all-namespaces --output wide
      "${kube[@]}" get rollouts,analysisruns,jobs --output wide
      "${kube[@]}" describe rollouts
      "${kube[@]}" get analysisruns --output json | jq '.items[] | {name: .metadata.name, status}'
      "${kube[@]}" logs --selector "app.kubernetes.io/name=${name}" --tail=60 --prefix
    } >&2 || true
  fi
  rm -rf -- "${work}"
  exit "${status}"
}
trap cleanup EXIT
kubectl config view --minify --flatten > "${work}/kubeconfig"
export KUBECONFIG="${work}/kubeconfig"
if ! kubectl get node "${node}" > /dev/null; then
  echo "chart-canary: the cluster of the context has no node ${node}" >&2
  exit 2
fi

fail() {
  echo "chart-canary: $*" >&2
  exit 1
}
# Runs a function in the background in a process group of its own, so that the cleanup also stops its children.
background() {
  set -m
  "$@" &
  pids+=("$!")
  set +m
}
step() {
  echo "chart-canary: $(date -u +%H:%M:%S) $*"
}
# Waits until the command succeeds, at most the given number of seconds ($1), one try a second.
retry() {
  local end=$((SECONDS + $1))
  shift
  until "$@" > /dev/null 2>&1; do
    [[ "${SECONDS}" -lt "${end}" ]] || return 1
    sleep 1
  done
}

# ----------------------------------------------------------------------------------------------------------------------
# The cluster and its stand-ins
# ----------------------------------------------------------------------------------------------------------------------
step "installing Argo Rollouts ${rollouts_version} and the stand-ins of the platform"
for wanted in argo-rollouts "${namespace}" kafka-test valkey-test observability api-gateway; do
  kubectl create namespace "${wanted}" --dry-run=client --output yaml | kubectl apply --filename - > /dev/null
done
curl --fail --silent --show-error --location --proto '=https' --tlsv1.2 --retry 3 --output "${work}/rollouts.yaml" \
  "https://github.com/argoproj/argo-rollouts/releases/download/${rollouts_version}/install.yaml"
echo "${rollouts_sha256}  ${work}/rollouts.yaml" | sha256sum --check --status - || fail "install.yaml is not the pinned file"
sed -e "s#image: quay.io/argoproj/argo-rollouts:${rollouts_version}\$#image: ${rollouts_image}#" \
  -e 's/imagePullPolicy: Always$/imagePullPolicy: IfNotPresent/' "${work}/rollouts.yaml" \
  | kubectl --namespace argo-rollouts apply --server-side --filename - > /dev/null
# The chart renders a ServiceMonitor. No operator reads it here, so its kind only has to exist.
kubectl apply --filename - > /dev/null << 'CRD'
apiVersion: apiextensions.k8s.io/v1
kind: CustomResourceDefinition
metadata:
  name: servicemonitors.monitoring.coreos.com
spec:
  group: monitoring.coreos.com
  scope: Namespaced
  names: { kind: ServiceMonitor, plural: servicemonitors, singular: servicemonitor }
  versions:
    - name: v1
      served: true
      storage: true
      schema: { openAPIV3Schema: { type: object, x-kubernetes-preserve-unknown-fields: true } }
CRD

# An authority for this run. Its key never leaves the temporary directory.
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj '/CN=chart-canary CA' -keyout "${work}/ca.key" -out "${work}/ca.crt" \
  -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign' 2> /dev/null
certificate() { # <name of the files> <names of the server, as openssl writes them>
  openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$1" -keyout "${work}/$1.key" -out "${work}/$1.csr" 2> /dev/null
  printf 'extendedKeyUsage=serverAuth\nsubjectAltName=%s\n' "$2" > "${work}/$1.ext"
  openssl x509 -req -days 2 -in "${work}/$1.csr" -CA "${work}/ca.crt" -CAkey "${work}/ca.key" -CAcreateserial \
    -extfile "${work}/$1.ext" -out "${work}/$1.crt" 2> /dev/null
}
certificate server DNS:kafka.kafka-test.svc.cluster.local
certificate valkey DNS:valkey-history.valkey-test.svc.cluster.local,DNS:localhost,IP:127.0.0.1
openssl pkcs12 -export -name kafka -in "${work}/server.crt" -inkey "${work}/server.key" -certfile "${work}/ca.crt" \
  -passout pass:changeit -out "${work}/server.p12"

# The Secrets hold passwords that this run made up.
service_password="$(openssl rand -hex 24)"
publisher_password="$(openssl rand -hex 24)"
valkey_password="$(openssl rand -hex 24)"
# The rights of platform/addons/valkey in bootstrap-infrastructure. The user `default` serves this script only.
cat > "${work}/users.acl" << ACL
user default on nopass ~* &* +@all
user notification-service on >${valkey_password} resetchannels ~nh:* -@all +@read +@write +hello +auth +ping +echo +quit +reset +select +command +client|id +client|getname +client|setname +client|setinfo +client|reply +client|no-touch +@transaction +@scripting -@admin -@dangerous -scan -randomkey -dbsize -function -script|flush -script|kill +info +cluster|slots +cluster|shards +cluster|nodes +cluster|info +cluster|myid +cluster|keyslot +readonly +readwrite
ACL
client_properties() { # <user> <password> <file of the CA>
  printf '%s\n' security.protocol=SASL_SSL sasl.mechanism=SCRAM-SHA-512 ssl.truststore.type=PEM "ssl.truststore.location=$3" \
    "sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"$1\" password=\"$2\";"
}
apply_object() { # <namespace> <arguments of kubectl create>
  kubectl --namespace "$1" create "${@:2}" --dry-run=client --output yaml | kubectl apply --filename - > /dev/null
}
client_properties canary-publisher "${publisher_password}" /client/ca.crt > "${work}/publisher.properties"
apply_object kafka-test secret generic kafka-tls --from-file=server.p12="${work}/server.p12"
apply_object kafka-test secret generic canary-publisher --from-file=client.properties="${work}/publisher.properties"
apply_object kafka-test configmap kafka-ca --from-file=ca.crt="${work}/ca.crt"
apply_object "${namespace}" configmap kafka-ca --from-file=ca.crt="${work}/ca.crt"
apply_object "${namespace}" configmap valkey-ca --from-file=ca.crt="${work}/ca.crt"
apply_object valkey-test secret generic valkey-tls --from-file=tls.crt="${work}/valkey.crt" \
  --from-file=tls.key="${work}/valkey.key" --from-file=ca.crt="${work}/ca.crt" --from-file=users.acl="${work}/users.acl"
apply_object "${namespace}" secret generic kafka-user-notification-service \
  --from-literal=notification-service="${service_password}"
apply_object "${namespace}" secret generic valkey-notification-service \
  --from-literal=urls="rediss://notification-service:${valkey_password}@valkey-history.valkey-test.svc.cluster.local:6379"
kubectl apply --filename scripts/ci/chart-canary/stack.yaml > /dev/null
kubectl --namespace valkey-test rollout status statefulset/valkey-history --timeout=180s > /dev/null
kubectl --namespace valkey-test exec valkey-history-0 -- valkey-cli --tls --cacert /tls/ca.crt cluster addslotsrange 0 16383 > /dev/null
kubectl --namespace kafka-test rollout status statefulset/kafka --timeout=240s > /dev/null

# ----------------------------------------------------------------------------------------------------------------------
# 1. The topic, the user and the ACLs
# ----------------------------------------------------------------------------------------------------------------------
# Stands in for the provision Job of the platform: the commands that the declaration asks for. The topics `notifications`
# and `iam.events.v1` belong to other services; the publisher and the topic foreign.events belong to this test.
provision() {
  python3 - << 'PY'
import shlex
import yaml

declared = yaml.safe_load(open("deploy/platform/kafka.yaml", encoding="utf-8"))
kafka = declared["vilna-service"]["kafka"]
run = lambda *words: print(shlex.join(str(word) for word in words))
for topic in kafka["topics"]:
    options = [part for key, value in topic["config"].items() for part in ("--config", f"{key}={value}")]
    run("kafka-topics.sh", "--create", "--if-not-exists", "--topic", topic["name"], "--partitions", topic["partitions"],
        "--replication-factor", 1, *options)
for foreign in ("notifications", "iam.events.v1", "foreign.events"):
    run("kafka-topics.sh", "--create", "--if-not-exists", "--topic", foreign, "--partitions", 1, "--replication-factor", 1)
for acl in kafka["acls"]:
    operations = [part for operation in acl["operations"] for part in ("--operation", operation)]
    run("kafka-acls.sh", "--add", "--allow-principal", f"User:{acl['user']}", *operations, f"--{acl['type']}", acl["name"],
        "--resource-pattern-type", acl["pattern"])
run("kafka-acls.sh", "--add", "--allow-principal", "User:canary-publisher", "--operation", "Write", "--operation", "Describe",
    "--topic", "notifications")
PY
}
run_provision() {
  provision | sed "s#^\([a-z-]*\.sh\)#${bin}/\1 ${bootstrap[*]}#" | "${broker[@]}" bash -euo pipefail > "${work}/provision.log" 2>&1 \
    || { cat "${work}/provision.log" >&2; fail "the declaration could not be applied"; }
}
kafka_state() {
  "${broker[@]}" bash -euo pipefail -c "${bin}/kafka-topics.sh ${bootstrap[*]} --describe --exclude-internal; ${bin}/kafka-acls.sh ${bootstrap[*]} --list" 2> /dev/null | sort
}
add_user() {
  "${broker[@]}" "${bin}/kafka-configs.sh" "${bootstrap[@]}" --alter --entity-type users --entity-name "$1" \
    --add-config "SCRAM-SHA-512=[iterations=4096,password=$2]" > /dev/null 2>&1 || fail "the user $1 could not be made"
}
step "1. applying deploy/platform/kafka.yaml twice"
run_provision
add_user notification-service "${service_password}"
add_user canary-publisher "${publisher_password}"
first="$(kafka_state)"
run_provision
[[ -n "${first}" && "$(kafka_state)" == "${first}" ]] || fail "the second run changed the topics or the ACLs"
grep -q 'Topic: notification.unread-counts.v1.*PartitionCount: 1' <<< "${first}" \
  || fail "the topic of the unread counts does not have one partition"

kubectl --namespace kafka-test scale deployment/publisher --replicas=1 > /dev/null

client_properties notification-service "${service_password}" /tmp/ca.crt | "${broker[@]}" sh -c 'cat > /tmp/service.properties'
"${broker[@]}" sh -c 'cat > /tmp/ca.crt' < "${work}/ca.crt"
as_service() { # <tool> <arguments>: one Kafka client command as the user of the service, through the listener for clients
  "${broker[@]}" timeout 40 "${bin}/$1" --bootstrap-server kafka.kafka-test.svc.cluster.local:9093 "${@:2}" 2>&1
}
write_as_service() {
  echo '{}' | as_service kafka-console-producer.sh --topic "$1" --producer.config /tmp/service.properties
}
grep -q 'AuthorizationException' <<< "$(write_as_service foreign.events || true)" || fail "the user may write to a foreign topic"
grep -q 'AuthorizationException' <<< "$(write_as_service notifications || true)" || fail "the user may write to the event topic"
grep -q 'AuthorizationException' <<< "$(write_as_service iam.events.v1 || true)" || fail "the user may write to the IAM topic"
grep -q 'AuthorizationException' <<< "$(as_service kafka-console-consumer.sh --topic foreign.events --group notification-history \
  --timeout-ms 8000 --consumer.config /tmp/service.properties || true)" || fail "the user may read a foreign topic"
step "1. passed: the second run changed nothing; a foreign topic is refused, and so is a write to the event and the IAM topic"

# ----------------------------------------------------------------------------------------------------------------------
# The chart
# ----------------------------------------------------------------------------------------------------------------------
chart="${work}/notification-service"
cp -R deploy/chart "${chart}"
rm -rf -- "${chart}/charts"
if [[ -n "${VILNA_SERVICE_CHART_DIR:-}" && "${CI:-}" == true ]]; then
  fail "CI tests the published library only: unset VILNA_SERVICE_CHART_DIR"
elif [[ -n "${VILNA_SERVICE_CHART_DIR:-}" ]]; then
  mkdir -p "${chart}/charts"
  cp -R "${VILNA_SERVICE_CHART_DIR}" "${chart}/charts/vilna-service"
else
  scripts/pull-service-library.sh "${chart}"
fi
# The chart accepts an image by digest only; a loaded image has a tag, so the node gets the second name.
digest="$(docker exec "${node}" ctr --namespace k8s.io images list 'name==docker.io/library/notification-service:smoke' | awk 'NR == 2 { print $3 }')"
[[ "${digest}" =~ ^sha256:[0-9a-f]{64}$ ]] || fail "the image notification-service:smoke is not on the node ${node}"
docker exec "${node}" ctr --namespace k8s.io images tag --force docker.io/library/notification-service:smoke \
  "localhost/notification-service@${digest}" > /dev/null

chart_objects() { # <values of --set>
  helm template "${name}" "${chart}" --namespace "${namespace}" --values "${chart}/values-local.yaml" \
    --set "vilna-service.image.digest=${digest}" \
    --set monitoring.serviceMonitor=true,canaryAnalysis.enabled=true \
    --set canaryAnalysis.prometheusAddress=http://metrics.observability.svc.cluster.local:9090 \
    --set canaryAnalysis.interval=5s,canaryAnalysis.count=3 "$@"
}
deploy() { # <values of --set>
  chart_objects --set smoke.enabled=false "$@" | "${kube[@]}" apply --filename - > /dev/null
}
# Stands in for Argo CD, which runs the hook of the chart when the Rollout is healthy.
smoke() {
  "${kube[@]}" delete jobs --selector "app.kubernetes.io/name=${name}-smoke" > /dev/null
  chart_objects | python3 -c '
import sys, yaml
objects = [item for item in yaml.safe_load_all(sys.stdin) if item and "-smoke" in item["metadata"]["name"]]
hooks = [item["metadata"]["annotations"]["argocd.argoproj.io/hook"] for item in objects if item["kind"] == "Job"]
assert hooks == ["PostSync"], hooks
print(yaml.safe_dump_all(objects))' | "${kube[@]}" apply --filename - > /dev/null
}
smoke_is() { # <type of the condition of the Job>
  [[ "$("${kube[@]}" get jobs --selector "app.kubernetes.io/name=${name}-smoke" --output json \
    | jq --arg type "$1" '[.items[].status.conditions[]? | select(.type == $type and .status == "True")] | length')" == 1 ]]
}
smoke_log() { "${kube[@]}" logs --selector "app.kubernetes.io/name=${name}-smoke" --tail=40; }
rollout() { # <jq filter>
  "${kube[@]}" get rollout "${name}" --output json | jq --raw-output "$1"
}
# The controller has seen the last change, and the Rollout is in the phase.
in_phase() {
  [[ "$(rollout '"\(.status.phase) \(.status.observedGeneration == (.metadata.generation | tostring))"')" == "$1 true" ]]
}
runs() { # <template> <phase>: the number of its analysis runs in the phase
  "${kube[@]}" get analysisruns --output json \
    | jq --arg template "$1" --arg phase "$2" '[.items[] | select(.status.phase == $phase and any(.spec.metrics[]; .name == $template))] | length'
}
pod_names() {
  "${kube[@]}" get pods --selector "app.kubernetes.io/name=${name}" --output json \
    | jq --raw-output '.items[] | select(.metadata.deletionTimestamp == null) | .metadata.name' | sort
}

step "installing the chart"
deploy
kubectl --namespace argo-rollouts rollout status deployment/argo-rollouts --timeout=180s > /dev/null
kubectl --namespace observability rollout status deployment/metrics --timeout=180s > /dev/null
kubectl --namespace api-gateway rollout status deployment/proxy --timeout=180s > /dev/null
retry 180 in_phase Healthy || fail "the first revision never became healthy"

forward() { # <local port> <port of the proxy>
  while [[ ! -e "${work}/stop" ]]; do
    kubectl --namespace api-gateway port-forward deployment/proxy "$1:$2" > /dev/null 2>&1 || true
    sleep 1
  done
}
background forward 18080 8080
background forward 18081 8081
answers() {
  curl --silent --fail --max-time 2 http://127.0.0.1:18080/ping
}
retry 30 answers || fail "the service does not answer through the proxy"

# ----------------------------------------------------------------------------------------------------------------------
# 2. A quiet stream
# ----------------------------------------------------------------------------------------------------------------------
# Nothing publishes crm.broadcast here, so the stream carries keep-alives only. The status of curl is 28 when its own
# time ran out, that is, when nobody closed the stream.
through_route() {
  curl --silent --no-buffer --max-time 50 'http://127.0.0.1:18080/api/events/stream?types=crm.broadcast'
}
through_control() {
  curl --silent --no-buffer --max-time 50 --include 'http://127.0.0.1:18081/api/events/stream?types=crm.broadcast'
}
quiet_stream() { # <function that opens the stream> <name of its files>
  local status=0
  "$1" > "${results}/quiet-$2.txt" || status=$?
  echo "${status}" > "${work}/quiet-$2"
}
step "2. a stream with no event for 50 seconds"
quiet_stream through_route route &
quiet_pid=$!
quiet_stream through_control control &
control_pid=$!
wait "${quiet_pid}" "${control_pid}"
keep_alives="$(grep -c '^:' "${results}/quiet-route.txt" || true)"
[[ "$(cat "${work}/quiet-route")" == 28 && "${keep_alives}" -ge 2 ]] \
  || fail "the quiet stream ended (curl status $(cat "${work}/quiet-route"), ${keep_alives} keep-alives)"
# A refused connection ends curl too, so the control counts only once its stream was open.
grep -Eq '^HTTP/[0-9.]+ 200' "${results}/quiet-control.txt" || fail "the control stream never opened"
[[ "$(cat "${work}/quiet-control")" != 28 ]] || fail "the control was not cut: the proxy enforces no idle timeout"
step "2. passed: ${keep_alives} keep-alives in 50 seconds, never cut; the control was cut"

# ----------------------------------------------------------------------------------------------------------------------
# The client and the load that run through the checks 3 to 6
# ----------------------------------------------------------------------------------------------------------------------
client_log="${results}/client.txt"
connections="${results}/connections.log"
: > "${client_log}"
: > "${connections}"
# Prints the id, a tab and the data of each event that arrived whole. The client writes `:cut` where a stream ended.
events() {
  awk '
    /^id: / { id = substr($0, 5) }
    /^data: / { data = substr($0, 7) }
    /^:cut$/ { id = ""; data = "" }
    /^$/ { if (id != "" && data != "") print id "\t" data; id = ""; data = "" }
  ' "${client_log}"
}
# Opens the stream with the header lines of standard input.
event_stream() {
  curl --silent --no-buffer --max-time 900 --header @- 'http://127.0.0.1:18080/api/events/stream?types=load.test'
}
# A closed stream is opened again with the id of the last whole event.
client() {
  local last=0 header
  while [[ ! -e "${work}/stop-client" ]]; do
    header=""
    [[ "${last}" == 0 ]] || header="Last-Event-ID: ${last}"
    echo "$(date -u +%H:%M:%S) from ${last}" >> "${connections}"
    event_stream <<< "${header}" >> "${client_log}" || true
    printf '\n:cut\n' >> "${client_log}"
    last="$(events | awk -F'\t' 'BEGIN { m = 0 } $1 + 0 > m { m = $1 + 0 } END { print m }')"
    sleep 0.5
  done
}
receives() {
  [[ -n "$(events)" ]]
}
background client
retry 60 receives || fail "the client receives no event"
watch_pods() {
  "${kube[@]}" get pods --selector "app.kubernetes.io/name=${name}" --watch --output-watch-events --output json > "${work}/pods.json" 2> /dev/null
}
background watch_pods
k6_load() {
  local run=0
  while [[ ! -e "${work}/stop-load" ]]; do
    run=$((run + 1))
    tests/Load/k8s/run-k8s-load-test.sh -s subscriptions -p average -n "${namespace}" -P 8080 -t 900 > "${results}/k6-${run}.log" 2>&1 || true
    sleep 2
  done
}
subscribers() {
  local pod total=0 count
  for pod in $(pod_names); do
    count="$(kubectl get --raw "/api/v1/namespaces/${namespace}/pods/${pod}:8080/proxy/api/events/status" 2> /dev/null | jq '.subscribers // 0' 2> /dev/null || echo 0)"
    total=$((total + count))
  done
  echo "${total}"
}
loaded() {
  [[ "$(subscribers)" -ge 10 ]]
}
# One run of K6 follows another, so the load has gaps; this waits for the next run.
wait_for_load() {
  [[ "${load}" != skip ]] || return 0
  retry 180 loaded || fail "the K6 load is not connected"
  step "the load is on: $(subscribers) subscribers"
}
[[ "${load}" == skip ]] || background k6_load
wait_for_load

# ----------------------------------------------------------------------------------------------------------------------
# 3. A good revision
# ----------------------------------------------------------------------------------------------------------------------
step "3. a good revision"
before="$(pod_names)"
deploy --set vilna-service.config.LOG_LEVEL=warn
retry 60 in_phase Progressing || true
for _ in $(seq 1 420); do
  phase="$(rollout .status.phase)"
  echo "$(date -u +%H:%M:%S) ${phase} step $(rollout .status.currentStepIndex) updated $(rollout '.status.updatedReplicas // 0') ready $(rollout '.status.readyReplicas // 0')" >> "${results}/canary.log"
  if [[ "${phase}" == Degraded ]] || in_phase Healthy; then
    break
  fi
  sleep 1
done
in_phase Healthy || fail "the good revision did not pass: $(rollout '.status.message')"
[[ "$(runs stream-ready Successful)" == 2 ]] || fail "$(runs stream-ready Successful) analyses of the good revision succeeded, two were expected"
[[ -z "$(comm -12 <(echo "${before}") <(pod_names))" ]] || fail "a pod of the first revision still runs"
smoke
retry 120 smoke_is Complete || fail "the smoke Job rejected the good revision: $(smoke_log)"
# The stream of one user, and a notification of a type that the history stores.
count_stream() {
  curl --silent --no-buffer --max-time 90 \
    'http://127.0.0.1:18080/api/events/stream?types=notification.unread-count&userId=canary-user' > "${results}/unread-count.txt"
}
background count_stream
count_stream_open() {
  [[ -s "${results}/unread-count.txt" ]]
}
retry 30 count_stream_open || fail "the stream of the unread count does not open"
printf '{"id":"%s","type":"user.account.password_changed","occurredAt":"%s","userId":"canary-user","data":{}}\n' \
  "$(cat /proc/sys/kernel/random/uuid)" "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  | "${broker[@]}" "${bin}/kafka-console-producer.sh" "${bootstrap[@]}" --topic notifications > /dev/null 2>&1
counted() {
  grep -q '^data:.*"unread":1' "${results}/unread-count.txt"
}
retry 60 counted || fail "the unread count did not reach the stream of its user"
step "3. passed: two analyses and the smoke Job succeeded, and an unread count went through its own topic"

# ----------------------------------------------------------------------------------------------------------------------
# 4. A rolling restart
# ----------------------------------------------------------------------------------------------------------------------
step "4. a rolling restart"
wait_for_load
before="$(pod_names)"
"${kube[@]}" patch rollout "${name}" --type merge --patch "{\"spec\":{\"restartAt\":\"$(date -u +%Y-%m-%dT%H:%M:%SZ)\"}}" > /dev/null
restarted() {
  [[ -z "$(comm -12 <(echo "${before}") <(pod_names))" ]] && in_phase Healthy
}
retry 300 restarted || fail "the restart did not replace every pod"
step "4. passed: every pod was replaced"

# ----------------------------------------------------------------------------------------------------------------------
# 5. A bad revision
# ----------------------------------------------------------------------------------------------------------------------
step "5. a revision that is ready but may not read its IAM topic"
wait_for_load
stable="$(pod_names)"
deploy --set vilna-service.config.LOG_LEVEL=warn --set vilna-service.config.IAM_EVENTS_TOPIC=foreign.events
aborted() {
  [[ "$(rollout '.status.abort // false')" == true ]]
}
retry 300 aborted || fail "the bad revision was not aborted: phase $(rollout .status.phase), step $(rollout .status.currentStepIndex)"
[[ "$(runs stream-ready Failed)" == 1 ]] || fail "the abort does not come from the analysis"
failed_metrics="$("${kube[@]}" get analysisruns --output json \
  | jq -r '[.items[] | select(.status.phase == "Failed") | .status.metricResults[] | select(.phase == "Failed") | .name] | unique | join(" ")')"
[[ "${failed_metrics}" == iam-tail-up ]] || fail "the analysis failed for another reason than the IAM tail: ${failed_metrics:-none}"
only_stable() {
  [[ "$(pod_names)" == "${stable}" ]]
}
since=${SECONDS}
retry 30 only_stable || fail "the pods after the abort are not the stable ones"
step "5. passed: aborted by the analysis; $((SECONDS - since)) s later only the stable pods were left"

# ----------------------------------------------------------------------------------------------------------------------
# 6. A revision that only the smoke Job rejects, and the one that repairs it
# ----------------------------------------------------------------------------------------------------------------------
step "6. a revision whose pods accept one stream only"
every_step=(--set-json 'vilna-service.canary.steps=[{"setWeight":100}]')
new_revision() { # <values of --set>: replaces every pod, without the pauses
  local old
  old="$(rollout .status.stableRS)"
  deploy --set vilna-service.config.LOG_LEVEL=warn "${every_step[@]}" "$@"
  retry 240 replaced "${old}" || fail "the revision did not become the stable one: $(rollout '.status.message')"
}
replaced() { # <hash of the old revision>
  in_phase Healthy && [[ "$(rollout .status.stableRS)" != "$1" ]]
}
new_revision --set-string vilna-service.config.MAX_SUBSCRIBERS=1
smoke
retry 150 smoke_is Failed || fail "the smoke Job did not reject the revision"
new_revision --set vilna-service.config.SHUTDOWN_GRACE_PERIOD=29s
smoke
retry 150 smoke_is Complete || fail "the smoke Job rejected the revision after the bad one"
step "6. passed: the smoke Job rejected it, and accepted the next revision"

# ----------------------------------------------------------------------------------------------------------------------
# 7. What the client and the pods saw
# ----------------------------------------------------------------------------------------------------------------------
no_pod_terminating() {
  [[ -z "$("${kube[@]}" get pods --selector "app.kubernetes.io/name=${name}" --output 'jsonpath={range .items[*]}{.metadata.deletionTimestamp}{end}')" ]]
}
retry 120 no_pod_terminating || fail "a pod is still terminating"
seqs() {
  events | cut -f2 | jq --raw-output '.data.seq' | sort -n -u
}
# A gap shows only between two events, so the client must receive new ones after the last disturbance.
newest="$(seqs | tail -n 1)"
goes_on() {
  [[ "$(seqs | tail -n 1)" -ge $((newest + 20)) ]]
}
retry 120 goes_on || fail "the client receives nothing after the last step: the newest event is still $(seqs | tail -n 1)"
touch "${work}/stop-client" "${work}/stop-load"
seqs="$(seqs)"
received="$(grep -c . <<< "${seqs}")"
lost=$(($(tail -n 1 <<< "${seqs}") - $(head -n 1 <<< "${seqs}") + 1 - received))
# Connections that delivered an event; a refused attempt proves no reconnect.
opened="$(awk '/^data: / { data = 1 } /^:cut$/ { n += data; data = 0 } END { print n + data }' "${client_log}")"
[[ "${opened}" -ge 3 ]] || fail "the client connected ${opened} times, so nothing proves a reconnect"
[[ "${lost}" -eq 0 ]] || fail "the client missed ${lost} of $((received + lost)) events over ${opened} connections"
exits="$(jq --raw-output '.object as $pod | ($pod.status.containerStatuses // [])[]
  | select(.state.terminated != null) | "\($pod.metadata.name) \(.state.terminated.exitCode)"' "${work}/pods.json" | sort -u)"
stopped="$(grep -c . <<< "${exits}" || true)"
[[ "${stopped}" -ge 5 ]] || fail "the watch saw ${stopped} stopped pods, at least five were expected"
if grep -qv ' 0$' <<< "${exits}"; then
  fail "a pod did not exit with status 0: ${exits}"
fi
step "7. passed: ${received} events, 0 missed, over ${opened} connections; ${stopped} pods stopped with status 0"
