{{/*
Every object of the chart: those of the library `vilna-service`, whose Rollout gets what the library has no key for
yet, and the own objects of this chart. docs/kubernetes.md lists the keys that the library would need to replace this
file; nothing here may loosen what the library sets.
*/}}
{{- define "notification.objects" -}}
{{- $root := . -}}
{{- include "notification.setroutes" . -}}
{{- /* The platform installs the chart a second time in the namespace of Kafka, where the library renders the
declaration of the topics and users only and this chart adds no object. */ -}}
{{- $inKafka := has .Release.Namespace (list "kafka" "kafka-test") -}}
{{- $rollouts := 0 -}}
{{- $docs := list -}}
{{- range $doc := splitList "\n---\n" (include "vilna-service.all" . | trim | trimPrefix "---\n") -}}
{{- $object := fromYaml $doc -}}
{{- if hasKey $object "Error" -}}
{{- fail (printf "notification-service: an object of vilna-service is no YAML mapping: %s" $object.Error) -}}
{{- end -}}
{{- if eq (toString $object.kind) "Rollout" -}}
{{- $rollouts = add1 $rollouts -}}
{{- $docs = append $docs (include "notification.rollout" (dict "root" $root "rollout" $object)) -}}
{{- else if and (eq (toString $object.kind) "Job") $inKafka -}}
{{- /* The Job that provisions Kafka: the library gives it no limit for the CPU. */ -}}
{{- range $container := $object.spec.template.spec.containers -}}
{{- $_ := set $container.resources.limits "cpu" (dig "cpu" "1" $container.resources.limits) -}}
{{- end -}}
{{- $docs = append $docs (toYaml $object) -}}
{{- else if $object -}}
{{- $docs = append $docs $doc -}}
{{- end -}}
{{- end -}}
{{- $expected := ternary 0 1 $inKafka -}}
{{- if ne (int $rollouts) $expected -}}
{{- fail (printf "notification-service: vilna-service rendered %d Rollouts in %s, %d expected" (int $rollouts) .Release.Namespace $expected) -}}
{{- end -}}
{{- if not $inKafka -}}
{{- $docs = concat $docs (include "notification.own" . | fromJsonArray) -}}
{{- end -}}
{{- printf "---\n%s\n" (join "\n---\n" $docs) -}}
{{- end -}}

{{/*
Gives the library the content of the route file for the client of the gateway (docs/operations.md of api-gateway-service,
"Register the routes of a service"): the public host, the origins of the browsers, and the upstream by its name.
files/routes.json is the copy of deploy/routes/notification-service.json; scripts/check-platform-requests.py compares them.
The gateway knows the service by the name of its ServiceAccount. /api/graphql stays out: on the one public host this path
belongs to user-service, and the gateway refuses a path that two services claim.
*/}}
{{- define "notification.setroutes" -}}
{{- $v := index .Values "vilna-service" -}}
{{- if $v.routeRegister.enabled -}}
{{- if not $v.routeRegister.image.digest -}}
{{- fail "notification-service: vilna-service.routeRegister.image needs the repository and the digest of the client; the platform admits no other image" -}}
{{- end -}}
{{- $routes := list -}}
{{- range $route := (.Files.Get "files/routes.json" | fromJson).routes -}}
{{- if ne $route.pathPattern "/api/graphql" -}}
{{- $_ := unset $route "upstreamId" -}}
{{- $_ := set $route "service" $v.name -}}
{{- $_ := set $route "upstream" $v.name -}}
{{- $_ := set $route.cors "origins" (splitList "," $v.config.CORS_ALLOWED_ORIGINS) -}}
{{- $routes = append $routes $route -}}
{{- end -}}
{{- end -}}
{{- $host := required "notification-service: routeRegister needs gatewayRoutes.host" .Values.gatewayRoutes.host -}}
{{- $_ := set $v.routeRegister "routes" (dict "host" $host "routes" $routes) -}}
{{- end -}}
{{- end -}}

{{/* The own objects as a JSON list of documents, after the rules that the schema cannot express. */}}
{{- define "notification.own" -}}
{{- $docs := list -}}
{{- if and .Values.canaryAnalysis.enabled (not .Values.monitoring.serviceMonitor) -}}
{{- fail "notification-service: canaryAnalysis.enabled needs monitoring.serviceMonitor; nothing scrapes the pods without it" -}}
{{- end -}}
{{- if and .Values.monitoring.alerts (not .Values.monitoring.serviceMonitor) -}}
{{- fail "notification-service: monitoring.alerts needs monitoring.serviceMonitor; without a scrape no alert can fire" -}}
{{- end -}}
{{- $v := index .Values "vilna-service" -}}
{{- $grace := trimSuffix "s" $v.config.SHUTDOWN_GRACE_PERIOD | int -}}
{{- $keepAlive := trimSuffix "s" $v.config.STREAM_KEEP_ALIVE | int -}}
{{- if le $grace $keepAlive -}}
{{- fail "notification-service: SHUTDOWN_GRACE_PERIOD must be longer than STREAM_KEEP_ALIVE; the service refuses to start otherwise" -}}
{{- end -}}
{{- $budget := add (int $v.lifecycle.preStop.seconds) $grace $keepAlive -}}
{{- if ge (int $budget) (int $v.terminationGracePeriodSeconds) -}}
{{- fail (printf "notification-service: preStop, SHUTDOWN_GRACE_PERIOD and STREAM_KEEP_ALIVE take %d s, and terminationGracePeriodSeconds must be longer" (int $budget)) -}}
{{- end -}}
{{- if .Values.monitoring.serviceMonitor -}}
{{- $docs = append $docs (include "notification.servicemonitor" .) -}}
{{- end -}}
{{- if .Values.monitoring.alerts -}}
{{- $docs = append $docs (include "notification.alerts" .) -}}
{{- end -}}
{{- if .Values.canaryAnalysis.enabled -}}
{{- $docs = append $docs (include "notification.canaryhealth" .) -}}
{{- end -}}
{{- if .Values.sealedValkeyUrls -}}
{{- $docs = append $docs (include "notification.sealedvalkey" .) -}}
{{- end -}}
{{- if .Values.smoke.enabled -}}
{{- $docs = concat $docs (list (include "notification.smokescript" .) (include "notification.smokejob" .)) -}}
{{- end -}}
{{- toJson $docs -}}
{{- end -}}

{{/* The labels of the library. */}}
{{- define "notification.labels" -}}
{{- include "vilna-service.labels" (dict "root" . "v" (index .Values "vilna-service")) -}}
{{- end -}}

{{/*
The Rollout with the environment from Secrets, the CAs of Kafka and Valkey and the own steps. Receives a dict with
"root" and "rollout". A CA is mounted as a directory: a file mounted by subPath would not follow a renewal (ADR 0026).
*/}}
{{- define "notification.rollout" -}}
{{- $values := .root.Values -}}
{{- $pod := .rollout.spec.template.spec -}}
{{- $container := first $pod.containers -}}
{{- $env := $container.env | default list -}}
{{- range $values.secretEnv -}}
{{- $env = append $env (dict "name" .name "valueFrom" (dict "secretKeyRef" (dict "name" .secret "key" .key))) -}}
{{- end -}}
{{- $_ := set $container "env" $env -}}
{{- range $name, $ca := dict "kafka-ca" $values.kafkaCa "valkey-ca" $values.valkeyCa -}}
{{- $_ := set $container "volumeMounts" (append $container.volumeMounts (dict "name" $name "mountPath" (printf "/etc/%s" $name) "readOnly" true)) -}}
{{- $source := dict "name" $ca.configMap "defaultMode" 292 "items" (list (dict "key" $ca.key "path" "ca.crt")) -}}
{{- $_ := set $pod "volumes" (append $pod.volumes (dict "name" $name "configMap" $source)) -}}
{{- end -}}
{{- $_ := set $pod "containers" (concat (list $container) (rest $pod.containers)) -}}
{{- $_ := set .rollout.spec "minReadySeconds" (int $values.minReadySeconds) -}}
{{- $canary := .rollout.spec.strategy.canary -}}
{{- $steps := list -}}
{{- range $canary.steps -}}
{{- $steps = append $steps . -}}
{{- if and (hasKey . "pause") $values.canaryAnalysis.enabled -}}
{{- $hash := dict "name" "canary-hash" "valueFrom" (dict "podTemplateHashValue" "Latest") -}}
{{- $steps = append $steps (dict "analysis" (dict "templates" (list (dict "templateName" "canary-health")) "args" (list $hash))) -}}
{{- end -}}
{{- end -}}
{{- $_ := set $canary "steps" $steps -}}
{{- toYaml .rollout -}}
{{- end -}}

{{/*
The scrape of the HTTP port. The label of the pod template hash tells the new revision from the stable one, because
both stand behind one Service.
*/}}
{{- define "notification.servicemonitor" -}}
{{- $v := index .Values "vilna-service" -}}
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: {{ $v.name }}
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "notification.labels" . | nindent 4 }}
spec:
  selector:
    matchLabels:
      {{- include "vilna-service.selectorLabels" (dict "root" . "v" $v) | nindent 6 }}
  podTargetLabels:
    - rollouts-pod-template-hash
  endpoints:
    - port: http
      path: /metrics
      {{- /* A pod must not send the collector to another address with a redirect. */}}
      followRedirects: false
{{- end -}}

{{/* The rules of files/prometheusrule.yaml as they are: their braces belong to Prometheus, so they never pass `tpl`. */}}
{{- define "notification.alerts" -}}
{{- $rules := .Files.Get "files/prometheusrule.yaml" | fromYaml -}}
{{- if hasKey $rules "Error" -}}
{{- fail (printf "notification-service: files/prometheusrule.yaml is no YAML mapping: %s" $rules.Error) -}}
{{- end -}}
{{- $labels := include "notification.labels" . | fromYaml -}}
{{- $_ := set $rules "metadata" (dict "name" (index .Values "vilna-service").name "namespace" .Release.Namespace "labels" $labels) -}}
{{- toYaml $rules -}}
{{- end -}}

{{/* One metric of the analysis. Receives a dict with "root", "name", "ok", "bad" and "query". No data is inconclusive. */}}
{{- define "notification.canarymetric" -}}
- name: {{ .name }}
  interval: {{ .root.Values.canaryAnalysis.interval }}
  count: {{ int .root.Values.canaryAnalysis.count }}
  failureLimit: 1
  inconclusiveLimit: 0
  successCondition: {{ printf "len(result) == 1 && %s" .ok | quote }}
  failureCondition: {{ printf "len(result) == 1 && %s" .bad | quote }}
  provider:
    prometheus:
      address: {{ .root.Values.canaryAnalysis.prometheusAddress | quote }}
      timeout: 30
      query: {{ .query | quote }}
{{- end -}}

{{/*
Whether the pods of the new revision read their topics, keep up and reach the history store. Readiness does not cover the
IAM tail, and a node without it keeps the streams of a revoked session open; nor does it cover the unread counts and the
store, which every node pings itself. Two bad measurements end the canary; a missing series pauses it for a person, so an unmeasured revision is never promoted. The query of the IAM tail
is good only when every scraped pod has its series, so one measured pod does not speak for another; one bad pod is enough.
*/}}
{{- define "notification.canaryhealth" -}}
{{- $pods := printf "{namespace=%q,job=%q,rollouts_pod_template_hash=%q}" .Release.Namespace (index .Values "vilna-service").name "{{args.canary-hash}}" -}}
apiVersion: argoproj.io/v1alpha1
kind: AnalysisTemplate
metadata:
  name: canary-health
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "notification.labels" . | nindent 4 }}
spec:
  args:
    - name: canary-hash
  metrics:
    {{- include "notification.canarymetric" (dict "root" . "name" "stream-ready" "ok" "result[0] >= 1" "bad" "result[0] < 1" "query" (printf "min(notification_event_stream_ready%s)" $pods)) | nindent 4 }}
    {{- include "notification.canarymetric" (dict "root" . "name" "broker-reachable" "ok" "result[0] >= 1" "bad" "result[0] < 1" "query" (printf "min(notification_broker_reachable%s)" $pods)) | nindent 4 }}
    {{- include "notification.canarymetric" (dict "root" . "name" "iam-tail-up" "ok" "result[0] >= 1" "bad" "result[0] < 1" "query" (printf "min(notification_iam_events_tail_up%[1]s) < 1 or min(notification_iam_events_tail_up%[1]s) and count(notification_iam_events_tail_up%[1]s) == count(up%[1]s)" $pods)) | nindent 4 }}
    {{- include "notification.canarymetric" (dict "root" . "name" "unread-counts-ready" "ok" "result[0] >= 1" "bad" "result[0] < 1" "query" (printf "min(notification_unread_counts_ready%s)" $pods)) | nindent 4 }}
    {{- include "notification.canarymetric" (dict "root" . "name" "tail-lag-seconds" "ok" "result[0] <= 30" "bad" "result[0] > 30" "query" (printf "max(notification_tail_lag_seconds%s)" $pods)) | nindent 4 }}
    {{- include "notification.canarymetric" (dict "root" . "name" "history-store-up" "ok" "result[0] >= 1" "bad" "result[0] < 1" "query" (printf "min(notification_history_database_up%s)" $pods)) | nindent 4 }}
{{- end -}}

{{/* The credentials of the history store. Sealing is strict: the name and the namespace are part of it. */}}
{{- define "notification.sealedvalkey" -}}
apiVersion: bitnami.com/v1alpha1
kind: SealedSecret
metadata:
  name: valkey-notification-service
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "notification.labels" . | nindent 4 }}
spec:
  encryptedData:
    urls: {{ .Values.sealedValkeyUrls | quote }}
  template:
    metadata:
      name: valkey-notification-service
      namespace: {{ .Release.Namespace }}
    type: Opaque
{{- end -}}

{{- define "notification.smokescript" -}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: notification-service-smoke
  namespace: {{ .Release.Namespace }}
  labels:
    {{- include "notification.labels" . | nindent 4 }}
data:
  smoke.js: |
    {{- .Files.Get "files/smoke.js" | trim | nindent 4 }}
{{- end -}}

{{/*
The verification Job (S17.10). Argo CD runs it after a sync, when the Rollout is healthy: the platform lets Argo
Rollouts create the Job of the synthetic load only. A failure marks the sync as failed and rolls nothing back. The name
label differs from that of the service, so its Service never selects the pod.
The name is new with every release, like the names of the hook Jobs of the library: Argo CD finds a hook by its name in a
late cache and could take the result of an older Job for the new one. A failed Job stays for a day, so its log can be read.
*/}}
{{- define "notification.smokejob" -}}
{{- $spec := include "notification.smokespec" . -}}
apiVersion: batch/v1
kind: Job
metadata:
  name: {{ include "vilna-service.hookname" (dict "root" . "name" "notification-service-smoke" "spec" $spec) }}
  namespace: {{ .Release.Namespace }}
  labels:
    app.kubernetes.io/name: notification-service-smoke
    app.kubernetes.io/part-of: vilnacrm
  annotations:
    argocd.argoproj.io/hook: PostSync
    argocd.argoproj.io/hook-delete-policy: HookSucceeded,BeforeHookCreation
spec:
  {{- $spec | nindent 2 }}
{{- end -}}

{{- define "notification.smokespec" -}}
{{- $v := index .Values "vilna-service" -}}
backoffLimit: 0
activeDeadlineSeconds: 120
ttlSecondsAfterFinished: 86400
template:
  metadata:
    labels:
      app.kubernetes.io/name: notification-service-smoke
      app.kubernetes.io/part-of: vilnacrm
  spec:
    automountServiceAccountToken: false
    enableServiceLinks: false
    restartPolicy: Never
    {{- with $v.priorityClassName }}
    priorityClassName: {{ . }}
    {{- end }}
    securityContext:
      runAsNonRoot: true
      runAsUser: 65532
      seccompProfile:
        type: RuntimeDefault
    containers:
      - name: k6
        image: {{ .Values.smoke.image }}
        args:
          - run
          - --quiet
          - --no-usage-report
          - /smoke/smoke.js
        env:
          - name: TARGET
            value: {{ printf "http://%s.%s.svc.cluster.local:8080" $v.name .Release.Namespace }}
          - name: ORIGIN
            value: {{ first (splitList "," $v.config.CORS_ALLOWED_ORIGINS) }}
          - name: KEEP_ALIVE_SECONDS
            value: {{ trimSuffix "s" $v.config.STREAM_KEEP_ALIVE | quote }}
          - name: K6_AUTO_EXTENSION_RESOLUTION
            value: "false"
          - name: HOME
            value: /tmp
        resources:
          requests:
            cpu: 50m
            memory: 64Mi
          limits:
            cpu: 500m
            memory: 128Mi
        securityContext:
          allowPrivilegeEscalation: false
          readOnlyRootFilesystem: true
          runAsNonRoot: true
          capabilities:
            drop:
              - ALL
        volumeMounts:
          - name: smoke
            mountPath: /smoke
            readOnly: true
          - name: tmp
            mountPath: /tmp
    volumes:
      - name: smoke
        configMap:
          name: notification-service-smoke
      - name: tmp
        emptyDir:
          sizeLimit: 16Mi
{{- end -}}
