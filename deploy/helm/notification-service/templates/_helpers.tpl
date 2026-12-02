{{/*
Name of the chart, and the full name of the release objects (at most 63 characters, a DNS label).
*/}}
{{- define "notification-service.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "notification-service.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "notification-service.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{/*
Labels: the selector labels never change after the first install (a Deployment selector is immutable).
*/}}
{{- define "notification-service.selectorLabels" -}}
app.kubernetes.io/name: {{ include "notification-service.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{- define "notification-service.labels" -}}
helm.sh/chart: {{ include "notification-service.chart" . }}
{{ include "notification-service.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{/*
The labels of the migrate hook pod. They carry no selector label of the release: the Service, the PodDisruptionBudget,
the ServiceMonitor and the NetworkPolicy of the release select pods by `selectorLabels`, and none of them may match a hook
pod (it would be routed traffic, counted as an app pod and bound by the egress rules of the app).
*/}}
{{- define "notification-service.migrateSelectorLabels" -}}
app.kubernetes.io/name: {{ printf "%s-migrate" (include "notification-service.name" .) | trunc 63 | trimSuffix "-" }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: migrate
{{- end -}}

{{- define "notification-service.migrateLabels" -}}
helm.sh/chart: {{ include "notification-service.chart" . }}
{{ include "notification-service.migrateSelectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "notification-service.serviceAccountName" -}}
{{- if .Values.serviceAccount.create -}}
{{- default (include "notification-service.fullname" .) .Values.serviceAccount.name -}}
{{- else -}}
{{- default "default" .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
The image reference. A release image is pinned by digest: repository@digest, or repository:tag@digest when a tag is
given for the reader. A tag without a digest is refused unless image.allowUnpinned is set (a throw-away cluster).
*/}}
{{- define "notification-service.image" -}}
{{- $image := .Values.image -}}
{{- if $image.digest -}}
{{- if $image.tag -}}
{{- printf "%s:%s@%s" $image.repository $image.tag $image.digest -}}
{{- else -}}
{{- printf "%s@%s" $image.repository $image.digest -}}
{{- end -}}
{{- else if and $image.allowUnpinned $image.tag -}}
{{- printf "%s:%s" $image.repository $image.tag -}}
{{- else -}}
{{- fail "image.digest is required: pin the image by its digest (sha256:...); image.allowUnpinned with image.tag is for a throw-away cluster only" -}}
{{- end -}}
{{- end -}}

{{/*
The shutdown budget in seconds: the preStop sleep, then SHUTDOWN_GRACE_PERIOD for the drain, then up to
STREAM_KEEP_ALIVE for a stalled stream to hit its send bound, then a margin so that SIGKILL never arrives first.
STREAM_KEEP_ALIVE must stay below SHUTDOWN_GRACE_PERIOD, otherwise a drain can end with exit status 1.
*/}}
{{- define "notification-service.terminationGracePeriodSeconds" -}}
{{- $l := .Values.lifecycle -}}
{{- if ge (int $l.streamKeepAliveSeconds) (int $l.shutdownGracePeriodSeconds) -}}
{{- fail "lifecycle.streamKeepAliveSeconds must be below lifecycle.shutdownGracePeriodSeconds, or a drain can end with exit status 1" -}}
{{- end -}}
{{- $needed := add (int $l.preStopSleepSeconds) (int $l.shutdownGracePeriodSeconds) (int $l.streamKeepAliveSeconds) -}}
{{- if $l.terminationGracePeriodSeconds -}}
{{- if le (int $l.terminationGracePeriodSeconds) (int $needed) -}}
{{- fail (printf "lifecycle.terminationGracePeriodSeconds (%d) must exceed preStopSleepSeconds + shutdownGracePeriodSeconds + streamKeepAliveSeconds (%d)" (int $l.terminationGracePeriodSeconds) (int $needed)) -}}
{{- end -}}
{{- int $l.terminationGracePeriodSeconds -}}
{{- else -}}
{{- add $needed (int $l.terminationMarginSeconds) -}}
{{- end -}}
{{- end -}}

{{/*
Where the cluster CA file is mounted, and its path for KAFKA_TLS_CA_FILE.
*/}}
{{- define "notification-service.caFile" -}}
{{- printf "%s/%s" (trimSuffix "/" .Values.kafka.tls.mountPath) .Values.kafka.tls.caKey -}}
{{- end -}}

{{/*
The Kafka settings are checked together: a protocol with SASL needs the credentials, a protocol without TLS cannot take a CA.
*/}}
{{- define "notification-service.kafkaChecks" -}}
{{- $k := .Values.kafka -}}
{{- $protocol := $k.securityProtocol -}}
{{- $sasl := or (eq $protocol "sasl_ssl") (eq $protocol "sasl_plaintext") -}}
{{- $tls := or (eq $protocol "sasl_ssl") (eq $protocol "ssl") -}}
{{- if not $k.bootstrapServers -}}
{{- fail "kafka.bootstrapServers is required, for example <cluster>-kafka-bootstrap.<namespace>.svc:9093" -}}
{{- end -}}
{{- if $sasl -}}
{{- if not $k.sasl.existingSecret -}}
{{- fail (printf "kafka.sasl.existingSecret is required with kafka.securityProtocol %s: the secret that Strimzi writes for the KafkaUser" $protocol) -}}
{{- end -}}
{{- if not (or $k.sasl.username $k.sasl.usernameKey) -}}
{{- fail (printf "kafka.sasl.username (or kafka.sasl.usernameKey) is required with kafka.securityProtocol %s" $protocol) -}}
{{- end -}}
{{- else if or $k.sasl.existingSecret $k.sasl.username $k.sasl.usernameKey -}}
{{- fail (printf "kafka.sasl settings are not used with kafka.securityProtocol %s, which has no SASL" $protocol) -}}
{{- end -}}
{{- if and $k.tls.caSecret (not $tls) -}}
{{- fail (printf "kafka.tls.caSecret needs TLS, which kafka.securityProtocol %s does not use" $protocol) -}}
{{- end -}}
{{- end -}}

{{/*
Variables that the chart sets itself: a config entry of the same name would be a second, conflicting source.
*/}}
{{- define "notification-service.reservedEnv" -}}
APP_PORT KAFKA_BOOTSTRAP_SERVERS KAFKA_TOPIC KAFKA_SECURITY_PROTOCOL KAFKA_SASL_MECHANISM KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD KAFKA_TLS_CA_FILE SHUTDOWN_GRACE_PERIOD STREAM_KEEP_ALIVE DATABASE_URL HISTORY_CONSUMER_GROUP HISTORY_BATCH_MAX_RECORDS HISTORY_EVENT_TYPES HISTORY_RETENTION_DAYS HISTORY_SWEEP_INTERVAL HISTORY_SWEEP_BATCH
{{- end -}}

{{/*
The history needs its database: enabled without the Secret that holds DATABASE_URL is refused. Without history.enabled the
chart renders a delivery-only deployment: DATABASE_URL is unset, there is no migrate Job and no database egress.
*/}}
{{- define "notification-service.historyChecks" -}}
{{- if and .Values.history.enabled (not .Values.databaseUrlSecret.name) -}}
{{- fail "history.enabled needs databaseUrlSecret.name (and key): the Secret that holds DATABASE_URL; leave history.enabled false for a delivery-only deployment with no database" -}}
{{- end -}}
{{- if and .Values.history.enabled .Values.databaseUrlSecret.name (not .Values.databaseUrlSecret.key) -}}
{{- fail "databaseUrlSecret.key is required with databaseUrlSecret.name: the key of the Secret that holds DATABASE_URL" -}}
{{- end -}}
{{- end -}}

{{/*
DATABASE_URL from the Secret, as one env entry.
*/}}
{{- define "notification-service.databaseUrlEnv" -}}
- name: DATABASE_URL
  valueFrom:
    secretKeyRef:
      name: {{ .Values.databaseUrlSecret.name }}
      key: {{ .Values.databaseUrlSecret.key }}
{{- end -}}
