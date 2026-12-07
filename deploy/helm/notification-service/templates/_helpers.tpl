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
A duration of the IAM settings in seconds. The chart takes one number with the unit h, m or s (values.schema.json).
*/}}
{{- define "notification-service.iamSeconds" -}}
{{- $d := toString . -}}
{{- $n := int64 (regexReplaceAll "[hms]$" $d "") -}}
{{- if hasSuffix "h" $d -}}{{- mul $n 3600 -}}
{{- else if hasSuffix "m" $d -}}{{- mul $n 60 -}}
{{- else -}}{{- $n -}}
{{- end -}}
{{- end -}}

{{/*
The IAM settings are checked together, as the service checks them at start: the rules between two settings that the
JSON schema cannot express. A pod that the service would refuse with exit status 2 is not rendered.
*/}}
{{- define "notification-service.iamChecks" -}}
{{- $i := .Values.iamEvents -}}
{{- if and $i.required (not $i.enabled) -}}
{{- fail "iamEvents.required needs iamEvents.enabled: a node that does not read the IAM topic can never be ready for it (the service refuses IAM_EVENTS_REQUIRED=true with IAM_EVENTS_ENABLED=false)" -}}
{{- end -}}
{{- if eq (toString $i.topic) (toString .Values.kafka.topic) -}}
{{- fail "iamEvents.topic must differ from kafka.topic, so that a notification record is never read as an IAM record" -}}
{{- end -}}
{{- if lt (int64 (include "notification-service.iamSeconds" $i.lookback)) (int64 (include "notification-service.iamSeconds" $i.closeGrace)) -}}
{{- fail "iamEvents.lookback must not be shorter than iamEvents.closeGrace" -}}
{{- end -}}
{{- end -}}

{{/*
Variables that the chart sets itself: a config entry of the same name would be a second, conflicting source.
*/}}
{{- define "notification-service.reservedEnv" -}}
APP_PORT KAFKA_BOOTSTRAP_SERVERS KAFKA_TOPIC KAFKA_SECURITY_PROTOCOL KAFKA_SASL_MECHANISM KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD KAFKA_TLS_CA_FILE SHUTDOWN_GRACE_PERIOD STREAM_KEEP_ALIVE VALKEY_URLS VALKEY_CONNECT_TIMEOUT VALKEY_COMMAND_TIMEOUT HISTORY_CONSUMER_GROUP HISTORY_BATCH_MAX_RECORDS HISTORY_EVENT_TYPES HISTORY_TTL HISTORY_CAP HISTORY_SESSION_TIMEOUT HISTORY_PROGRESS_REFRESH CATCH_UP_STORE_WAIT IAM_EVENTS_ENABLED IAM_EVENTS_TOPIC IAM_EVENTS_LOOKBACK IAM_CLOSE_GRACE IAM_EVENTS_REQUIRED
{{- end -}}

{{/*
The history needs its Valkey Cluster: enabled without the Secret that holds VALKEY_URLS is refused. Without history.enabled the
chart renders a delivery-only deployment: VALKEY_URLS is unset and there is no Valkey egress.
*/}}
{{- define "notification-service.historyChecks" -}}
{{- if and .Values.history.enabled (not .Values.valkeyUrlsSecret.name) -}}
{{- fail "history.enabled needs valkeyUrlsSecret.name (and key): the Secret that holds VALKEY_URLS; leave history.enabled false for a delivery-only deployment with no Valkey" -}}
{{- end -}}
{{- if and .Values.history.enabled .Values.valkeyUrlsSecret.name (not .Values.valkeyUrlsSecret.key) -}}
{{- fail "valkeyUrlsSecret.key is required with valkeyUrlsSecret.name: the key of the Secret that holds VALKEY_URLS" -}}
{{- end -}}
{{- end -}}

{{/*
VALKEY_URLS from the Secret, as one env entry.
*/}}
{{- define "notification-service.valkeyUrlsEnv" -}}
- name: VALKEY_URLS
  valueFrom:
    secretKeyRef:
      name: {{ .Values.valkeyUrlsSecret.name }}
      key: {{ .Values.valkeyUrlsSecret.key }}
{{- end -}}
