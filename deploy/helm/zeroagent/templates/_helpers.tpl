{{/*
Expand the name of the chart.
*/}}
{{- define "zeroagent.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "zeroagent.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Chart label value.
*/}}
{{- define "zeroagent.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels.
*/}}
{{- define "zeroagent.labels" -}}
helm.sh/chart: {{ include "zeroagent.chart" . }}
{{ include "zeroagent.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: zerometrics
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "zeroagent.selectorLabels" -}}
app.kubernetes.io/name: {{ include "zeroagent.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: agent
{{- end }}

{{/*
Create the name of the service account to use.
*/}}
{{- define "zeroagent.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "zeroagent.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
ConfigMap name to mount for zeroagent.yaml.
*/}}
{{- define "zeroagent.configMapName" -}}
{{- if .Values.config.existingConfigMap }}
{{- .Values.config.existingConfigMap }}
{{- else }}
{{- printf "%s-config" (include "zeroagent.fullname" .) }}
{{- end }}
{{- end }}

{{/*
Container image reference.
*/}}
{{- define "zeroagent.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end }}

{{/*
Validate supported workload modes.
*/}}
{{- define "zeroagent.validateMode" -}}
{{- if not (has .Values.mode (list "deployment" "daemonset" "statefulset")) -}}
{{- fail (printf "Invalid mode %q: expected 'deployment', 'daemonset', or 'statefulset'" .Values.mode) -}}
{{- end -}}
{{- end }}

{{/*
Shared container args for zeroagent.
*/}}
{{- define "zeroagent.args" -}}
- --config
- /etc/zeroagent/zeroagent.yaml
- --http-addr
- "0.0.0.0:{{ .Values.service.httpPort }}"
{{- if .Values.otlpGrpc.enabled }}
- --grpc-addr
- "0.0.0.0:{{ .Values.otlpGrpc.port }}"
{{- end }}
- --spool-dir
- {{ .Values.spoolDir | quote }}
- --io-engine
- {{ .Values.ioEngine | quote }}
{{- if eq .Values.mode "statefulset" }}
- --cluster-members-count={{ .Values.replicas }}
- --cluster-replication-factor={{ .Values.cluster.replicationFactor }}
{{- end }}
{{- range .Values.extraArgs }}
- {{ . | quote }}
{{- end }}
{{- end }}

{{/*
Shared container ports for zeroagent.
*/}}
{{- define "zeroagent.ports" -}}
- name: http
  containerPort: {{ .Values.service.httpPort }}
  protocol: TCP
{{- if .Values.otlpGrpc.enabled }}
- name: grpc
  containerPort: {{ .Values.otlpGrpc.port }}
  protocol: TCP
{{- end }}
{{- if .Values.graphite.enabled }}
- name: graphite
  containerPort: {{ .Values.graphite.port }}
  protocol: TCP
{{- end }}
{{- end }}

{{/*
Shared pod template annotations.
*/}}
{{- define "zeroagent.podAnnotations" -}}
{{- if and (not .Values.hotReload.enabled) (not .Values.config.existingConfigMap) }}
checksum/config: {{ include (print $.Template.BasePath "/configmap.yaml") . | sha256sum }}
{{- end }}
{{- with .Values.podAnnotations }}
{{- toYaml . | nindent 0 }}
{{- end }}
{{- end }}
