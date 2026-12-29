{{/*
Expand the name of the chart.
*/}}
{{- define "http-over-kafka.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "http-over-kafka.fullname" -}}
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
{{- define "http-over-kafka.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels shared by all resources.
*/}}
{{- define "http-over-kafka.labels" -}}
helm.sh/chart: {{ include "http-over-kafka.chart" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: http-over-kafka
app.kubernetes.io/version: {{ (.Values.image.tag | default .Chart.AppVersion) | quote }}
{{- end }}

{{/*
Resolve component container image (<override> or <repositoryPrefix>-<component>:<tag>).
Usage: {{ include "http-over-kafka.image" (dict "root" . "component" "gateway" "override" .Values.gateway.imageRepository) }}
*/}}
{{- define "http-over-kafka.image" -}}
{{- $tag := .root.Values.image.tag | default .root.Chart.AppVersion -}}
{{- if .override -}}
{{- printf "%s:%s" .override $tag -}}
{{- else -}}
{{- printf "%s-%s:%s" .root.Values.image.repositoryPrefix .component $tag -}}
{{- end -}}
{{- end }}

{{/*
Build comma-separated HOK_SERVICES value ("orders=http://orders:8081,payments=http://payments:8082").
*/}}
{{- define "http-over-kafka.servicesEnv" -}}
{{- $entries := list -}}
{{- range .Values.services -}}
{{- $entries = append $entries (printf "%s=%s" .name .upstream) -}}
{{- end -}}
{{- join "," $entries -}}
{{- end }}

{{/*
Determine whether an OpenAPI specs ConfigMap is active (either existingConfigMap, specsConfigMap.files, or per-service openapiSpec).
Returns the ConfigMap name when active, or empty string when using embedded specs.
*/}}
{{- define "http-over-kafka.specsConfigMapName" -}}
{{- if .Values.specsConfigMap.existingConfigMap -}}
{{- .Values.specsConfigMap.existingConfigMap -}}
{{- else -}}
{{- $hasSpecs := gt (len .Values.specsConfigMap.files) 0 -}}
{{- range .Values.services -}}
{{- if .openapiSpec -}}
{{- $hasSpecs = true -}}
{{- end -}}
{{- end -}}
{{- if $hasSpecs -}}
{{- printf "%s-specs" (include "http-over-kafka.fullname" .) -}}
{{- end -}}
{{- end -}}
{{- end }}
