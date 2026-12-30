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
Resolve component container image (<override> or <repositoryPrefix><separator><component>:<tag>).
*/}}
{{- define "http-over-kafka.image" -}}
{{- $tag := .root.Values.image.tag | default .root.Chart.AppVersion -}}
{{- $sep := "/" -}}
{{- if hasKey .root.Values.image "separator" -}}
{{- $sep = .root.Values.image.separator -}}
{{- end -}}
{{- if .override -}}
{{- printf "%s:%s" .override $tag -}}
{{- else -}}
{{- printf "%s%s%s:%s" .root.Values.image.repositoryPrefix $sep .component $tag -}}
{{- end -}}
{{- end }}

{{/*
Resolve component ServiceAccount name, reserving suffix room before truncating to 63 chars
so 63-character base names never collide across components.
*/}}
{{- define "http-over-kafka.serviceAccountName" -}}
{{- $sa := .root.Values.serviceAccount | default dict -}}
{{- $maxBase := int (sub 62 (len .component)) -}}
{{- if $sa.create -}}
  {{- if $sa.name -}}
    {{- if $sa.perComponent -}}
      {{- printf "%s-%s" ($sa.name | trunc $maxBase | trimSuffix "-") .component -}}
    {{- else -}}
      {{- $sa.name | trunc 63 | trimSuffix "-" -}}
    {{- end -}}
  {{- else if $sa.perComponent -}}
    {{- printf "%s-%s" ((include "http-over-kafka.fullname" .root) | trunc $maxBase | trimSuffix "-") .component -}}
  {{- else -}}
    {{- include "http-over-kafka.fullname" .root -}}
  {{- end -}}
{{- else -}}
  {{- default "default" $sa.name -}}
{{- end -}}
{{- end }}

{{/*
Render Pod-level securityContext, omitting fixed UID/GID/fsGroup when openshift.enabled=true.
*/}}
{{- define "http-over-kafka.podSecurityContext" -}}
{{- if and .Values.openshift .Values.openshift.enabled -}}
{{- toYaml (omit .Values.podSecurityContext "runAsUser" "runAsGroup" "fsGroup") -}}
{{- else -}}
{{- toYaml .Values.podSecurityContext -}}
{{- end -}}
{{- end }}

{{/*
Render Container-level securityContext, omitting fixed UID/GID overrides when openshift.enabled=true.
*/}}
{{- define "http-over-kafka.containerSecurityContext" -}}
{{- if and .Values.openshift .Values.openshift.enabled -}}
{{- toYaml (omit .Values.securityContext "runAsUser" "runAsGroup") -}}
{{- else -}}
{{- toYaml .Values.securityContext -}}
{{- end -}}
{{- end }}

{{/*
Build comma-separated HOK_SERVICES value ("orders=http://orders:8081,payments=").
Note: cmd/gateway always requires "name=url" syntax (empty url after '=' is valid for async/read-model-only services).
*/}}
{{- define "http-over-kafka.servicesEnv" -}}
{{- $entries := list -}}
{{- range .Values.services -}}
{{- $entries = append $entries (printf "%s=%s" .name (.upstream | default "")) -}}
{{- end -}}
{{- join "," $entries -}}
{{- end }}

{{/*
Determine whether an OpenAPI specs ConfigMap is active.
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

{{/*
Kafka TLS / mTLS environment variables for a workload.
Usage: {{ include "http-over-kafka.kafkaTLSEnv" (dict "root" . "clientSecret" .Values.gateway.kafkaClientSecretName) }}
*/}}
{{- define "http-over-kafka.kafkaTLSEnv" -}}
{{- $tls := .root.Values.kafka.tls | default dict -}}
{{- $clientSecret := .clientSecret | default ($tls.clientSecretName | default "") -}}
{{- if or $tls.enabled $tls.caSecretName $clientSecret -}}
- name: HOK_KAFKA_TLS
  value: "true"
{{- if $tls.caSecretName }}
- name: HOK_KAFKA_TLS_CA_FILE
  value: {{ printf "/etc/hok/kafka-ca/%s" ($tls.caCertKey | default "ca.crt") | quote }}
{{- end }}
{{- if $clientSecret }}
- name: HOK_KAFKA_TLS_CERT_FILE
  value: {{ printf "/etc/hok/kafka-client/%s" ($tls.clientCertKey | default "user.crt") | quote }}
- name: HOK_KAFKA_TLS_KEY_FILE
  value: {{ printf "/etc/hok/kafka-client/%s" ($tls.clientKeyKey | default "user.key") | quote }}
{{- end }}
{{- end -}}
{{- end }}

{{/*
Kafka TLS / mTLS volumeMounts for a workload.
*/}}
{{- define "http-over-kafka.kafkaTLSVolumeMounts" -}}
{{- $tls := .root.Values.kafka.tls | default dict -}}
{{- $clientSecret := .clientSecret | default ($tls.clientSecretName | default "") -}}
{{- if $tls.caSecretName }}
- name: kafka-ca
  mountPath: /etc/hok/kafka-ca
  readOnly: true
{{- end }}
{{- if $clientSecret }}
- name: kafka-client
  mountPath: /etc/hok/kafka-client
  readOnly: true
{{- end -}}
{{- end }}

{{/*
Kafka TLS / mTLS Secret volumes for a workload.
*/}}
{{- define "http-over-kafka.kafkaTLSVolumes" -}}
{{- $tls := .root.Values.kafka.tls | default dict -}}
{{- $clientSecret := .clientSecret | default ($tls.clientSecretName | default "") -}}
{{- if $tls.caSecretName }}
- name: kafka-ca
  secret:
    secretName: {{ $tls.caSecretName | quote }}
{{- end }}
{{- if $clientSecret }}
- name: kafka-client
  secret:
    secretName: {{ $clientSecret | quote }}
{{- end -}}
{{- end }}

{{/*
Outbound Upstream TLS / mTLS environment variables, volumeMounts, and volumes.
*/}}
{{- define "http-over-kafka.upstreamTLSEnv" -}}
{{- $u := .Values.upstreamTLS | default dict -}}
{{- if $u.caSecretName }}
- name: HOK_UPSTREAM_TLS_CA_FILE
  value: {{ printf "/etc/hok/upstream-ca/%s" ($u.caCertKey | default "ca.crt") | quote }}
{{- end }}
{{- if $u.clientSecretName }}
- name: HOK_UPSTREAM_TLS_CERT_FILE
  value: {{ printf "/etc/hok/upstream-client/%s" ($u.clientCertKey | default "tls.crt") | quote }}
- name: HOK_UPSTREAM_TLS_KEY_FILE
  value: {{ printf "/etc/hok/upstream-client/%s" ($u.clientKeyKey | default "tls.key") | quote }}
{{- end }}
{{- if $u.serverName }}
- name: HOK_UPSTREAM_TLS_SERVER_NAME
  value: {{ $u.serverName | quote }}
{{- end -}}
{{- end }}

{{- define "http-over-kafka.upstreamTLSVolumeMounts" -}}
{{- $u := .Values.upstreamTLS | default dict -}}
{{- if $u.caSecretName }}
- name: upstream-tls-ca
  mountPath: /etc/hok/upstream-ca
  readOnly: true
{{- end }}
{{- if $u.clientSecretName }}
- name: upstream-tls-client
  mountPath: /etc/hok/upstream-client
  readOnly: true
{{- end -}}
{{- end }}

{{- define "http-over-kafka.upstreamTLSVolumes" -}}
{{- $u := .Values.upstreamTLS | default dict -}}
{{- if $u.caSecretName }}
- name: upstream-tls-ca
  secret:
    secretName: {{ $u.caSecretName | quote }}
{{- end }}
{{- if $u.clientSecretName }}
- name: upstream-tls-client
  secret:
    secretName: {{ $u.clientSecretName | quote }}
{{- end -}}
{{- end }}
