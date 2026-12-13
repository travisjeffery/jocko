{{/*
Expand the name of the chart.
*/}}
{{- define "jocko.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Fully qualified app name. StatefulSet pod names are <fullname>-<ordinal>,
which the startup script uses to derive the broker ID.
*/}}
{{- define "jocko.fullname" -}}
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

{{- define "jocko.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{- define "jocko.labels" -}}
helm.sh/chart: {{ include "jocko.chart" . }}
{{ include "jocko.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels. These are immutable on the StatefulSet, so they must not
include the chart version.
*/}}
{{- define "jocko.selectorLabels" -}}
app.kubernetes.io/name: {{ include "jocko.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: broker
{{- end }}

{{/*
Headless service governing the StatefulSet. Kept distinct from the client
service so peer DNS keeps resolving pods that are not yet Ready.
*/}}
{{- define "jocko.headlessServiceName" -}}
{{- printf "%s-headless" (include "jocko.fullname" . | trunc 54 | trimSuffix "-") }}
{{- end }}

{{/*
Client bootstrap service name.
*/}}
{{- define "jocko.clientServiceName" -}}
{{- include "jocko.fullname" . }}
{{- end }}

{{/*
Container image reference. A digest pin takes precedence over the tag.
*/}}
{{- define "jocko.image" -}}
{{- $tag := .Values.image.tag | default (printf "v%s" .Chart.AppVersion) -}}
{{- if .Values.image.digest -}}
{{- printf "%s:%s@%s" .Values.image.repository $tag .Values.image.digest -}}
{{- else -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}
{{- end }}
