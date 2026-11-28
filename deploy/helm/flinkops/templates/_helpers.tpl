{{/*
镜像引用：image.tag 留空时用 Chart.appVersion，避免"chart 升了 tag 没升"。
*/}}
{{- define "flinkops.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}

{{/*
flinkops.fullname：release 名 + chart 名，超过 63 字符则截断
*/}}
{{- define "flinkops.fullname" -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/*
flinkops.selectorLabels：Deployment 的 selector 与 Pod 标签。
networkpolicy.yaml 必须与它**完全一致**，否则策略选不到 Pod、静默失效。
*/}}
{{- define "flinkops.selectorLabels" -}}
app.kubernetes.io/name: flinkops
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/*
flinkops.labels：对象级标签（比 selector 多 version / helm 元数据）。
*/}}
{{- define "flinkops.labels" -}}
{{ include "flinkops.selectorLabels" . }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end -}}