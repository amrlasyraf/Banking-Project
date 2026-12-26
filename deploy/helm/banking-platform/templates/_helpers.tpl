{{/* Labels shared by every object in this chart. */}}
{{- define "bankingPlatform.labels" -}}
app.kubernetes.io/part-of: banking-lakehouse
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end }}

{{/* Labels that pick out one component. Used by Services and selectors. */}}
{{- define "bankingPlatform.selector" -}}
app.kubernetes.io/name: {{ . }}
{{- end }}

{{/* Storage class line, left out when the cluster default is wanted. */}}
{{- define "bankingPlatform.storageClass" -}}
{{- if .Values.storage.className }}
storageClassName: {{ .Values.storage.className }}
{{- end }}
{{- end }}
