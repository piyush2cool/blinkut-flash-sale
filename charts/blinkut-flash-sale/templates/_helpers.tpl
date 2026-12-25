{{- define "blinkut.fullname" -}}
{{- printf "%s" .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "blinkut.labels" -}}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: blinkut-flash-sale
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}
