{{- define "snooze.name" -}}snooze-controller{{- end -}}

{{- define "snooze.labels" -}}
app.kubernetes.io/name: {{ include "snooze.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" }}
{{- end -}}

{{- define "snooze.image" -}}
{{- if .Values.image.digest -}}
{{ .Values.image.repository }}@{{ .Values.image.digest }}
{{- else -}}
{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}
{{- end -}}

{{- /* The image for the machines that sleep. Both images are released together, so they share the tag. */ -}}
{{- define "snooze.nodeImage" -}}
{{- if .Values.nodeImage.digest -}}
{{ .Values.nodeImage.repository }}@{{ .Values.nodeImage.digest }}
{{- else -}}
{{ .Values.nodeImage.repository }}:{{ .Values.nodeImage.tag | default .Values.image.tag | default .Chart.AppVersion }}
{{- end -}}
{{- end -}}

{{- /* Labels of one program: (list . "relay"). */ -}}
{{- define "snooze.selector" -}}
app.kubernetes.io/name: snooze-{{ index . 1 }}
{{- end -}}

{{- define "snooze.podLabels" -}}
{{ include "snooze.selector" . }}
app.kubernetes.io/instance: {{ (index . 0).Release.Name }}
app.kubernetes.io/version: {{ (index . 0).Chart.AppVersion | quote }}
{{- end -}}

{{- define "snooze.podSecurity" -}}
runAsNonRoot: true
runAsUser: 65532
seccompProfile:
  type: RuntimeDefault
{{- end -}}

{{- define "snooze.containerSecurity" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop: [ALL]
{{- end -}}
