{{- define "ns.labels" -}}
app.kubernetes.io/part-of: nurse-stress
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ .Chart.Name }}-{{ .Chart.Version }}
{{- end -}}

{{- define "ns.selector" -}}
app.kubernetes.io/name: {{ . }}
app.kubernetes.io/part-of: nurse-stress
{{- end -}}

{{- define "ns.bootstrap" -}}kafka:9092{{- end -}}
{{- define "ns.registry" -}}http://schema-registry:8081{{- end -}}
{{- define "ns.influx" -}}http://influxdb:8086{{- end -}}
{{- define "ns.api" -}}http://stress-api:5000{{- end -}}

{{- define "ns.secretName" -}}
{{- .Values.api.existingSecret | default "stress-api-keys" -}}
{{- end -}}

{{/* Waits until Kafka answers and the input topic exists. */}}
{{- define "ns.waitForTopics" -}}
- name: wait-for-topics
  image: {{ .Values.images.kafka }}
  imagePullPolicy: {{ .Values.images.pullPolicy }}
  command: ["bash", "-c", "until kafka-topics --bootstrap-server {{ include "ns.bootstrap" . }} --describe --topic stress-topic >/dev/null 2>&1; do echo waiting for stress-topic; sleep 2; done"]
{{- end -}}
