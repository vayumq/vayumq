{{/* SPDX-License-Identifier: AGPL-3.0-only
     Copyright (c) 2026 Cubiconix Technologies Private Limited */}}

{{- define "vayumq.name" -}}
{{- if not (regexMatch "^[a-z]([-a-z0-9]*[a-z0-9])?$" .Release.Name) -}}
{{- fail "the release name must be a DNS label starting with a letter" -}}
{{- end -}}
{{- .Release.Name -}}
{{- end -}}

{{- define "vayumq.headless" -}}
{{- printf "%s-headless" (include "vayumq.name" .) -}}
{{- end -}}

{{- define "vayumq.selectorLabels" -}}
app.kubernetes.io/name: vayumq
app.kubernetes.io/instance: {{ .Release.Name | quote }}
{{- end -}}

{{- define "vayumq.labels" -}}
{{ include "vayumq.selectorLabels" . }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service | quote }}
{{- end -}}

{{- define "vayumq.image" -}}
{{- printf "%s:%s" .Values.image.repository (default (printf "v%s" .Chart.AppVersion) .Values.image.tag) -}}
{{- end -}}

{{- define "vayumq.securityContext" -}}
allowPrivilegeEscalation: false
readOnlyRootFilesystem: true
capabilities:
  drop:
    - ALL
{{- end -}}

{{- define "vayumq.podDomain" -}}
{{- printf "%s.%s.svc.%s" (include "vayumq.headless" .) .Release.Namespace .Values.clusterDomain -}}
{{- end -}}
