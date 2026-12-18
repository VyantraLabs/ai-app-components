{{/* Labels that select one component's pods. Used by Deployments, Services, PDBs, policies and spread rules. */}}
{{- define "aiplane.selector" -}}
app.kubernetes.io/name: aiplane
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .name }}
{{- end -}}

{{/* Fails the render when a target would allow its port to any address and the values did not say so. */}}
{{- define "aiplane.requireDestination" -}}
{{- if and (not .target.to) (not .target.allowAnyDestination) -}}
{{- fail (printf "network.egress.%s.to is empty, which allows port %v to any address. List the destination peers, or set network.egress.%s.allowAnyDestination: true to accept that." .name .target.port .name) -}}
{{- end -}}
{{- end -}}

{{/* Fails the render when a component's secretEnv would override the pinned mode. */}}
{{- define "aiplane.forbidModeOverride" -}}
{{- if hasKey .secretEnv "AIPLANE_MODE" -}}
{{- fail (printf "%s: secretEnv must not contain AIPLANE_MODE; the templates pin it to production." .owner) -}}
{{- end -}}
{{- end -}}
