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

{{/* The image reference: repository/image@digest when a digest is known (the tag is then ignored), else repository/image:tag.
     A component digest wins over image.digests[<image name>]. Fails on a malformed digest, and on a missing one under image.requireDigest. */}}
{{- define "aiplane.image" -}}
{{- $repo := required "image.repository is required" .root.Values.image.repository -}}
{{- $digest := default (get (default (dict) .root.Values.image.digests) .image) .digest -}}
{{- if $digest -}}
{{- if not (regexMatch "^sha256:[a-f0-9]{64}$" (toString $digest)) -}}
{{- fail (printf "%s: digest %q is not of the form sha256:<64 lowercase hex characters>" .owner (toString $digest)) -}}
{{- end -}}
{{- printf "%s/%s@%s" $repo .image $digest -}}
{{- else -}}
{{- if .root.Values.image.requireDigest -}}
{{- fail (printf "%s: image.requireDigest is true and %s has no digest. Set image.digests.%s or %s.digest." .owner .image .image .owner) -}}
{{- end -}}
{{- printf "%s/%s:%s" $repo .image (default .root.Chart.AppVersion .root.Values.image.tag) -}}
{{- end -}}
{{- end -}}

{{/* nodeSelector, tolerations and affinity of one pod: the global `scheduling` default, overridden by the component.
     nodeSelector merges key by key (the component wins); tolerations and affinity are replaced by the component's when it sets any.
     Renders nothing when all are empty. Call with (dict "root" $ "c" <component or migrate values>). */}}
{{- define "aiplane.scheduling" -}}
{{- $g := .root.Values.scheduling -}}
{{- $nodeSelector := merge (deepCopy (default (dict) .c.nodeSelector)) (default (dict) $g.nodeSelector) -}}
{{- $tolerations := default $g.tolerations .c.tolerations -}}
{{- $affinity := default $g.affinity .c.affinity -}}
{{- with $nodeSelector }}
nodeSelector: {{- toYaml . | nindent 2 }}
{{- end }}
{{- with $tolerations }}
tolerations: {{- toYaml . | nindent 2 }}
{{- end }}
{{- with $affinity }}
affinity: {{- toYaml . | nindent 2 }}
{{- end }}
{{- end -}}

{{/* "true" when an enabled component reaches the named network.egress target, else empty. A dependency's
     settings are rendered only while something uses it. Call with (dict "root" $ "target" "temporal"). */}}
{{- define "aiplane.uses" -}}
{{- range $name, $c := .root.Values.components -}}
{{- if and $c.enabled (has $.target $c.egress) -}}true{{- end -}}
{{- end -}}
{{- end -}}

{{/* "true" when job events are switched off: config.events is off and no bridge is enabled to consume them.
     With a bridge the bus stays on whatever config.events says. Call with the root context. */}}
{{- define "aiplane.eventsOff" -}}
{{- if and (eq .Values.config.events "off") (not .Values.components.bridge.enabled) -}}true{{- end -}}
{{- end -}}

{{/* "true" when audit.sinks has a bus sink, which makes API pods clients of NATS. Call with the root context. */}}
{{- define "aiplane.auditBus" -}}
{{- range .Values.audit.sinks -}}
{{- if eq (.adapter | default "") "bus" -}}true{{- end -}}
{{- end -}}
{{- end -}}

{{/* "true" when the job API is given PostgreSQL: its URL and its egress rule come and go together, because
     a URL without egress leaves the pod never Ready. Connectors need it; so does the transcript route.
     Call with the root context. */}}
{{- define "aiplane.bridgeDatabase" -}}
{{- if (index .Values.components "bridge").database -}}true{{- end -}}
{{- end -}}

{{- define "aiplane.jobApiDatabase" -}}
{{- if or .Values.files.connectorManifests (index .Values.components "job-api").database -}}true{{- end -}}
{{- end -}}
