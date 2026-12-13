{{/*
Expand the name of the chart.
*/}}
{{- define "layer.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "layer.fullname" -}}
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
Common labels.
*/}}
{{- define "layer.labels" -}}
helm.sh/chart: {{ include "layer.name" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}

{{/*
Selector labels.
*/}}
{{- define "layer.selectorLabels" -}}
app.kubernetes.io/name: {{ include "layer.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Service account name.
*/}}
{{- define "layer.serviceAccountName" -}}
{{- default (include "layer.fullname" .) .Values.serviceAccount.name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Dashboard service account name.
*/}}
{{- define "layer.dashboardServiceAccountName" -}}
{{- default (printf "%s-dashboard" (include "layer.fullname" .)) .Values.dashboard.serviceAccount.name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Secret name containing the bearer token operator-managed components use when
calling the gateway.
*/}}
{{- define "layer.gatewayApiSecretName" -}}
{{- $mode := .Values.vectorStore.inboundAuth.mode | default "deriveFromStore" | trim -}}
{{- if eq $mode "keys" -}}
{{- default (include "layer.fullname" .) .Values.vectorStore.inboundAuth.workerSecretName | trunc 63 | trimSuffix "-" }}
{{- else -}}
{{- include "layer.fullname" . }}
{{- end -}}
{{- end }}

{{/*
Secret key containing the bearer token operator-managed components use when
calling the gateway.
*/}}
{{- define "layer.gatewayApiSecretKey" -}}
{{- $mode := .Values.vectorStore.inboundAuth.mode | default "deriveFromStore" | trim -}}
{{- if eq $mode "keys" -}}
{{- default "layer-inbound-worker-api-key" .Values.vectorStore.inboundAuth.workerSecretKey }}
{{- else -}}
{{- default "turbopuffer-api-key" .Values.vectorStore.credential.secretKey }}
{{- end -}}
{{- end }}

{{/*
Node selector for a layer.hev.dev/node-role pool ("system",
"document-cache", …). Terraform labels the pools (node-groups.tf);
templates call this with (dict "root" $ "role" "<role>"). cloud: azure adds
the local-nvme readyLabel for the roles whose NVMe the DaemonSet mounts.
*/}}
{{- define "layer.nodeSelector" -}}
layer.hev.dev/node-role: {{ .role | quote }}
{{- with .root }}
{{- $nvme := .Values.azure.localNvme }}
{{- if and (include "layer.azure" .) $nvme.enabled $nvme.readyLabel (has $.role $nvme.nodeRoles) }}
{{ $nvme.readyLabel.key }}: {{ $nvme.readyLabel.value | quote }}
{{- end }}
{{- end }}
{{- end }}

{{/*
The layer.hev.dev/node-role a component runs on: its <component>.nodeRole
value, or "system" when unset. Call with the value, e.g.
(include "layer.nodeRole" $.Values.gateway.nodeRole). Every platform
component defaults to "system", so moving one to another pool ("nvme",
"gateway") is a values change.
*/}}
{{- define "layer.nodeRole" -}}
{{- default "system" . -}}
{{- end }}

{{/*
Toleration matching the NoSchedule taint Terraform puts on each
layer.hev.dev/node-role pool.
*/}}
{{- define "layer.roleToleration" -}}
- key: layer.hev.dev/node-role
  operator: Equal
  value: {{ .role | quote }}
  effect: NoSchedule
{{- end }}

{{/*
priorityClassName line for a platform tier ("gateway" or "platform").
Renders nothing when priorityClasses.create is false, so pods stay at the
default priority and remain schedulable. Call with (dict "root" $ "tier" "…").
*/}}
{{- define "layer.priorityClassName" -}}
{{- $root := .root -}}
{{- if $root.Values.priorityClasses.create -}}
priorityClassName: {{ index $root.Values.priorityClasses .tier "name" }}
{{- end -}}
{{- end }}

{{/*
Target cloud: "aws" (default), "azure" or "gcp". Fails on anything else.
*/}}
{{- define "layer.cloud" -}}
{{- $cloud := default "aws" .Values.cloud -}}
{{- if not (has $cloud (list "aws" "azure" "gcp")) -}}
{{- fail (printf "cloud must be aws or azure or gcp, got %q" $cloud) -}}
{{- end -}}
{{- $cloud -}}
{{- end }}

{{/*
"true" when cloud is azure, else empty. Use as a condition:
{{- if include "layer.azure" . }}
*/}}
{{- define "layer.azure" -}}
{{- if eq (include "layer.cloud" .) "azure" -}}true{{- end -}}
{{- end }}

{{/*
S3 bucket for S3_BUCKET and S3 consumers: s3.bucket, or the bucket of an
s3:// objectStore.url when s3.bucket is blank.
*/}}
{{- define "layer.s3Bucket" -}}
{{- $url := .Values.objectStore.url | default "" | trim -}}
{{- if .Values.s3.bucket -}}
{{- .Values.s3.bucket -}}
{{- else if hasPrefix "s3://" $url -}}
{{- index (splitList "/" (trimPrefix "s3://" $url)) 0 -}}
{{- end -}}
{{- end }}

{{/*
Blob container of an az:// objectStore.url (az://<container>[/prefix]).
*/}}
{{- define "layer.azureContainer" -}}
{{- $url := .Values.objectStore.url | default "" | trim -}}
{{- if hasPrefix "az://" $url -}}
{{- index (splitList "/" (trimPrefix "az://" $url)) 0 -}}
{{- end -}}
{{- end }}

{{/*
Object store env shared by the gateway and operator: OBJECT_STORE_URL when
objectStore.url is set, plus AZURE_STORAGE_ACCOUNT_NAME on Azure (required
for an az:// URL; an s3:// URL such as in-cluster MinIO also works on AKS).
Renders
nothing on a default AWS install; call inside an `if` so no blank line is left:
{{- with include "layer.objectStoreEnv" . }}{{ . | nindent 12 }}{{ end }}
*/}}
{{- define "layer.objectStoreEnv" -}}
{{- $url := .Values.objectStore.url | default "" | trim -}}
{{- $azure := include "layer.azure" . -}}
{{- if eq (include "layer.cloud" .) "gcp" -}}
{{- if not (regexMatch "^gcs://[^/ ]+(/.*)?$" $url) -}}
{{- fail "cloud=gcp requires objectStore.url gcs://<bucket>[/prefix]" -}}
{{- end -}}
{{- else if and $url (not (or (hasPrefix "s3://" $url) (hasPrefix "az://" $url))) -}}
{{- fail (printf "objectStore.url must be s3://<bucket>[/prefix] or az://<container>[/prefix], got %q" $url) -}}
{{- end -}}
{{- if and (not $azure) (hasPrefix "az://" $url) -}}
{{- fail "an az:// objectStore.url needs cloud=azure (Workload Identity and azure.storageAccountName)" -}}
{{- end -}}
{{- if $url }}
- name: OBJECT_STORE_URL
  value: {{ $url | quote }}
{{- end }}
{{- if and $azure (or (hasPrefix "az://" $url) .Values.azure.storageAccountName) }}
- name: AZURE_STORAGE_ACCOUNT_NAME
  value: {{ required "azure.storageAccountName is required for an az:// objectStore.url" .Values.azure.storageAccountName | quote }}
{{- end }}
{{- if and $azure .Values.azure.storageEndpoint }}
- name: AZURE_STORAGE_ENDPOINT
  value: {{ .Values.azure.storageEndpoint | quote }}
{{- end }}
{{- end }}

{{/*
Service account annotations for the target cloud. Call with
(dict "root" $ "roleArn" <arn> "clientId" <id>). AWS: eks.amazonaws.com/role-arn
when roleArn is set. Azure: azure.workload.identity/client-id when clientId is
set. Renders nothing when there is nothing to annotate.
*/}}
{{- define "layer.serviceAccountAnnotations" -}}
{{- if include "layer.azure" .root -}}
{{- if .clientId }}
annotations:
  azure.workload.identity/client-id: {{ .clientId | quote }}
{{- end }}
{{- else if .roleArn }}
annotations:
  eks.amazonaws.com/role-arn: {{ .roleArn | quote }}
{{- end }}
{{- end }}

{{/*
StorageClass for a chart PVC. On Azure the AWS default "gp3" (which the chart
creates only on AWS) maps to azure.storageClassName. Call with
(dict "root" $ "class" <class>).
*/}}
{{- define "layer.storageClass" -}}
{{- if and (include "layer.azure" .root) (eq .class "gp3") -}}
{{- .root.Values.azure.storageClassName -}}
{{- else -}}
{{- .class -}}
{{- end -}}
{{- end }}

{{/*
Ingress class, annotations and TLS for cloud: azure (AKS app routing +
cert-manager). Call with (dict "root" $ "values" <ingress values> "host" <host>
"component" <name>). Emits the metadata.annotations body.
*/}}
{{- define "layer.azureIngressAnnotations" -}}
{{- $root := .root -}}
{{- $annotations := merge (dict) (default (dict) .values.annotations) (default (dict) $root.Values.azure.ingress.annotations) -}}
{{- if $root.Values.azure.ingress.clusterIssuer }}
{{- $_ := set $annotations "cert-manager.io/cluster-issuer" $root.Values.azure.ingress.clusterIssuer }}
{{- end }}
{{- toYaml $annotations }}
{{- end }}

{{/*
TLS block for a cloud: azure Ingress. Call like layer.azureIngressAnnotations.
*/}}
{{- define "layer.azureIngressTls" -}}
tls:
  - hosts:
      - {{ .host | quote }}
    secretName: {{ default (printf "%s-%s-tls" (include "layer.fullname" .root) .component) .values.tlsSecretName | quote }}
{{- end }}

{{/*
rclone remote for an artifact URI on Azure: az://<container>/<path> becomes
:azureblob:<container>/<path>. The init container sets
RCLONE_AZUREBLOB_ACCOUNT and RCLONE_AZUREBLOB_ENV_AUTH so rclone signs in
with the pod's Workload Identity.
*/}}
{{- define "layer.rcloneRemote" -}}
{{- if not (hasPrefix "az://" .) -}}
{{- fail (printf "cloud=azure artifact URIs must be az://<container>/<path>, got %q" .) -}}
{{- end -}}
{{- printf ":azureblob:%s" (trimSuffix "/" (trimPrefix "az://" .)) -}}
{{- end }}

{{/*
Env for the rclone artifact copier on Azure.
*/}}
{{- define "layer.rcloneEnv" -}}
- name: RCLONE_AZUREBLOB_ACCOUNT
  value: {{ required "azure.storageAccountName is required when cloud=azure" .Values.azure.storageAccountName | quote }}
- name: RCLONE_AZUREBLOB_ENV_AUTH
  value: "true"
{{- end }}

{{/*
Operator-created worker pods (pipelines, Functions) run under their own
federated service account on AKS: cloud=azure with workerIdentity.clientId.
Renders "true" or nothing.
*/}}
{{- define "layer.workerIdentity" -}}
{{- if and (include "layer.azure" .) .Values.operator.enabled .Values.workerIdentity.clientId -}}true{{- end -}}
{{- end }}


{{/*
A byte-size value for a VictoriaMetrics flag. YAML reads a bare large number
as a float (2.8e+11); print it as an integer. Strings such as "280GB" pass
through.
*/}}
{{- define "layer.byteSize" -}}
{{- if or (kindIs "float64" .) (kindIs "int64" .) (kindIs "int" .) -}}
{{- int64 . -}}
{{- else -}}
{{- . -}}
{{- end -}}
{{- end }}

{{/*
vmalert, run beside vmsingle in the same pod (the gateway pod when
metrics.embedded, else the vmsingle StatefulSet). It reads and writes
vmsingle over loopback, so it needs no Service or credentials.
*/}}
{{- define "layer.vmalertContainer" -}}
{{- $alerts := .Values.metrics.alerts -}}
- name: vmalert
  image: {{ $alerts.image | quote }}
  args:
    - "-datasource.url=http://127.0.0.1:8429"
    - "-remoteWrite.url=http://127.0.0.1:8429"
    - "-remoteRead.url=http://127.0.0.1:8429"
    - "-rule=/etc/vmalert/*.yaml"
    - "-evaluationInterval={{ $alerts.evaluationInterval }}"
    - "-httpListenAddr=127.0.0.1:8880"
    {{- if $alerts.notifierUrl }}
    - "-notifier.url={{ $alerts.notifierUrl }}"
    {{- else }}
    - "-notifier.blackhole"
    {{- end }}
  resources:
    requests:
      cpu: 10m
      memory: 32Mi
    limits:
      memory: 128Mi
  volumeMounts:
    - name: vmalert-rules
      mountPath: /etc/vmalert
{{- end }}

{{/*
vmsingle byte budget (metrics.storage.budget). True when vmsingle runs in
this release and the budget is on. The gate script, its contract and why it
exists are in files/vmsingle-budget-gate.sh.
*/}}
{{- define "layer.vmBudgetEnabled" -}}
{{- if and .Values.metrics.enabled (not .Values.metrics.externalEndpoint) .Values.metrics.storage.budget.enabled -}}
true
{{- end -}}
{{- end }}

{{/*
The budget in bytes as an integer. A size string ("50GB") cannot be compared
by the gate, so it fails the render.
*/}}
{{- define "layer.vmBudgetMaxBytes" -}}
{{- $max := .Values.metrics.storage.budget.maxBytes -}}
{{- if not (or (kindIs "float64" $max) (kindIs "int64" $max) (kindIs "int" $max)) -}}
{{- fail "metrics.storage.budget.maxBytes must be a byte count (for example 50000000000) when metrics.storage.budget.enabled" -}}
{{- end -}}
{{- if le (float64 $max) 0.0 -}}
{{- fail "metrics.storage.budget.maxBytes must be positive" -}}
{{- end -}}
{{- int64 $max -}}
{{- end }}

{{- define "layer.vmBudgetEnv" -}}
{{- $b := .Values.metrics.storage.budget -}}
{{- $max := include "layer.vmBudgetMaxBytes" . -}}
- name: MAX_BYTES
  value: {{ $max | quote }}
- name: RESUME_BYTES
  value: {{ int64 (mulf (float64 $max) (float64 $b.resumeRatio)) | quote }}
- name: CHECK_INTERVAL_SECONDS
  value: {{ $b.checkIntervalSeconds | quote }}
{{- end }}

{{/* Init container: put the full scrape config in place before vmsingle starts. */}}
{{- define "layer.vmBudgetInitContainer" -}}
- name: vmsingle-budget-init
  image: {{ .Values.metrics.storage.budget.image | quote }}
  command: ["/bin/sh", "/etc/vmsingle-src/vmsingle-budget-gate.sh", "init"]
  env:
    {{- include "layer.vmBudgetEnv" . | nindent 4 }}
  resources:
    requests:
      cpu: 5m
      memory: 8Mi
    limits:
      memory: 32Mi
  volumeMounts:
    - name: scrape-config
      mountPath: /etc/vmsingle-src
    - name: scrape-live
      mountPath: /etc/vmsingle
{{- end }}

{{/* Sidecar: swap the live scrape config when vmsingle crosses its budget. */}}
{{- define "layer.vmBudgetContainer" -}}
- name: vmsingle-budget
  image: {{ .Values.metrics.storage.budget.image | quote }}
  command: ["/bin/sh", "/etc/vmsingle-src/vmsingle-budget-gate.sh", "run"]
  env:
    {{- include "layer.vmBudgetEnv" . | nindent 4 }}
  resources:
    requests:
      cpu: 5m
      memory: 8Mi
    limits:
      memory: 32Mi
  volumeMounts:
    - name: scrape-config
      mountPath: /etc/vmsingle-src
    - name: scrape-live
      mountPath: /etc/vmsingle
{{- end }}

{{/* vmsingle's scrape-config mount: the gate's live copy when budgeted. */}}
{{- define "layer.vmScrapeMount" -}}
{{- if include "layer.vmBudgetEnabled" . -}}
- name: scrape-live
  mountPath: /etc/vmsingle
{{- else -}}
- name: scrape-config
  mountPath: /etc/vmsingle
{{- end -}}
{{- end }}

{{- define "layer.vmBudgetVolume" -}}
{{- if include "layer.vmBudgetEnabled" . -}}
- name: scrape-live
  emptyDir:
    sizeLimit: 1Mi
{{- end -}}
{{- end }}

{{/*
vmsingle's own size, for the budget alert and so the gated config still
reports it. vmsingle listens on loopback in both the embedded and standalone
pods.
*/}}
{{- define "layer.vmBudgetScrapeJob" -}}
- job_name: vmsingle-budget
  static_configs:
    - targets: ["127.0.0.1:8429"]
  metric_relabel_configs:
    - source_labels: [__name__]
      regex: vm_data_size_bytes
      action: keep
{{- end }}

{{/*
The kubelet cAdvisor scrape for metrics.nodeDisk. Shared by scrape.yaml and,
when the byte budget gates ingest, scrape-gated.yaml.
*/}}
{{- define "layer.vmNodeDiskScrapeJob" -}}
# Node root-filesystem usage from each kubelet's cAdvisor endpoint, for
# the LayerNodeDiskUsageHigh rule. Only the root cgroup's filesystem
# series are kept: one pair per node and block device.
- job_name: kubelet-cadvisor
  scheme: https
  metrics_path: /metrics/cadvisor
  bearer_token_file: /var/run/secrets/kubernetes.io/serviceaccount/token
  tls_config:
    ca_file: /var/run/secrets/kubernetes.io/serviceaccount/ca.crt
    insecure_skip_verify: true
  kubernetes_sd_configs:
    - role: node
  relabel_configs:
    - source_labels: [__meta_kubernetes_node_address_InternalIP]
      regex: (.+)
      replacement: $1:10250
      target_label: __address__
    - source_labels: [__meta_kubernetes_node_name]
      target_label: node
    - source_labels: [__meta_kubernetes_node_label_layer_hev_dev_node_role]
      target_label: node_role
  metric_relabel_configs:
    - source_labels: [__name__, id]
      regex: "container_fs_(usage|limit)_bytes;/"
      action: keep
{{- end }}
