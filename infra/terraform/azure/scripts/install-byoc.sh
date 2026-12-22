#!/usr/bin/env bash
# Customer install; --dry-run renders locally and never calls Kubernetes.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../../../.." && pwd)
dry_run=false
outputs_file=
while (($#)); do
  case "$1" in
    --dry-run) dry_run=true; shift ;;
    --outputs) outputs_file=${2:?--outputs requires a terraform output -json file}; shift 2 ;;
    --help) echo 'DOMAIN=api.example.com IMAGE_TAG=<release> LICENSE_SECRET=<name> AUTH_SECRET=<name> KUBE_CONTEXT=<context> [REGISTRY=<acr>] install-byoc.sh [--dry-run] [--outputs FILE]'; exit 0 ;;
    *) echo "Unknown option: $1" >&2; exit 2 ;;
  esac
done
: "${DOMAIN:?Set DOMAIN}" "${IMAGE_TAG:?Set IMAGE_TAG}" "${LICENSE_SECRET:?Set LICENSE_SECRET}" "${AUTH_SECRET:?Set AUTH_SECRET}" "${KUBE_CONTEXT:?Set KUBE_CONTEXT}"
NS=${NS:-layer}
for tool in kubectl helm terraform python3; do
  command -v "$tool" >/dev/null || { echo "Required tool missing: $tool" >&2; exit 1; }
done
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
if [[ -n "$outputs_file" ]]; then
  cp "$outputs_file" "$tmp/outputs.json"
else
  terraform -chdir="$here/.." output -json > "$tmp/outputs.json"
fi
export DOMAIN IMAGE_TAG LICENSE_SECRET AUTH_SECRET
python3 - "$tmp/outputs.json" > "$tmp/values.json" <<'PY'
import json, os, re, sys
o = {k: v['value'] for k, v in json.load(open(sys.argv[1])).items()}
def required(value, label):
    if not isinstance(value, str) or not value.strip():
        sys.exit('Missing '+label)
    return value
registry = required(os.environ.get('REGISTRY') or o.get('acr_login_server'), 'REGISTRY or acr_login_server').rstrip('/')
if not re.fullmatch(r'[A-Za-z0-9.-]+(?::[0-9]+)?', registry):
    sys.exit('REGISTRY must be a registry hostname')
domain = os.environ['DOMAIN']
if not re.fullmatch(r'[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?', domain):
    sys.exit('DOMAIN must be a DNS hostname')
ids = o['workload_identity_client_ids']
for role in ('gateway', 'operator', 'worker'):
    required(ids.get(role), 'workload_identity_client_ids.'+role)
tag = os.environ['IMAGE_TAG']
auth = os.environ['AUTH_SECRET']
print(json.dumps({
 'azure': {'storageAccountName': required(o.get('storage_account_name'), 'storage_account_name')},
 'objectStore': {'url': required(o.get('object_store_url'), 'object_store_url')},
 'gateway': {'image': f'{registry}/layer-gateway-luxir:{tag}'},
 'luxir': {'image': f'{registry}/luxir:{tag}'},
 'operator': {'image': f'{registry}/layer-operator:{tag}', 'serviceAccount': {'clientId': ids['operator']}},
 'serviceAccount': {'clientId': ids['gateway']},
 'workerIdentity': {'clientId': ids['worker']},
 'license': {'existingSecret': os.environ['LICENSE_SECRET']},
 'ingress': {'host': domain},
 'vectorStore': {'inboundAuth': {'workerSecretName': auth, 'workerSecretKey': 'bearer',
   'keys': [{'name': 'worker', 'scopes': ['read', 'write', 'admin'], 'secretRef': {'name': auth, 'key': 'bearer'}}]}}
}))
PY
values=(-f "$here/../values-byoc.example.yaml" -f "$tmp/values.json")
if "$dry_run"; then
  helm template layer "$repo/infra/helm/layer" -n "$NS" "${values[@]}"
  exit
fi
current=$(kubectl config current-context)
[[ "$current" == "$KUBE_CONTEXT" ]] || { echo "Context mismatch: expected $KUBE_CONTEXT, got $current" >&2; exit 1; }
kubectl --context "$KUBE_CONTEXT" cluster-info >/dev/null
# Query only key presence: never print license or bearer content.
for pair in "$LICENSE_SECRET:license" "$AUTH_SECRET:bearer"; do
  secret=${pair%:*}; key=${pair##*:}
  present=$(kubectl --context "$KUBE_CONTEXT" -n "$NS" get secret "$secret" -o "go-template={{if index .data \"$key\"}}present{{end}}")
  [[ "$present" == present ]] || { echo "Secret $secret requires nonempty key $key" >&2; exit 1; }
done
helm upgrade --install layer "$repo/infra/helm/layer" -n "$NS" --kube-context "$KUBE_CONTEXT" \
  "${values[@]}" --reset-values --wait --timeout 10m
