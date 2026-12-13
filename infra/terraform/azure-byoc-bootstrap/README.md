# Azure Managed BYOC bootstrap

Customer-owned bootstrap for hev layer Pro: resource group, private operations
subnet, outbound jump host, and private Blob container. This does **not** create
AKS or deploy Layer. No customer identifiers or credentials are bundled.

## Customer prerequisites and handoff

Use Terraform >= 1.9 and customer-controlled state with encryption and restricted
access. Configure AzureRM authentication and subscription through `ARM_*`
environment variables in the customer's runner. The customer bootstrap identity
needs resource creation and custom role/assignment permissions at the chosen
boundary. Register Microsoft.Compute, Microsoft.Network, Microsoft.Storage,
Microsoft.ManagedIdentity and Microsoft.ContainerService beforehand, or allow
provider registration. The provider uses Entra authentication for Blob containers:
the customer runner must already have Blob container creation rights (Storage
Blob Data Contributor at the new account's parent scope, or equivalent). Allow
for RBAC propagation; do not give these rights to the jump identity. Remove
bootstrap-only grants after setup. Run Terraform as the customer, never on the
jump VM. No data-plane grant to the customer runner is created by this module.

Copy `terraform.tfvars.example` to a private configuration, select a globally
unique storage name, and supply your public SSH key and reviewed access script.
The script URL must contain no secrets, signed query or credentials. Its SHA256
is checked before execution. The script must establish an **outbound-only**
overlay (for example Tailscale with relayed connections), authenticate through a
customer runtime enrollment service, and never echo credentials. Any Key Vault
authentication and secret-scoped read grant must be customer configured outside
this module; no secret is accepted in Terraform or cloud-init. The default has
no enrollment credentials and cannot join an overlay until that script is
supplied. Review both the script and enrollment service before authorizing them.

Cloud-init installs Azure CLI, kubectl and Helm, then runs the access hook.
Installer endpoints need outbound HTTPS; package installation also needs Ubuntu
repositories and DNS. The customer should mirror/pin these installers for its
supply-chain policy. Check cloud-init completion before handing over access.
There is no Bastion, inbound SSH, VM public IP, or public load balancer. A NAT
Gateway owns a public **egress** IP solely for SNAT; it cannot forward incoming
connections to the VM. The subnet has implicit outbound access disabled. NAT
and VM incur customer charges. The NSG denies all inbound, including VNet peers;
stateful responses to outbound connections continue to work. An overlay must
work through outbound relays and must not require opening NSG ingress.

For customer execution, initialize this directory, review a plan under customer
change control, and provision only after approval. Repository checks deliberately
run no plan, apply, Azure CLI, subscription queries or cloud mutations.

## Permissions and data sovereignty

The jump user-assigned identity receives one resource-group-scoped custom role:
AKS/agent-pool lifecycle, user kubeconfig retrieval, subnet read/join and identity
metadata read. It has no Storage actions, no data actions, no role-assignment
write, no identity assignment action, and an explicit `listKeys` exclusion. Shared
storage keys and anonymous Blob access are disabled; HTTPS and TLS 1.2 are
required. `not_actions` is an exclusion, **not an Azure deny assignment**: customers
must audit inherited grants and must not add Contributor, Owner, Storage Blob
Data Reader/Contributor, key operator or equivalent roles to this identity.

This RBAC split prevents direct Blob API access with the jump identity. It is
**not** a cryptographic barrier against a malicious cluster administrator:
operators able to alter workloads can potentially use workload identities or
read data mounted in pods. Enforce customer approval/audit, Kubernetes RBAC and
admission restrictions for that trust boundary. Do not promise that broad cluster
administration makes indirect customer-data access impossible.

The customer must create/preauthorize a separate AKS control-plane identity,
node resource group, subnet/network grants, identity assignment, node-pool and
registry permissions. The limited jump role deliberately cannot self-escalate
or grant those prerequisites. The customer also creates the gateway workload
identity and federated service-account binding, and grants it Blob Data
Contributor scoped to the data container. Never attach that identity to the jump
VM or use the jump identity as AKS control-plane/workload identity. No workload
identity or Blob data grant is provisioned by this bootstrap.

Optional `cmek` uses an existing Key Vault key and a **separate** storage encryption
identity. The customer must enable the vault's required soft-delete/purge
protection and authorize key get/wrap/unwrap for that identity before deployment.
Key lifecycle, access policies and rotation remain customer responsibilities.
No key material enters state, but Terraform state contains infrastructure
metadata and cloud-init script locations and still needs protection.

## Deploying Layer afterwards

After AKS and its workload identity are ready, use the output
`next_step_helm_command` from the repository root with a customer-approved
kubeconfig. It references `infra/helm/layer/` and `values-azure.yaml`, then a
required `customer-values.yaml` override. The shared Azure values are an existing
cluster example: **replace images/registry, all ingress hosts and TLS settings,
identity client IDs, storage/archive URLs, node selectors, NVMe requirements,
registry pull authorization, gateway auth secrets, license and dashboard auth**.
Use approved tagged Pro releases; never inherit an edge image by accident.
Disable ingress in the customer overrides until customer routing is approved.
The command alone is not a turnkey deployment and creates no secrets.

Outputs: resource-group, account/container names, VM ARM ID, private address,
jump identity client ID and the Helm command template. No secrets are output.

## Offline checks

Install `python-hcl2==7.3.1` in an isolated Python environment and run from the
repository root:

```sh
PYTHON=/path/to/venv/bin/python scripts/check-azure-byoc-bootstrap.sh
```

The script runs recursive Terraform formatting, backend-disabled provider init,
validate, a parsed-HCL source policy, and negative mutation tests. Init downloads
providers but needs no Azure credentials. The committed provider lock fixes the
schema version. The policy is deliberately fail-closed for this small resource
set: new resources/actions require review. It rejects added ingress rules,
public NIC addresses, extra public IPs, unsafe storage settings, Blob role
grants, storage key actions and data actions. The one allowed public IP must
remain egress-only; policy does not evaluate external modules, inherited Azure
RBAC or arbitrary runtime access scripts. No live deployment was used to test
this module; cloud-init/overlay enrollment require customer acceptance later.

Design source: Managed BYOC memo, board #92 (2026-12-10). Docs reviewed:
[released introduction](https://hevlayer.com/docs/), and source revision
`55a0191929c3497b5da2ff576e32c561d542aa6b`, notably
`infra/helm/layer/values-azure.yaml`, `docs/runbooks/layer-azure.md` and
`infra/terraform/azure/storage.tf`. See also
[Azure explicit outbound connectivity](https://learn.microsoft.com/en-us/azure/virtual-network/ip-services/default-outbound-access).
