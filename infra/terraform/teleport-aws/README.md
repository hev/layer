# Teleport CE on AWS

Standalone single-host control plane, Terraform >= 1.9, AWS provider locked in
`.terraform.lock.hcl`. Uses an ARM64 Ubuntu 24.04 AMI, `t4g.small`, 30 GiB encrypted
gp3 root disk, IMDSv2, SSM and an Elastic IP. No SSH key or port 22 ingress.
The Auth service listens on loopback; proxy HTTPS and reverse tunnels share 443.
This is a small, non-HA installation: monitor disk, memory, audit archival and
service health. Size up for load. `instance_type` must remain ARM64-compatible.

## Customer-controlled setup

Supply an existing public subnet/VPC with an internet gateway route and outbound
DNS/HTTPS access. Copy `terraform.tfvars.example` to private configuration; choose
an available bucket name, public hostname and ACME contact. Authenticate Terraform
through your usual AWS credential chain outside Terraform files. Use encrypted,
access-controlled remote state. Review changes under your own change process.
No credentials, OAuth secrets or enrollment bearer tokens belong in tfvars,
cloud-init, outputs or state. State still contains infrastructure metadata.
Repository validation never plans, applies, or contacts an AWS account.

After provisioning, create the output's **Cloudflare DNS-only / grey-cloud A
record** pointing the public hostname at the EIP. Keep the Cloudflare proxy OFF:
Teleport uses ALPN and mutual TLS on 443, which ordinary HTTP proxying breaks.
Do not publish an AAAA record unless IPv6 is separately configured. Built-in
Let's Encrypt uses TLS-ALPN-01 on 443. `enable_acme_http` optionally opens 80;
it is unnecessary for this ACME flow and does not create an HTTP listener.
Certificate issuance retries once DNS points at the instance; inspect the
Teleport journal via SSM if startup fails.

Cloud-init installs pinned Teleport CE **18.11.10** from `cdn.teleport.dev`, checks
its release SHA256 sidecar, and installs pinned AWS CLI **2.22.35** for archival.
The checksum sidecar detects corruption; trust still depends on the HTTPS
release origin. Review release updates and compatibility before changing pins;
keep agents and control plane on the same major, agents no newer than the server.
Ubuntu's Canonical image includes the SSM agent. Use Session Manager (operator
needs separate SSM session permissions), never open port 22 for recovery.

## Storage and recovery

SQLite cluster identity/state and searchable file audit events live under
`/var/lib/teleport` on EBS. Session recordings use S3 directly with `node-sync`.
S3 is private, versioned and AES256 encrypted, with all four public access blocks.
The instance has only bucket-specific S3 object/read/write/multipart permissions,
plus the AWS-managed SSM core policy (which supplies no general S3 access).
No bucket deletion or bucket administration is granted to the instance.

Teleport does **not** support S3 as a direct searchable audit-event backend.
`teleport-audit-archive.timer` copies local `*.log` events to `s3://BUCKET/audit/`
every minute; S3 versioning retains earlier copies of active files. This archive
is asynchronous: up to a minute or more of events can be lost if EBS fails, and
S3 audit copies are not queried by the Teleport UI. Monitor failed archive units
and bucket growth; provision retention/lifecycle separately after review. Session
recordings live under `sessions/`. Do not describe this design as HA or durable
synchronous audit-event storage. Use a supported external event backend if that
is required (outside this minimal module).

The root disk is retained on instance termination. Replacement creates a new
root disk and does not automatically restore cluster identity. Back up SQLite
consistently and protect EBS snapshots; stop Teleport for a filesystem backup.
Test restoring `/var/lib/teleport` before relying on this host. S3 alone cannot
restore the cluster CA. Retained disks and versioned buckets incur charges;
Terraform intentionally does not force-delete recordings. Protect state and
restrict SSM root sessions, since these can read Teleport CA material at runtime.

## GitHub SSO and Azure enrollment

Use SSM to run local `tctl` on the control-plane host. Create a narrowly scoped
Teleport role for approved Unix logins and node labels first. Copy
`examples/github-connector.yaml`, replace organization/team/client ID locally,
map to your reviewed role, and populate the OAuth client secret only on the
host in a root-readable temporary file. Create the GitHub OAuth app with callback
`https://teleport.example.com/v1/webapi/github/callback`, then use
`tctl create -f /secure/path/github.yaml` and remove the temporary file. The
connector secret is stored by Teleport in SQLite at runtime, never Terraform.
Set cluster authentication preference to GitHub (`tctl edit cluster_auth_preference`,
`spec.type: github`, `spec.connector_name: github`). Keep tested break-glass access
before changing SSO. Test `tsh login --proxy=teleport.example.com --auth=github`.

Copy `examples/azure-join-token.yaml` on the host and replace subscription/RG
with the exact customer's boundary, then `tctl create -f azure-join-token.yaml`.
The rule name is public; **it is not a bearer token**. The agent must prove its
Azure VM managed identity matches that allow rule. Avoid wildcard subscriptions
or resource groups. For a user-assigned identity, the rule resource group must
match the identity's resource group (this bootstrap creates it with the VM).
See [the Azure bootstrap walkthrough](../azure-byoc-bootstrap/README.md#teleport-azure-join).

## Offline checks

Install Terraform and `python-hcl2==7.3.1` in a venv, then run from repo root:

```sh
PYTHON=/path/to/venv/bin/python scripts/check-teleport-aws.sh
```

Checks run fmt, backend-disabled readonly-lock init, validate, parsed source
policy and negative mutation tests. Init downloads the locked provider without
AWS credentials. Policies are bounded source checks, not an assertion about
arbitrary Terraform state or external IAM/VPC policies. No live cloud, ACME,
SSO, SSM, archival or enrollment validation was performed.

Configuration references: [Teleport v18 config](https://goteleport.com/docs/reference/deployment/config/),
[storage backends](https://goteleport.com/docs/reference/deployment/backends/),
[Azure join](https://goteleport.com/docs/enroll-resources/agents/azure/).
