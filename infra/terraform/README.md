# layer Terraform

Terraform uses a partial S3 backend so each AWS account can supply its own state
bucket and lock table at init time. Do not commit account-specific backend
files.

## Fresh account backend

Create the backend resources in the target account:

```sh
make bootstrap
```

Then create `backend.hcl` from `backend.example.hcl` and set the account's
bucket name:

```hcl
bucket         = "hevlayer-123456789012-terraform-state"
key            = "layer/terraform.tfstate"
region         = "us-east-1"
dynamodb_table = "terraform-lock"
encrypt        = true
```

Initialize Terraform with the account backend:

```sh
terraform init -backend-config=backend.hcl
# or
make init TF_BACKEND_CONFIG=backend.hcl
```

## Node groups

With `bootstrap_cluster = true` Terraform manages two EKS node groups:

| Node group | Default | Label / taint `layer.hev.dev/node-role` |
|---|---|---|
| `system-*` | `system_node_instance_type` (`i4i.large`), local NVMe RAID0 at `/mnt/k8s-disks/0` | `system_node_role` (`system`; `nvme` on the aws cluster) |
| `system-small-*` | off; `enable_system_small_node_group = true` adds 1-2 on-demand `t3a.medium` (`system_small_*` variables) | `system_small_node_role` (`system`) |

The small pool exists so cluster add-ons (CoreDNS, Karpenter, the ALB
controller, the EBS/EFS CSI controllers) can leave the NVMe node. It is x86
today (`system_small_ami_type = "AL2023_x86_64_STANDARD"`); Graviton is a
values change to `AL2023_ARM_64_STANDARD` plus an arm64 instance type such as
`t4g.medium`. Turn it on only after the NVMe node group is relabelled away from
`system`: while both carry `system`, a hostPath pod pinned to `system` can
reschedule onto the small node and start with an empty directory.

Cluster add-ons already select `system`: Karpenter and the ALB controller
through `scripts/deploy-karpenter.sh` and `scripts/deploy-lb-controller.sh`,
the EBS and EFS CSI controllers through their add-on `configuration_values`,
and CoreDNS through `aws_eks_addon.coredns` (`coredns.tf`,
`manage_coredns_addon = true`). They follow `system` to the small pool with
no manifest change.

`prod.tfvars` holds the non-secret inputs for the `aws` cluster (EKS
`layer-prod`): `terraform plan -var-file=prod.tfvars`. Keep it in step with
the live cluster; the public CE mirror drops it.

## Cluster storage

The i4i system node's instance-store devices are combined as RAID0 by nodeadm
and mounted at `/mnt/k8s-disks/0`. The Layer Helm chart installs the default
`local-path` StorageClass and dynamically creates volumes beneath that mount.
`WaitForFirstConsumer` and the StorageClass topology constrain consumers to the
system node that owns the bytes.

This storage is fast but ephemeral: an i4i node replacement, Karpenter recycle,
or underlying instance failure permanently destroys its local volumes. Use it
only for caches, scratch data, externally backed-up metrics, and rebuildable
demo state. Keep durable/system-of-record data in S3 or another durable store.
The legacy `gp2` class is not supported on `layer-prod` because the cluster does
not install EBS CSI; `hev-shop-efs` is only for workloads that require shared
RWX storage.
