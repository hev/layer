# CoreDNS as a Terraform-managed EKS add-on, pinned to the `system` pool.
#
# Until now CoreDNS was the EKS default deployment with a hand-applied
# nodeSelector/toleration patch, so the placement lived only in the cluster.
# This puts it in code next to the EBS and EFS CSI add-ons. Once the NVMe node
# is relabelled `nvme`, `system` is only the small pool (node-groups.tf
# system_small) and CoreDNS lands there.
#
# Adopting the existing add-on: if `aws eks describe-addon --cluster-name
# <cluster> --addon-name coredns` already returns it, import it first:
#   terraform import -var-file=prod.tfvars 'aws_eks_addon.coredns[0]' <cluster>:coredns
# Otherwise the create adopts the self-managed deployment
# (resolve_conflicts_on_create = OVERWRITE).
resource "aws_eks_addon" "coredns" {
  count = var.bootstrap_cluster && var.manage_coredns_addon ? 1 : 0

  cluster_name                = aws_eks_cluster.main[0].name
  addon_name                  = "coredns"
  addon_version               = var.coredns_addon_version != "" ? var.coredns_addon_version : null
  resolve_conflicts_on_create = "OVERWRITE"
  resolve_conflicts_on_update = "OVERWRITE"
  # Removing this resource (or manage_coredns_addon = false) must never take
  # cluster DNS down with it: keep the CoreDNS objects on delete.
  preserve = true

  configuration_values = jsonencode({
    replicaCount = var.coredns_replicas
    nodeSelector = {
      "layer.hev.dev/node-role" = "system"
    }
    tolerations = [
      {
        key      = "CriticalAddonsOnly"
        operator = "Exists"
      },
      {
        key    = "node-role.kubernetes.io/control-plane"
        effect = "NoSchedule"
      },
      {
        key      = "layer.hev.dev/node-role"
        operator = "Equal"
        value    = "system"
        effect   = "NoSchedule"
      },
    ]
  })

  depends_on = [
    aws_eks_node_group.system,
  ]
}
