variable "installer_enable_network_policy" {
  description = "Manage the EKS VPC CNI with NetworkPolicy enforcement for dedicated Luxir installs."
  type        = bool
  default     = false
}

resource "aws_eks_addon" "installer_vpc_cni" {
  count = var.bootstrap_cluster && var.installer_enable_network_policy ? 1 : 0

  cluster_name                = aws_eks_cluster.main[0].name
  addon_name                  = "vpc-cni"
  resolve_conflicts_on_create = "OVERWRITE"
  resolve_conflicts_on_update = "OVERWRITE"
  configuration_values = jsonencode({
    enableNetworkPolicy = "true"
  })
}
