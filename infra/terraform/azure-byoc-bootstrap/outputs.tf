output "resource_group_name" {
  value = azurerm_resource_group.bootstrap.name
}
output "storage_account_name" {
  value = azurerm_storage_account.data.name
}
output "container_name" {
  value = azurerm_storage_container.data.name
}
output "jump_vm_id" {
  value = azurerm_linux_virtual_machine.jump.id
}
output "jump_private_ip" {
  value = azurerm_network_interface.jump.private_ip_address
}
output "jump_identity_client_id" {
  value = azurerm_user_assigned_identity.jump.client_id
}
output "next_step_helm_command" {
  description = "After customer configures AKS, workload identity, secrets, and customer-values.yaml; run from the repository root."
  value       = "helm upgrade --install layer infra/helm/layer/ --namespace layer --create-namespace -f infra/helm/layer/values-azure.yaml -f customer-values.yaml --set azure.storageAccountName=${azurerm_storage_account.data.name} --set objectStore.url=az://${azurerm_storage_container.data.name}"
}

output "nat_gateway_id" {
  description = "Reuse for Phase 2 AKS subnet egress in this VNet; avoid a second NAT Gateway."
  value       = azurerm_nat_gateway.ops.id
}
