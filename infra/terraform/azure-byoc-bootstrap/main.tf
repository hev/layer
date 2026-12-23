resource "azurerm_resource_group" "bootstrap" {
  name     = var.name
  location = var.location
  tags     = var.tags
}
resource "azurerm_virtual_network" "ops" {
  name                = "${var.name}-ops"
  resource_group_name = azurerm_resource_group.bootstrap.name
  location            = var.location
  address_space       = ["10.80.0.0/16"]
}
resource "azurerm_subnet" "ops" {
  name                            = "ops"
  resource_group_name             = azurerm_resource_group.bootstrap.name
  virtual_network_name            = azurerm_virtual_network.ops.name
  address_prefixes                = ["10.80.0.0/24"]
  default_outbound_access_enabled = false
}
resource "azurerm_network_security_group" "ops" {
  name                = "${var.name}-ops"
  resource_group_name = azurerm_resource_group.bootstrap.name
  location            = var.location
  security_rule {
    name                       = "deny-all-inbound"
    priority                   = 100
    direction                  = "Inbound"
    access                     = "Deny"
    protocol                   = "*"
    source_port_range          = "*"
    destination_port_range     = "*"
    source_address_prefix      = "*"
    destination_address_prefix = "*"
  }
}
resource "azurerm_subnet_network_security_group_association" "ops" {
  subnet_id                 = azurerm_subnet.ops.id
  network_security_group_id = azurerm_network_security_group.ops.id
}
# This public address is SNAT-only; it is never attached to the jump NIC.
resource "azurerm_public_ip" "egress" {
  name                = "${var.name}-egress"
  resource_group_name = azurerm_resource_group.bootstrap.name
  location            = var.location
  allocation_method   = "Static"
  sku                 = "Standard"
}
resource "azurerm_nat_gateway" "ops" {
  name                = "${var.name}-egress"
  resource_group_name = azurerm_resource_group.bootstrap.name
  location            = var.location
  sku_name            = "Standard"
}
resource "azurerm_nat_gateway_public_ip_association" "ops" {
  nat_gateway_id       = azurerm_nat_gateway.ops.id
  public_ip_address_id = azurerm_public_ip.egress.id
}
resource "azurerm_subnet_nat_gateway_association" "ops" {
  subnet_id      = azurerm_subnet.ops.id
  nat_gateway_id = azurerm_nat_gateway.ops.id
}
resource "azurerm_storage_account" "data" {
  name                            = var.storage_account_name
  resource_group_name             = azurerm_resource_group.bootstrap.name
  location                        = var.location
  account_tier                    = "Standard"
  account_replication_type        = "LRS"
  https_traffic_only_enabled      = true
  min_tls_version                 = "TLS1_2"
  allow_nested_items_to_be_public = false
  shared_access_key_enabled       = false
  default_to_oauth_authentication = true
  dynamic "identity" {
    for_each = var.cmek == null ? [] : [var.cmek]
    content {
      type         = "UserAssigned"
      identity_ids = [identity.value.user_assigned_identity_id]
    }
  }
  dynamic "customer_managed_key" {
    for_each = var.cmek == null ? [] : [var.cmek]
    content {
      key_vault_key_id          = customer_managed_key.value.key_vault_key_id
      user_assigned_identity_id = customer_managed_key.value.user_assigned_identity_id
    }
  }
  lifecycle {
    precondition {
      condition     = var.cmek == null ? true : var.cmek.user_assigned_identity_id != azurerm_user_assigned_identity.jump.id
      error_message = "The storage encryption identity must be separate from the jump identity."
    }
  }
  tags = var.tags
}
resource "azurerm_storage_container" "data" {
  name                  = var.container_name
  storage_account_id    = azurerm_storage_account.data.id
  container_access_type = "private"
}
resource "azurerm_user_assigned_identity" "jump" {
  name                = "${var.name}-ops"
  resource_group_name = azurerm_resource_group.bootstrap.name
  location            = var.location
}
# No wildcard provider actions, storage actions, IAM grants or data actions.
resource "azurerm_role_definition" "ops" {
  name  = "${var.name}-cluster-ops"
  scope = azurerm_resource_group.bootstrap.id
  permissions {
    actions = [
      "Microsoft.Resources/subscriptions/resourceGroups/read",
      "Microsoft.ContainerService/managedClusters/read",
      "Microsoft.ContainerService/managedClusters/write",
      "Microsoft.ContainerService/managedClusters/delete",
      "Microsoft.ContainerService/managedClusters/agentPools/read",
      "Microsoft.ContainerService/managedClusters/agentPools/write",
      "Microsoft.ContainerService/managedClusters/agentPools/delete",
      "Microsoft.ContainerService/managedClusters/listClusterUserCredential/action",
      "Microsoft.Network/virtualNetworks/read",
      "Microsoft.Network/virtualNetworks/subnets/read",
      "Microsoft.Network/virtualNetworks/subnets/join/action",
      "Microsoft.ManagedIdentity/userAssignedIdentities/read"
    ]
    not_actions  = ["Microsoft.Storage/storageAccounts/listKeys/action"]
    data_actions = []
  }
  assignable_scopes = [azurerm_resource_group.bootstrap.id]
}
resource "azurerm_role_assignment" "ops" {
  scope              = azurerm_resource_group.bootstrap.id
  role_definition_id = azurerm_role_definition.ops.role_definition_resource_id
  principal_id       = azurerm_user_assigned_identity.jump.principal_id
}
resource "azurerm_network_interface" "jump" {
  name                = "${var.name}-ops"
  resource_group_name = azurerm_resource_group.bootstrap.name
  location            = var.location
  ip_configuration {
    name                          = "private"
    subnet_id                     = azurerm_subnet.ops.id
    private_ip_address_allocation = "Dynamic"
  }
}
resource "azurerm_linux_virtual_machine" "jump" {
  name                            = "${var.name}-ops"
  resource_group_name             = azurerm_resource_group.bootstrap.name
  location                        = var.location
  size                            = var.vm_size
  admin_username                  = "layerops"
  disable_password_authentication = true
  network_interface_ids           = [azurerm_network_interface.jump.id]
  admin_ssh_key {
    username   = "layerops"
    public_key = var.ssh_public_key
  }
  identity {
    type         = "UserAssigned"
    identity_ids = [azurerm_user_assigned_identity.jump.id]
  }
  os_disk {
    caching              = "ReadWrite"
    storage_account_type = "Standard_LRS"
  }
  source_image_reference {
    publisher = "Canonical"
    offer     = "ubuntu-24_04-lts"
    sku       = "server"
    version   = "latest"
  }
  custom_data = base64encode(templatefile("${path.module}/cloud-init.yaml.tftpl", {
    teleport_proxy      = var.teleport_proxy
    teleport_token_name = var.teleport_token_name
    teleport_client_id  = azurerm_user_assigned_identity.jump.client_id
    access_url          = var.access_bootstrap_url
    access_sha256       = var.access_bootstrap_sha256
  }))
  depends_on = [
    azurerm_subnet_network_security_group_association.ops,
    azurerm_subnet_nat_gateway_association.ops,
    azurerm_nat_gateway_public_ip_association.ops,
    azurerm_role_assignment.ops
  ]
}
