variable "name" {
  description = "Short resource prefix."
  type        = string
  default     = "layer-byoc"
  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,30}$", var.name))
    error_message = "Use 3–31 lowercase letters, digits and hyphens, starting with a letter."
  }
}
variable "location" {
  description = "Customer-selected Azure region."
  type        = string
  default     = "eastus2"
}
variable "storage_account_name" {
  description = "Globally unique customer storage name."
  type        = string
  validation {
    condition     = can(regex("^[a-z0-9]{3,24}$", var.storage_account_name))
    error_message = "Use 3–24 lowercase letters and digits."
  }
}
variable "container_name" {
  description = "Private data container."
  type        = string
  default     = "layer"
}
variable "ssh_public_key" {
  description = "Customer public SSH key; never a private key. Access is through the outbound overlay."
  type        = string
}
variable "vm_size" {
  description = "Small Ubuntu jump host size."
  type        = string
  default     = "Standard_B2ts_v2"
}
variable "access_bootstrap_url" {
  description = "Customer-owned HTTPS script with NO embedded credentials or signed query. Installs an outbound overlay and fetches enrollment credentials at runtime."
  type        = string
  validation {
    condition     = can(regex("^https://[A-Za-z0-9./_-]+$", var.access_bootstrap_url))
    error_message = "Provide a non-secret HTTPS URL without query, fragment or credentials."
  }
}
variable "access_bootstrap_sha256" {
  description = "Reviewed script SHA256; prevents mutable URL content from executing as root."
  type        = string
  validation {
    condition     = can(regex("^[a-f0-9]{64}$", var.access_bootstrap_sha256))
    error_message = "Provide a lowercase SHA256 digest."
  }
}
variable "cmek" {
  description = "Optional existing Key Vault key and dedicated encryption identity; customer grants this identity key unwrap/wrap/get first. Never use the jump identity."
  type = object({
    key_vault_key_id          = string
    user_assigned_identity_id = string
  })
  default = null
}
variable "tags" {
  description = "Customer resource tags."
  type        = map(string)
  default     = {}
}

variable "teleport_proxy" {
  description = "Non-secret public Teleport endpoint, pinned by customer; empty for other hooks."
  type        = string
  default     = ""
  validation {
    condition     = var.teleport_proxy == "" || can(regex("^[a-zA-Z0-9.-]+:443$", var.teleport_proxy))
    error_message = "Use hostname:443."
  }
}
variable "teleport_token_name" {
  description = "Non-secret Azure join rule name, never a static bearer token."
  type        = string
  default     = ""
  validation {
    condition     = var.teleport_token_name == "" || can(regex("^[a-zA-Z0-9_-]+$", var.teleport_token_name))
    error_message = "Use letters, digits, underscores and hyphens."
  }
}
