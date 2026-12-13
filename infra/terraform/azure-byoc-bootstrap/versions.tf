terraform {
  required_version = ">= 1.9.0"
  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 5.14"
    }
  }
}

# Supply authentication/subscription through the customer's ARM_* environment.
provider "azurerm" {
  features {}
  storage_use_azuread = true
}
