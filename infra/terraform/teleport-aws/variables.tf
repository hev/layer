variable "region" {
  description = "AWS region."
  type        = string
  default     = "us-east-1"
}
variable "name" {
  description = "Resource prefix."
  type        = string
  default     = "teleport"
}
variable "public_hostname" {
  description = "Public DNS-only hostname."
  type        = string
  default     = "teleport.example.com"
  validation {
    condition     = can(regex("^[a-zA-Z0-9][a-zA-Z0-9.-]+[a-zA-Z0-9]$", var.public_hostname))
    error_message = "Use a DNS hostname without protocol, port or YAML metacharacters."
  }
}
variable "acme_email" {
  description = "Public ACME contact email."
  type        = string
  validation {
    condition     = can(regex("^[a-zA-Z0-9._+%-]+@[a-zA-Z0-9.-]+$", var.acme_email))
    error_message = "Use a plain email address without YAML metacharacters."
  }
}
variable "vpc_id" {
  description = "Existing VPC ID."
  type        = string
}
variable "subnet_id" {
  description = "Public subnet with internet gateway route."
  type        = string
}
variable "instance_type" {
  description = "ARM64 instance type matching the AMI."
  type        = string
  default     = "t4g.small"
}
variable "recordings_bucket_name" {
  description = "Globally unique private bucket name."
  type        = string
}
variable "enable_acme_http" {
  description = "Optional HTTP ingress; built-in ACME uses TLS-ALPN on 443 and does not require it."
  type        = bool
  default     = false
}
