variable "enable_kit_sandbox" {
  description = "Provision optional snapshot storage and IRSA for the disabled-by-default sandbox runner"
  type        = bool
  default     = false
}

resource "aws_s3_bucket" "kit_sandbox" {
  count  = var.enable_kit_sandbox ? 1 : 0
  bucket = lower("${var.cluster_name}-kit-snapshots-${data.aws_caller_identity.current.account_id}-${var.region}")
}

resource "aws_s3_bucket_public_access_block" "kit_sandbox" {
  count                   = var.enable_kit_sandbox ? 1 : 0
  bucket                  = aws_s3_bucket.kit_sandbox[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_ownership_controls" "kit_sandbox" {
  count  = var.enable_kit_sandbox ? 1 : 0
  bucket = aws_s3_bucket.kit_sandbox[0].id
  rule {
    object_ownership = "BucketOwnerEnforced"
  }
}

resource "aws_s3_bucket_server_side_encryption_configuration" "kit_sandbox" {
  count  = var.enable_kit_sandbox ? 1 : 0
  bucket = aws_s3_bucket.kit_sandbox[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_bucket_policy" "kit_sandbox" {
  count  = var.enable_kit_sandbox ? 1 : 0
  bucket = aws_s3_bucket.kit_sandbox[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "DenyInsecureTransport"
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.kit_sandbox[0].arn, "${aws_s3_bucket.kit_sandbox[0].arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}

resource "aws_iam_role" "kit_sandbox" {
  count = var.enable_kit_sandbox ? 1 : 0
  name  = "${var.cluster_name}-kit-sandbox-runner"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Federated = local.oidc_provider_arn }
      Action    = "sts:AssumeRoleWithWebIdentity"
      Condition = { StringEquals = {
        "${local.oidc_provider}:aud" = "sts.amazonaws.com"
        "${local.oidc_provider}:sub" = "system:serviceaccount:kit-sandbox:kit-sandbox-runner"
      } }
    }]
  })
}

resource "aws_iam_role_policy" "kit_sandbox" {
  count = var.enable_kit_sandbox ? 1 : 0
  role  = aws_iam_role.kit_sandbox[0].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["s3:ListBucket", "s3:GetBucketLocation", "s3:ListBucketMultipartUploads"]
        Resource = aws_s3_bucket.kit_sandbox[0].arn
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
        Resource = "${aws_s3_bucket.kit_sandbox[0].arn}/*"
      }
    ]
  })
}

output "kit_sandbox_bucket" {
  value = try(aws_s3_bucket.kit_sandbox[0].id, null)
}

output "kit_sandbox_role_arn" {
  value = try(aws_iam_role.kit_sandbox[0].arn, null)
}
