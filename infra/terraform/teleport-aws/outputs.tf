output "public_ip" { value = aws_eip.teleport.public_ip }
output "instance_id" { value = aws_instance.teleport.id }
output "recordings_bucket_name" { value = aws_s3_bucket.recordings.id }
output "next_step_dns" { value = "Create a Cloudflare DNS-only (grey-cloud) A record ${var.public_hostname} -> ${aws_eip.teleport.public_ip}; proxy OFF for ALPN/mTLS." }
