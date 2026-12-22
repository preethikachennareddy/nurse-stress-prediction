output "grafana_url" {
  description = "Public, read-only dashboards. Ready about 10 minutes after apply (image builds)."
  value       = "http://${aws_instance.demo.public_dns}:3000"
}

output "ssh" {
  description = "SSH with port forwards for the admin-only UIs (Flink 8081, Kafka UI 8080, Prometheus 9090, API 8000)."
  value       = "ssh -L 8081:localhost:8081 -L 8080:localhost:8080 -L 9090:localhost:9090 -L 8000:localhost:8000 ubuntu@${aws_instance.demo.public_dns}"
}

output "grafana_admin_password" {
  description = "terraform output -raw grafana_admin_password"
  value       = random_password.grafana_admin.result
  sensitive   = true
}

output "api_key_ops" {
  description = "Prediction API key for operators (X-API-Key): terraform output -raw api_key_ops"
  value       = random_password.api_key_ops.result
  sensitive   = true
}
