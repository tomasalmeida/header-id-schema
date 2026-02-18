output "kafka_sr_env_vars" {
  description = "Export statements for Kafka and Schema Registry API keys"
  value = <<-EOT
export KAFKA_API_KEY=${confluent_api_key.api_key_sa_demo.id}
export KAFKA_API_SECRET=${nonsensitive(confluent_api_key.api_key_sa_demo.secret)}
export SR_API_KEY=${confluent_api_key.api_key_sa_sr_demo.id}
export SR_API_SECRET=${nonsensitive(confluent_api_key.api_key_sa_sr_demo.secret)}
export BOOTSTRAP_SERVER=${replace(confluent_kafka_cluster.cluster_kafka_demo.bootstrap_endpoint, "SASL_SSL://", "")}
export SR_URL=${data.confluent_schema_registry_cluster.sr_cluster.rest_endpoint}
EOT
  sensitive = false
}
