terraform {
  required_providers {
    confluent = {
      source  = "confluentinc/confluent"
      version = "2.58.0"
    }
  }
}
provider "confluent" {
  cloud_api_key    = var.confluent_cloud_api_key
  cloud_api_secret = var.confluent_cloud_api_secret
}

resource "confluent_environment" "env_demo" {
  display_name = "${var.use_prefix}-sr-header-env"

    stream_governance {
    package = "ADVANCED"
  }
}

resource "confluent_kafka_cluster" "cluster_kafka_demo" {
  display_name = "${var.use_prefix}-sr-header-cluster"
  availability = "SINGLE_ZONE"
  cloud        = "AWS"
  region       = "us-east-1"

  environment {
    id = confluent_environment.env_demo.id
  }

  // Standard when use_dedicated = false
  dynamic "standard" {
    for_each = var.use_dedicated ? [] : [1]
    content {}
  }

  // Dedicated when use_dedicated = true
  dynamic "dedicated" {
    for_each = var.use_dedicated ? [1] : []
    content {
      cku = 1
    }
  }
}

data "confluent_schema_registry_cluster" "sr_cluster" {
  environment {
    id = confluent_environment.env_demo.id
  }

  depends_on = [
    confluent_kafka_cluster.cluster_kafka_demo, 
    confluent_role_binding.rbac_sa_demo
  ]
}

resource "confluent_service_account" "sa_demo" {
  display_name = "${var.use_prefix}-demo-sa"
  description  = "Service account events"
}

resource "confluent_role_binding" "rbac_sa_demo" {
  depends_on = [ confluent_kafka_cluster.cluster_kafka_demo, confluent_service_account.sa_demo ]

  principal   = "User:${confluent_service_account.sa_demo.id}"
  role_name   = "EnvironmentAdmin"
  crn_pattern = confluent_environment.env_demo.resource_name
}

resource "confluent_api_key" "api_key_sa_demo" {
  display_name = "${var.use_prefix}-datagen-source-api-key"
  description  = "Kafka API Key that is owned by '${confluent_service_account.sa_demo.display_name}' service account"
  owner {
    id          = confluent_service_account.sa_demo.id
    api_version = confluent_service_account.sa_demo.api_version
    kind        = confluent_service_account.sa_demo.kind
  }

  managed_resource {
    id          = confluent_kafka_cluster.cluster_kafka_demo.id
    api_version = confluent_kafka_cluster.cluster_kafka_demo.api_version
    kind        = confluent_kafka_cluster.cluster_kafka_demo.kind

    environment {
      id = confluent_environment.env_demo.id
    }
  }

}

resource "confluent_api_key" "api_key_sa_sr_demo" {
  display_name = "${var.use_prefix}-schema-registry-api-key"
  description  = "Schema Registry API Key that is owned by '${confluent_service_account.sa_demo.display_name}' service account"
  
  owner {
    id          = confluent_service_account.sa_demo.id
    api_version = confluent_service_account.sa_demo.api_version
    kind        = confluent_service_account.sa_demo.kind
  }
  managed_resource {
    id          = data.confluent_schema_registry_cluster.sr_cluster.id
    api_version = data.confluent_schema_registry_cluster.sr_cluster.api_version
    kind        = data.confluent_schema_registry_cluster.sr_cluster.kind
    environment {
      id = confluent_environment.env_demo.id
    }
  }

}

resource "confluent_kafka_topic" "topic_events_header_id" {
  depends_on = [confluent_role_binding.rbac_sa_demo]

  kafka_cluster {
    id = confluent_kafka_cluster.cluster_kafka_demo.id
  }

  topic_name       = "events-header-id"
  partitions_count = 1

  rest_endpoint = confluent_kafka_cluster.cluster_kafka_demo.rest_endpoint
  credentials {
    key    = confluent_api_key.api_key_sa_demo.id
    secret = confluent_api_key.api_key_sa_demo.secret
  }
}

resource "local_file" "client_properties" {
  filename = "${path.module}/../client.properties"
  content  = <<-EOT
bootstrap.servers=${replace(confluent_kafka_cluster.cluster_kafka_demo.bootstrap_endpoint, "SASL_SSL://", "")}
security.protocol=SASL_SSL
sasl.mechanism=PLAIN
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='${confluent_api_key.api_key_sa_demo.id}' password='${confluent_api_key.api_key_sa_demo.secret}';
schema.registry.url=${data.confluent_schema_registry_cluster.sr_cluster.rest_endpoint}
schema.registry.basic.auth.credentials.source=USER_INFO
schema.registry.basic.auth.user.info=${confluent_api_key.api_key_sa_sr_demo.id}:${confluent_api_key.api_key_sa_sr_demo.secret}
EOT

  provisioner "local-exec" {
    command = "rm -f ${path.module}/../client.properties"
    when    = destroy
  }
}



resource "confluent_schema" "events_header_id_value" {
  schema_registry_cluster {
    id = data.confluent_schema_registry_cluster.sr_cluster.id
  }

  rest_endpoint = data.confluent_schema_registry_cluster.sr_cluster.rest_endpoint

  subject_name = "events-header-id-value"
  format       = "JSON"
  schema       = file("${path.module}/../schema.json")

  ruleset {
    domain_rules {
      name = "sport_default_value"
      kind = "TRANSFORM"
      mode = "WRITEREAD"
      type = "CEL_FIELD"
      expr = "name == \"sport\" && size(value) == 0 ? \"n/a\" : value"
    }
  }

  credentials {
    key    = confluent_api_key.api_key_sa_sr_demo.id
    secret = confluent_api_key.api_key_sa_sr_demo.secret
  }
}
