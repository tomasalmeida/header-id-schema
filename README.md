
# Header ID Schema

Demonstrates producing and consuming Avro messages on Confluent Cloud using the **Header-based Schema ID** strategy (`HeaderSchemaIdSerializer`), where the schema ID is stored in the Kafka record headers instead of embedded in the message payload (magic byte).

## Overview

By default, the Confluent Avro serializer prepends a magic byte (`0x00`) and 4-byte schema ID to every message payload. The `HeaderSchemaIdSerializer` moves the schema ID into a Kafka header (`__value_schema_id`), keeping the payload as pure Avro binary.

This project provisions the required Confluent Cloud infrastructure via Terraform and provides Docker-based commands to produce and consume messages.

## Prerequisites

- [Terraform](https://developer.hashicorp.com/terraform/install)
- [Docker](https://docs.docker.com/get-docker/)
- A Confluent Cloud account with a Cloud API key

## Getting Started

### 1. Provision the Infrastructure

Create a `terraform.tfvars` file in the `env` directory with your Confluent Cloud credentials:

```bash
cat > env/terraform.tfvars <<EOF
confluent_cloud_api_key    = "your-api-key"
confluent_cloud_api_secret = "your-api-secret"
use_prefix = "your-prefix"
EOF
```

If you want to the broker side validation protection, a dedicated cluster should be created. Creating a dedicated cluster takes more time, be aware.

```bash
cat >> env/terraform.tfvars <<EOF
use_dedicated = true
EOF
```

Create the environment

```bash
cd env
terraform init
terraform plan
terraform apply
```

This creates:
- A Confluent Cloud environment and Standard Kafka cluster (AWS us-east-1)
- Schema Registry (auto-provisioned)
- A service account with EnvironmentAdmin role
- API keys for Kafka and Schema Registry
- Topics: `events` and `events-header-id`

### 2. Export Credentials

After `terraform apply`, export the credentials into your shell:

```bash
eval "$(terraform output -raw kafka_sr_env_vars)"
```

This sets the following environment variables:

| Variable | Description |
|---|---|
| `KAFKA_API_KEY` | Kafka cluster API key |
| `KAFKA_API_SECRET` | Kafka cluster API secret |
| `SR_API_KEY` | Schema Registry API key |
| `SR_API_SECRET` | Schema Registry API secret |
| `BOOTSTRAP_SERVER` | Kafka bootstrap server |
| `SR_URL` | Schema Registry URL |

## Case Greenfield: from schemaless to Schemas

### 0. Produce & Consume Messages with no header

Without schema enforcement, the producer accepts any payload, including invalid data.

```bash
echo '{"country": "australia", "sport": "rugby"}' | docker run -i --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer.config /tmp/client.properties
```

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --from-beginning \
  --group "tomas-group" \
  --consumer.config /tmp/client.properties
```

### 1. Produce Messages (Header-based Schema ID)

```bash
echo '{"country": "brazil", "sport": "football"}
{"country": "norway", "sport": "curling"}
{"country": "canada", "sport": "hockey"}' | docker run -i --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer.config /tmp/client.properties \
  --property "value.schema=$(cat schema.json)" \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property value.schema.id.serializer=io.confluent.kafka.serializers.schema.id.HeaderSchemaIdSerializer
```

### 2. Consume Messages (Header-based Schema ID)

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --group "tomas-group" \
  --consumer.config /tmp/client.properties \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property print.schema.ids=true \
  --property value.schema.id.source=header
```

### 3. Consume Messages (Without Schema Registry)

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --from-beginning \
  --group "tomas-group2" \
  --consumer.config /tmp/client.properties
```

### 4. Produce a Bad Event (With Schema — rules to the rescue!!!)

The producer will reject the message because `sport` expects a `string`, not a number. Schema validation happens client-side before the message is sent.

```bash
echo '{"country": "suriname", "sport": ""}' | docker run -i --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer.config /tmp/client.properties \
  --property "value.schema=$(cat schema.json)" \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property value.schema.id.serializer=io.confluent.kafka.serializers.schema.id.HeaderSchemaIdSerializer
```

### 5. Produce a Bad Event (Without Schema)

For DEDICATED clusters you can enable broker side validation to avoid the problem

To enable broker-side schema validation, create the topic with `confluent.value.schema.validation=true`:

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-configs \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --alter \
  --topic events-header-id \
  --command-config /tmp/client.properties \
  --add-config confluent.value.schema.validation=true
```

Without schema enforcement, the producer accepts any payload, including invalid data.

```bash
echo '{"country": "belize", "sport": ""}' | docker run -i --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer.config /tmp/client.properties
```

> **Expected:** The message is produced successfully — no schema validation occurs.

### 6. Consume Again (With Schema)

After the bad event from step 7, consuming with schema deserialization will fail on the malformed message.

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --group "tomas-group" \
  --consumer.config /tmp/client.properties \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property print.schema.ids=true \
  --property composite.old.deserializer="org.apache.kafka.common.serialization.StringDeserializer" \
  --property composite.confluent.deserializer="io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer"
```

### 9. Consume Again (Without Schema)

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --group "tomas-group2" \
  --consumer.config /tmp/client.properties \
  --property print.headers=true
```

> **Expected:** All messages are displayed as raw text, including the bad event — no schema validation on the consumer side.

## Cleanup

```bash
cd env
terraform destroy
```