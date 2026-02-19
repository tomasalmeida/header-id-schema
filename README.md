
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

### 0. Produc & consumes Messages with no header

Without schema enforcement, the producer accepts any payload, including invalid data.

```bash
echo '{"country": "australia", "sport": "rugby"}' | docker run -i --rm confluentinc/cp-kafka:8.1.1 \
  kafka-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer-property security.protocol=SASL_SSL \
  --producer-property sasl.mechanism=PLAIN \
  --producer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';"
```

```bash
docker run --rm confluentinc/cp-kafka:8.1.1 \
  kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --from-beginning \
  --group "tomas-group" \
  --consumer-property security.protocol=SASL_SSL \
  --consumer-property sasl.mechanism=PLAIN \
  --consumer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';"
```

### 1. Produce Messages (Header-based Schema ID)

```bash
echo '{"country": "brazil", "sport": "football"}
{"country": "norway", "sport": "curling"}
{"country": "canada", "sport": "hockey"}' | docker run -i --rm confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer-property security.protocol=SASL_SSL \
  --producer-property sasl.mechanism=PLAIN \
  --producer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';" \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property "value.schema=$(cat schema.json)" \
  --property value.schema.id.serializer=io.confluent.kafka.serializers.schema.id.HeaderSchemaIdSerializer
```

### 2. Consume Messages (Header-based Schema ID)

```bash
docker run --rm confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --group "tomas-group" \
  --consumer-property security.protocol=SASL_SSL \
  --consumer-property sasl.mechanism=PLAIN \
  --consumer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';" \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property print.schema.ids=true \
  --property value.schema.id.source=header
```

### 3. Consume Messages (Without Schema Registry)

```bash
docker run --rm confluentinc/cp-kafka:8.1.1 \
  kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --from-beginning \
  --group "tomas-group2" \
  --consumer-property security.protocol=SASL_SSL \
  --consumer-property sasl.mechanism=PLAIN \
  --consumer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';"
```

### 4. Produce a Bad Event (With Schema — rules to the rescue!!!)

The producer will reject the message because `sport` expects a `string`, not a number. Schema validation happens client-side before the message is sent.

```bash
echo '{"country": "brazil", "sport": ""}' | docker run -i --rm confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer-property security.protocol=SASL_SSL \
  --producer-property sasl.mechanism=PLAIN \
  --producer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';" \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property "value.schema=$(cat schema.json)" \
  --property value.schema.id.serializer=io.confluent.kafka.serializers.schema.id.HeaderSchemaIdSerializer
```

> **Expected:** `SerializationException` — the message does not conform to the schema and will **not** be produced.

### 5. Produce a Bad Event (Without Schema — Accepted) - DO NOT DO IT!

Without schema enforcement, the producer accepts any payload, including invalid data.

```bash
echo '{"country": "brazil", "sport": ""}' | docker run -i --rm confluentinc/cp-kafka:8.1.1 \
  kafka-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer-property security.protocol=SASL_SSL \
  --producer-property sasl.mechanism=PLAIN \
  --producer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';"
```

> **Expected:** The message is produced successfully — no schema validation occurs.

### 6. Consume Again (With Schema)

After the bad event from step 7, consuming with schema deserialization will fail on the malformed message.

```bash
docker run --rm confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --group "tomas-group" \
  --consumer-property security.protocol=SASL_SSL \
  --consumer-property sasl.mechanism=PLAIN \
  --consumer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';" \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property print.schema.ids=true \
  --property composite.old.deserializer="org.apache.kafka.common.serialization.StringDeserializer" \
  --property composite.confluent.deserializer="io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer"
```

> **Expected:** Valid messages are deserialized correctly. The bad event (produced without schema in step 7) will cause a deserialization error since it has no schema ID header.

### 9. Consume Again (Without Schema)

```bash
docker run --rm confluentinc/cp-kafka:8.1.1 \
  kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --group "tomas-group2" \
  --consumer-property security.protocol=SASL_SSL \
  --consumer-property sasl.mechanism=PLAIN \
  --consumer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='$KAFKA_API_KEY' password='$KAFKA_API_SECRET';" \
  --property print.headers=true
```

> **Expected:** All messages are displayed as raw text, including the bad event — no schema validation on the consumer side.

## Cleanup

```bash
cd env
terraform destroy
```