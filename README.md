# Confluent Header-based Schema ID Demo

[![Confluent Cloud](https://img.shields.io/badge/Confluent%20Cloud-Enabled-blue)](https://confluent.cloud)
[![License](https://img.shields.io/badge/License-Apache%202.0-orange.svg)](https://opensource.org/licenses/Apache-2.0)

This repository demonstrates the **Header-based Schema ID** functionality in Confluent Schema Registry. It shows how to produce and consume messages where the Schema ID is stored in Kafka records **headers** instead of being embedded in the message **payload**.

---

## Table of Contents

- [Confluent Header-based Schema ID Demo](#confluent-header-based-schema-id-demo)
  - [Table of Contents](#table-of-contents)
  - [Overview](#overview)
  - [Why Header-based Schema ID](#why-header-based-schema-id)
  - [Prerequisites](#prerequisites)
  - [Getting Started](#getting-started)
    - [Provision Infrastructure](#provision-infrastructure)
    - [Export Credentials](#export-credentials)
  - [Case Greenfield: from schemaless to Schemas](#case-greenfield-from-schemaless-to-schemas)
    - [Scenario 1: Basic JSON (No Schema)](#scenario-1-basic-json-no-schema)
    - [Scenario 2: Producing with Header-based ID](#scenario-2-producing-with-header-based-id)
      - [Produce a bad event with Schema (and rules!!!)](#produce-a-bad-event-with-schema-and-rules)
      - [Produce a bad event without Schema](#produce-a-bad-event-without-schema)
      - [Consume the bad messages](#consume-the-bad-messages)
  - [Case Brownfield: topics with messages using different kinds of schema references](#case-brownfield-topics-with-messages-using-different-kinds-of-schema-references)
    - [Scenario 3. Produce Messages (Normal usage with `id` in payload)](#scenario-3-produce-messages-normal-usage-with-id-in-payload)
  - [Cleanup](#cleanup)

---

## Overview

Traditionally, Confluent serializers (Avro, JSON Schema, Protobuf) prepend a **5-byte wire format** to the payload:

1. Magic Byte (`0x00`) - 1 byte.
2. Schema ID - 4 bytes.

While effective, this makes the payload "impure" and requires consumers to be aware of Schema Registry to even begin parsing the data.

**The Solution:** Using `HeaderSchemaIdSerializer`, the Schema ID is moved to a Kafka header named `__value_schema_id`, leaving the payload as raw binary (e.g., pure JSON or Avro).

---

## Why Header-based Schema ID

1. This approach lets non-SR producers upgrade to write schema IDs in Kafka headers, while non-SR consumers continue reading records by ignoring these headers without breaking.
2. Payload Purity: Downstream consumers (like simple JSON parsers or legacy systems) can read the payload without stripping the magic byte.
3. Smarter Routing: Kafka Streams or other intermediaries can route messages based on Schema ID without deserializing the message body.

---

## Prerequisites

- Terraform (v1.0+)
- Docker (to run Confluent CLI tools)
- Confluent Cloud Account (ensure you have `OrganizationAdmin` or similar permissions to create environments).

---

## Getting Started

### Provision Infrastructure

First of all, create your `terraform.tfvars` file in the `env` folder:

```bash
cat > env/terraform.tfvars <<EOF
confluent_cloud_api_key    = "YOUR_CLOUD_KEY"
confluent_cloud_api_secret = "YOUR_CLOUD_SECRET"
use_prefix                 = "demo-header-id"
use_dedicated               = false # Set to true for Broker-side validation testing
EOF

terraform -chdir=env/ init
terraform -chdir=env/ apply
```

This creates:
- A Confluent Cloud environment and Standard Kafka cluster (AWS us-east-1)
- Schema Registry (auto-provisioned)
- A service account with EnvironmentAdmin role
- API keys for Kafka and Schema Registry
- Topics: `events-header-id`

### Export Credentials

After `terraform -chdir=env/ apply`, export the credentials into your shell:

```bash
eval "$(terraform -chdir=env/ output -raw kafka_sr_env_vars)"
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

---

## Case Greenfield: from schemaless to Schemas

### Scenario 1: Basic JSON (No Schema)

Without schema enforcement, the producer accepts any payload. It would even accept invalid data. Notice we use `kafka-console-producer` which knows nothing about Schema Registry.

First, publish the json:
```json
{
  "country": "australia",
  "sport": "rugby"
}
```

in the `events-header-id` topic:

```bash
echo '{"country": "australia", "sport": "rugby"}' | docker run -i --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer.config /tmp/client.properties
```

and we can consume it using the corresponding kafka-console-consumer:

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --from-beginning \
  --group "consumer-group-1" \
  --consumer.config /tmp/client.properties
```

(Press Ctrl+C to exit the consumer once the message has been consumed).

As we are not using a proper schema, what we are consuming is just a text string that happens to look like valid JSON.

### Scenario 2: Producing with Header-based ID

Now we want to transition from not using any schema, to using schemas for the messages in the same topic. For that, we will leverage the new functionality to produce messages with a reference to the corresponding schema in the message header. We will do that using the `HeaderSchemaIdSerializer`.

We publish these three new messages in the same `events-header-id` topic:

```json
{"country": "brazil", "sport": "football"}
{"country": "norway", "sport": "curling"}
{"country": "canada", "sport": "hockey"}
```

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

if you consume it configuring the Schema Registry and the header-based schema id:

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --group "consumer-group-1" \
  --consumer.config /tmp/client.properties \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property print.schema.ids=true \
  --property value.schema.id.source=header
```

You will see the messages are parsed and the Schema ID is printed.

But at the same time, an outdated consumer that has not yet been upgraded to use the header-based schema id, could still consume all the messages in the topic with no issue:

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --from-beginning \
  --group "consumer-group-2" \
  --consumer.config /tmp/client.properties
```

#### Produce a bad event with Schema (and rules!!!)

What happens if the producers generate a bad message?

In the case of a producer using schema validation, no matter if it is header-based schema id or the classical payload id, it will detect the invalid message because `sport` expects a `string`, not a number. Schema validation happens client-side before the message is sent.

In this case, however, as there is a rule included in the Data Contract specifying an "n/a" default value for empty sports, the corrected message will reach the broker.

We try to publish the following message:

```json
{"country": "suriname", "sport": ""}
```

and so we run:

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

#### Produce a bad event without Schema

However, if a producer is not using schemas, it accepts any payload, so it could publish a bad message that could potentially break the consumers (and break all the rest of the demo!)

If we tried to publish this message without schema validation with an empty sport using the command:

```bash
echo '{"country": "belize", "sport": ""}' | docker run -i --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer.config /tmp/client.properties
```

we could see (in the Confluent Cloud Console, for example) that the message would be successfully published with its empty sport property, but schema-based consumers would no longer be able to read the topic.

<details>
<summary><strong>Warning:</strong> For DEDICATED clusters only</summary>

> [!WARNING]
> For DEDICATED clusters you can enable broker side validation to avoid the problem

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

and publish the bad message:

```bash
echo '{"country": "belize", "sport": ""}' | docker run -i --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer.config /tmp/client.properties
```

> **Expected:** the message is not produced as the broker validates the schema

</details>

#### Consume the bad messages

So, if you consume from the topic you will see that the bad message with the empty sport property was corrected by the rules in the Data Contract and is now correct:

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --group "consumer-group-1" \
  --consumer.config /tmp/client.properties \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property print.schema.ids=true \
  --property composite.old.deserializer="org.apache.kafka.common.serialization.StringDeserializer" \
  --property composite.confluent.deserializer="io.confluent.kafka.serializers.json.KafkaJsonSchemaDeserializer"
```

Independently of how the schema is referenced, this highlights the importance of making good use of schemas both in the producer and consumer side. This will ensure the messages that are processed are all correct and will not break any of the systems in the processing flow.

Rules can help us adapt the most common problems to transform bad messages into processable ones.

## Case Brownfield: topics with messages using different kinds of schema references

### Scenario 3. Produce Messages (Normal usage with `id` in payload)

Now we simulate a scenario where a topic contains messages with both kinds of schema references: in the header and in the payload.

Produce two messages with `id` as part of the payload (normal usage):

```bash
echo '{"country": "spain", "sport": "tennis"}
{"country": "japan", "sport": "baseball"}' | docker run -i --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-producer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --producer.config /tmp/client.properties \
  --property "value.schema=$(cat schema.json)" \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET"
```

And now we can use the `DualSchemaIdDeserializer` and a new consumer group so offsets are isolated from previous steps. This deserializer first looks for the schema reference in the header; if not found, it looks in the payload; if not there either, it fails.

For that reason, we need to skip the first message (offset `0`) before consuming, because it was published without any kind of schema reference:

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-kafka:8.1.1 \
  kafka-consumer-groups \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --command-config /tmp/client.properties \
  --group "consumer-group-dual" \
  --topic "events-header-id" \
  --reset-offsets \
  --to-offset 1 \
  --execute
```

And now we can consume the messages in the topic referencing the `DualSchemaIdDeserializer`:

```bash
docker run --rm \
  -v "$(pwd)/client.properties:/tmp/client.properties:ro" \
  confluentinc/cp-schema-registry:8.1.1 \
  kafka-json-schema-console-consumer \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --topic events-header-id \
  --from-beginning \
  --group "consumer-group-dual" \
  --consumer.config /tmp/client.properties \
  --property schema.registry.url="$SR_URL" \
  --property basic.auth.credentials.source=USER_INFO \
  --property "schema.registry.basic.auth.user.info=$SR_API_KEY:$SR_API_SECRET" \
  --property print.schema.ids=true \
  --property value.schema.id.deserializer=io.confluent.kafka.serializers.schema.id.DualSchemaIdDeserializer
```

And we will see all the messages with a reference to their schema, using a GUID for the ones that had a header-based schema reference and using a number for those that had a payload-based reference.

---

## Cleanup

To avoid charges on Confluent Cloud, destroy the resources when finished:

```bash
unset KAFKA_API_KEY KAFKA_API_SECRET; terraform -chdir=env/ destroy -auto-approve
```
