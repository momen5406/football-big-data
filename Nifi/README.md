# Kafka & NiFi Pipeline

## Overview

This part of the Football Big Data project focuses on building a Kafka-to-NiFi data pipeline using Apache Kafka and Apache NiFi.

The pipeline receives historical football events from a Python producer through Kafka, extracts and checks event attributes, transforms the JSON records, validates their structure, and publishes the results to separate Kafka topics.

The architecture follows a **Historical Data + Replay** approach, where previously collected football events are replayed gradually to simulate event streaming.

## 1. Environment Setup

The environment is deployed using Docker Compose.

| Component | Version |
|---|---|
| Apache Kafka | 4.1.0 |
| Apache NiFi | 2.0.0 |
| Docker | Docker Desktop |
| Deployment | Docker Compose |

Both Kafka and NiFi run as Docker containers.

### Kafka Connection

NiFi connects to Kafka through a Kafka connection service:

- Controller Service: `Kafka3ConnectionService`
- Bootstrap Servers: `kafka:29092`
- Security Protocol: `PLAINTEXT`

The internal Docker hostname `kafka:29092` is used for communication between the containers.

## 2. Kafka Topics

The pipeline uses three Kafka topics:

| Topic | Purpose |
|---|---|
| `football.raw.events` | Receives original football events from the Python producer |
| `football.processed.events` | Stores successfully processed and validated events |
| `football.invalid.events` | Stores events rejected during routing, processing, or validation |

Each incoming Kafka message contains one JSON object representing a single football event.

The Kafka message key is the `fixture_id`.

## 3. NiFi Controller Services

The following Controller Services are configured in NiFi:

### Kafka3ConnectionService

Manages the connection between NiFi and the Kafka broker.

### FootballJsonReader

- Controller Service Type: `JsonTreeReader`
- Schema Access Strategy: `Use 'Schema Text' Property`
- Reads incoming football event JSON messages using the configured Avro-compatible schema.

### FootballJsonWriter

- Controller Service Type: `JsonRecordSetWriter`
- Output Grouping: `One Line Per Object`
- Schema Access Strategy: `Inherit Record Schema`
- Schema Write Strategy: `Do Not Write Schema`

The writer outputs each event as an individual JSON object.

## 4. NiFi Pipeline Processors

The NiFi flow consists of the following processors:

### 4.1 ConsumeKafka

- Consumes messages from `football.raw.events`.
- Uses `Kafka3ConnectionService`.
- Consumer Group ID: `football-nifi-consumer`.
- Topic Format: `names`.
- Auto Offset Reset: `earliest`.
- Processing Strategy: `FLOW_FILE`.

Each consumed Kafka message is converted into a FlowFile for downstream processing.

### 4.2 EvaluateJsonPath

Extracts the `event_minute` field from the incoming JSON message and stores it as a FlowFile attribute.

- Destination: `flowfile-attribute`
- JSONPath: `$.event_minute`
- Attribute: `event_minute`

This attribute is used by the next processor to identify records with a missing event minute.

### 4.3 RouteOnAttribute

Checks whether the `event_minute` attribute is empty.

- Dynamic Property: `missing_minute`
- Expression: `${event_minute:isEmpty()}`

Routing:
- `missing_minute`: Sends records with a missing event minute to the invalid topic.
- Unmatched: Sends records with a valid event minute to `UpdateRecord`.

### 4.4 UpdateRecord

Applies transformations to the football event records using `FootballJsonReader` and `FootballJsonWriter`.

The transformations include:

- Replacing null `extra_minute` values with `0`.
- Deriving the match half (`First Half` or `Second Half`) from `event_minute`.
- Normalizing `event_type` values, including converting `subst` to `SUBSTITUTION`.
- Replacing missing or empty `player_name` values with `Unknown`.

The original raw messages remain available in `football.raw.events`.

### 4.5 ValidateRecord

Validates the transformed records against the configured record schema.

- Record Reader: `FootballJsonReader`
- Record Writer: `FootballJsonWriter`
- Schema Access Strategy: `Use Reader's Schema`
- Allow Extra Fields: `false`
- Strict Type Checking: `true`

Routing:
- `valid`: Sends records that pass validation to `football.processed.events`.
- `invalid`: Sends records that fail validation to `football.invalid.events`.
- `failure`: Routes processing failures to the invalid-events handling path.

### 4.6 PublishKafka — Valid Events

Publishes successfully validated events to:

`football.processed.events`

Uses `Kafka3ConnectionService` and publishes the FlowFile content as the Kafka message value.

### 4.7 PublishKafka — Invalid Events

Publishes rejected or invalid events to:

`football.invalid.events`

This topic provides a separate destination for records that cannot continue through the successful processing path.

## 5. Pipeline Architecture

```text
              football.raw.events
                       |
                       v
                  ConsumeKafka
                       |
                       v
                EvaluateJsonPath
                       |
                       v
                RouteOnAttribute
                  /          \
       Missing Minute       Unmatched
             |                  |
             v                  v
       PublishKafka          UpdateRecord
       (Invalid)                 |
                                v
                         ValidateRecord
                           /        \
                        Valid      Invalid
                          |           |
                          v           v
                    PublishKafka  PublishKafka
                     (Valid)       (Invalid)
                          |           |
                          v           v
                  football.       football.
                  processed.      invalid.
                  events          events
```

The `failure` relationships of processing components should also be connected to the invalid-events handling path, where applicable.

## 6. Data Schema

The raw Kafka event schema contains 17 fields:

- `fixture_id`
- `event_minute`
- `extra_minute`
- `team_id`
- `team_name`
- `home_team_id`
- `home_team_name`
- `away_team_id`
- `away_team_name`
- `team_side`
- `event_type`
- `event_detail`
- `player_id`
- `player_name`
- `assist_player_id`
- `assist_player_name`
- `comments`

Some fields are nullable because the API does not provide all player, assist, additional-time, or comment information for every event.

The `half` field is derived during NiFi processing and is not part of the original raw event structure.

For the complete field definitions and nullability rules, see `schema.md`.

## 7. Flow Export

The NiFi flow configuration is exported as:

`NiFi_Flow_last.json`

The exported file contains the configured processors, connections, and Controller Service definitions.

To continue development:

1. Open the NiFi interface.
2. Import the exported flow into the appropriate Process Group.
3. Verify the Controller Service configurations.
4. Enable the required Controller Services.
5. Check processor relationships and connections before starting the flow.

Note: Controller Service identifiers and environment-specific configurations may need verification after importing the flow.

## 8. Testing and Verification

The pipeline is designed to be tested using the Python Kafka producer.

The producer reads historical events from:

`data/football_events.json`

It publishes one event per Kafka message to:

`football.raw.events`

The pipeline can be tested by:

1. Starting Kafka and NiFi containers.
2. Enabling the required Controller Services.
3. Starting the NiFi processors.
4. Running the Python producer.
5. Monitoring FlowFiles and processor relationships in NiFi.
6. Verifying the output messages in `football.processed.events` and `football.invalid.events`.

The initial test should use a small number of events before replaying the complete dataset.

## 9. Contribution Scope

Our contribution covers:

- Docker-based environment setup.
- Apache Kafka configuration.
- Kafka topic integration.
- Apache NiFi flow design and configuration.
- Kafka-to-NiFi integration.
- JSON attribute extraction and routing.
- Record transformation using `UpdateRecord`.
- Record validation using `ValidateRecord`.
- Publishing processed and invalid events to separate Kafka topics.
- Documentation of the raw event schema and pipeline configuration.

## 10. Current Status

**Status: Pipeline configuration completed; end-to-end integration and testing are ongoing.**

The Kafka and NiFi environment has been configured, and the processing flow has been designed.

The remaining work includes completing the final processor relationship configuration, running end-to-end tests with the Python producer, and verifying the output messages in both destination topics.

