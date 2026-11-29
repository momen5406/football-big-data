Kafka & NiFi Pipeline — Our Contribution

Overview

Our part of the Football Big Data project focuses on setting up Kafka and building a data pipeline using Apache NiFi to receive football events, process them, validate their structure, and route them to the appropriate Kafka topics.

1. Environment Setup

We set up the environment using Docker:

- Apache Kafka "4.1.0"
- Apache NiFi "2.0.0"
- Docker Compose

Both Kafka and NiFi are running as Docker containers.

2. Kafka Setup

We created the following Kafka topic:

"football.raw.events"

This topic is used to receive incoming football events from the upstream data producer.

3. NiFi Pipeline

We built a NiFi flow with the following processors:

ConsumeKafka

- Consumes messages from "football.raw.events".
- Uses the Kafka connection service.
- Consumer Group ID: "football-nifi-consumer".

JoltTransformJSON

- Processes the incoming JSON.
- Removes the "comments" field from the event data.

ValidateRecord

- Validates the event structure using an Avro schema.
- Routes valid records to the success relationship.
- Routes invalid records to the invalid relationship.

PublishKafka — Valid Events

Publishes successfully validated events to:

"football.processed.events"

PublishKafka — Invalid Events

Routes invalid records to:

"football.invalid.events"

4. Data Schema

We configured a schema for football events containing fields such as:

- Fixture ID
- Event minute and extra minute
- Team IDs and names
- Home and away teams
- Event type and event details
- Player information
- Assist player information

The schema allows nullable fields where some event information may not be available.

5. Pipeline Flow

football.raw.events
        |
        v
    ConsumeKafka
        |
        v
 JoltTransformJSON
(Remove comments field)
        |
        v
    ValidateRecord
       /       \
    Valid     Invalid
      |          |
      v          v
football.     football.
processed.    invalid.
events        events

6. Files

The NiFi flow export is available in:

"NiFi_Flow_edit.json"

This file contains our configured flow and can be imported into NiFi to continue development.

7. Our Scope

Our contribution covers:

- Docker environment setup.
- Kafka setup and topic creation.
- NiFi configuration.
- Kafka-to-NiFi integration.
- JSON transformation.
- Event validation.
- Routing valid and invalid events to separate Kafka topics.

The next developer can continue from this pipeline by connecting the upstream data source/producer and testing the complete flow with real incoming football events.

Status: Pipeline setup and configuration completed; end-to-end integration and testing are still ongoing.