# Spring Boot Kafka Order Service

A hands-on project for learning **Apache Kafka** and event-driven architecture using **Java 21, Spring Boot, and Docker**.

The project simulates an order service that publishes order-created events to an Apache Kafka topic.

## Tech Stack

- Java 21
- Spring Boot 4
- Spring for Apache Kafka
- Spring Data JPA
- MySQL
- Apache Kafka
- Docker & Docker Compose
- Maven

## Project Architecture

```text
Client
  |
  v
Order REST API
  |
  v
Order Service
  |
  +------> MySQL Database
  |
  v
Kafka Producer
  |
  v
Kafka Broker
  |
  v
Topic: order-created
  |
  v
Kafka Consumer
```

## Current Features

- Create and retrieve orders through REST APIs.
- Persist orders using Spring Data JPA.
- Publish `OrderCreatedEvent` messages to Kafka.
- Automatically declare the `order-created` topic through Spring Kafka configuration.
- Run Apache Kafka locally using Docker Compose.
- Create and inspect Kafka topics using Kafka CLI.
- Send and consume messages using Kafka Console Producer and Consumer.
- Explore message keys and partition assignment.

## Kafka Configuration

The `order-created` topic is configured with:

| Property | Value |
|---|---|
| Topic | `order-created` |
| Partitions | 3 |
| Replication Factor | 1 |
| Broker | Local Docker container |

Messages with the same key are routed to the same partition under the default partitioning strategy, preserving their relative order within that partition.

## Getting Started

### Prerequisites

- Java 21
- Maven
- Docker Desktop
- MySQL Server

### 1. Clone the Repository

```bash
git clone https://github.com/aymanaljamal/spring-boot-kafka-order-service.git
cd spring-boot-kafka-order-service
```

### 2. Configure MySQL

Create a database:

```sql
CREATE DATABASE order_db;
```

Update your local database credentials in `application.yml`.

### 3. Start Kafka

From the project root:

```bash
docker compose -f infrastructure/docker-compose.yml up -d
```

Check the running container:

```bash
docker ps
```

### 4. Run the Spring Boot Application

```bash
mvn spring-boot:run
```

The application runs on:

```text
http://localhost:8080
```

## Kafka CLI Experiments

### List Topics

```bash
/opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server localhost:9092
```

### Describe Topic

```bash
/opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic order-created \
  --bootstrap-server localhost:9092
```

### Start a Consumer

```bash
/opt/kafka/bin/kafka-console-consumer.sh \
  --topic order-created \
  --bootstrap-server localhost:9092 \
  --from-beginning
```

### Start a Producer with Message Keys

```bash
/opt/kafka/bin/kafka-console-producer.sh \
  --topic order-created \
  --bootstrap-server localhost:9092 \
  --property parse.key=true \
  --property key.separator=:
```

Example messages:

```text
1:Order A
2:Order B
1:Order C
3:Order D
```

## Learning Roadmap

- [x] Kafka setup with Docker
- [x] Topic creation and inspection
- [x] Console Producer and Consumer
- [x] Message keys and partition basics
- [ ] Consumer Groups
- [ ] Offsets and consumer behavior
- [ ] Spring Kafka Consumer
- [ ] JSON serialization and deserialization
- [ ] Error handling and retries
- [ ] Dead Letter Topics (DLT)
- [ ] Manual acknowledgment
- [ ] Kafka transactions
- [ ] Idempotency
- [ ] Transactional Outbox Pattern
- [ ] Schema Registry and Avro
- [ ] Kafka Streams
- [ ] Monitoring and security

## Project Status

**In Progress**

This repository is an educational project. New Kafka concepts and practical implementations will be added progressively.

## Author

**Ayman Al-Jamal**

- GitHub: [@aymanaljamal](https://github.com/aymanaljamal)
- LinkedIn: [Ayman Al-Jamal](https://www.linkedin.com/in/ayman-jamal-0a8416332)
