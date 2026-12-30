# Spring Boot Kafka Order Service

A hands-on project for learning **Apache Kafka**, **Event-Driven Architecture**, and reliable event-driven communication using **Java 21, Spring Boot 4, MySQL, and Docker**.

This project simulates an order management service that persists orders in MySQL and publishes domain events to Apache Kafka using the **Transactional Outbox Pattern**.

It also demonstrates reliable message consumption through retry mechanisms, Dead Letter Topics (DLT), idempotent processing, and manual message replay.

## Tech Stack

- Java 21
- Spring Boot 4
- Spring for Apache Kafka
- Spring Data JPA
- MySQL 8
- Apache Kafka 4
- Docker & Docker Compose
- Maven
- Lombok
- Jackson

## Project Architecture

The application uses the **Transactional Outbox Pattern** to ensure that order creation and event persistence happen within the same database transaction.

### UML Sequence Diagram

The following diagram illustrates the complete event-processing lifecycle, including order creation, outbox publishing, Kafka consumption, retries, DLT handling, and manual message replay.

![Kafka Order Service UML Sequence Diagram](https://raw.githubusercontent.com/aymanaljamal/spring-boot-kafka-order-service/main/order-service/UML/jHhPRjj8yjs0_w7XUR4nZaQIRs4T32MHYJQovR6KVJ8meCcsnJL5QdZusCN--rQVhEwc53kBTO0uxAwhgwhhwlnULc5HrQjqTsTtftnAidLOX2jo7qPFZqLUP_4eJ_E2_1Bm7mmIquUmJgiWpwhhS4N9tfm-vfHyd-njW9AKka7.png)

## Current Features

### 1. Order Management

- Create orders through REST APIs.
- Retrieve and persist orders using Spring Data JPA.
- Store order information in MySQL.
- Automatically assign order status and creation timestamp.
- Generate an event whenever a new order is created.

### 2. Apache Kafka

- Configure Kafka using Spring for Apache Kafka.
- Automatically declare the `order-created` topic.
- Publish JSON event messages to Kafka.
- Use order IDs as Kafka message keys.
- Experiment with Kafka topics, partitions, and message ordering.
- Send and consume messages using Kafka CLI tools.
- Consume events using Spring Kafka listeners.

### 3. Transactional Outbox Pattern

- Persist order records and outbox events within a single database transaction.
- Store event payloads as JSON in the `outbox_events` table.
- Implement an independent scheduled Outbox Publisher.
- Claim pending events using database locking.
- Use `FOR UPDATE SKIP LOCKED` to support concurrent event claiming.
- Track event publishing status:
  - `PENDING`
  - `PROCESSING`
  - `PUBLISHED`
  - `FAILED`
- Implement retry handling with exponential backoff.
- Recover events with expired processing locks.
- Verify successful event delivery using Kafka Console Consumer.

### 4. Consumer Error Handling & Retries

- Handle message processing failures using Spring Kafka.
- Configure automatic retry with `DefaultErrorHandler`.
- Use `FixedBackOff` for retry attempts.
- Forward messages that exceed the retry limit to a Dead Letter Topic.
- Preserve original message metadata and exception information in Kafka headers.

### 5. Dead Letter Topic (DLT)

- Configure a Dead Letter Topic for failed messages.
- Automatically publish messages that cannot be processed to `order-created.DLT`.
- Implement a dedicated DLT Consumer.
- Inspect failed messages and their original Kafka metadata.
- Handle invalid JSON messages and deserialization failures.

### 6. Idempotent Message Processing

- Implement an idempotency mechanism using a `processed_events` database table.
- Track processed event IDs.
- Enforce event ID uniqueness using a database constraint.
- Prevent duplicate events from being processed more than once.
- Safely handle duplicate messages during retries and manual replay.

### 7. Manual DLT Message Replay

- Implement a REST API for manually replaying failed messages.
- Republish selected DLT messages to their original Kafka topic.
- Preserve the original event payload.
- Return replay information, including the destination topic, partition, and offset.
- Use idempotent processing to prevent duplicate business operations during replay.

## Kafka Configuration

The `order-created` topic is configured with:

| Property | Value |
|---|---|
| Topic | `order-created` |
| Partitions | 3 |
| Replication Factor | 1 |
| Broker | Local Docker container |

Messages with the same key are routed to the same partition under the default partitioning strategy, preserving their relative order within that partition.

The Dead Letter Topic is:

`order-created.DLT`

## Transactional Outbox Workflow

1. The client sends a request to create an order.
2. The application saves the order in MySQL.
3. The application creates an outbox event within the same transaction.
4. The Outbox Publisher periodically retrieves available events.
5. The event is claimed and marked as `PROCESSING`.
6. The publisher sends the event payload to Kafka.
7. After successful delivery, the event is marked as `PUBLISHED`.
8. If publishing fails, the event is scheduled for retry.
9. Expired processing locks are recovered to prevent events from remaining stuck.

### Outbox Event Lifecycle

```text
PENDING
   |
   v
PROCESSING
   |
   +------> PUBLISHED
   |
   +------> PENDING (Retry)
                  |
                  v
                FAILED
```

## Kafka Consumer Workflow

1. The Kafka Consumer receives an `OrderCreatedEvent`.
2. The application checks whether the event ID has already been processed.
3. If the event is new, the application processes it.
4. The event ID is recorded in the `processed_events` table.
5. If processing fails, Spring Kafka retries the message.
6. If all retry attempts fail, the message is forwarded to the DLT.
7. The DLT Consumer can inspect the failed message.
8. An authorized manual replay request can republish the message.
9. Idempotency prevents duplicate business processing.

### Message Processing Lifecycle

```text
       Kafka Message
             |
             v
      Idempotency Check
             |
       +-----+-----+
       |           |
   Duplicate      New Event
       |           |
       v           v
    Ignore      Process Event
                   |
             +-----+-----+
             |           |
         Success       Failure
             |           |
             v           v
         Completed      Retry
                         |
                   +-----+-----+
                   |           |
               Success     Retries Exhausted
                   |           |
                   v           v
               Completed      DLT
                               |
                               v
                         Manual Replay
                               |
                               v
                         Idempotency Check
```

## Getting Started

### Prerequisites

- Java 21
- Maven
- Docker Desktop
- MySQL Server 8

### 1. Clone the Repository

```bash
git clone https://github.com/aymanaljamal/spring-boot-kafka-order-service.git

cd spring-boot-kafka-order-service
```

### 2. Configure MySQL

Create the database:

```sql
CREATE DATABASE order_db;
```

Configure your local database credentials in `application.yml`.

**Important:** Do not commit real database credentials to GitHub.

### 3. Start Kafka

From the project root:

```bash
docker compose -f infrastructure/docker-compose.yml up -d
```

Check the running containers:

```bash
docker ps
```

### 4. Run the Spring Boot Application

Using Maven Wrapper:

```bash
./mvnw spring-boot:run
```

On Windows:

```powershell
.\mvnw.cmd spring-boot:run
```

The application runs at:

```text
http://localhost:8080
```

## REST API

### Create an Order

**Endpoint:**

```http
POST /api/orders
```

**Request Body:**

```json
{
  "customerName": "Ayman",
  "totalAmount": 250.00
}
```

The application creates an order and its corresponding outbox event within the same database transaction.

### Manual DLT Replay

The project also provides a REST API for manually replaying failed messages from the Dead Letter Topic.

See `DltReplayController` and `DltReplayService` for the replay endpoint and request structure.

## Kafka CLI Experiments

The following commands can be executed inside the Kafka Docker container.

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

## Testing & Experiments

The project includes practical experiments covering:

- Order creation and event persistence.
- Outbox event publishing.
- Kafka message consumption.
- Consumer retry behavior.
- Invalid JSON message handling.
- Dead Letter Topic publishing.
- DLT message inspection.
- Manual DLT message replay.
- Duplicate event detection through idempotency.

Example duplicate event handling:

```text
Duplicate event ignored: 2
```

This demonstrates that replaying an already processed event does not repeat its business processing.

**Note:** Idempotent consumption protects against duplicate business effects. It does not mean Kafka provides end-to-end exactly-once processing across the database and broker.

## Learning Roadmap

### Kafka Fundamentals

- [x] Kafka setup with Docker
- [x] Topic creation and inspection
- [x] Console Producer and Consumer
- [x] Message keys and partition basics
- [ ] Consumer Groups
- [ ] Offsets and consumer behavior

### Spring Kafka

- [x] Spring Kafka Producer
- [x] Spring Kafka Consumer
- [x] JSON event serialization
- [x] Consumer error handling and retries
- [x] Dead Letter Topics (DLT)
- [ ] Manual acknowledgment
- [ ] Kafka transactions

### Reliability & Event-Driven Architecture

- [x] Transactional Outbox Pattern
- [x] Outbox event locking and recovery
- [x] Outbox publishing retries
- [x] Idempotent message processing
- [x] Manual DLT message replay
- [ ] Schema Registry and Avro
- [ ] Kafka Streams
- [ ] Monitoring and security

## Project Status

**In Progress**

The project is being developed incrementally as a practical learning journey through Apache Kafka and event-driven microservices architecture.

The current implementation includes:

- Order REST API.
- Kafka Producer and Consumer.
- Transactional Outbox Pattern.
- Database-based event locking and recovery.
- Consumer retry and error handling.
- Dead Letter Topic (DLT).
- Idempotent event processing.
- Manual DLT message replay.

Future improvements will focus on advanced Kafka concepts, monitoring, security, and distributed system reliability.

## Author

**Ayman Al-Jamal**

- GitHub: [@aymanaljamal](https://github.com/aymanaljamal)
- LinkedIn: [Ayman Al-Jamal](https://www.linkedin.com/in/ayman-jamal-0a8416332)

---

*Built as a hands-on learning project to explore reliable event-driven systems with Spring Boot and Apache Kafka.*
