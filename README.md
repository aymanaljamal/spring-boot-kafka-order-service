# Spring Boot Kafka Order Service

A hands-on project for learning **Apache Kafka**, **Event-Driven Architecture**, and reliable event publishing using **Java 21, Spring Boot, MySQL, and Docker**.

The project simulates an order management service that persists orders in MySQL and publishes domain events to Apache Kafka using the **Transactional Outbox Pattern**.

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

The project uses the Transactional Outbox Pattern to ensure that order creation and event persistence happen within the same database transaction.

```text
                  Client
                    |
                    v
              Order REST API
                    |
                    v
               OrderService
                    |
                    v
             MySQL Transaction
                /       \
               v         v
          Orders     Outbox Events
                         |
                         v
                  Outbox Publisher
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

### Order Management

- Create orders through REST APIs.
- Retrieve and persist orders using Spring Data JPA.
- Store order information in MySQL.
- Automatically assign order status and creation timestamp.

### Apache Kafka

- Configure Kafka using Spring for Apache Kafka.
- Automatically declare the `order-created` topic.
- Publish JSON event messages to Kafka.
- Use order IDs as Kafka message keys.
- Experiment with Kafka topics, partitions, and message ordering.
- Send and consume messages using Kafka CLI tools.

### Transactional Outbox Pattern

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

## Kafka Configuration

The `order-created` topic is configured with:

| Property | Value |
|---|---|
| Topic | `order-created` |
| Partitions | 3 |
| Replication Factor | 1 |
| Broker | Local Docker container |

Messages with the same key are routed to the same partition under the default partitioning strategy, preserving their relative order within that partition.

## Transactional Outbox Workflow

1. The client sends a request to create an order.
2. The application saves the order in MySQL.
3. The application creates an outbox event in the same transaction.
4. The Outbox Publisher periodically retrieves available events.
5. The event is marked as `PROCESSING`.
6. The publisher sends the event payload to Kafka.
7. After successful delivery, the event is marked as `PUBLISHED`.
8. If publishing fails, the event is scheduled for retry.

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

Do not commit real database credentials to GitHub.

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

## Learning Roadmap

- [x] Kafka setup with Docker
- [x] Topic creation and inspection
- [x] Console Producer and Consumer
- [x] Message keys and partition basics
- [ ] Consumer Groups
- [ ] Offsets and consumer behavior
- [ ] Spring Kafka Consumer
- [x] JSON event serialization
- [ ] Error handling and retries for consumers
- [ ] Dead Letter Topics (DLT)
- [ ] Manual acknowledgment
- [ ] Kafka transactions
- [ ] Idempotency
- [x] Transactional Outbox Pattern
- [ ] Schema Registry and Avro
- [ ] Kafka Streams
- [ ] Monitoring and security

## Project Status

**In Progress**

The project is being developed incrementally as a practical learning journey through Apache Kafka and event-driven microservices architecture.

Current implementation includes a working Order Service, Kafka Producer, and Transactional Outbox Publisher.

## Author

**Ayman Al-Jamal**

- GitHub: [@aymanaljamal](https://github.com/aymanaljamal)
- LinkedIn: [Ayman Al-Jamal](https://www.linkedin.com/in/ayman-jamal-0a8416332)
