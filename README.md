<div align="center">

# 📦 Spring Boot Kafka Order Service

**Reliable event-driven communication with the Transactional Outbox Pattern, retries, DLT, idempotency and manual replay.**

![Java](https://img.shields.io/badge/Java-21-ED8B00?style=for-the-badge&logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-4-6DB33F?style=for-the-badge&logo=springboot&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache_Kafka-4-231F20?style=for-the-badge&logo=apachekafka&logoColor=white)
![MySQL](https://img.shields.io/badge/MySQL-8-4479A1?style=for-the-badge&logo=mysql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white)

![Status](https://img.shields.io/badge/status-in_progress-yellow?style=flat-square)

[Overview](#-overview) •
[Architecture](#-architecture) •
[Features](#-features) •
[Workflows](#-workflows) •
[Getting Started](#-getting-started) •
[API](#-rest-api) •
[Roadmap](#-learning-roadmap)

</div>

---

## 🎯 Overview

This project simulates an **order management service** that persists orders in MySQL and publishes domain events to Apache Kafka using the **Transactional Outbox Pattern**.

It is also a hands-on learning journey through Kafka fundamentals: partitions, message keys, consumer groups, offset management and distributed event-driven systems.

| 🛡️ Reliable Publishing | 🔁 Fault Tolerance | 🧩 Safe Reprocessing |
|:---:|:---:|:---:|
| Transactional Outbox | Retries + Dead Letter Topic | Idempotency + Manual Replay |

---

## 🧰 Tech Stack

| Layer | Technologies |
|---|---|
| **Language & Framework** | Java 21, Spring Boot 4 |
| **Messaging** | Apache Kafka 4, Spring for Apache Kafka |
| **Persistence** | MySQL 8, Spring Data JPA |
| **Infrastructure** | Docker, Docker Compose |
| **Tooling** | Maven, Lombok, Jackson |

---

## 📐 Architecture

Order creation and event persistence happen within **the same database transaction**.

### End-to-End Sequence

Order creation, outbox publishing, consumption, retries, DLT handling and manual replay.

![Kafka Order Service UML Sequence Diagram](https://raw.githubusercontent.com/aymanaljamal/spring-boot-kafka-order-service/main/order-service/UML/jHhPRjj8yjs0_w7XUR4nZaQIRs4T32MHYJQovR6KVJ8meCcsnJL5QdZusCN--rQVhEwc53kBTO0uxAwhgwhhwlnULc5HrQjqTsTtftnAidLOX2jo7qPFZqLUP_4eJ_E2_1Bm7mmIquUmJgiWpwhhS4N9tfm-vfHyd-njW9AKka7.png)

### Multiple Consumer Groups

![Kafka Multiple Consumer Groups UML Diagram](https://raw.githubusercontent.com/aymanaljamal/spring-boot-kafka-order-service/main/order-service/UML/XLNHRjem57ttLronru4QfqWR4bLJ1DCqbIAnnxwuYG6hmSviXwxx-bt7Jg31Ilj2oJdtt7FClJ6vDvPfMnzBOeKjEVnYkrS6OtYiIoigVB1GqjH7hk67LdLb266rLR8-ld1D3gBWi5FAlgY_nBmAMJ7DZc3udvhBd3zoOzYUPwN.png)

- One topic can serve multiple consumer groups, and each consumes it independently.
- Each group maintains its own committed offsets.
- Consumers within the same group share partitions.
- Ordering is guaranteed within a partition, not across the whole topic.

> [!NOTE]
> This diagram is conceptual. The additional consumer groups are not necessarily separate running microservices in the current application.

---

## ✨ Features

### 🛒 Order Management
- Create orders through a REST API.
- Persist and retrieve orders with Spring Data JPA and MySQL.
- Assign order status and creation timestamp automatically.
- Generate an event for every new order.

### 📨 Apache Kafka
- Spring Kafka configuration with automatic declaration of the `order-created` topic.
- JSON events published with the **order ID as the message key**.
- Events consumed with Spring Kafka listeners.
- Experiments with topics, partitions and keys through the Kafka CLI.

### 📤 Transactional Outbox
- Order and outbox event saved in a single transaction, with JSON payloads in `outbox_events`.
- Independent scheduled publisher.
- Concurrent event claiming with `FOR UPDATE SKIP LOCKED`.
- Status tracking: `PENDING` → `PROCESSING` → `PUBLISHED` / `FAILED`.
- Retries with exponential backoff and recovery of expired processing locks.
- Delivery verified with the Kafka Console Consumer.

### 🔁 Error Handling & Dead Letter Topic
- Automatic retries using `DefaultErrorHandler` and `FixedBackOff`.
- Exhausted messages forwarded to `order-created.DLT`.
- Original metadata and exception details preserved in Kafka headers.
- Dedicated DLT consumer for inspection.
- Handles invalid JSON and deserialization failures.

### 🔐 Idempotent Processing
- Processed event IDs tracked in the `processed_events` table.
- Uniqueness enforced by a database constraint.
- Duplicates from retries or replay do not repeat business processing.

### ⏪ Manual DLT Replay
- REST API to republish selected DLT messages to their original topic.
- Original payload preserved.
- Returns the destination topic, partition and offset.

---

## 🔄 Workflows

### Transactional Outbox

1. The client sends a request to create an order.
2. The order and its outbox event are saved in one transaction.
3. The publisher periodically claims available events and marks them `PROCESSING`.
4. The payload is sent to Kafka.
5. On success the event becomes `PUBLISHED`; on failure it is scheduled for retry.

```mermaid
stateDiagram-v2
    [*] --> PENDING
    PENDING --> PROCESSING: claimed
    PROCESSING --> PUBLISHED: sent
    PROCESSING --> PENDING: retry / lock expired
    PROCESSING --> FAILED: retries exhausted
    PUBLISHED --> [*]
    FAILED --> [*]
```

### Consumer Processing

```mermaid
flowchart TD
    A([Kafka Message]) --> B{Already processed?}
    B -- Yes --> C([Ignore])
    B -- No --> D[Process event]
    D --> E{Success?}
    E -- Yes --> F([Record event ID])
    E -- No --> G{Retries left?}
    G -- Yes --> B
    G -- No --> H[Dead Letter Topic]
    H --> I[Manual replay]
    I --> A
```

---

## ⚙️ Kafka Configuration

| Property | Value |
|---|---|
| Topic | `order-created` |
| Dead Letter Topic | `order-created.DLT` |
| Partitions | 3 |
| Replication Factor | 1 |
| Min In-Sync Replicas | 1 |
| Broker | Local Docker container |

**Keys and partitioning:** messages with the same key go to the same partition, as long as the partition count and partitioning strategy stay unchanged. This preserves the relative order of events for one order.

### Consumer Groups

| Consumer Group | Responsibility |
|---|---|
| `order-service-group` | Order processing |
| `notification-service-group` | Notifications |
| `analytics-service-group` | Order analytics |

**Concepts covered:** partition assignment, rebalancing, scaling limits, offset commits, consumer lag, auto commit vs. container-managed commit, and acknowledgment modes.

---

## 🚀 Getting Started

### Prerequisites
Java 21 · Maven · Docker Desktop · MySQL Server 8

**1. Clone the repository**

```bash
git clone https://github.com/aymanaljamal/spring-boot-kafka-order-service.git
cd spring-boot-kafka-order-service
```

**2. Create the database**

```sql
CREATE DATABASE order_db;
```

Then set your local credentials in `application.yml`.

> [!WARNING]
> Never commit real database credentials to GitHub.

**3. Start Kafka**

```bash
docker compose -f infrastructure/docker-compose.yml up -d
docker ps
```

**4. Run the application**

```bash
# Linux / macOS
./mvnw spring-boot:run

# Windows (PowerShell)
.\mvnw.cmd spring-boot:run
```

The application runs at `http://localhost:8080`.

---

## 🔌 REST API

### Create an Order

```http
POST /api/orders
Content-Type: application/json

{
  "customerName": "Ayman",
  "totalAmount": 250.00
}
```

### Manual DLT Replay

See `DltReplayController` and `DltReplayService` for the endpoint and request structure.

---

## 🧪 Testing & Experiments

Hands-on experiments cover order persistence, outbox publishing, consumption, retries, invalid JSON, DLT publishing and inspection, manual replay, duplicate detection, partitions and keys, consumer groups, offsets and lag.

```text
Duplicate event ignored: 2
```

> [!IMPORTANT]
> Idempotent consumption protects against duplicate business effects only when the business changes and the processed-event record are committed **in the same database transaction**. It does not give end-to-end exactly-once processing across the database and broker.

<details>
<summary><b>🖥️ Kafka CLI commands (click to expand)</b></summary>

<br>

Open a shell inside the container:

```bash
docker exec -it kafka-learning bash
```

**Topics**

```bash
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic order-created
```

**Consumer groups, offsets and lag**

```bash
/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
/opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group order-service-group
```

**Consumer**

```bash
/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic order-created --from-beginning
```

**Producer with keys**

```bash
/opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic order-created \
  --property parse.key=true --property key.separator=:
```

```text
1:Order A
2:Order B
1:Order C
3:Order D
```

</details>

---

## 📚 Learning Roadmap

| ✅ Kafka Fundamentals | ✅ Spring Kafka | ✅ Reliability |
|---|---|---|
| Docker setup | Producer & Consumer | Transactional Outbox |
| Topics & Console tools | JSON serialization | Event locking & recovery |
| Partitions & keys | Retries & error handling | Publishing retries |
| Consumer groups & rebalancing | Dead Letter Topics | Idempotent processing |
| Offsets & consumer lag | Container-managed commit | Manual DLT replay |
| Partition assignment | Acknowledgment modes (concept) | |

### ⏭️ Up Next

- [ ] Manual acknowledgment implementation
- [ ] Kafka transactions
- [ ] Advanced serialization strategies
- [ ] Schema Registry and Avro
- [ ] Kafka Streams
- [ ] Monitoring and observability
- [ ] Kafka security

---

<div align="center">

## 👤 Author

**Ayman Al-Jamal**

[![GitHub](https://img.shields.io/badge/GitHub-aymanaljamal-181717?style=for-the-badge&logo=github)](https://github.com/aymanaljamal)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Ayman_Al--Jamal-0A66C2?style=for-the-badge)](https://www.linkedin.com/in/ayman-jamal-0a8416332)

*Built as a hands-on project to explore reliable event-driven systems with Spring Boot and Apache Kafka.*

⭐ **If you find this project useful, consider giving it a star!**

</div>
