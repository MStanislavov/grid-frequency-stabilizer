<p align="center">
  <img src="docs/logo.svg" alt="Grid Frequency Stabilizer" width="200" />
</p>

<h1 align="center">Grid Frequency Stabilizer</h1>

<p align="center">
  <strong>Distributed microservices proving that reliable async systems don't need "exactly-once fairy dust."</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Java-25-orange?style=flat-square&logo=openjdk&logoColor=white" alt="Java 25" />
  <img src="https://img.shields.io/badge/Spring_Boot-4.0-6DB33F?style=flat-square&logo=springboot&logoColor=white" alt="Spring Boot 4" />
  <img src="https://img.shields.io/badge/Kafka-KRaft-231F20?style=flat-square&logo=apachekafka&logoColor=white" alt="Apache Kafka" />
  <img src="https://img.shields.io/badge/PostgreSQL-17-4169E1?style=flat-square&logo=postgresql&logoColor=white" alt="PostgreSQL" />
  <img src="https://img.shields.io/badge/OpenTelemetry-enabled-7B61FF?style=flat-square&logo=opentelemetry&logoColor=white" alt="OpenTelemetry" />
</p>

---

## The Problem

Power grid sensors publish frequency readings. A control service computes corrective actions. Generator controllers apply those corrections. Under network delays, message duplication, or broker outages, the system can **over-correct** and cascade into instability.

**The guarantee this system provides:**

> A correction is applied **at most once** per control interval, despite retries, duplicates, broker outages, and replays.

---

## Architecture

<p align="center">
  <img src="docs/architecture-diagram.png" alt="Architecture Diagram" width="800" />
</p>

Four microservices communicate through Kafka topics, backed by PostgreSQL for state and a full observability stack for tracing every event across the pipeline.

```mermaid
graph LR
    subgraph Sensors
        S[frequency-sensor]
    end

    subgraph Broker
        T1[frequency-readings]
        T2[corrections]
        T3[audit-events]
        DLQ[corrections.dlq]
    end

    subgraph Services
        CO[control-orchestrator]
        GC[generator-controller]
        AL[audit-log]
    end

    subgraph Storage
        PG[(PostgreSQL)]
    end

    S -->|Avro| T1
    T1 --> CO
    CO -->|Outbox + CDC| T2
    T2 --> GC
    GC -->|idempotent write| PG
    GC -.->|poison msgs| DLQ
    T1 --> AL
    T2 --> AL
    T3 --> AL
    AL --> PG
    CO --> PG

    style S fill:#38bdf8,stroke:#0f172a,color:#0f172a
    style CO fill:#818cf8,stroke:#0f172a,color:#0f172a
    style GC fill:#34d399,stroke:#0f172a,color:#0f172a
    style AL fill:#fbbf24,stroke:#0f172a,color:#0f172a
    style PG fill:#4169E1,stroke:#0f172a,color:#fff
    style DLQ fill:#f87171,stroke:#0f172a,color:#0f172a
```

---

## Data Flow

A single frequency reading moves through the system in three phases: measurement, decision, and actuation.

```mermaid
sequenceDiagram
    participant Sensor as frequency-sensor
    participant Kafka as Kafka
    participant Orch as control-orchestrator
    participant DB as PostgreSQL
    participant Debezium as Debezium CDC
    participant Gen as generator-controller
    participant Audit as audit-log

    Sensor->>Kafka: FrequencyReading (every 150ms)
    Kafka->>Orch: Consume readings
    Note over Orch: Aggregate in 2s window
    Note over Orch: correction = K * (50.0 - avgFreq)
    Orch->>DB: Write decision + outbox row (single tx)
    Debezium->>Kafka: Relay outbox to corrections topic
    Kafka->>Gen: CorrectionCommand
    Note over Gen: Check idempotency store
    alt New correction
        Gen->>DB: Apply correction, update generator state
    else Duplicate
        Note over Gen: No-op, log duplicate
    end
    Kafka->>Audit: All events persisted
```

---

## Reliability Patterns

This project demonstrates five patterns that work together to guarantee correctness without relying on exactly-once delivery semantics.

### Transactional Outbox + CDC

The control-orchestrator writes its correction decision and an outbox event in a **single database transaction**. Debezium reads the PostgreSQL WAL and publishes the outbox row to Kafka. This ensures that a correction is either fully committed or not published at all.

### Idempotent Consumer

The generator-controller stores every applied correction ID in an `applied_corrections` table. If a duplicate arrives (same `correctionId`), it becomes a no-op. The TTL on stored IDs aligns with Kafka topic retention (7 days), so the dedup window covers the full replay surface.

### Bounded Retry + Dead Letter Queue

Failed messages retry with exponential backoff: `1s, 2s, 4s, 8s, 16s` (5 attempts total). If all retries are exhausted, the message routes to a `.dlq` topic. A REST endpoint on the generator-controller allows operators to inspect and replay DLQ messages.

### Backpressure

The generator-controller monitors its processing queue depth. When lag exceeds a threshold, it pauses the Kafka consumer. When the queue drains, consumption resumes. This prevents cascading failures during load spikes.

### Correlation IDs + Distributed Tracing

Every event carries a domain-level correlation ID (derived from the control window) propagated via Kafka headers. OpenTelemetry trace context links spans across all four services, giving end-to-end visibility in Grafana.

---

## Module Overview

```
grid-frequency-stabilizer/
 |
 |-- frequency-sensor          Simulated 50 Hz waveform, publishes readings
 |-- control-orchestrator      Aggregates readings, computes corrections (outbox)
 |-- generator-controller      Applies corrections idempotently
 |-- audit-log                 Immutable event log with GraphQL query API
 |
 |-- common-messaging          Avro schemas, Kafka config, correlation IDs
 |-- common-idempotency        Dedup store with TTL cleanup
 |-- common-observability      OTEL instrumentation, MDC filters, metrics
 |
 |-- docker/                   Compose stack for all infrastructure
 |-- fault-injection/          Scripted failure scenarios
```

### Module Dependency Graph

```mermaid
graph TD
    FS[frequency-sensor] --> CM[common-messaging]
    FS --> CO_LIB[common-observability]

    ORCH[control-orchestrator] --> CM
    ORCH --> CO_LIB

    GC[generator-controller] --> CM
    GC --> CI[common-idempotency]
    GC --> CO_LIB

    AL[audit-log] --> CM
    AL --> CO_LIB

    style CM fill:#64748b,stroke:#0f172a,color:#fff
    style CI fill:#64748b,stroke:#0f172a,color:#fff
    style CO_LIB fill:#64748b,stroke:#0f172a,color:#fff
    style FS fill:#38bdf8,stroke:#0f172a,color:#0f172a
    style ORCH fill:#818cf8,stroke:#0f172a,color:#0f172a
    style GC fill:#34d399,stroke:#0f172a,color:#0f172a
    style AL fill:#fbbf24,stroke:#0f172a,color:#0f172a
```

---

## Tech Stack

| Layer              | Technology                                         |
| ------------------ | -------------------------------------------------- |
| Language           | Java 25 (virtual threads)                          |
| Framework          | Spring Boot 4.0.4                                  |
| Messaging          | Apache Kafka (KRaft mode), Avro, Schema Registry   |
| Database           | PostgreSQL 17 (one instance, isolated schemas)     |
| CDC                | Debezium via Kafka Connect                         |
| Observability      | OpenTelemetry Collector, Prometheus, Tempo, Loki   |
| Dashboards         | Grafana (pre-provisioned datasources)              |
| Testing            | JUnit 5, Testcontainers (Kafka + PostgreSQL)       |
| Build              | Maven multi-module                                 |

---

## Getting Started

### Prerequisites

- Java 25+
- Maven 3.9+
- Docker and Docker Compose

### 1. Start Infrastructure

```bash
cd docker
docker compose up -d
```

This launches Kafka (KRaft), Schema Registry, Kafka Connect, PostgreSQL, the OTEL Collector, Prometheus, Tempo, Loki, and Grafana.

### 2. Register the Debezium Connector

```bash
./docker/debezium/register-connector.sh
```

### 3. Build and Run

```bash
# Compile all modules
mvn compile

# Run tests
mvn test

# Package without tests
mvn package -DskipTests

# Full build with integration tests
mvn verify
```

### 4. Access Dashboards

| Service         | URL                      |
| --------------- | ------------------------ |
| Grafana         | http://localhost:3000     |
| Prometheus      | http://localhost:9090     |
| Schema Registry | http://localhost:8081     |
| Kafka Connect   | http://localhost:8083     |

Default Grafana credentials: `admin` / `admin`

---

## Fault Injection

Five scripted scenarios validate system invariants under failure conditions. Each script can be run independently and reports pass/fail against the expected outcome.

| Script                  | Scenario                             | Expected Invariant                                              |
| ----------------------- | ------------------------------------ | --------------------------------------------------------------- |
| `restart-kafka.sh`      | Broker restart during processing     | No message loss; consumers resume from committed offsets         |
| `kill-generator.sh`     | Generator controller crash + restart | Uncommitted corrections re-delivered; idempotency prevents dupes |
| `inject-duplicates.sh`  | Duplicate messages on corrections    | Generator state unchanged; duplicates logged in audit            |
| `network-partition.sh`  | Network split between services       | Backpressure activates; system recovers when partition heals     |
| `poison-message.sh`     | Malformed message on corrections     | Poison message lands in DLQ after 5 retries; replay available   |

```bash
# Run a scenario
./fault-injection/inject-duplicates.sh
```

---

## Avro Schemas

All inter-service communication uses Avro with Confluent Schema Registry for forward/backward compatibility.

**FrequencyReading** - a single sensor measurement:
```
readingId        string    Unique reading identifier (UUID)
sensorId         string    Source sensor identifier
frequencyHz      double    Measured grid frequency in Hertz
timestampMs      long      Epoch milliseconds of measurement
correlationId    string    Distributed tracing correlation ID
```

**CorrectionCommand** - a computed corrective action for a time window:
```
correctionId           string    Idempotency key (deterministic from window)
windowStart            long      Window start (epoch ms)
windowEnd              long      Window end (epoch ms)
averageFrequencyHz     double    Average frequency in the window
deviationHz            double    Deviation from 50 Hz nominal
correctionMagnitude    double    Proportional correction value
readingCount           int       Readings aggregated in this window
correlationId          string    Domain-level correlation ID
timestampMs            long      Epoch ms when computed
```

**AuditEvent** - an immutable record of any system event:
```
eventId          string      Unique event identifier (UUID)
eventType        enum        FREQUENCY_READING | CORRECTION_COMPUTED |
                             CORRECTION_APPLIED | CORRECTION_DUPLICATE |
                             DLQ_ROUTED | DLQ_REPLAYED
sourceService    string      Originating service name
correlationId    string      Domain-level correlation ID
payload          string      JSON-encoded event details
timestampMs      long        Epoch ms of event
```

---

## Infrastructure Ports

| Port  | Service                  |
| ----- | ------------------------ |
| 9092  | Kafka broker             |
| 8081  | Confluent Schema Registry|
| 8083  | Kafka Connect (Debezium) |
| 5432  | PostgreSQL               |
| 3000  | Grafana                  |
| 9090  | Prometheus               |
| 3200  | Tempo query API          |
| 3100  | Loki                     |
| 4317  | OTEL Collector (gRPC)    |
| 4318  | OTEL Collector (HTTP)    |

---

## License

This project is provided as a reference architecture and portfolio demonstration.
