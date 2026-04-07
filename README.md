# Betting Settlement — Kafka & RocketMQ Practice

A Spring Boot 2.7 service that simulates sports betting event outcome handling
and bet settlement via **Apache Kafka** and **Apache RocketMQ**.

---

## Quick Start

```bash
git clone <repo-url>
cd Kafka_RocketMQ_practice
docker-compose up -d
mvn spring-boot:run -Dspring-boot.run.profiles=development
```

After startup the app is available at:

| URL | Description |
|-----|-------------|
| http://localhost:8080/betting-settlement | REST API base |
| http://localhost:28208/actuator/health | Health check |
| http://localhost:9093 | Kafka UI |
| http://localhost:9877 | RocketMQ Dashboard |
| http://localhost:8080/betting-settlement/h2-console | H2 Console (JDBC URL: `jdbc:h2:mem:bettingdb`, user: `sa`, pass: empty) |

---

## Architecture Overview

```
┌──────────────────────────────────────────────────────────────────────┐
│                      BETTING SETTLEMENT SERVICE                      │
│                                                                      │
│  POST /event-outcomes/publish                                        │
│         │                                                            │
│         ▼                                                            │
│  EventOutcomeProducer ──► Kafka topic: event-outcomes               │
│                                   │                                  │
│                                   ▼                                  │
│                        EventOutcomeConsumer                          │
│                                   │                                  │
│                                   ▼                                  │
│                        BetSettlementService          ┐               │
│                     (reads pending bets from H2)     │ single        │
│                     (writes OutboxEvent rows)        │ DB txn        │
│                                   │                  ┘               │
│                                   ▼                                  │
│                        OutboxEventJob (polls every 5s)               │
│                                   │                                  │
│                                   ▼                                  │
│                        BetSettlementProducer ──► RocketMQ: bet-settlements │
│                                                         │            │
│                                                         ▼            │
│                                              BetSettlementConsumer   │
│                                                         │            │
│                                                         ▼            │
│                                              BetSettlementService    │
│                                           (persists WON/LOST to H2) │
└──────────────────────────────────────────────────────────────────────┘
```

The service uses the **Transactional Outbox Pattern**: instead of calling RocketMQ
directly inside the Kafka consumer (dual-write risk), settlement intents are written
to an `outbox_event` DB table in the same transaction as the bet read. A separate
scheduler (`OutboxEventJob`) relays them to RocketMQ.

---

## Prerequisites

| Tool | Version | Notes |
|------|---------|-------|
| Java | 17+ | Tested with 17 and 25. Must be on `PATH`. |
| Maven | 3.8+ | Must be on `PATH` (`mvn -version` to check). |
| Docker | 20+ | Required to run the infrastructure. |
| Docker Compose | 2.x | Required (`docker compose version` to check). |

---

## Detailed Setup

#### 1. Clone and enter the project

```bash
git clone <repo-url>
cd Kafka_RocketMQ_practice
```

#### 2. Start infrastructure

```bash
docker-compose up -d
```

Wait ~20–30 seconds for all containers to be healthy. Verify with:

```bash
docker-compose ps
```

All 6 containers should show `Up`:

| Container | Exposed port | Purpose |
|-----------|--------------|---------|
| zookeeper | 2181 | Kafka coordination |
| kafka | 9092 | Kafka broker |
| kafka-ui | 9093 | Kafka web UI |
| rocketmq-namesrv | 9876 | RocketMQ name server |
| rocketmq-broker | 10911 | RocketMQ broker |
| rocketmq-dashboard | 9877 | RocketMQ web UI |

#### 3. Start the Spring Boot application

```bash
mvn spring-boot:run -Dspring-boot.run.profiles=development
```

The app connects to Kafka on `localhost:9092` and RocketMQ on `localhost:9876`
(configured in `application-development.yml`).

---

## Testing the Full Flow

On startup, Liquibase seeds **5 sample PENDING bets** into H2 automatically.

### Step 1 — Verify seeded bets

```bash
curl http://localhost:8080/betting-settlement/bets
```

You should see 5 bets, all `status: "PENDING"`.

| Bet ID | User | Event | Bet On | Amount |
|--------|------|-------|--------|--------|
| 1 | 1 | EVT-001 | TEAM_REAL | 50.00 |
| 2 | 2 | EVT-001 | TEAM_BARCA | 100.00 |
| 3 | 3 | EVT-001 | TEAM_REAL | 25.00 |
| 4 | 1 | EVT-002 | TEAM_LAKERS | 200.00 |
| 5 | 2 | EVT-002 | TEAM_CELTICS | 75.00 |

### Step 2 — Publish an event outcome to Kafka

```bash
curl -X POST http://localhost:8080/betting-settlement/event-outcomes/publish \
  -H "Content-Type: application/json" \
  -d '{"eventId":"EVT-001","eventName":"FC Barcelona vs Real Madrid","eventWinnerId":"TEAM_REAL"}'
```

### Step 3 — Watch the pipeline

**Kafka UI** → http://localhost:9093 → Topics → `event-outcomes` → Messages
You should see the message you just published.

**H2 Console** → `SELECT * FROM OUTBOX_EVENT;`
Within milliseconds: 3 rows with `STATUS = 'PENDING'` (one per bet for EVT-001).

**Wait ~5 seconds** (outbox relay poll interval), then:

```sql
-- Outbox rows should now be SENT
SELECT * FROM OUTBOX_EVENT;

-- Bets should now be WON or LOST
SELECT * FROM BET;
```

Expected results for EVT-001 with `TEAM_REAL` winning:
- Bet 1 (User 1, bet on TEAM_REAL) → **WON**
- Bet 2 (User 2, bet on TEAM_BARCA) → **LOST**
- Bet 3 (User 3, bet on TEAM_REAL) → **WON**

**RocketMQ Dashboard** → http://localhost:9877 → Topic → `bet-settlements`
You should see the settlement messages.

### Step 4 — Test EVT-002

```bash
curl -X POST http://localhost:8080/betting-settlement/event-outcomes/publish \
  -H "Content-Type: application/json" \
  -d '{"eventId":"EVT-002","eventName":"Lakers vs Celtics","eventWinnerId":"TEAM_CELTICS"}'
```

Expected: Bet 4 (TEAM_LAKERS) → **LOST**, Bet 5 (TEAM_CELTICS) → **WON**.

### Step 5 — Query by user or ID

```bash
# All bets for user 1
curl http://localhost:8080/betting-settlement/bets/user/1

# Single bet by ID
curl http://localhost:8080/betting-settlement/bets/1
```

---

## Running the Tests

Tests are split into **unit tests** (no Spring context, pure Mockito) and
**integration tests** (full Spring context, embedded Kafka, H2 in-memory DB).
Both use the `test` Spring profile configured in `src/test/resources/application-test.yml`
(Cloud Config and Eureka disabled, RocketMQ auto-config excluded, `BetSettlementProducer` mocked).

### Run all tests (unit + integration)

```bash
mvn test -Dtest="*Test,*IT"
```

### Run only unit tests

```bash
mvn test -Dtest="*Test"
```

### Run only integration tests

```bash
mvn test -Dtest="*IT"
```

### Run a single test class

```bash
mvn test -Dtest="BetSettlementServiceTest"
mvn test -Dtest="OutboxEventJobTest"
mvn test -Dtest="EventOutcomeProducerTest"
mvn test -Dtest="EventOutcomeControllerIT"
```

### Test coverage at a glance

| Test class | Type | What it covers |
|---|---|---|
| `BetSettlementServiceTest` | Unit | `processEventOutcome` outbox writes, WON/LOST classification, `settleBet` idempotency and not-found handling |
| `OutboxEventJobTest` | Unit | Successful relay → SENT, send failure → retry increment, exhausted retries → FAILED, corrupt payload → immediate FAILED, one bad event does not block others |
| `EventOutcomeProducerTest` | Unit | Broker ack → no throw, timeout → `BetSettlementException`, broker rejection → `BetSettlementException`, thread interrupt → exception + interrupt flag restored |
| `EventOutcomeControllerIT` | Integration | Full REST → Kafka → consumer → DB write flow; validation errors (400); not-found (404); GET endpoints |

---

## Project Structure

```
src/main/java/com/practice/bettingsettlement/
├── BettingSettlementApplication.java
├── domain/
│   ├── Bet.java                       JPA entity
│   ├── BetStatus.java                 PENDING / WON / LOST
│   ├── OutboxEvent.java               Transactional outbox record
│   └── OutboxStatus.java              PENDING / SENT / FAILED
├── exception/
│   ├── GlobalExceptionHandler.java    @ControllerAdvice — full error handling
│   ├── ErrorResponse.java             Record
│   ├── BettingApplicationException.java
│   ├── ResourceNotFoundException.java
│   └── BetSettlementException.java
├── kafka/
│   ├── Topics.java                    NewTopic bean
│   ├── configuration/
│   │   ├── KafkaProducerConfig.java   ProducerFactory + KafkaTemplate
│   │   └── KafkaConsumerConfig.java   ConsumerFactory + error handler
│   ├── producer/
│   │   └── EventOutcomeProducer.java
│   ├── consumer/
│   │   └── EventOutcomeConsumer.java
│   └── dto/
│       └── EventOutcomeMessage.java   Java record
├── rocketmq/
│   ├── configuration/
│   │   ├── RocketMQConfiguration.java
│   │   └── RocketMQProperties.java    @ConfigurationProperties(app.rocketmq.*)
│   ├── producer/
│   │   └── BetSettlementProducer.java
│   ├── consumer/
│   │   └── BetSettlementConsumer.java implements RocketMQListener<T>
│   └── dto/
│       └── BetSettlementMessage.java  Java record
├── repository/
│   ├── BetRepository.java
│   └── OutboxEventRepository.java
├── rest/
│   ├── controller/
│   │   └── EventOutcomeController.java
│   └── dto/
│       ├── EventOutcomeRequest.java   Java record with @Valid
│       └── ApiResponse.java          Generic Java record
├── scheduler/
│   ├── OutboxEventJob.java            @Scheduled outbox poller (ShedLock protected)
│   └── config/
│       └── ShedLockConfiguration.java LockProvider bean
└── service/
    └── BetSettlementService.java      Core business logic
```

---

## Key Files

| File | Purpose |
|------|---------|
| `docker-compose.yml` | Infrastructure: Kafka, ZooKeeper, RocketMQ, dashboards |
| `Dockerfile` | Multi-stage build: JDK 17 compile → JRE 17 runtime image |
| `broker.conf` | RocketMQ broker config (`brokerIP1=127.0.0.1` so the host app can reach the broker) |
| `src/main/resources/application-development.yml` | Dev profile: H2 database, Kafka/RocketMQ connection settings |
| `src/test/resources/application-test.yml` | Test profile: H2 database, embedded Kafka, RocketMQ excluded |

---

## Stopping

```bash
# Stop the Spring Boot app: Ctrl+C

# Stop infrastructure containers
docker-compose down

# Stop and remove volumes (clears all Kafka/RocketMQ data — next start is a clean slate)
docker-compose down -v
```
