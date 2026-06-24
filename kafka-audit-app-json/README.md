# Kafka Audit App — User Activity & Audit Logs (JSON)

Spring Boot + Apache Kafka application for user activity audit logs.
Uses **JSON serialization** via Spring Kafka's `JsonSerializer` — no Avro, no Schema Registry.

---

## Architecture

```
REST Client
    │
    ▼
AuditEventController  POST /api/v1/audit/events
    │
    ▼
UserActivityProducer  key=userId  value=UserActivityEvent (JSON)
    │
    ▼
[user-activity-events]  3 partitions  7-day retention
    │
    ├──► AuditLoggerConsumer  (audit-logger-group)
    │         persist to DB / S3 / OpenSearch
    │         retry 3× → DLT on exhaustion
    │
    └──► AnalyticsConsumer    (analytics-group)
              real-time action counters
              independent offsets

[user-activity-events.DLT]  30-day retention
    │
    └──► DLTConsumer  (dlt-monitor-group)
              alert + persist for replay
```

---

## Quick Start

```bash
# 1. Start Kafka (KRaft)
docker compose up -d

# 2. Run the app  (no mvn generate-sources needed — plain Java POJOs)
mvn spring-boot:run
```

| Service   | URL                     |
|-----------|-------------------------|
| App       | `http://localhost:8080` |
| Kafka UI  | `http://localhost:8090` |

---

## API

### Publish a single event

```bash
curl -X POST http://localhost:8080/api/v1/audit/events \
  -H "Content-Type: application/json" \
  -d '{
    "userId":       "user-42",
    "sessionId":    "sess-abc-123",
    "action":       "LOGIN",
    "resourceType": "AUTH",
    "ipAddress":    "192.168.1.100",
    "userAgent":    "Mozilla/5.0",
    "status":       "SUCCESS",
    "metadata":     { "mfa": "true", "device": "mobile" }
  }'
```

**Response:**
```json
{ "status": "PUBLISHED", "partition": 0, "offset": 3, "userId": "user-42", "action": "LOGIN" }
```

### Publish a batch

```bash
curl -X POST http://localhost:8080/api/v1/audit/events/batch \
  -H "Content-Type: application/json" \
  -d '[
    { "userId": "user-1", "action": "VIEW",   "resourceType": "ORDER",  "resourceId": "ord-9", "status": "SUCCESS" },
    { "userId": "user-2", "action": "DELETE", "resourceType": "REPORT", "resourceId": "rep-7", "status": "SUCCESS" }
  ]'
```

### Trigger DLT (for testing)

```bash
curl -X POST http://localhost:8080/api/v1/audit/events \
  -H "Content-Type: application/json" \
  -d '{ "userId": "FAIL_USER", "action": "LOGIN", "resourceType": "AUTH", "status": "SUCCESS" }'
```

Watch logs — retries 3×, then routes to `user-activity-events.DLT`.

### View analytics counters

```bash
curl http://localhost:8080/api/v1/audit/metrics
# → { "LOGIN": 5, "VIEW": 12, "DELETE": 2 }
```

---

## Valid Values

**action** — `LOGIN` `LOGOUT` `VIEW` `CREATE` `UPDATE` `DELETE` `EXPORT` `DOWNLOAD` `PERMISSION_CHANGE` `PASSWORD_CHANGE`

**status** — `SUCCESS` `FAILURE` `PARTIAL`

---

## Project Structure

```
kafka-audit-app/
├── docker-compose.yml
├── pom.xml
└── src/main/java/com/auditlog/
    ├── KafkaAuditApplication.java
    ├── model/
    │   ├── UserActivityEvent.java   ← plain Lombok POJO (no Avro)
    │   ├── UserAction.java          ← enum
    │   └── EventStatus.java         ← enum
    ├── config/
    │   ├── KafkaTopicConfig.java    ← topic definitions (main + DLT)
    │   ├── KafkaProducerConfig.java ← JsonSerializer producer
    │   └── KafkaConsumerConfig.java ← 2 consumer groups + DLT error handler
    ├── producer/
    │   └── UserActivityProducer.java
    ├── consumer/
    │   ├── AuditLoggerConsumer.java ← group 1: persist
    │   ├── AnalyticsConsumer.java   ← group 2: metrics
    │   └── DLTConsumer.java         ← dead letter monitor
    ├── controller/
    │   └── AuditEventController.java
    └── dto/
        └── UserActivityRequest.java
```

---

## How JSON serialization works

```
Producer side:
  UserActivityEvent (POJO) → JsonSerializer → JSON bytes → Kafka
                              + adds __TypeId__ header = "com.auditlog.model.UserActivityEvent"

Consumer side:
  Kafka → JSON bytes → JsonDeserializer → UserActivityEvent (POJO)
          reads __TypeId__ header, trusts "com.auditlog.model" package
```

No Schema Registry, no `.avsc` files, no `mvn generate-sources` — just run and go.

---

## Extending

**Persist in AuditLoggerConsumer:**
```java
auditRepository.save(AuditEntity.from(event));  // JPA
s3Client.putObject(bucket, toS3Key(event), objectMapper.writeValueAsBytes(event)); // S3
```

**Alert in DLTConsumer:**
```java
snsClient.publish(topicArn, buildAlert(record));   // AWS SNS
slackClient.send("#alerts", buildMessage(record));  // Slack
```
