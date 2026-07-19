# Interview Prep — Mapped to This Project

Read this AFTER you get the code running. Each section maps to something concrete you built. In the interview, reference **this project by name** — "in a lab project I built, I…" is far more convincing than abstract answers.

---

## 1. Microservices fundamentals

**Q: Why microservices over a monolith?**
- Independent deployability (order-service can be updated without redeploying inventory-service)
- Independent scaling (scale inventory-service horizontally during Black Friday, not the whole app)
- Team autonomy (Conway's Law — one team owns one service)
- Tech flexibility (each service could use a different stack)
- **Trade-offs (mention these — shows maturity):** operational complexity, distributed data, eventual consistency, harder debugging, network as a failure point

**Q: When is a monolith better?**
Small teams, unclear domain boundaries, low load. "Modular monolith" is often the right first step; extract services when a boundary is proven stable.

**Q: How did you decide where to split services?**
Bounded contexts from Domain-Driven Design. In this project: Orders owns order state; Inventory owns stock. Each has its own database (H2 in the lab, but the point stands) — the "database-per-service" pattern.

---

## 2. Service-to-service communication

**Q: Sync vs async — how did you choose?**
- **Async (Kafka)** for order → inventory: fire-and-forget, resilient to inventory being down, natural pub-sub for the notification service.
- **Sync (REST)** would work but tightly couples the two services in time — if inventory is down, order creation fails. In the async version, order creation succeeds and inventory catches up when it can.

**Q: When would you use REST/gRPC between services instead?**
- When you need an immediate response for the caller (e.g. authentication check, real-time balance query).
- gRPC over REST when performance matters (binary protocol, HTTP/2 streaming).

**Q: What's the API Gateway for?**
Single entry point → routing, cross-cutting concerns (auth, rate limiting, CORS, logging). Without it, every client has to know every service's URL. In this project, Spring Cloud Gateway on port 8090 routes `/api/orders/**` → order-service and `/api/inventory/**` → inventory-service.

---

## 3. Kafka core concepts

**Q: Explain topics, partitions, and consumer groups.**
- **Topic**: named stream of messages (e.g. `order.created`).
- **Partition**: the topic is split into partitions for parallelism. Each partition is an append-only log.
- **Consumer group**: a set of consumers sharing a `group.id`. Kafka assigns partitions across the group. Max parallelism = number of partitions.
- **Same group.id → load-balancing** (each message goes to ONE consumer).
- **Different group.id → pub-sub** (each group gets its own copy).

In this project: inventory-service uses `group.id=inventory-service`, notification-service uses `group.id=notification-service`. Both receive every `order.created` message.

**Q: How is ordering guaranteed?**
Only within a partition. Same message key → same partition. That's why we use `orderId` as the key — all events for one order stay ordered.

**Q: What's the difference between Kafka and RabbitMQ?**
- Kafka: log-based, messages persist (replayable), high throughput, pull-based consumers, ordering per partition.
- RabbitMQ: queue-based, messages removed on ack, push-based, better for complex routing (topic exchanges, fanout).
- Kafka is best for event streaming, event sourcing, high volume. RabbitMQ is best for task queues, RPC-style messaging.

---

## 4. Delivery guarantees & idempotency

**Q: What are Kafka's delivery guarantees?**
- **At-most-once**: fast, may lose messages.
- **At-least-once** (default): no loss, but may duplicate.
- **Exactly-once**: via idempotent producer + transactions, but performance cost.

**Q: How did you handle at-least-once causing duplicates?**
Two ways in this project:
1. **Idempotent producer** (`enable.idempotence=true` in `KafkaProducerConfig`) — producer retries won't create duplicates.
2. **Consumer-side idempotency** (`ProcessedEventRepository`) — we track processed `eventId`s so a redelivered event doesn't double-reserve stock.

**Q: Alternative to a processed-events table?**
Business-level idempotency: check current state before applying (like `if (order.status == CONFIRMED) return;` in `OrderService.markConfirmed`). Cleaner, no extra table.

---

## 5. Error handling & DLT

**Q: What happens if a consumer throws an exception?**
By default with Spring Kafka's `DefaultErrorHandler`, it retries with a backoff. If retries exhaust, the record is handed to a recoverer.

**Q: What's a Dead Letter Topic?**
A topic where poison messages go after failed retries, so they don't block the partition. `DeadLetterPublishingRecoverer` appends `.DLT` to the source topic by default. You built this in TODO #3.

**Q: What's a poison pill message?**
One that a consumer can never successfully process (malformed data, schema mismatch, business rule violation that won't change on retry). Without a DLT, it blocks the partition forever.

**Q: Should you retry all exceptions?**
No. Retry transient failures (network, temporary DB lock). DON'T retry deterministic failures (`IllegalArgumentException`, validation errors) — they'll fail every time. That's why the code does `errorHandler.addNotRetryableExceptions(IllegalArgumentException.class)`.

---

## 6. Distributed transactions & Saga

**Q: How do you handle a transaction that spans services?**
Two-phase commit doesn't scale in distributed systems (blocking, single point of failure). Use the **Saga pattern**: a sequence of local transactions, each publishing an event that triggers the next.

**Q: Choreography vs orchestration Saga?**
- **Choreography** (what this project does): services react to events, no central coordinator. Simple, but the flow is spread across services.
- **Orchestration**: a central coordinator (Camunda, Temporal, custom state machine) drives the flow. Easier to reason about, but adds a component.

**Q: How do you handle failure mid-Saga?**
Compensating transactions. In this project: `InventoryFailedEvent` triggers order cancellation (`markCancelled`). If a later step failed, we'd need a "release inventory" compensating action.

**Q: What's the Transactional Outbox pattern?**
Problem: you save an order to DB AND publish to Kafka in one transaction. If DB commits and Kafka publish fails, you have an inconsistency.
Solution: write the event to an "outbox" table in the SAME DB transaction. A separate poller (or Debezium CDC) reads the outbox and publishes to Kafka. Guaranteed at-least-once delivery.

---

## 7. Resilience patterns

**Q: What resilience patterns do you know?**
- **Circuit breaker**: fail fast when a downstream is down (Resilience4j).
- **Retry**: with exponential backoff + jitter.
- **Timeout**: never call a downstream without a timeout.
- **Bulkhead**: isolate resources so one slow dependency doesn't drain your thread pool.
- **Fallback**: default response when a call fails.

**Q: Why not just retry forever?**
Retries can amplify load on a struggling downstream (the "thundering herd"). Circuit breaker + exponential backoff + jitter prevents this.

---

## 8. Observability

**Q: How do you debug a distributed system?**
- **Centralized logging** (ELK, Loki) — with a `traceId` propagated across services.
- **Distributed tracing** (OpenTelemetry, Zipkin, Jaeger) — see the full call chain across service boundaries.
- **Metrics** (Prometheus + Grafana) — RED (Rate, Errors, Duration) or USE (Utilization, Saturation, Errors) methodology.
- **Health checks** — Spring Boot Actuator `/actuator/health`.

---

## 9. AWS + Kafka bridge (your differentiator)

Since you have the AWS SAA cert, connect this to cloud:

- **AWS MSK** = managed Kafka. You don't manage brokers; AWS handles patching, scaling, backups. Trade-off: vendor lock-in, less config flexibility.
- **MSK Serverless** = no capacity planning, pay per throughput.
- Alternative: **Amazon Kinesis** — AWS's proprietary streaming service. Simpler than Kafka but less flexible; tied to AWS.
- Deployment: services on **ECS Fargate** or **EKS**. Config via **AWS Secrets Manager / Parameter Store**. Monitoring via **CloudWatch + X-Ray** (for tracing).

---

## 10. The "how do you approach learning" question

Interviewers ask this to see if you can ramp up. Sample answer, tuned to you:

> "I've been a Java developer for a while, so Spring Boot and the JVM are home turf. For Kafka specifically, I don't have production experience yet, but I built a hands-on lab project with three microservices — order, inventory, notification — communicating via Kafka events. I implemented the Saga pattern for distributed transactions, wired up dead-letter topics for poison messages, and handled at-least-once idempotency. That took me from concepts to being able to reason about trade-offs like choreography vs orchestration, or when to use exactly-once semantics. In your codebase I'd expect a similar curve — I ramp fast on the tech and I ask the right questions early about business context, which is where my PMP background helps."

---

## 11. Stretch topics (reading only — not built in this project)

These go beyond what this lab implements. You won't have hands-on stories for these, but you should be able to discuss them intelligently if pushed. Say so honestly if asked for specifics — "I haven't implemented this myself, but here's how I understand it" is a fine answer.

### Schema Registry & Avro/Protobuf

**The problem this project has:** the `common-events` module is a shared JAR with the event classes. Every service must recompile and redeploy when an event's shape changes. That's tight coupling — a known anti-pattern in microservices, and worth naming as a limitation if asked "how would you improve this?"

**The production alternative:**
- Events are serialized as **Avro** (or Protobuf) instead of plain JSON.
- A **Schema Registry** (Confluent Schema Registry, or Karapace) stores the schema for each topic centrally. Producers register/validate against it; consumers fetch the schema to deserialize.
- Compatibility modes matter:
  - **Backward compatible**: new schema can read old data (safe to add optional fields, remove fields with defaults)
  - **Forward compatible**: old schema can read new data
  - **Full compatible**: both directions
- This decouples producer and consumer deployments — you no longer need a shared JAR, and you get compile-time-ish safety at runtime via schema validation.

**Interview soundbite:** "In this lab I used a shared JAR for simplicity, which works for a small demo but doesn't scale — in production I'd use Avro with a Schema Registry so services can evolve independently, with backward-compatible schema changes as the default policy."

### Exactly-once semantics (Kafka transactions)

This project uses **idempotent producer + consumer-side dedup table** — which gets you "effectively exactly-once" for this use case, but isn't true Kafka transactional exactly-once.

**True exactly-once in Kafka involves:**
- Producer configured with a `transactional.id` — enables atomic writes across multiple partitions/topics in one transaction.
- `producer.initTransactions()`, `beginTransaction()`, `commitTransaction()` / `abortTransaction()` wrapping the produce calls.
- Consumers set `isolation.level=read_committed` so they only see committed messages, never ones from an aborted transaction.
- The classic use case: **consume-transform-produce** — reading from one topic, processing, and writing to another topic, where you want the read offset commit and the write to be atomic together. Kafka Streams does this automatically under `processing.guarantee=exactly_once_v2`.

**Trade-off to mention:** transactions add latency and throughput cost. Most systems (including this lab) get away with idempotent producer + dedup instead, because true end-to-end exactly-once is only strictly necessary when you can't tolerate any duplicate side effects and can't make the business logic idempotent itself.

**Interview soundbite:** "I implemented idempotency at the application level — a processed-events table — which is often sufficient and cheaper than full Kafka transactions. I'd reach for `transactional.id` and `read_committed` consumers specifically for consume-transform-produce pipelines where atomicity across the read and write matters."

### Consumer rebalancing

**What triggers a rebalance:** a consumer joins or leaves the group, a consumer is considered dead (missed `session.timeout.ms` heartbeats or exceeded `max.poll.interval.ms` processing one batch), or partition count changes on the topic.

**Why it matters:** during a rebalance, consumption pauses while partitions are reassigned — a "stop the world" event for that consumer group. For a fast-moving topic this shows up as a latency spike.

**Two rebalancing strategies to know by name:**
- **Eager rebalancing** (older default): ALL consumers give up ALL their partitions, then get reassigned. Simple but causes a full pause even for consumers unaffected by the membership change.
- **Cooperative sticky rebalancing** (`CooperativeStickyAssignor`, newer default in recent Kafka versions): only the specific partitions that need to move are revoked; unaffected consumers keep processing. Much smaller disruption.

**Practical tuning knobs:**
- `max.poll.records` — smaller batches mean faster individual poll cycles, less risk of exceeding `max.poll.interval.ms` on a slow batch (this project sets it to 10, partly for this reason).
- `session.timeout.ms` / `heartbeat.interval.ms` — lower values detect dead consumers faster but risk false-positive rebalances under GC pauses or slow processing.

**Interview soundbite:** "Rebalances pause consumption for the affected group, so I set `max.poll.records` conservatively to avoid a slow batch tripping `max.poll.interval.ms` and triggering unnecessary rebalances. For anything latency-sensitive I'd want cooperative sticky assignment rather than the eager default, so a single consumer joining doesn't stall the whole group."

---

## Quick-fire recap sheet (5 minutes before the call)

- Kafka: topic → partitions → offsets. Order per partition. Key → partition.
- Consumer group: same id = share partitions; different id = pub-sub.
- At-least-once by default → make consumers idempotent.
- DLT for poison pills. Don't retry non-transient exceptions.
- Saga = choreography (events) or orchestration (coordinator).
- Outbox pattern for DB+Kafka consistency.
- Circuit breaker (Resilience4j) for downstream failures.
- API Gateway for cross-cutting concerns.
- Database-per-service; communicate via events.
- Conway's Law: system design mirrors org structure.
- Schema Registry + Avro decouples producer/consumer deploys; know backward vs forward compatibility.
- True exactly-once = `transactional.id` + `read_committed` consumers. I used app-level idempotency instead — cheaper, usually sufficient.
- Rebalance = partition reassignment when group membership changes; pauses consumption. Cooperative sticky > eager for minimizing disruption.
