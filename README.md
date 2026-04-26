# Kafka Custom Integration Poller

Deep-dive showcase of a **custom Spring Integration Kafka poller** designed for CDC-like event streams where one business update may arrive as two Kafka records:

- `op_val = "0"`: before image
- `op_val = "1"`: after image

The goal is to avoid emitting incomplete updates to downstream logic while keeping strict manual control over offsets.

---

## 1) Problem statement and design intent

### Why not a classic aggregator?

A standard aggregator can solve pairing, but this project intentionally moves consistency checks **upstream into polling**:

1. The message source decides what is safe to emit.
2. Offset commit happens only after a coherent output message is built and handled.
3. Incomplete trailing records can be retried using `seek` without external state stores.

This keeps the flow simple for consumers of the integration payload and demonstrates deterministic control of Kafka consumption boundaries.

---

## 2) High-level architecture

```mermaid
flowchart LR
    P[RunConfig demo producer] -->|OrderNotif JSON| K[(Kafka topic: myflowtopic)]
    K --> C[Kafka Consumer<br/>enable.auto.commit=false]
    C --> S[KafkaCdcMessageSource<br/>smart poll + seek + merge]
    S --> F[Spring Integration Flow]
    F --> H[Handler<br/>log payloads]
    H --> A[Acknowledgment.acknowledge]
    A --> M[consumer.commitSync]
```

### Component responsibilities

| Component | Responsibility | Notes |
|---|---|---|
| `KafkaConfiguration` | Creates low-level Kafka consumer | Manual commit (`enable.auto.commit=false`) |
| `KafkaCdcMessageSource` | Polls records, handles incomplete tail, consolidates before/after, provides ack callback | Core algorithm |
| `MyFlowConfiguration` | Defines integration flow and invokes ack in handler | Commit is explicitly controlled by flow |
| `RunConfig` | Sends demo records on app start | Useful for local showcase |
| `OrderNotif` / `OrderIntegrationPayload` | Raw event model / merged business model | `OrderIntegrationPayload` stores `before` + `after` |

---

## 3) Polling and consolidation algorithm

`KafkaCdcMessageSource#doReceive` behavior:

1. Poll Kafka (`poll(1000ms)`).
2. If batch is empty: return `null`.
3. If last record is `op_val="0"`:
   1. Micro-poll (`poll(500ms)`) for immediate continuation.
   2. If continuation exists: include it and continue.
   3. If not:
      1. Use `seek(last.offset)` to replay this trailing `before` next poll.
      2. Reduce `processLimit` so trailing incomplete record is excluded from current output.
      3. Apply anti-livelock counter: after 3 retries on same offset, process as standalone delete-like event to unblock.
4. Consolidate processable records by `id` in insertion order (`LinkedHashMap`).
5. Create one list payload of `OrderIntegrationPayload`.
6. Attach manual ack callback that performs `commitSync` for the last processed offset + 1.

```mermaid
flowchart TD
    A[poll main batch] --> B{empty?}
    B -- yes --> N[return null]
    B -- no --> C{last op_val == 0?}
    C -- no --> D[reset seek tracking]
    C -- yes --> E[poll micro batch]
    E --> F{micro batch empty?}
    F -- no --> G[append micro records]
    F -- yes --> H{same trailing offset as previous?}
    H -- no --> I[set lastSeekOffset, reset retry]
    H -- yes --> J[increment retry]
    I --> K{retry >= 3?}
    J --> K
    K -- no --> L[seek to trailing offset and exclude last record]
    K -- yes --> M[process trailing op_val=0 to unblock]
    D --> O[consolidate by id]
    G --> O
    L --> O
    M --> O
    O --> P[build ack callback commitSync offset plus one]
    P --> Q[emit payload list of OrderIntegrationPayload]
```

---

## 4) Delivery semantics and correctness model

### Semantics achieved

- **At-least-once processing**: commit is delayed until handler ack.
- **No commit for un-emitted trailing incomplete record**: via seek + process limit.
- **Ordered processing within partition**: consumer poll order is preserved.
- **Batch-level merge**: records for same `id` in processed window are merged into one payload entry.

### Important nuance

The anti-livelock fallback intentionally trades strict pair completeness for forward progress if an `op_val=0` never gets a matching `op_val=1`.

---

## 5) Failure scenarios and behavior

| Scenario | Current behavior | Outcome |
|---|---|---|
| Handler crashes before `acknowledge()` | `commitSync` is never called | Offsets replayed on restart (at-least-once) |
| Batch ends with `op_val=0`, immediate `op_val=1` available | Micro-poll appends continuation | Pair handled in same cycle |
| Batch ends with `op_val=0`, no continuation | `seek` and defer trailing record | Avoid partial pair output |
| Same trailing `op_val=0` repeats 3 times | Anti-livelock unblocks by processing it | Flow progresses, potential incomplete business pair |

---

## 6) Operational and security notes

- Topic is hardcoded to `myflowtopic`.
- Consumer group is `flow-group-id`.
- `auto.offset.reset=latest` in current code.
- Trusted deserialization packages are set to `*` (demo-friendly, not production-safe).
- Single consumer bean + direct Kafka `Consumer` API means this is a low-level integration pattern, not a standard `@KafkaListener`.

---

## 7) Local execution

### Prerequisites

- Java 25
- Docker + Docker Compose

### Start infrastructure

```bash
docker compose up -d
```

- Kafka broker: `localhost:9092`
- Kafka UI: `http://localhost:8080`

### Run app

```bash
.\mvnw spring-boot:run
```

`RunConfig` publishes demo events at startup; the integration flow logs consolidated payloads and acknowledges offsets manually.

---

## 8) Suggested production hardening

1. Externalize topic/group/bootstrap servers to `application.properties`.
2. Replace `addTrustedPackages("*")` with explicit package allow-list.
3. Add structured metrics (poll size, deferred tail count, seek retries, commit latency).
4. Add integration tests for edge cases: delayed pair, missing after, crash-before-ack, multiple IDs interleaving.
5. Define dead-letter or compensating strategy for repeated orphan `op_val=0` cases instead of silent fallback semantics.
