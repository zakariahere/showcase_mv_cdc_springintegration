# Kafka Custom Integration Poller

Deep-dive showcase of a **custom Spring Integration Kafka poller** designed for CDC-like event streams where one business update may arrive as two Kafka records:

- `op_val = "0"`: before image
- `op_val = "1"`: after image

The goal is to avoid emitting incomplete updates to downstream logic while keeping strict manual control over offsets.

This project contains **two showcases**, switchable via Spring profiles:
- **default** (`!acker`): inline synchronous `commitSync` in the flow handler
- **`acker` profile**: Acker pattern — offset commits are submitted to a dedicated single-threaded `Acker` via `BlockingQueue`, decoupling processing from the blocking commit call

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

### Default showcase (sync commit)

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

### Acker showcase (`--spring.profiles.active=acker`)

```mermaid
flowchart LR
    P[RunConfig demo producer] -->|OrderNotif JSON| K[(Kafka topic: myflowtopic)]
    C[kafka-acker thread<br/>sole consumer owner]
    C -->|poll| K
    S[KafkaCdcMessageSource<br/>on poller thread]
    S -->|poll/seek via future| Q[BlockingQueue</>AckerOp]
    Q --> C
    S --> F[Spring Integration Flow]
    F --> H[Handler<br/>log payloads]
    H --> A[Acknowledgment.acknowledge]
    A -->|enqueue commit| Q
    C -->|commitSync| K
```

> The `kafka-acker` thread is the **only** thread that touches `Consumer`. Poller submits `poll()`, `seek()`, and commit requests via a queue; the Acker executes them sequentially and returns results through `CompletableFuture`. Zero thread-safety risk.

### Component responsibilities

| Component | Role | Profile |
|---|---|---|
| `KafkaConfiguration` | Creates low-level Kafka consumer (`enable.auto.commit=false`) | both |
| `KafkaCdcMessageSource` (integration) | Polls, handles incomplete tail, consolidates before/after, inline `commitSync` ack | `!acker` (default) |
| `KafkaCdcMessageSource` (acker) | Same logic, but all consumer access delegated to Acker | `acker` |
| `Acker` | Single-threaded owner of `Consumer` — executes poll/seek/commit from a shared `BlockingQueue<AckerOp>` | `acker` |
| `MyFlowConfiguration` (root) | Defines integration flow, invokes ack in handler (original) | `!acker` (default) |
| `MyFlowConfiguration` (acker) | Same flow wiring, ack goes through queue | `acker` |
| `RunConfig` | Sends demo records on app start | both |
| `OrderNotif` / `OrderIntegrationPayload` | Raw event model / merged business model | both |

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

## 6) Acker pattern

### Motivation

The default showcase calls `consumer.commitSync()` directly from the integration flow handler thread. This is the **poller thread** — the same thread that calls `consumer.poll()` in `doReceive()`. `KafkaConsumer` is **not thread-safe**, so any concurrent access risks corrupted state.

The Acker pattern solves this by serializing **all** consumer operations (poll, seek, commit) through a single dedicated thread. The flow handler's ack becomes a non-blocking fire-and-forget, and the poller delegates poll/seek to the Acker via `CompletableFuture`.

### Pattern

The **Acker pattern** (named after Apache Storm's acker bolts for tracking tuple DAGs) serializes **all consumer access** through a single thread. The poller never touches `Consumer` — it submits `PollOp`, `SeekOp`, and `CommitOp` records to a `BlockingQueue`. The Acker thread drains the queue sequentially, executes the actual `consumer.poll()` / `consumer.seek()` / `consumer.commitSync()`, and returns results via `CompletableFuture`.

```
Poller thread                        Acker thread
────────────                         ────────────
opQueue.add(PollOp)  ──────────────→ execute consumer.poll()
                       BlockingQueue  complete future with records
opQueue.add(SeekOp)  ──────────────→ execute consumer.seek()
                       BlockingQueue  complete future
ack.acknowledge()    ──────────────→ execute consumer.commitSync()
  → opQueue.add(CommitOp)  BlockingQueue  (fire-and-forget, retry on failure)
```

The Acker thread is the **sole thread touching `Consumer`**. Zero concurrency risk.

### Implementation (`config/acker/` package)

```java
// Acker.java — single thread owns the Consumer. Poll/seek/commit via sealed op types.
sealed interface AckerOp permits PollOp, SeekOp, CommitOp {}

record PollOp(Duration timeout, CompletableFuture<ConsumerRecords<...>> reply) implements AckerOp {}
record SeekOp(TopicPartition tp, long offset, CompletableFuture<Void> reply) implements AckerOp {}
record CommitOp(Map<TopicPartition, OffsetAndMetadata> offsets, int retryCount) implements AckerOp {}

// Drain loop — only one thread, only one consumer instance
private void drainLoop() {
    while (!interrupted) {
        AckerOp op = opQueue.take();
        switch (op) {
            case PollOp(Duration t, var reply) -> {
                try { reply.complete(consumer.poll(t)); }
                catch (Exception e) { reply.completeExceptionally(e); }
            }
            case SeekOp(TopicPartition tp, long offset, var reply) -> {
                try { consumer.seek(tp, offset); reply.complete(null); }
                catch (Exception e) { reply.completeExceptionally(e); }
            }
            case CommitOp(Map offsets, int retry) -> {
                try { consumer.commitSync(offsets); }
                catch (Exception e) {
                    if (retry < MAX_RETRIES) opQueue.add(new CommitOp(offsets, retry + 1));
                    else log.error("Commit failed after {} retries, dropping offset", MAX_RETRIES);
                }
            }
        }
    }
}
```

```java
// KafkaCdcMessageSource.java — never touches Consumer directly
ConsumerRecords<String, OrderNotif> records = acker.poll(Duration.ofMillis(1000)); // blocks until acker thread returns
acker.seek(tp, last.offset()); // blocks until acker thread completes
Acknowledgment ack = () -> acker.enqueueCommit(offsets); // fire-and-forget
```

### Error handling per operation

| Operation | Error handling |
|---|---|
| `poll` | Exception propagated to poller via `reply.completeExceptionally()`. Poller catches, logs, returns `null` (retries next cycle). |
| `seek` | Exception propagated to poller. Poller logs warning, continues with reduced `processLimit`. |
| `commitSync` | Retry up to 3 times on Acker thread. After 3 failures, logged and dropped (dead-letter). Flow handler is not blocked. |

### Further reading

- **Origin**: [Apache Storm — Acker bolts for guaranteed message processing](https://storm.apache.org/releases/current/Guaranteeing-message-processing.html)
- **Kafka adaptation**: [CommitAsync retries with sequence number pattern](https://stackoverflow.com/questions/53240589/kafka-commitasync-retries-with-commit-order)
- **Consumer threading model**: [Kafka docs — `enable.auto.commit`](https://kafka.apache.org/documentation/#consumerconfigs_enable.auto.commit)

---

## 7) Operational and security notes

- Topic is hardcoded to `myflowtopic`.
- Consumer group is `flow-group-id`.
- `auto.offset.reset=latest` in current code.
- Trusted deserialization packages are set to `*` (demo-friendly, not production-safe).
- Single consumer bean + direct Kafka `Consumer` API means this is a low-level integration pattern, not a standard `@KafkaListener`.

---

## 8) Local execution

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

**Default showcase** (sync `commitSync` in flow handler):
```bash
.\mvnw spring-boot:run
```

**Acker showcase** (async commit via dedicated thread):
```bash
.\mvnw spring-boot:run -Dspring-boot.run.profiles=acker
```

`RunConfig` publishes demo events at startup; the integration flow logs consolidated payloads and acknowledges offsets manually.

---

## 9) Suggested production hardening

1. Externalize topic/group/bootstrap servers to `application.properties`.
2. Replace `addTrustedPackages("*")` with explicit package allow-list.
3. Add structured metrics (poll size, deferred tail count, seek retries, commit latency).
4. Add integration tests for edge cases: delayed pair, missing after, crash-before-ack, multiple IDs interleaving.
5. Define dead-letter or compensating strategy for repeated orphan `op_val=0` cases instead of silent fallback semantics.
