# 5. Messaging and Communication

Nodes in a distributed system have only one way to cooperate: they send each other messages. Everything — RPCs, replication, consensus, events — rides on top of message passing over an unreliable network. This phase makes communication a first-class concern through four topics: **message-passing and RPC** (the request/response and one-way patterns), **delivery semantics** (at-most-once, at-least-once, exactly-once and their subtleties), **message queues and event streaming** (durable, decoupled, replayable communication), and **publish-subscribe and broadcast** (one-to-many dissemination up to atomic broadcast).

The progression is deliberate: **RPC** is the most familiar pattern — a function call across the network — and the place where the network's leakiness first bites. **Delivery semantics** confront the hard truth: messages get lost, duplicated, and reordered, so you must design for it. **Queues and streams** provide durable, decoupled communication that absorbs load and enables replay. **Pub/sub and broadcast** generalize to one-to-many, culminating in atomic broadcast — which we've already seen is equivalent to consensus.

> **Mental model for the phase:** think of communication as a postal system. **RPC** is a phone call — you wait on the line for an answer, and the call can drop mid-sentence. **Delivery semantics** are the postal guarantees: "delivered at most once" (no duplicates, but might be lost), "at least once" (never lost, but you might get two copies), "exactly once" (the holy grail, achieved by numbering letters and ignoring duplicates). **Message queues** are a mailroom that holds letters until the recipient is ready — the sender doesn't wait. **Pub/sub** is a newsletter: publish once, every subscriber gets a copy.

---

## How messaging and communication connect

```
   ┌──────────────────────────────────────────────────────────┐
   │ RPC:            Request/Response · Serialization · Timeout │
   ├──────────────────────────────────────────────────────────┤
   │ DELIVERY:       At-most/least/exactly-once · Idempotency  │
   ├──────────────────────────────────────────────────────────┤
   │ QUEUES/STREAMS: Partitions · Offsets · Backpressure · DLQ │
   ├──────────────────────────────────────────────────────────┤
   │ PUB/SUB:        Best-effort · Reliable · Causal · Atomic  │
   └──────────────────────────────────────────────────────────┘
          ▲               ▲                 ▲
          │               │                 │
   How nodes talk   What's guaranteed   How info spreads
          │               │                 │
          └───────────────┴─────────────────┘
              The communication substrate of every system
```

| Topic | Key contribution | Limitation |
|---|---|---|
| Message-Passing & RPC | Familiar call/response across the network | RPC's transparency is an illusion |
| Delivery Semantics | Precise guarantees under loss/duplication | "Exactly-once" needs idempotency tricks |
| Queues & Event Streaming | Durable, decoupled, replayable messaging | Adds operational complexity |
| Pub/Sub & Broadcast | One-to-many dissemination | Stronger ordering ⇒ consensus cost |

---

## Message-Passing and RPC

**Message-passing** is the fundamental communication model: nodes exchange discrete messages, either **asynchronously** (fire-and-forget) or as **synchronous** request/response. **Remote Procedure Call (RPC)** — e.g., **gRPC** — dresses a network round-trip to look like a local function call. This convenience is also a trap: unlike local calls, RPCs can be slow, fail partially, time out, and require **serialization** (Protobuf, Avro) of arguments.

> **Intuition:** RPC tries to hide the network, but the network won't stay hidden. A local call never "times out" or "half-succeeds"; an RPC can. Always attach a **deadline/context**, expect failures, and make operations **idempotent** so a retried RPC doesn't double-charge a customer. Treat the network as a first-class part of the API, not an implementation detail.

| Concept | Why it matters |
|---|---|
| **Sync vs. async messaging** | Blocking round-trip vs. fire-and-forget |
| **RPC (gRPC)** | Structured, typed request/response |
| **Serialization** | Protobuf/Avro define the wire format |
| **Timeouts & deadlines** | Prevent unbounded blocking on failures |
| **Idempotency keys** | Make retried requests safe |

```go
// gRPC-style call with a deadline and idempotency key
ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
defer cancel()

resp, err := client.Charge(ctx, &pb.ChargeRequest{
    IdempotencyKey: "order-4521",       // dedupe retries server-side
    AmountCents:    1999,
})
if err != nil {
    // may be timeout, partial failure, or transport error — retry safely
}
```

**(See [`01-message-passing-and-rpc.md`](depth/05-messaging-and-communication/01-message-passing-and-rpc.md).)**

---

## Delivery Semantics

When you send a message over an unreliable network, what's guaranteed? **At-most-once**: the message is delivered zero or one times (never duplicated, but may be lost). **At-least-once**: delivered one or more times (never lost, but may duplicate). **Exactly-once**: delivered precisely once — impossible at the transport layer, but achievable *end-to-end* via **idempotent consumers** and **deduplication**. The **outbox/inbox** patterns make this reliable across a database and a message broker.

> **Intuition:** you can't have exactly-once delivery, but you can have exactly-once *effect*. Combine at-least-once delivery (retry until acked) with idempotent processing (dedupe by message ID) and duplicates become harmless. That's "effectively-once" — the pragmatic gold standard. The choice of semantics is a design decision, not a network feature.

| Semantic | Guarantee | Use when |
|---|---|---|
| **At-most-once** | No duplicates; may lose | Metrics, best-effort telemetry |
| **At-least-once** | No loss; may duplicate | Most systems, with idempotent consumers |
| **Exactly-once (effect)** | No loss, no duplicate effect | Payments, ledgers (via dedup) |

```python
seen_ids: set[str] = set()

def handle(msg_id: str, payload: dict) -> None:
    if msg_id in seen_ids:      # dedupe → idempotent processing
        return                  # duplicate delivery is harmless
    seen_ids.add(msg_id)
    process(payload)            # at-least-once + dedup = effectively-once
```

**(See [`02-delivery-semantics.md`](depth/05-messaging-and-communication/02-delivery-semantics.md).)**

---

## Message Queues and Event Streaming

**Message queues** (RabbitMQ) and **event streaming logs** (Kafka) decouple producers from consumers. A **queue** delivers each message to one consumer and typically removes it after ack. A **log** is an append-only, replayable sequence split into **partitions**; **consumer groups** track their position via **offsets** and can rewind. Both provide **backpressure**, and route unprocessable messages to a **dead-letter queue (DLQ)**.

> **Intuition:** a queue is a to-do list where each task is claimed by one worker and crossed off. A log (Kafka) is a durable journal you can replay from any point — great for event sourcing, multiple independent consumers, and reprocessing. Ordering is guaranteed *within* a partition, not across partitions, so choose your partition key to keep related events together.

| Concept | Why it matters |
|---|---|
| **Queue vs. log** | Consume-and-delete vs. replayable stream |
| **Partitions** | Parallelism + per-partition ordering |
| **Offsets** | Consumer position; enables replay |
| **Consumer groups** | Scale-out consumption with load balancing |
| **Backpressure & DLQ** | Flow control and poison-message handling |

```
Kafka topic "orders" (3 partitions), ordering per partition:
  P0: [o1][o4][o7]      ← consumer A (group G)
  P1: [o2][o5][o8]      ← consumer B (group G)
  P2: [o3][o6][o9]      ← consumer C (group G)
  offset points to next unread record; rewind to replay
```

**(See [`03-message-queues-and-event-streaming.md`](depth/05-messaging-and-communication/03-message-queues-and-event-streaming.md).)**

---

## Publish-Subscribe and Broadcast

**Publish-subscribe** decouples senders from receivers: publishers emit to a topic, and all subscribers receive a copy. **Broadcast** primitives come in strengths: **best-effort** (deliver if you can), **reliable** (all correct nodes deliver or none), **causal-order** (respect happened-before), and **total-order / atomic broadcast** (all nodes deliver the same messages in the same order). **Gossip/epidemic** protocols disseminate information robustly at scale.

> **Intuition:** pub/sub is a radio broadcast — tune in to a channel and receive whatever's aired. The ordering guarantees form a ladder: best-effort is cheap but lossy; atomic broadcast is the strong one where everyone agrees on the exact sequence — and (crucially) it's *equivalent to consensus*, so it carries the same cost. Gossip trades strong guarantees for scalability and resilience: nodes randomly share news until it saturates the cluster.

| Broadcast type | Guarantee | Cost |
|---|---|---|
| **Best-effort** | Deliver if sender doesn't crash | Cheapest |
| **Reliable** | All-or-none among correct nodes | Moderate |
| **Causal-order** | Respects happened-before | Moderate |
| **Total-order (atomic)** | Same messages, same order everywhere | Consensus-level |

```
Gossip (epidemic) dissemination:
  round 0: A knows news
  round 1: A→B, A→C
  round 2: B→D, C→E, A→F ...   (spreads in O(log N) rounds)
```

**(See [`04-publish-subscribe-and-broadcast.md`](depth/05-messaging-and-communication/04-publish-subscribe-and-broadcast.md).)**

---

## Glossary of key terms (Phase 5)

| Term | Definition |
|---|---|
| **Message passing** | Communication by sending discrete messages |
| **RPC** | Remote Procedure Call; a network call styled as a function call |
| **Serialization** | Encoding structured data for the wire (Protobuf/Avro) |
| **Deadline / timeout** | A bound on how long a call may block |
| **Idempotency key** | An ID letting the receiver dedupe retries |
| **At-most-once** | Delivery zero or one times (may lose) |
| **At-least-once** | Delivery one or more times (may duplicate) |
| **Exactly-once (effect)** | No loss and no duplicated effect (via dedup) |
| **Outbox pattern** | Atomically persist state + outgoing message |
| **Message queue** | Broker delivering each message to one consumer |
| **Event log** | Append-only, replayable, partitioned stream (Kafka) |
| **Offset** | A consumer's position in a partition |
| **Consumer group** | A set of consumers sharing a subscription |
| **Dead-letter queue** | Where unprocessable messages are parked |
| **Atomic broadcast** | Total-order reliable delivery; equals consensus |

---

## Common pitfalls (Phase 5)

- **Treating RPC as a local call** — ignoring timeouts, partial failure, and retries.
- **Expecting the network to give exactly-once** — it can't; achieve it with idempotency + dedup.
- **Assuming global ordering from a partitioned log** — order holds only within a partition.
- **Unbounded queues** — memory blowup; use bounded buffers and backpressure.
- **No dead-letter handling** — a poison message blocks the whole consumer.
- **Non-idempotent consumers under at-least-once** — duplicates cause double effects.

---

## Best practices & when to use what

| Need | Use |
|---|---|
| Structured request/response | gRPC with deadlines + idempotency keys |
| Never lose a message | At-least-once + idempotent consumers |
| Replay / multiple consumers | Event log (Kafka) with offsets |
| Simple task distribution | Work queue (RabbitMQ) with acks + DLQ |
| One-to-many notifications | Pub/sub topics |
| Everyone in the same order | Atomic broadcast (accept the consensus cost) |
| Robust dissemination at scale | Gossip/epidemic protocols |

## Recommended learning order within Phase 5

```
Message-Passing & RPC → Delivery Semantics →
Message Queues & Event Streaming → Pub/Sub & Broadcast →
(Phase 6: Fault Tolerance and Recovery)
```

## Further reading

- Birman & Joseph (1987), *Reliable Communication in the Presence of Failures (virtual synchrony)*.
- Kreps (2013), *The Log: What every software engineer should know about real-time data*.
- Kreps et al. (2011), *Kafka: A Distributed Messaging System for Log Processing*.
- Defago, Schiper & Urban (2004), *Total Order Broadcast and Multicast Algorithms: A Survey*.
- Kleppmann (2017), *Designing Data-Intensive Applications*, Chapters 4 & 11.
