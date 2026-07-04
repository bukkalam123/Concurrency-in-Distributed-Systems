# 7. Applied Distributed Systems

Everything so far — concurrency, time, consistency, consensus, messaging, fault tolerance — was preparation. This phase puts it together into real systems. It covers **designing a replicated key-value store** (the canonical capstone that forces every prior concept into one design), **distributed databases and storage** (how production data systems combine these ideas), **stream processing and data pipelines** (continuous computation over unbounded data), **coordination-avoiding and scalable designs** (the art of coordinating *less*), and **observability and testing distributed systems** (how you gain confidence any of this is actually correct).

The progression is deliberate: **the KV store** is the synthesis exercise where you make concrete choices about replication, consistency, and failure handling. **Distributed databases** show how mature systems (Spanner, Dynamo, Cassandra, CockroachDB) resolve those choices at scale. **Stream processing** extends from stored state to computation-in-motion. **Coordination-avoidance** is the senior insight that the fastest systems are the ones that coordinate least. **Observability and testing** is the discipline that separates "seems to work" from "provably correct under fault injection."

> **Mental model for the phase:** if the earlier phases taught you carpentry (joints, tools, materials), this phase is building actual houses and inspecting them. **The KV store** is your first house, where you decide the foundation depth (consistency) and how many supports (replicas). **Distributed databases** are the architectural styles of master builders. **Stream processing** is plumbing that carries a continuous flow rather than a filled tank. **Coordination-avoidance** is the principle that the sturdiest, cheapest houses need the fewest load-bearing shared walls. **Observability and testing** is the building inspector with X-ray vision and a wrecking ball, deliberately stressing the structure to prove it stands.

---

## How applied distributed systems connect

```
   ┌──────────────────────────────────────────────────────────┐
   │ KV STORE:      Replication + Consistency + Failure (synth)│
   ├──────────────────────────────────────────────────────────┤
   │ DATABASES:     Spanner · Dynamo · Cassandra · CockroachDB │
   ├──────────────────────────────────────────────────────────┤
   │ STREAMS:       Windowing · Watermarks · Exactly-once      │
   ├──────────────────────────────────────────────────────────┤
   │ COORD-AVOID:   CALM · Monotonicity · Invariant confluence │
   ├──────────────────────────────────────────────────────────┤
   │ OBSERVABILITY: Tracing · Sim testing · Chaos · Jepsen     │
   └──────────────────────────────────────────────────────────┘
          ▲               ▲                 ▲
          │               │                 │
   Build a system    Learn from prod    Prove it correct
          │               │                 │
          └───────────────┴─────────────────┘
              From theory to production systems
```

| Topic | Key contribution | Limitation |
|---|---|---|
| Replicated KV Store | Synthesizes all prior concepts | Design tradeoffs have no single answer |
| Distributed Databases | Production-proven architectures | Complex; each optimizes different goals |
| Stream Processing | Continuous, stateful computation | Exactly-once and time semantics are subtle |
| Coordination-Avoidance | Scales by minimizing coordination | Only applies to monotonic/confluent logic |
| Observability & Testing | Confidence in correctness | Hard to test all interleavings/faults |

---

## Designing a Replicated Key-Value Store

The **replicated key-value store** is the classic distributed-systems capstone. Designing one forces you to make concrete every earlier decision: How many **replicas** (N)? **Single-leader** or **leaderless**? What **consistency** (linearizable via consensus, or eventual via quorums)? How do you handle **membership**, **failure detection**, **read/write paths**, and **repair**? It's where consensus, replication, and coordination stop being separate chapters and become one system.

> **Intuition:** building a KV store is like assembling a band from soloists. Consensus (Raft) is the drummer keeping everyone in time; replication is the harmony; failure detection is noticing when a member stops playing; quorums decide when the song "counts." The design choices — CP vs. AP, sync vs. async replication — are the genre you're committing to.

| Decision | Options |
|---|---|
| **Consistency** | Linearizable (Raft) vs. eventual (quorum) |
| **Replication** | Single-leader vs. leaderless |
| **Durability** | Sync vs. async replication; WAL |
| **Membership** | Static config vs. gossip/consensus-managed |
| **Read path** | Leader-only, quorum, or any-replica (stale) |

```
Write path (Raft-backed CP store):
  client → leader → append to log → replicate to majority → commit → apply → ack

Read path options:
  linearizable: read via leader (or ReadIndex)
  bounded-stale: read from any follower (faster, may lag)
```

**(See [`01-designing-a-replicated-key-value-store.md`](depth/07-applied-distributed-systems/01-designing-a-replicated-key-value-store.md).)**

---

## Distributed Databases and Storage

Production **distributed databases** embody these tradeoffs. **Dynamo/Cassandra** (AP): leaderless, tunable quorums, eventual consistency. **Google Spanner** (CP): globally-distributed, externally-consistent transactions using **TrueTime** (bounded-uncertainty physical clocks). **CockroachDB**: Spanner-inspired, Raft per range, distributed SQL. Under the hood, storage engines choose **LSM trees** (write-optimized) vs. **B-trees** (read-optimized); architectures are **shared-nothing**.

> **Intuition:** every distributed database is a set of answers to the questions you faced designing the KV store — just battle-tested at scale. Spanner's clever move is making clock *uncertainty* explicit (TrueTime returns an interval, and it waits out the uncertainty) to achieve external consistency globally — turning the enemy (clock skew) into a bounded, manageable quantity.

| System | CAP style | Signature idea |
|---|---|---|
| **Dynamo / Cassandra** | AP | Leaderless, tunable quorums, gossip |
| **Spanner** | CP | TrueTime + externally-consistent txns |
| **CockroachDB** | CP | Raft per range + distributed SQL |
| **HBase / Bigtable** | CP | Range-partitioned, single-writer regions |

```
LSM tree (write-optimized):  writes → memtable → flush → SSTables → compaction
B-tree (read-optimized):     balanced on-disk tree, in-place updates
Shared-nothing:              each node owns its data; no shared disk/memory
```

**(See [`02-distributed-databases-and-storage.md`](depth/07-applied-distributed-systems/02-distributed-databases-and-storage.md).)**

---

## Stream Processing and Data Pipelines

**Stream processing** computes continuously over unbounded data. It's **stateful** (aggregations, joins) and must reason about **time**: **event-time** (when it happened) vs. **processing-time** (when observed). **Windows** (tumbling, sliding, session) bound aggregations; **watermarks** track progress in event-time and decide when a window is "complete" despite late data. **Exactly-once** processing (Flink, Kafka Streams) combines checkpointing with idempotent/transactional sinks. The **Lambda** and **Kappa** architectures organize batch vs. streaming.

> **Intuition:** batch processing is a photograph; stream processing is a live video feed you must summarize as it flows. The hard part is time: events arrive late and out of order, so a **watermark** is your best guess of "we've probably seen everything up to time T," letting you close a window and emit results — while still handling stragglers.

| Concept | Why it matters |
|---|---|
| **Event-time vs. processing-time** | Correctness under delays/reordering |
| **Windows (tumbling/sliding/session)** | Bounding aggregation over a stream |
| **Watermarks** | Deciding when a window is complete |
| **Exactly-once processing** | Correct results despite failures/replays |
| **Lambda vs. Kappa** | Batch+stream vs. stream-only architectures |

```
Event-time windowing with watermark:
  events:  [t=1][t=3][t=2 (late)] ...
  watermark advances to T ⇒ close window [0,T), emit result
  late event after watermark → side output / allowed lateness
```

**(See [`03-stream-processing-and-data-pipelines.md`](depth/07-applied-distributed-systems/03-stream-processing-and-data-pipelines.md).)**

---

## Coordination-Avoiding and Scalable Designs

The most scalable systems coordinate as *little* as possible, because coordination costs latency and limits availability. The **CALM theorem** (Consistency As Logical Monotonicity) states that a program can be computed without coordination *if and only if* it is **monotonic** (adding inputs never retracts outputs). **Invariant confluence** identifies which application invariants can be maintained without coordination. Techniques include sharding to avoid cross-shard operations and **cell-based** architectures for fault isolation.

> **Intuition:** coordination (locks, consensus) is expensive — it serializes and adds round-trips. CALM gives a precise rule for when you can skip it: if your computation only *grows* (like a set you only add to, or a counter that only increases), replicas can proceed independently and still agree. The design goal becomes: reshape your problem to be monotonic, and coordinate only for the truly non-monotonic parts.

| Concept | Why it matters |
|---|---|
| **CALM theorem** | Precise condition for coordination-free correctness |
| **Monotonicity** | Outputs only grow ⇒ no coordination needed |
| **Invariant confluence** | Which invariants survive concurrent execution |
| **Sharding for locality** | Keep operations within a single shard |
| **Cell-based architecture** | Isolate failures into independent cells |

```
Monotonic (coordination-free):  set-union, max, grow-only counter (CRDTs!)
Non-monotonic (needs coord.):   "unique username", "account balance ≥ 0"
Strategy: make the hot path monotonic; coordinate only the rare invariant checks
```

**(See [`04-coordination-avoiding-and-scalable-designs.md`](depth/07-applied-distributed-systems/04-coordination-avoiding-and-scalable-designs.md).)**

---

## Observability and Testing Distributed Systems

You cannot debug a distributed system by staring at one machine. **Observability** combines **distributed tracing** (follow a request across services via correlation IDs), **metrics** (latency, throughput, error rates, queue depth), and **structured logs**. **Testing** goes beyond unit tests: **deterministic simulation testing** (virtual clock + controllable network for reproducible runs), **property-based testing** of safety/liveness, **fault injection** and **chaos engineering** (kill nodes, partition networks in production), and **Jepsen**-style consistency checking.

> **Intuition:** a distributed bug often only appears under a specific interleaving of messages, a partition at a precise moment, or a clock skew. You can't wait for it in production. Deterministic simulation lets you replay the exact failing schedule; chaos engineering deliberately injects the failures you fear; Jepsen hammers your "linearizable" claim until it cracks. Confidence comes from *provoking* failure, not avoiding it.

| Technique | Purpose |
|---|---|
| **Distributed tracing** | Follow one request across many services |
| **Metrics (RED/USE)** | Quantify latency, errors, saturation |
| **Deterministic simulation** | Reproducible testing of concurrency/faults |
| **Property-based testing** | Check safety/liveness over many inputs |
| **Chaos engineering / Jepsen** | Inject faults; verify consistency claims |

```
Distributed trace of one request (correlation id abc-123):
  [gateway 5ms] → [auth 12ms] → [order-svc 40ms] → [db 18ms]
  spans stitched by trace id reveal where latency/errors originate
```

**(See [`05-observability-and-testing-distributed-systems.md`](depth/07-applied-distributed-systems/05-observability-and-testing-distributed-systems.md).)**

---

## Glossary of key terms (Phase 7)

| Term | Definition |
|---|---|
| **Replicated KV store** | A key-value store copied across nodes for fault tolerance |
| **ReadIndex** | A Raft technique for linearizable reads without a log write |
| **Shared-nothing** | Architecture where nodes share no memory/disk |
| **TrueTime** | Spanner's clock API returning a bounded time interval |
| **LSM tree** | Write-optimized log-structured merge storage engine |
| **B-tree** | Read-optimized balanced on-disk index |
| **Event-time** | The time an event actually occurred |
| **Watermark** | An estimate that all events up to time T have arrived |
| **Tumbling window** | Fixed, non-overlapping time windows |
| **Exactly-once processing** | Correct results despite failures (via checkpoints) |
| **Lambda architecture** | Combined batch + speed layers |
| **Kappa architecture** | Stream-only processing architecture |
| **CALM theorem** | Monotonic programs need no coordination |
| **Invariant confluence** | Invariants preservable without coordination |
| **Chaos engineering** | Deliberately injecting faults to test resilience |
| **Jepsen** | A framework for testing distributed consistency claims |

---

## Common pitfalls (Phase 7)

- **Serving linearizable reads from followers** — followers lag; use leader/ReadIndex.
- **Mixing event-time and processing-time** — produces wrong window results.
- **Assuming stream "exactly-once" is free** — it needs checkpointing + idempotent/transactional sinks.
- **Coordinating on the hot path unnecessarily** — kills scalability; apply CALM.
- **Testing only the happy path** — distributed bugs hide in failure interleavings.
- **No correlation IDs** — impossible to trace a request across services.
- **Trusting a "linearizable" label without Jepsen-style verification** — many claims fail under test.

---

## Best practices & when to use what

| Need | Use |
|---|---|
| Strongly-consistent store | Raft-backed KV (leader reads / ReadIndex) |
| Global, externally-consistent txns | Spanner/CockroachDB-style + TrueTime/HLC |
| Highly-available store | Dynamo/Cassandra-style AP + CRDTs |
| Continuous computation | Stream processor with event-time + watermarks |
| Maximum scalability | Coordination-avoiding (CALM) monotonic design |
| Confidence in correctness | Deterministic sim + chaos + Jepsen |
| Debug cross-service latency | Distributed tracing with correlation IDs |

## Recommended learning order within Phase 7

```
Replicated KV Store → Distributed Databases & Storage →
Stream Processing & Pipelines → Coordination-Avoiding Designs →
Observability & Testing →
(Phase 8: Advanced Topics)
```

## Further reading

- Corbett et al. (2012), *Spanner: Google's Globally-Distributed Database*.
- Lakshman & Malik (2010), *Cassandra: A Decentralized Structured Storage System*.
- Carbone et al. (2015), *Apache Flink: Stream and Batch Processing in a Single Engine*.
- Hellerstein & Alvaro (2019), *Keeping CALM: When Distributed Consistency is Easy*.
- Kingsbury, *Jepsen* analyses — https://jepsen.io
- Kleppmann (2017), *Designing Data-Intensive Applications*, Chapters 10–12.
