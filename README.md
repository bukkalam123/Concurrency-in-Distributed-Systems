# Learning Concurrency in Distributed Systems — Roadmap

> A structured, incremental learning path covering concurrency in distributed systems from the theoretical foundations of time, order, and consistency through consensus, coordination, messaging, fault tolerance, and production-grade distributed data systems. This roadmap focuses on how independent processes coordinate correctly despite concurrency, partial failure, and unreliable networks — for machine-learning topics, see the [Machine Learning roadmap](../Machine-Learning/README.md).

---

## Phase 1: Concurrency Foundations

### 1. Processes, Threads, and Goroutines
- **What you'll learn:** Processes vs. threads vs. lightweight tasks (goroutines, green threads), the shared-memory vs. message-passing models, context switching, cooperative vs. preemptive scheduling, and the M:N scheduler. Why concurrency is not parallelism, and how a single machine juggles thousands of concurrent activities.

### 2. Synchronization Primitives
- **What you'll learn:** Mutexes, read-write locks, semaphores, condition variables, monitors, atomic operations, and memory barriers. Critical sections, mutual exclusion, and the happens-before relation. How to protect shared state — and why the smallest correct critical section wins.

### 3. Race Conditions, Deadlocks, and Livelocks
- **What you'll learn:** Data races vs. race conditions, the classic hazards (lost updates, dirty reads), the four Coffman conditions for deadlock, lock ordering, deadlock detection and avoidance, livelock, starvation, and priority inversion. How to reason about — and eliminate — concurrency bugs.

### 4. The Memory Model and Happens-Before
- **What you'll learn:** Sequential consistency, relaxed memory models, compiler and CPU reordering, the happens-before relation, acquire/release semantics, and language memory models (Go, Java, C++). Why "it worked on my machine" is a dangerous sentence in concurrent code.

---

## Phase 2: Distributed System Fundamentals

### 5. The Distributed Systems Model
- **What you'll learn:** What makes a system distributed, the fallacies of distributed computing, synchronous vs. asynchronous vs. partially-synchronous models, crash-stop vs. crash-recovery vs. Byzantine failure models, and the fair-loss / reliable link abstractions. The mental frame for everything that follows.

### 6. Time, Clocks, and Ordering
- **What you'll learn:** Physical clocks and clock skew, NTP, Lamport logical clocks, vector clocks, hybrid logical clocks (HLC), causality and the "happened-before" relation across nodes, and total vs. partial order. Why you must never trust wall-clock time to order events across machines.

### 7. Failure Detection
- **What you'll learn:** Heartbeats, timeouts, the impossibility of perfectly detecting crashes in an asynchronous network, completeness vs. accuracy properties, phi-accrual failure detectors, and gossip-based membership (SWIM). How systems decide that a peer is "dead" — and why they're sometimes wrong.

### 8. The CAP Theorem and Beyond
- **What you'll learn:** Consistency, Availability, Partition tolerance and the real meaning of CAP, why "pick two" is an oversimplification, PACELC (latency vs. consistency when there's no partition), and how real systems make these tradeoffs. The fundamental limits every distributed design negotiates.

---

## Phase 3: Consistency and Replication

### 9. Consistency Models
- **What you'll learn:** Linearizability (strong consistency), sequential consistency, causal consistency, eventual consistency, read-your-writes, monotonic reads, and the consistency-model hierarchy. The precise vocabulary for what guarantees a system actually provides.

### 10. Replication Strategies
- **What you'll learn:** Single-leader (primary-backup), multi-leader, and leaderless replication; synchronous vs. asynchronous replication; replication lag and its anomalies; read/write quorums (`R + W > N`); and handling failover. How data is copied across nodes without losing correctness.

### 11. Quorums and Consistency Tuning
- **What you'll learn:** Quorum reads and writes, sloppy quorums and hinted handoff, read repair and anti-entropy, tunable consistency (à la Dynamo/Cassandra), and the tradeoffs between durability, availability, and latency. How to dial consistency up or down per operation.

### 12. Conflict Resolution and CRDTs
- **What you'll learn:** Concurrent-update conflicts, last-write-wins (and its dangers), version vectors, Conflict-free Replicated Data Types (CRDTs — G-counters, PN-counters, OR-sets, LWW-registers), and operational vs. state-based CRDTs. How to merge concurrent updates automatically and correctly.

---

## Phase 4: Consensus and Coordination

### 13. The Consensus Problem
- **What you'll learn:** The formal consensus problem (agreement, validity, termination), the FLP impossibility result, why consensus underlies leader election, atomic broadcast, and replicated state machines, and how randomization/partial synchrony sidesteps FLP. The theoretical heart of distributed coordination.

### 14. Paxos
- **What you'll learn:** Basic Paxos (proposers, acceptors, learners), the two-phase prepare/accept protocol, quorum intersection, Multi-Paxos for a stream of decisions, and why Paxos is famously hard to understand and implement. The foundational consensus algorithm.

### 15. Raft
- **What you'll learn:** Leader election, log replication, safety invariants (Election Safety, Leader Append-Only, Log Matching, Leader Completeness, State Machine Safety), terms as a logical clock, membership changes, and log compaction/snapshots. Consensus designed for understandability — the modern default.

### 16. Leader Election and Coordination Services
- **What you'll learn:** Leader election patterns, the Bully and Ring algorithms, ZooKeeper/Zab and etcd, distributed configuration, service discovery, and coordination recipes (barriers, queues, group membership). The coordination "kernel" that many systems build on.

### 17. Distributed Locks and Fencing
- **What you'll learn:** Distributed mutual exclusion, lease-based locks, why a lock alone is unsafe (GC pauses, clock skew), **fencing tokens**, the pitfalls of Redlock, and safe patterns for exclusive access. Why "I hold the lock" is never enough on its own.

---

## Phase 5: Messaging and Communication

### 18. Message-Passing and RPC
- **What you'll learn:** Synchronous vs. asynchronous messaging, request/response RPC (gRPC), the illusion (and leakiness) of transparent RPC, serialization (Protobuf, Avro), timeouts, and idempotency keys. How nodes actually talk to each other.

### 19. Delivery Semantics
- **What you'll learn:** At-most-once, at-least-once, and exactly-once (effectively-once) delivery, deduplication, idempotent consumers, message ordering guarantees, and the outbox/inbox patterns. Why "exactly-once" is subtle and usually achieved through idempotency, not magic.

### 20. Message Queues and Event Streaming
- **What you'll learn:** Queues vs. logs (RabbitMQ vs. Kafka), partitions and consumer groups, offsets and replay, ordering within partitions, backpressure and flow control, and dead-letter queues. The backbone of asynchronous, decoupled architectures.

### 21. Publish-Subscribe and Broadcast
- **What you'll learn:** Pub/sub patterns, best-effort vs. reliable vs. causal vs. total-order broadcast (atomic broadcast), gossip/epidemic protocols for dissemination, and how broadcast relates to consensus. How information spreads across a cluster.

---

## Phase 6: Fault Tolerance and Recovery

### 22. Failure Models and Resilience Patterns
- **What you'll learn:** Partial failure, timeouts, retries with exponential backoff and jitter, circuit breakers, bulkheads, load shedding, graceful degradation, and idempotent retry design. How to keep serving when parts of the system are broken.

### 23. Distributed Transactions
- **What you'll learn:** ACID across nodes, two-phase commit (2PC) and its blocking problem, three-phase commit, the Saga pattern (choreography vs. orchestration) with compensating actions, and try-confirm/cancel (TCC). How to keep multi-node operations atomic — or fake it safely.

### 24. Checkpointing, Logging, and Recovery
- **What you'll learn:** Write-ahead logging (WAL), snapshots and log compaction, consistent global snapshots (Chandy-Lamport), rollback recovery, and state-machine replay. How systems survive crashes without losing or corrupting data.

### 25. Partitioning, Sharding, and Rebalancing
- **What you'll learn:** Horizontal partitioning strategies (range, hash, consistent hashing), hot spots and skew, rebalancing without downtime, request routing, and secondary indexes across partitions. How to scale state beyond a single machine.

---

## Phase 7: Applied Distributed Systems

### 26. Designing a Replicated Key-Value Store
- **What you'll learn:** End-to-end design of a fault-tolerant KV store: replication, consistency choices, membership, failure handling, and read/write paths — synthesizing consensus, replication, and coordination into one system. The canonical distributed-systems capstone.

### 27. Distributed Databases and Storage
- **What you'll learn:** Shared-nothing architectures, distributed SQL (Spanner, CockroachDB) vs. NoSQL (Dynamo, Cassandra), TrueTime and externally-consistent transactions, distributed query execution, and storage engines (LSM trees vs. B-trees). How production data systems combine everything.

### 28. Stream Processing and Data Pipelines
- **What you'll learn:** Stateful stream processing, windowing (tumbling, sliding, session), event-time vs. processing-time, watermarks, exactly-once stream processing (Flink, Kafka Streams), and the Lambda vs. Kappa architectures. How to compute continuously over unbounded data.

### 29. Coordination-Avoiding and Scalable Designs
- **What you'll learn:** When you can avoid coordination entirely (the CALM theorem, monotonicity), invariant confluence, sharding to minimize cross-shard operations, and cell-based architectures. How the best-scaling systems coordinate as little as possible.

### 30. Observability and Testing Distributed Systems
- **What you'll learn:** Distributed tracing, metrics, and structured logging with correlation IDs; deterministic simulation testing; property-based testing of safety/liveness; fault injection and chaos engineering; and Jepsen-style consistency testing. How to gain confidence that a distributed system is actually correct.

---

## Phase 8: Advanced Topics

### 31. Byzantine Fault Tolerance
- **What you'll learn:** The Byzantine Generals Problem, PBFT, the `3f + 1` bound, quorum certificates, and modern BFT (Tendermint, HotStuff). How systems agree even when some nodes lie or are compromised.

### 32. Blockchain and Decentralized Consensus
- **What you'll learn:** Nakamoto consensus, proof-of-work and proof-of-stake, the longest-chain rule, finality vs. probabilistic finality, forks, and how these relate to classical BFT. Consensus at internet scale among mutually distrusting parties.

### 33. Formal Methods and Verification
- **What you'll learn:** Specifying protocols with TLA+/PlusCal, model checking with TLC, invariants and temporal properties (safety and liveness), refinement, and where formal methods pay off in practice. How to prove a protocol correct before writing code.

### 34. Performance, Scalability, and the Physics of Distributed Systems
- **What you'll learn:** Latency vs. throughput, tail latency and the `p99` problem, Amdahl's and Universal Scalability laws, the cost of coordination, contention and queueing theory, and speed-of-light limits. Why adding nodes doesn't linearly add performance — and how to measure what matters.

---

## Recommended Learning Order

```
Concurrency Foundations (1-4)
    → Distributed System Fundamentals (5-8)
        → Consistency and Replication (9-12)
            → Consensus and Coordination (13-17)
                → Messaging and Communication (18-21)
                    → Fault Tolerance and Recovery (22-25)
                        → Applied Distributed Systems (26-30)
                            → Advanced Topics (31-34)
```

Each phase builds on the previous one. The concurrency and time/ordering foundations are essential — skipping them leads to cargo-cult distributed systems where you use tools (Raft, Kafka, ZooKeeper) without understanding the guarantees they provide or the failure modes they don't cover.

---

## How This Relates to Other Roadmaps

```
                    ┌──────────────────────────┐
                    │  Concurrency in          │ ← YOU ARE HERE
                    │  Distributed Systems     │
                    └────────────┬─────────────┘
                                 │
              ┌──────────────────┼──────────────────┐
              ▼                  ▼                  ▼
    ┌─────────────────┐ ┌────────────────┐ ┌─────────────────┐
    │ Machine         │ │ Databases /     │ │ MLOps /          │
    │ Learning        │ │ Storage Systems │ │ Kubernetes       │
    │ (distributed    │ │ (replication,   │ │ (orchestration,  │
    │  training)      │ │  transactions)  │ │  scheduling)     │
    └─────────────────┘ └────────────────┘ └─────────────────┘
```

- **Concurrency in Distributed Systems** provides the coordination and correctness foundations that scalable systems build on.
- **Machine Learning** (`../Machine-Learning/README.md`) relies on these ideas for distributed and parallel training at scale.
- **Kubernetes / MLOps** roadmaps cover the orchestration layer that schedules and heals the distributed workloads described here.
