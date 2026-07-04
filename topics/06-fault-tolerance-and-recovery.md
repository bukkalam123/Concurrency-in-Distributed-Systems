# 6. Fault Tolerance and Recovery

In a distributed system, failure is not an exception — it is the steady state. At any moment some node is crashing, some link is dropping packets, some disk is filling, and some GC pause is freezing a process. This phase is about building systems that keep working correctly *anyway*. It covers **failure models and resilience patterns** (timeouts, retries, circuit breakers, bulkheads), **distributed transactions** (2PC, Sagas, TCC), **checkpointing, logging, and recovery** (WAL, snapshots, consistent global snapshots), and **partitioning, sharding, and rebalancing** (scaling state without downtime).

The progression is deliberate: **resilience patterns** are the everyday defenses that stop one failure from cascading into an outage. **Distributed transactions** tackle the hardest correctness problem — keeping a multi-node operation atomic. **Checkpointing and recovery** ensure that when a node *does* crash, it comes back with consistent state. **Partitioning** lets you grow beyond one machine while still surviving failures of any shard.

> **Mental model for the phase:** think of fault tolerance as running a hospital that must never fully close. **Resilience patterns** are triage and isolation: if one ward is overwhelmed, seal it off (bulkhead), stop admitting there (circuit breaker), and reroute patients (retry/failover) so the whole hospital doesn't collapse. **Distributed transactions** are coordinating a surgery across multiple specialists who must all commit or all abort — no half-finished operations. **Checkpointing and recovery** are the detailed medical records that let a new doctor pick up exactly where the last one left off after a shift change (crash). **Partitioning** is opening more hospitals across the city so no single one is a bottleneck or single point of failure.

---

## How fault tolerance and recovery connect

```
   ┌──────────────────────────────────────────────────────────┐
   │ RESILIENCE:    Timeouts · Retries · Circuit breaker · Bulkhead│
   ├──────────────────────────────────────────────────────────┤
   │ TRANSACTIONS:  2PC · 3PC · Sagas · TCC · Compensation     │
   ├──────────────────────────────────────────────────────────┤
   │ RECOVERY:      WAL · Snapshots · Chandy-Lamport · Replay  │
   ├──────────────────────────────────────────────────────────┤
   │ PARTITIONING:  Hash/Range · Consistent hashing · Rebalance│
   └──────────────────────────────────────────────────────────┘
          ▲               ▲                 ▲
          │               │                 │
   Survive failures  Stay atomic       Come back clean
          │               │                 │
          └───────────────┴─────────────────┘
              Keeping the system correct under failure
```

| Topic | Key contribution | Limitation |
|---|---|---|
| Resilience Patterns | Contain failures; prevent cascades | Add latency/complexity; need tuning |
| Distributed Transactions | Multi-node atomicity | 2PC blocks; Sagas relax isolation |
| Checkpointing & Recovery | Consistent state after crashes | Snapshot cost; replay time |
| Partitioning & Rebalancing | Scale state across nodes | Hot spots; rebalancing overhead |

---

## Failure Models and Resilience Patterns

**Partial failure** — some components fail while others keep running — is what makes distributed systems hard. Resilience patterns contain the damage: **timeouts** bound waiting; **retries** with **exponential backoff and jitter** recover from transient faults without stampeding; **circuit breakers** stop hammering a failing dependency; **bulkheads** isolate resource pools; **load shedding** and **graceful degradation** preserve core function under overload.

> **Intuition:** the enemy is the *cascading failure* — one slow service exhausts callers' threads, which back up their callers, until the whole system is down. Circuit breakers "trip" to fail fast instead of piling on. Backoff-with-jitter prevents the "thundering herd" where every client retries in lockstep. Retries must be **idempotent**, or you'll cause double side-effects.

| Pattern | Purpose |
|---|---|
| **Timeout** | Bound how long you wait on a dependency |
| **Retry + backoff + jitter** | Recover from transient faults, avoid stampede |
| **Circuit breaker** | Fail fast when a dependency is down |
| **Bulkhead** | Isolate resource pools to contain failure |
| **Load shedding / degradation** | Drop non-critical work to survive overload |

```python
import random, time

def retry_with_backoff(fn, max_attempts=5, base=0.1, cap=5.0):
    for attempt in range(max_attempts):
        try:
            return fn()  # fn MUST be idempotent
        except TransientError:
            if attempt == max_attempts - 1:
                raise
            sleep = min(cap, base * 2 ** attempt) * (0.5 + random.random())  # jitter
            time.sleep(sleep)
```

**(See [`01-failure-models-and-resilience-patterns.md`](depth/06-fault-tolerance-and-recovery/01-failure-models-and-resilience-patterns.md).)**

---

## Distributed Transactions

A **distributed transaction** makes an operation spanning multiple nodes **atomic** — all commit or all abort. **Two-phase commit (2PC)** uses a coordinator: phase 1 asks all participants to *prepare* (vote), phase 2 tells them to *commit* or *abort*. 2PC is correct but **blocking**: if the coordinator crashes after prepare, participants are stuck holding locks. **Sagas** trade atomicity for availability using a sequence of local transactions with **compensating actions**; **TCC** (Try-Confirm/Cancel) is a structured variant.

> **Intuition:** 2PC is a wedding — the officiant asks each party "do you?" (prepare), and only after both say yes declares them married (commit). If the officiant faints between the vows and the declaration, everyone's stuck. Sagas avoid this by breaking the transaction into steps that each commit immediately, with an "undo" (compensation) for each step if a later one fails — like booking a trip and cancelling the hotel if the flight falls through.

| Approach | Guarantee | Tradeoff |
|---|---|---|
| **2PC** | Atomic commit | Blocking on coordinator failure |
| **3PC** | Non-blocking (in theory) | Extra round; fails under partitions |
| **Saga** | Eventual atomicity via compensation | No isolation; visible intermediate states |
| **TCC** | Reserve-then-confirm atomicity | Requires idempotent try/confirm/cancel |

```
2PC:  Coordinator → participants: PREPARE
      participants → coordinator: VOTE (yes/no)
      if all yes → COMMIT   else → ABORT

Saga: T1 → T2 → T3 (each commits locally)
      if T3 fails → run C2, C1 (compensations) to undo
```

**(See [`02-distributed-transactions.md`](depth/06-fault-tolerance-and-recovery/02-distributed-transactions.md).)**

---

## Checkpointing, Logging, and Recovery

To survive crashes, nodes persist enough state to recover. **Write-ahead logging (WAL)** records every change *before* applying it, so recovery replays the log. **Snapshots** capture state periodically so the log can be truncated (**compaction**). Capturing a **consistent global snapshot** across nodes without stopping the world is solved by the **Chandy-Lamport** algorithm using marker messages. Recovery then replays from the last snapshot forward.

> **Intuition:** a WAL is a diary you write in *before* you act — if you faint, you re-read the diary to reconstruct what you were doing. A global snapshot is the tricky part: you can't photograph all nodes at the exact same instant (no global clock), so Chandy-Lamport sends "markers" through channels to capture a *causally consistent* cut — a snapshot that could have happened, even if no single instant matches it exactly.

| Concept | Why it matters |
|---|---|
| **Write-ahead log (WAL)** | Durability: log before you apply |
| **Snapshot** | Bounded recovery time; enables log truncation |
| **Log compaction** | Reclaim space by keeping latest state |
| **Chandy-Lamport** | Consistent global snapshot without freezing |
| **Replay recovery** | Rebuild state from snapshot + log tail |

```
Recovery:  [snapshot @ index 100] + replay log[101..137] → current state

Chandy-Lamport global snapshot:
  initiator records own state, sends MARKER on all channels
  each node on first MARKER: record state, then record in-flight msgs
```

**(See [`03-checkpointing-logging-and-recovery.md`](depth/06-fault-tolerance-and-recovery/03-checkpointing-logging-and-recovery.md).)**

---

## Partitioning, Sharding, and Rebalancing

To scale beyond one machine, data is **partitioned** (sharded) across nodes. **Range partitioning** keeps sorted order (good for scans, risks hot spots); **hash partitioning** spreads load evenly (loses order). **Consistent hashing** minimizes data movement when nodes join or leave. **Hot spots** and **skew** must be managed, and **rebalancing** should move as little data as possible, ideally without downtime. Requests are directed by a **routing** layer.

> **Intuition:** naive hashing (`node = hash(key) % N`) is a disaster when N changes — nearly every key moves. Consistent hashing places nodes and keys on a ring; adding a node only reshuffles the keys between it and its neighbor. Virtual nodes smooth out imbalance. The goal is to grow capacity without a massive, downtime-inducing data reshuffle.

| Strategy | Pros | Cons |
|---|---|---|
| **Range partitioning** | Efficient range scans | Hot spots on sequential keys |
| **Hash partitioning** | Even load distribution | No range queries |
| **Consistent hashing** | Minimal movement on membership change | Needs virtual nodes for balance |

```
Consistent hashing ring (with virtual nodes):
        NodeA-v1
    key3 ●        ● NodeB-v1
         │  ring  │
    NodeC-v1 ●    ● key7  → owned by next node clockwise
   adding NodeD only moves keys in its arc, not the whole ring
```

**(See [`04-partitioning-sharding-and-rebalancing.md`](depth/06-fault-tolerance-and-recovery/04-partitioning-sharding-and-rebalancing.md).)**

---

## Glossary of key terms (Phase 6)

| Term | Definition |
|---|---|
| **Partial failure** | Some components fail while others keep running |
| **Timeout** | A bound on how long to wait for a response |
| **Exponential backoff** | Increasing retry delays to avoid stampedes |
| **Jitter** | Randomized delay to desynchronize retries |
| **Circuit breaker** | Trips to fail fast when a dependency is down |
| **Bulkhead** | Isolated resource pool limiting blast radius |
| **Two-phase commit (2PC)** | Prepare-then-commit atomic protocol |
| **Saga** | Sequence of local txns with compensations |
| **Compensating action** | An operation that semantically undoes a step |
| **Write-ahead log (WAL)** | Log changes before applying them |
| **Snapshot** | A persisted point-in-time state |
| **Log compaction** | Truncating logs by retaining latest state |
| **Chandy-Lamport** | Consistent global snapshot algorithm |
| **Sharding / partitioning** | Splitting data across nodes |
| **Consistent hashing** | Partitioning that minimizes movement on change |

---

## Common pitfalls (Phase 6)

- **Retrying non-idempotent operations** — causes duplicate side effects (double charges).
- **Retries without backoff/jitter** — thundering herds amplify the outage.
- **Relying on 2PC for high availability** — coordinator crash blocks participants.
- **Sagas without compensations** — partial failures leave inconsistent state.
- **Applying before logging** — a crash mid-apply corrupts state (always WAL first).
- **`hash(key) % N` sharding** — remapping storms whenever N changes; use consistent hashing.
- **Ignoring hot partitions** — one hot key can overwhelm a single shard.

---

## Best practices & when to use what

| Need | Use |
|---|---|
| Recover from transient faults | Retry + exponential backoff + jitter (idempotent) |
| Protect against a failing dependency | Circuit breaker + timeout |
| Contain failure blast radius | Bulkheads + load shedding |
| Multi-node atomicity, low scale | 2PC (accept blocking risk) |
| Multi-service business workflow | Saga with compensations |
| Crash durability | Write-ahead log + periodic snapshots |
| Scale state elastically | Consistent hashing with virtual nodes |

## Recommended learning order within Phase 6

```
Failure Models & Resilience Patterns → Distributed Transactions →
Checkpointing, Logging & Recovery → Partitioning, Sharding & Rebalancing →
(Phase 7: Applied Distributed Systems)
```

## Further reading

- Chandy & Lamport (1985), *Distributed Snapshots: Determining Global States*.
- Gray & Lamport (2006), *Consensus on Transaction Commit*.
- Garcia-Molina & Salem (1987), *Sagas*.
- Karger et al. (1997), *Consistent Hashing and Random Trees*.
- Nygard (2018), *Release It!* (circuit breakers, bulkheads).
- Kleppmann (2017), *Designing Data-Intensive Applications*, Chapters 6–7.
