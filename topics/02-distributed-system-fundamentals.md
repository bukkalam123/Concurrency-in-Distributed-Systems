# 2. Distributed System Fundamentals

Once you understand concurrency on one machine, the world gets stranger. In a distributed system, there is no shared clock, no shared memory, messages can vanish or arrive out of order, and any node can fail at any moment — independently and silently. This phase installs the correct mental model for that world through four topics: **the distributed systems model** (the assumptions and failure models you reason within), **time, clocks, and ordering** (how to order events without a global clock), **failure detection** (how to decide a peer is dead when you can't be sure), and **the CAP theorem and beyond** (the fundamental tradeoffs every design must negotiate).

The progression is deliberate: **the model** sets the ground rules — what can fail and how. **Time and ordering** solve the first deep problem: without a global clock, how do you even say what happened first? **Failure detection** confronts the second: in an asynchronous network, you can never be *certain* a node crashed. **CAP/PACELC** then names the unavoidable tradeoffs that fall out of these limits.

> **Mental model for the phase:** imagine coordinating a heist with accomplices who can only communicate by mailing letters. **The distributed systems model** is the rulebook: letters can be lost, delayed, or duplicated, and any accomplice might get arrested (crash) at any time. **Time and ordering** is the problem that your watches are never quite synchronized — so you use "I did X after receiving your letter about Y" (logical time) instead of wall-clock time. **Failure detection** is the agonizing question: if an accomplice stops replying, are they arrested, or is their letter just slow? **CAP** is the brutal truth: when the mail is cut off between cities, you must choose — act without confirmation (availability) or wait for it (consistency).

---

## How the fundamentals connect

```
   ┌──────────────────────────────────────────────────────────┐
   │ SYSTEM MODEL:   Sync/Async · Crash/Byzantine · Links      │
   ├──────────────────────────────────────────────────────────┤
   │ TIME & ORDER:   Physical · Lamport · Vector · HLC         │
   ├──────────────────────────────────────────────────────────┤
   │ FAILURE DETECT: Heartbeats · Timeouts · SWIM · Phi-accrual│
   ├──────────────────────────────────────────────────────────┤
   │ TRADEOFFS:      CAP · PACELC · Latency vs. Consistency    │
   └──────────────────────────────────────────────────────────┘
          ▲                ▲                 ▲
          │                │                 │
    What can fail    How to order      When to detect death
          │                │                 │
          └────────────────┴─────────────────┘
              The frame for every distributed design
```

| Topic | Key contribution | Limitation |
|---|---|---|
| Distributed Systems Model | Defines failure modes and timing assumptions | Abstract until applied to a protocol |
| Time, Clocks, and Ordering | Orders events without a global clock | Logical clocks don't give real time |
| Failure Detection | Decides liveness under uncertainty | Perfect detection is impossible when async |
| CAP Theorem & Beyond | Names the fundamental tradeoffs | Often oversimplified as "pick two" |

---

## The Distributed Systems Model

A **distributed system** is a set of independent nodes that communicate only by messages and appear to users as a single coherent system. The **system model** pins down your assumptions: is timing **synchronous** (bounded delays), **asynchronous** (unbounded), or **partially synchronous**? Do nodes fail by **crash-stop**, **crash-recovery**, or **Byzantine** (arbitrary/malicious) behavior? Are links **reliable**, **fair-loss**, or **arbitrary**?

> **Intuition:** the eight *fallacies of distributed computing* (the network is reliable, latency is zero, bandwidth is infinite, the network is secure, topology doesn't change, there's one administrator, transport cost is zero, the network is homogeneous) are the assumptions that will burn you. Distributed systems is largely the discipline of *not believing* these.

| Concept | Why it matters |
|---|---|
| **Fallacies of distributed computing** | The false assumptions that cause outages |
| **Sync / async / partial synchrony** | Determines what's provable (and what's impossible) |
| **Crash / crash-recovery / Byzantine** | The failure model dictates the algorithm |
| **Link abstractions** | Fair-loss vs. reliable links; what you can build on |
| **Safety vs. liveness** | "Nothing bad happens" vs. "something good eventually does" |

```
Synchronous:        |----bounded delay----|   (known upper bound)
Partially sync:     |----? eventually bounded after GST ----|
Asynchronous:       |----no bound at all------------------------→
```

**(See [`01-distributed-systems-model.md`](depth/02-distributed-system-fundamentals/01-distributed-systems-model.md).)**

---

## Time, Clocks, and Ordering

There is no global "now" in a distributed system. **Physical clocks** drift and are corrected by NTP, but never agree exactly. To order events by causality, we use **logical clocks**: **Lamport clocks** give a total order consistent with causality (but can't detect concurrency); **vector clocks** capture true causality (detecting concurrent events); **hybrid logical clocks (HLC)** combine physical and logical time.

> **Intuition:** you can't ask "did event A on node 1 happen before event B on node 2?" using wall clocks — they disagree. Instead, track causality: if a message about A caused B, then A → B. Lamport's rule is simple: increment your counter on every event; on receiving a message, set your counter to `max(local, received) + 1`.

| Concept | Why it matters |
|---|---|
| **Clock skew & NTP** | Why wall clocks can't order cross-node events |
| **Lamport clocks** | Total order consistent with causality |
| **Vector clocks** | Detect concurrency and true causality |
| **Hybrid logical clocks** | Physical + logical time (used by CockroachDB) |
| **Happened-before across nodes** | The distributed generalization of happens-before |

```python
class LamportClock:
    def __init__(self) -> None:
        self.time = 0

    def local_event(self) -> int:
        self.time += 1
        return self.time

    def send(self) -> int:
        self.time += 1
        return self.time  # attach to outgoing message

    def receive(self, received_ts: int) -> int:
        self.time = max(self.time, received_ts) + 1
        return self.time
```

**(See [`02-time-clocks-and-ordering.md`](depth/02-distributed-system-fundamentals/02-time-clocks-and-ordering.md).)**

---

## Failure Detection

How do you know a node has crashed? You don't — not for sure. In an **asynchronous** network, a slow node and a dead node look identical. **Failure detectors** approximate the truth using **heartbeats** and **timeouts**, trading **completeness** (every crash is eventually suspected) against **accuracy** (no live node is wrongly suspected). **Phi-accrual** detectors output a suspicion level instead of a boolean; **SWIM** gossip spreads membership efficiently.

> **Intuition:** a failure detector is a smoke alarm. Set it too sensitive (short timeout) and it false-alarms on slow-but-alive nodes, triggering needless failovers (and split-brain). Set it too lax (long timeout) and you keep sending work to a corpse. There is no perfect setting — only tradeoffs, which is why this connects directly to the FLP impossibility result in Phase 4.

| Concept | Why it matters |
|---|---|
| **Heartbeats & timeouts** | The basic mechanism of liveness checks |
| **Completeness vs. accuracy** | The fundamental detector tradeoff |
| **Phi-accrual detector** | Adaptive, suspicion-as-a-number detection |
| **SWIM / gossip membership** | Scalable failure detection in large clusters |
| **Split-brain risk** | False suspicion → two leaders → data loss |

```
Node A                Node B
  │──── heartbeat ────▶│   (t=0)
  │◀─── ack ───────────│
  │──── heartbeat ────▶│   (t=1)
  │       ...  (silence) ...
  │  timeout exceeded  │   → SUSPECT B (may be wrong!)
```

**(See [`03-failure-detection.md`](depth/02-distributed-system-fundamentals/03-failure-detection.md).)**

---

## The CAP Theorem and Beyond

The **CAP theorem** states that when a network **partition** (P) occurs, a distributed system must choose between **consistency** (C — every read sees the latest write) and **availability** (A — every request gets a response). You cannot have both during a partition. **PACELC** extends this: even when there's no partition (Else), you trade **latency** (L) against **consistency** (C).

> **Intuition:** CAP is not "pick two of three." Partitions are a fact of nature you can't opt out of, so the real choice is **CP** (refuse service to stay consistent) vs. **AP** (stay available but risk stale/conflicting data) *during a partition*. PACELC adds the everyday truth: strong consistency costs coordination, and coordination costs latency, even on a healthy network.

| System style | CAP choice | Example |
|---|---|---|
| **CP** | Consistency over availability | ZooKeeper, etcd, HBase |
| **AP** | Availability over consistency | Dynamo, Cassandra, Riak |
| **PACELC: PC/EL** | Consistent under partition, low-latency otherwise | many tunable stores |

```
        Partition?
        /        \
      YES         NO
     /   \       /   \
    C     A     L     C
  (CP)  (AP) (latency)(consistency)
```

**(See [`04-cap-theorem-and-beyond.md`](depth/02-distributed-system-fundamentals/04-cap-theorem-and-beyond.md).)**

---

## Glossary of key terms (Phase 2)

| Term | Definition |
|---|---|
| **Distributed system** | Independent nodes communicating by messages, appearing as one system |
| **Asynchronous model** | No upper bound on message delay or processing time |
| **Partial synchrony** | Bounds hold eventually, after some unknown global stabilization time |
| **Crash-stop** | A failed node halts permanently and never returns |
| **Byzantine failure** | A node behaves arbitrarily or maliciously |
| **Safety property** | "Nothing bad ever happens" (e.g., no two leaders) |
| **Liveness property** | "Something good eventually happens" (e.g., a leader is elected) |
| **Clock skew** | The difference between two nodes' physical clocks |
| **Lamport clock** | A scalar logical clock giving causal total order |
| **Vector clock** | A per-node counter vector capturing true causality |
| **Failure detector** | A component that suspects crashed nodes |
| **Completeness** | Every actual crash is eventually suspected |
| **Accuracy** | No correct node is wrongly suspected |
| **CAP theorem** | Under partition, choose consistency or availability |
| **PACELC** | Adds the latency-vs-consistency tradeoff when no partition |

---

## Common pitfalls (Phase 2)

- **Believing the fallacies** — assuming reliable, zero-latency, secure networks.
- **Ordering events by wall-clock timestamps** — clock skew makes this wrong and dangerous.
- **Setting failure-detector timeouts too aggressively** — causes split-brain and flapping.
- **Reading CAP as "pick two"** — partitions aren't optional; the choice is C vs. A during them.
- **Ignoring the "else" in PACELC** — consistency has a latency cost even without partitions.
- **Conflating safety and liveness** — a system can be safe but stuck (no progress).

---

## Best practices & when to use what

| Need | Use |
|---|---|
| Order events causally | Lamport (total order) or vector clocks (causality) |
| Need real time + causality | Hybrid logical clocks (HLC) |
| Detect crashes at scale | Gossip/SWIM with phi-accrual |
| Correctness during partitions | Choose CP (e.g., etcd/ZooKeeper) |
| Availability during partitions | Choose AP with conflict resolution (Phase 3) |
| Reason about a new protocol | State its system model and failure assumptions first |

## Recommended learning order within Phase 2

```
Distributed Systems Model → Time, Clocks & Ordering →
Failure Detection → CAP Theorem & Beyond →
(Phase 3: Consistency and Replication)
```

## Further reading

- Lamport (1978), *Time, Clocks, and the Ordering of Events in a Distributed System*.
- Gilbert & Lynch (2002), *Brewer's Conjecture and the Feasibility of CAP*.
- Abadi (2012), *Consistency Tradeoffs in Modern Distributed Database Design (PACELC)*.
- Das, Gupta & Motivala (2002), *SWIM: Scalable Weakly-consistent Infection-style Membership*.
- Kleppmann (2017), *Designing Data-Intensive Applications*, Chapters 8–9.
