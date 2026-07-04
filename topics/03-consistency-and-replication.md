# 3. Consistency and Replication

Distributed systems keep multiple copies of data — for durability (survive node loss), availability (serve requests when some nodes are down), and latency (read from a nearby replica). But the moment you have more than one copy, you face the central question of this phase: *what guarantees does a client actually get when copies can diverge?* This phase covers **consistency models** (the precise vocabulary of guarantees), **replication strategies** (how copies are kept in sync), **quorums and consistency tuning** (dialing the durability/latency/consistency knobs), and **conflict resolution and CRDTs** (merging concurrent updates correctly).

The progression is deliberate: **consistency models** give you the language to *specify* what you want. **Replication strategies** are the *mechanisms* that deliver copies. **Quorums** are the *tuning layer* that lets you trade consistency for latency and availability. **CRDTs** are the *escape hatch* for AP systems: data types that merge concurrent writes automatically without coordination.

> **Mental model for the phase:** think of replication as keeping several synchronized copies of a shared notebook among friends in different cities. **Consistency models** define the promise: "everyone always sees the exact same page" (strong) vs. "everyone eventually converges" (eventual). **Replication strategies** are *how* you sync: one master notebook everyone copies from (single-leader), several masters (multi-leader), or no master at all (leaderless). **Quorums** are the rule "wait until at least 2 of 3 friends confirm before I trust a page." **CRDTs** are magic notebooks that merge everyone's independent edits into one consistent page automatically — no arguments needed.

---

## How consistency and replication connect

```
   ┌──────────────────────────────────────────────────────────┐
   │ CONSISTENCY:   Linearizable · Sequential · Causal · Eventual│
   ├──────────────────────────────────────────────────────────┤
   │ REPLICATION:   Single-leader · Multi-leader · Leaderless  │
   ├──────────────────────────────────────────────────────────┤
   │ QUORUMS:       R + W > N · Read repair · Anti-entropy      │
   ├──────────────────────────────────────────────────────────┤
   │ CONFLICTS:     Version vectors · LWW · CRDTs               │
   └──────────────────────────────────────────────────────────┘
          ▲               ▲                 ▲
          │               │                 │
   What clients see   How copies sync   How writes merge
          │               │                 │
          └───────────────┴─────────────────┘
              Correctness of every replicated store
```

| Topic | Key contribution | Limitation |
|---|---|---|
| Consistency Models | Precise guarantees clients can rely on | Stronger = more coordination = slower |
| Replication Strategies | Mechanisms to keep copies in sync | Each has distinct failure/anomaly modes |
| Quorums & Tuning | Fine-grained C/A/latency control | Requires careful N/R/W reasoning |
| Conflict Resolution & CRDTs | Automatic merge without coordination | Limited to types with merge semantics |

---

## Consistency Models

A **consistency model** is a contract between the data store and the application about what values reads may return. **Linearizability** (strong consistency) makes the system behave as if there's a single copy and every operation happens atomically at a point in time. **Sequential consistency** relaxes real-time ordering. **Causal consistency** preserves cause-and-effect. **Eventual consistency** only promises replicas converge *eventually* if writes stop.

> **Intuition:** consistency models form a hierarchy from strict to loose. Linearizable = "there is one true reality and everyone sees it instantly." Causal = "if A caused B, no one sees B without A, but unrelated events can appear in any order." Eventual = "give it a moment and everyone will agree." Stronger models are easier to program against but cost latency and availability.

| Model | Guarantee | Cost |
|---|---|---|
| **Linearizable** | Single-copy, real-time order | Highest coordination/latency |
| **Sequential** | Some total order, per-client order kept | High |
| **Causal** | Cause precedes effect everywhere | Moderate (no consensus needed) |
| **Read-your-writes** | You see your own writes | Session-level guarantee |
| **Eventual** | Replicas converge if writes stop | Lowest — anomalies possible |

```
Linearizable:  W(x=1) ──────────▶ any later read returns 1 (globally, immediately)
Causal:        W(x=1) → W(y=2)    everyone sees x=1 before y=2, but z unordered
Eventual:      W(x=1) ...⌛...     reads may return old value, then converge
```

**(See [`01-consistency-models.md`](depth/03-consistency-and-replication/01-consistency-models.md).)**

---

## Replication Strategies

**Replication** copies data across nodes. **Single-leader** (primary-backup): all writes go to one leader that streams a replication log to followers — simple and linearizable-friendly, but the leader is a bottleneck and failover is tricky. **Multi-leader**: several nodes accept writes (good for multi-datacenter), but conflicts arise. **Leaderless** (Dynamo-style): clients write to many replicas directly and use quorums to stay consistent.

> **Intuition:** single-leader is a company with one CEO who signs every decision — consistent but a single point of contention. Multi-leader is regional managers who each decide locally and reconcile later — fast but conflict-prone. Leaderless is direct democracy — you poll enough replicas to be confident of the answer.

| Strategy | Pros | Cons |
|---|---|---|
| **Single-leader** | Simple, no write conflicts | Leader bottleneck; failover complexity |
| **Multi-leader** | Low-latency multi-region writes | Write conflicts to resolve |
| **Leaderless (quorum)** | Highly available, no failover | Read repair, tunable consistency needed |

```
Single-leader:   client → [Leader] → replicate → [Follower][Follower]
Multi-leader:    [Leader-US] ⇄ [Leader-EU]   (bidirectional sync + conflict resolution)
Leaderless:      client →→→ [R1][R2][R3]  (write to W, read from R, R+W>N)
```

**(See [`02-replication-strategies.md`](depth/03-consistency-and-replication/02-replication-strategies.md).)**

---

## Quorums and Consistency Tuning

In leaderless replication with **N** replicas, a write waits for **W** acknowledgments and a read queries **R** replicas. If **R + W > N**, the read and write sets overlap, guaranteeing a read sees the latest write. **Sloppy quorums** and **hinted handoff** boost availability during failures; **read repair** and **anti-entropy** heal divergence in the background.

> **Intuition:** quorums are voting with overlap. With N=3, choosing W=2 and R=2 means any read set and any write set share at least one replica — so the read is guaranteed to touch a node that saw the write. Push W down to 1 for fast writes (risking staleness); push R up for stronger reads. It's a dial, not a switch.

| Configuration | Effect |
|---|---|
| **W=N, R=1** | Fast reads, slow writes; read-optimized |
| **W=1, R=N** | Fast writes, slow reads; write-optimized |
| **R + W > N** | Strong read-your-write overlap |
| **Sloppy quorum** | Accept writes on any live node during partition |
| **Hinted handoff** | Temporarily store writes for a down replica |

```python
def has_read_your_write(n: int, r: int, w: int) -> bool:
    # Overlap guarantee: read set intersects write set
    return r + w > n

assert has_read_your_write(n=3, r=2, w=2) is True
assert has_read_your_write(n=3, r=1, w=1) is False
```

**(See [`03-quorums-and-consistency-tuning.md`](depth/03-consistency-and-replication/03-quorums-and-consistency-tuning.md).)**

---

## Conflict Resolution and CRDTs

When multiple replicas accept concurrent writes, they can diverge. **Conflict resolution** decides how to reconcile. **Last-write-wins (LWW)** is simple but silently loses data. **Version vectors** detect whether two writes are concurrent or causally ordered. **CRDTs (Conflict-free Replicated Data Types)** — G-counters, PN-counters, OR-sets, LWW-registers — are data types whose merge function is commutative, associative, and idempotent, so replicas *always* converge without coordination.

> **Intuition:** a CRDT is like a shared shopping list where "add milk" and "add eggs" done independently always merge to "milk + eggs" no matter the order they sync. The merge is mathematically guaranteed to converge. A grow-only counter (G-counter) just keeps a per-node tally and sums them — you can never lose an increment.

| Approach | Behavior | Risk |
|---|---|---|
| **Last-write-wins** | Keep the highest timestamp | Silent data loss |
| **Version vectors** | Detect concurrent vs. causal | Requires app-level merge for conflicts |
| **CRDT (state-based)** | Merge states via a lattice join | Limited to expressible types |
| **CRDT (op-based)** | Broadcast commutative operations | Needs reliable, exactly-once-ish delivery |

```python
class GCounter:
    """Grow-only counter CRDT: converges under any merge order."""
    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        self.counts: dict[str, int] = {}

    def increment(self) -> None:
        self.counts[self.node_id] = self.counts.get(self.node_id, 0) + 1

    def value(self) -> int:
        return sum(self.counts.values())

    def merge(self, other: "GCounter") -> None:
        for node, c in other.counts.items():
            self.counts[node] = max(self.counts.get(node, 0), c)
```

**(See [`04-conflict-resolution-and-crdts.md`](depth/03-consistency-and-replication/04-conflict-resolution-and-crdts.md).)**

---

## Glossary of key terms (Phase 3)

| Term | Definition |
|---|---|
| **Replica** | A copy of data stored on a distinct node |
| **Linearizability** | Operations appear atomic and in real-time order on a single copy |
| **Sequential consistency** | A single total order exists, respecting each client's order |
| **Causal consistency** | Causally related operations are seen in order everywhere |
| **Eventual consistency** | Replicas converge if writes stop |
| **Read-your-writes** | A client always sees its own prior writes |
| **Single-leader replication** | One node accepts writes and streams them to followers |
| **Leaderless replication** | Clients write/read multiple replicas using quorums |
| **N / R / W** | Replica count, read quorum, write quorum |
| **Quorum overlap** | R + W > N guarantees read/write intersection |
| **Read repair** | Fixing stale replicas detected during a read |
| **Anti-entropy** | Background process reconciling replica divergence |
| **Last-write-wins** | Conflict resolution by highest timestamp |
| **Version vector** | Per-replica counters detecting concurrency |
| **CRDT** | A data type guaranteed to converge without coordination |

---

## Common pitfalls (Phase 3)

- **Assuming "eventual" means "soon"** — convergence can lag arbitrarily under load/partitions.
- **Using LWW blindly** — it silently discards concurrent updates (data loss).
- **Relying on wall-clock timestamps for LWW** — clock skew reorders writes incorrectly.
- **Miscalculating quorums** — R + W ≤ N gives no read-your-write guarantee.
- **Forgetting read repair / anti-entropy** — replicas silently drift apart.
- **Treating replication lag as zero** — followers serve stale reads.

---

## Best practices & when to use what

| Need | Use |
|---|---|
| Strong single-copy semantics | Linearizable store (consensus-backed) |
| Multi-region low-latency writes | Multi-leader or leaderless + CRDTs |
| Tunable consistency per request | Quorum reads/writes (adjust R, W) |
| Automatic conflict-free merge | CRDTs (counters, sets, registers) |
| Detect concurrent updates | Version vectors, not LWW timestamps |
| High availability under partition | Leaderless (AP) with read repair |

## Recommended learning order within Phase 3

```
Consistency Models → Replication Strategies →
Quorums & Consistency Tuning → Conflict Resolution & CRDTs →
(Phase 4: Consensus and Coordination)
```

## Further reading

- DeCandia et al. (2007), *Dynamo: Amazon's Highly Available Key-value Store*.
- Shapiro et al. (2011), *Conflict-free Replicated Data Types*.
- Herlihy & Wing (1990), *Linearizability: A Correctness Condition for Concurrent Objects*.
- Lloyd et al. (2011), *Don't Settle for Eventual: Causal Consistency (COPS)*.
- Kleppmann (2017), *Designing Data-Intensive Applications*, Chapter 5.
