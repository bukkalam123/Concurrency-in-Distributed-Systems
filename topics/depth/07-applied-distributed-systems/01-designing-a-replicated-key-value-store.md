# 01 — Designing a Replicated Key-Value Store

> **Mental model:** Think of a replicated key-value store as a *chorus of scribes copying the same ledger by hand*. There is one head scribe (the leader) who dictates each new line; the other scribes (followers) write down exactly what they hear, in exactly the same order. A line only becomes "official" once a *majority* of the scribes have written it down, so that even if a few scribes faint, drop their quills, or wander off, no official line is ever lost, and no two scribes ever disagree about what line 42 says. The whole art of designing such a store is arranging the dictation, the acknowledgements, and the recovery-when-a-scribe-returns so that the ledger behaves — from the outside — as if a single, infallible scribe wrote every line into a single book. That illusion of a single copy, maintained on top of many fallible copies, is the entire game.

> **A second analogy:** Imagine an air-traffic control tower whose whiteboard of "which runway each plane is cleared for" must never be wrong, because a wrong entry means two planes on one runway. The controllers keep several synchronized whiteboards in several rooms so that if one room loses power, the others still hold the truth. But synchronization has a cost: before the head controller announces a clearance over the radio (the *acknowledgement* to the pilot), she waits until enough rooms have copied the clearance that no single failure can erase it. If she announces first and copies later, a blackout could leave the planes cleared but the record gone — a *lost update*. If two controllers each believe they are the head controller during a comms outage, they might clear the same runway twice — a *split-brain*. A replicated key-value store faces exactly these tensions: it trades a little latency (waiting for the rooms to copy) for the guarantee that an acknowledged fact is a durable, agreed-upon fact.

### Prerequisites
- Consensus fundamentals, especially the Raft algorithm (leader election, log replication, safety invariants)
- Replication and consistency models (linearizability, sequential, causal, eventual consistency)
- Quorum intuition: majorities, the `R + W > N` overlap rule, read-repair
- Failure models: crash-stop, network partitions, message loss/duplication/reordering, clock skew
- Go concurrency: goroutines, channels, `sync` primitives, and especially `context.Context` deadlines
- Write-ahead logging, `fsync` semantics, and the difference between *durability* and *visibility*

### Builds toward
- Distributed transactions layered on a linearizable store (two-phase commit, Percolator, spanner-style TrueTime)
- Sharding and rebalancing: partitioning the keyspace across many independent replication groups
- Multi-region replication, follower reads, and bounded-staleness read serving
- Coordination services: locks, leases, leader election, and configuration stores built *on top of* this store
- Change-data-capture, watch streams, and event sourcing built on the replicated log
- Deterministic simulation testing and formal verification (TLA+) of the resulting protocol

A note on how to read this file, given its length. It is written to be read linearly the first time — each section builds vocabulary and intuition the next relies on — but it is also designed to be *revisited non-linearly* as a reference. The comparison tables in §4, the glossary in §10, the notation in §16, and the pitfalls in §8 are the parts you will return to most often once the concepts have landed; the deep prose in §1, §3, §5, and §15 is where the understanding is built the first time through. If you are new to the material, resist the urge to skim to the code; the code is short and only makes sense once the surrounding *why* is in place. If you are returning after building something, jump straight to the pitfalls and the case studies, which are where hard-won experience is concentrated.

The "builds toward" list above is deliberately broad, because a linearizable replicated key-value store is one of the most *reused* building blocks in all of distributed systems. Once you can guarantee that a small amount of critical state is stored safely and read consistently, an enormous amount of higher-level machinery becomes possible: you can elect leaders for other services by writing a key, you can implement distributed locks with fencing tokens by compare-and-swapping a key, you can store cluster membership and configuration, and you can coordinate multi-step workflows. This is precisely why systems like etcd, Consul, and ZooKeeper exist as *infrastructure* — they are the small, correct core that everything else leans on. Investing the effort to understand this design deeply pays off every time you later reach for one of these systems, because you will understand not just *how* to call its API but *why* the API is shaped the way it is and what it can and cannot promise.

---

## 1. What is it?

### 1.1 Definition and scope

A **replicated key-value store** is a distributed data system that maps *keys* (opaque byte strings or structured identifiers) to *values* (opaque byte strings or small structured records), and keeps several *copies* (replicas) of that mapping on separate machines so that the data survives the failure of individual machines and can be served with high availability. The word "replicated" is doing the heavy lifting: a single-machine key-value store (a hash map, a B-tree, an embedded database like LevelDB or BadgerDB) is trivial by comparison. The moment you insist that the data live on more than one machine *and still behave coherently*, you inherit the entire weight of distributed-systems theory — consensus, consistency models, failure detection, partition tolerance, and the CAP and PACELC trade-offs.

To situate the subject: a key-value store is the *simplest possible database interface*. There are no joins, no secondary indexes (at the core layer), no query language — just "put this value under this key," "get the value at this key," "delete this key," and perhaps "atomically swap the value if it currently equals X." This simplicity is a feature, not a limitation, for a learning exercise: by stripping away query complexity, we can focus entirely on the *distributed* problem, which is the hard part. Every hard question about databases — how do we not lose data, how do we not return stale data, how do we not corrupt data when two clients write at once, how do we stay available when a machine dies — is present in full force in a replicated key-value store, uncluttered by the orthogonal complexity of a rich query engine.

The scope of "designing" such a store, as we mean it here, is an *end-to-end synthesis*. We are not merely studying one algorithm in isolation; we are assembling many previously-studied pieces into a coherent whole and, crucially, confronting the *interfaces between them*. Consensus (Raft) tells us how to agree on an ordered log of commands. Storage engineering tells us how to persist that log and apply its commands to a state machine durably. Consistency theory tells us what guarantees we can offer readers and how to serve reads without breaking those guarantees. Failure handling tells us how to detect dead nodes, change membership, and recover. The design task is to make all of these fit together correctly and efficiently — and it is precisely at the seams (the read path's interaction with the commit index, the snapshot's interaction with log truncation, the membership change's interaction with quorum counting) that the subtle bugs live.

It is worth being explicit, from the outset, about the central illusion we are trying to create. From the client's point of view, we want the cluster of machines to be *indistinguishable from a single, always-correct machine that never loses data and never contradicts itself*. This illusion is what the consistency model formalizes. The strongest and most intuitive such illusion is **linearizability**: every operation appears to take effect atomically at some single instant between its invocation and its response, and once a write completes, every subsequent read sees that write (or a later one). Achieving linearizability across many machines that can fail and cannot perfectly synchronize their clocks is a genuinely deep problem, and the bulk of this file is about how a Raft-based design achieves it — and what it costs.

It is also worth naming, at the outset, the intellectual posture that makes this subject learnable rather than overwhelming. A replicated key-value store looks intimidating because it seems to require holding a dozen moving parts in your head simultaneously — elections, logs, quorums, `fsync`, snapshots, leases, fencing. The way through is to recognize that the parts are *layered*, and each layer exposes a narrow, well-defined interface to the layer above it. If you keep the layers cleanly separated in your mind — consensus below, state machine above, client API on top, storage beneath consensus — then at any moment you only need to reason about one layer's logic plus the thin contract it shares with its neighbors. Almost every confusing bug in this space arises from a *leak* across a layer boundary (the state machine reading a clock, the storage acking before `fsync`, the read path bypassing the commit index), which is exactly why the recurring advice in this file is to make the contracts at each seam explicit and to defend them jealously. Learn the layers, learn the seams, and the apparent complexity dissolves into a small number of local reasoning problems.

Another framing that pays dividends: think of the store as a *machine for converting unreliable components into a reliable service*. None of the ingredients is trustworthy on its own — networks drop and reorder messages, disks lie about `fsync`, clocks drift, and processes pause or die at the worst possible instant. The design's job is to compose these untrustworthy parts into a whole that, from the outside, keeps promises none of the parts individually can keep. This is a profound and general engineering pattern (RAID does it for disks, TCP does it for packets, error-correcting codes do it for bits), and seeing the replicated store as one instance of it helps you transfer intuition to and from other reliability systems. The specific trick here — replicate the data and require majority agreement — is just one member of a large family of "redundancy plus a decision rule" designs, and once you internalize the pattern you will start recognizing it everywhere.

Finally, a scoping distinction that shapes the entire design space. There are two broadly different philosophies for building a replicated store, and they sit on opposite sides of the CAP trade-off. A **CP** ("consistent under partition") store, typically built on a consensus algorithm like Raft or Paxos, prioritizes correctness: during a network partition it will refuse to serve the minority side rather than risk inconsistency. An **AP** ("available under partition") store, typically built on leaderless quorum replication in the style of Dynamo, prioritizes availability: it will keep serving all sides during a partition and reconcile divergence afterward, accepting weaker consistency (eventual consistency, with conflicts) as the price. Neither is universally "better"; they serve different needs. This file focuses primarily on the CP/Raft design because it is the more instructive synthesis and the more common choice for the *critical, small-state* use cases (configuration, coordination, metadata) that key-value stores most often serve — but we will contrast the AP approach throughout so that you understand the fork in the road and can choose deliberately.

A closing note on scope before we proceed to the API. Throughout this file we treat the store as holding *small values* (bytes to kilobytes) rather than large blobs (megabytes and up), and this assumption is load-bearing enough to make explicit. A consensus log replicates every value to every replica and `fsync`s it, so large values inflate replication bandwidth, disk I/O, and snapshot size dramatically; they also enlarge the `AppendEntries` messages, slowing the heartbeat cadence that leadership depends on. This is why real consensus stores impose value-size limits (etcd defaults to a 1.5 MB request limit and recommends keeping values far smaller) and why the pattern for large data is to store the *blob* in a bulk store (an object store, a blob store) and keep only a small *pointer plus metadata* in the consensus store. Keeping this size assumption in view prevents a common misuse — treating a coordination store as a general-purpose database for large records — which degrades the whole cluster's performance and stability. The design lessons here are about *small critical state*; scaling to large data is a different problem solved by different systems.

### 1.2 The core API: Get, Put, Delete, and Compare-And-Swap

The API of a key-value store is small, and understanding its exact semantics is the foundation for everything that follows. The four operations we will design around are `Get`, `Put`, `Delete`, and `CompareAndSwap` (CAS). Each one must have a precisely-documented **consistency guarantee**, **ordering guarantee**, and **delivery/idempotency guarantee** — the three axes the project's conventions insist every distributed API declare. Vagueness here is the root of most distributed-systems bugs, because callers make assumptions that the implementation silently violates.

**`Get(ctx, key) -> (value, version, found)`** reads the current value associated with a key. The interesting design decisions are all about *which* "current" it returns. A **linearizable Get** returns a value at least as fresh as any write that completed before the Get was invoked; this is the strong, intuitive default but it costs a round trip to a majority (or a lease) to prove the reading node is still the leader. A **stale Get** (a follower read, or a leader read without a freshness check) may return an older value; this is cheaper and more scalable but must be documented so callers do not rely on freshness they were never promised. Returning a **version** (a monotonically increasing revision number, e.g., the Raft log index at which the value was written) alongside the value is enormously useful: it gives callers a token they can use for compare-and-swap, for detecting changes, and for reasoning about ordering.

**`Put(ctx, key, value) -> version`** writes (creates or overwrites) the value at a key and returns the version at which the write took effect. A `Put` in a CP store is a *linearizable* write: once it returns successfully, the value is durable on a majority and visible to all subsequent linearizable reads. The subtle and critical property a `Put` should have is **idempotency under retry**. Because the network can lose the response to a `Put` even after the write succeeded, clients *must* retry, and a naive retry could apply the write twice. For a blind overwrite `Put` this is harmless (writing the same value twice yields the same state), but for operations with side effects or for at-least-once delivery in general, the design must attach a unique request/client ID and deduplicate, so that a retried `Put` is recognized and its original result returned rather than re-applied.

**`Delete(ctx, key) -> version`** removes a key. Delete raises a surprisingly deep design question: what does a "deleted" key look like internally? A naive implementation simply drops the entry, but in a replicated, log-based, snapshotting system you often need a **tombstone** — an explicit marker that the key was deleted at a particular version — so that the deletion propagates correctly to replicas that were offline, so that it survives compaction correctly, and so that concurrent readers observe a coherent history. Tombstones themselves must eventually be garbage-collected, but not before every replica has durably observed them, which is a classic distributed-garbage-collection subtlety we return to in §8.

**`CompareAndSwap(ctx, key, expected, new) -> (ok, version)`** atomically sets the value to `new` *only if* the current value equals `expected` (or if a supplied expected-version matches the current version). CAS is the single most important primitive for building higher-level coordination on top of the store, because it is the atomic read-modify-write that makes *safe concurrent modification* possible. Without CAS, two clients that each read a value, modify it, and write it back will *lose one of the updates* (the classic lost-update anomaly, §3.1). With CAS, one client's swap succeeds and the other's fails-and-retries, preserving both intentions. CAS is also the basis for optimistic concurrency control, for distributed locks (swap a lock key from "free" to "held-by-me"), and for leader election (swap a leader key). Its linearizability is non-negotiable: a CAS that is not linearizable is not a CAS at all, because its whole point is the atomicity of the read-and-conditional-write.

A design decision that shapes the whole API is whether values are *opaque* or *structured*. Treating values as opaque byte strings keeps the store simple and general — it neither knows nor cares what the bytes mean, so the same store serves configuration, serialized structs, and small blobs alike. The cost is that the store cannot offer operations that depend on value structure (increment a number, append to a list, update a field) without the client doing a full read-modify-write via CAS. Some stores add a few structured operations for common cases, but the pure key-value core stays opaque, pushing structure into the application. This is a deliberate simplicity-versus-convenience trade: an opaque core is easier to make correct and to reason about (the state machine's `apply` is trivial), while structured operations add expressiveness at the cost of a more complex, more error-prone state machine. For a learning design and for coordination use cases, opaque values plus CAS are the right choice, and that is what we assume throughout.

It is also worth being explicit that *every* one of these operations, core or extended, must carry the three guarantee declarations the project conventions demand: its consistency model (linearizable? bounded-stale?), its ordering guarantee (does it participate in the total order, or is it a side-channel like a stale read?), and its delivery/idempotency semantics (is it safe to retry?). A store that documents these per-operation lets callers reason precisely; a store that leaves them implicit invites the exact assumption-mismatch bugs of §8. When you design an API surface, resist the urge to add a convenient operation without also pinning down its three guarantees — an operation whose guarantees are unstated is an operation whose correctness is undefined.

Beyond these four, real stores add operations like `Watch` (stream changes to a key or prefix), `Txn` (a mini-transaction bundling several comparisons and mutations atomically, as etcd offers), `Lease`/`TTL` (auto-expiring keys, essential for liveness of locks), and range reads over key prefixes. We mention them to show where the design extends, but the four core operations plus their guarantee declarations are sufficient to teach every important distributed lesson, so we hold the surface area small on purpose.

### 1.3 The design space: the big forks in the road

Before diving into how a specific design works, it is clarifying to lay out the major *decisions* a designer must make, because the rest of the file is essentially a guided tour through these forks with justified choices. Seeing the whole map first prevents the common confusion of mistaking one particular set of choices for "the" way to build a key-value store; there are many valid points in this space, and different real systems occupy different points.

The first and most consequential fork is **consistency versus availability under partition** — the CAP choice. A CP design (Raft/Paxos, single Raft group per shard) will sacrifice availability on the minority side of a partition to preserve linearizability. An AP design (Dynamo-style leaderless quorums with `R + W > N`) will remain available everywhere but offers only eventual consistency, requiring conflict detection (version vectors) and resolution (last-write-wins, or application-level merge, or CRDTs). This choice cascades into almost every other decision, so it must be made first and made deliberately, driven by the actual application requirements rather than by fashion.

The second fork is **single-leader versus leaderless (multi-writer)** replication. A single-leader design routes all writes through one elected leader who sequences them into a totally-ordered log; this makes strong consistency straightforward (there is one place that decides order) but creates a throughput bottleneck and a failover gap. A leaderless design lets any replica accept writes and uses quorums to reconcile; this spreads load and removes the failover gap but pushes ordering and conflict resolution onto the read/repair path. A third, intermediate option is **multi-leader** (each region has a leader, leaders replicate asynchronously to each other), common in geo-distributed setups, which trades consistency for latency and availability across regions.

The third fork is the **read strategy**, which turns out to be surprisingly rich. Even within a single-leader CP design, you can serve reads several ways, each with a different freshness/cost trade-off: a *naive leader read* (fast but can be stale if the leader is deposed), a *ReadIndex read* (leader confirms it is still leader via a heartbeat round before serving, giving linearizability without writing to the log), a *lease read* (leader relies on a time-bounded lease to skip the heartbeat, trading a clock-skew assumption for lower latency), and *follower reads with bounded staleness* (followers serve reads that may lag the leader by a bounded amount, trading freshness for read scalability and locality). We devote §5 and §4 to these because choosing among them is where a lot of real-world tuning lives.

The fourth fork is **durability policy**: when do you `fsync`, and do you acknowledge before or after the data is safely on stable storage? Acknowledging a write only after it is `fsync`'d to a majority's disks gives the strongest durability (survives simultaneous crashes) at the cost of latency. Acknowledging after it is merely in a majority's memory (relying on the low probability of simultaneous crashes) is faster but can lose recently-acknowledged writes in a correlated power failure. This is a genuine, defensible trade-off that different systems make differently, and it must be documented so operators know what they are getting.

The fifth fork is **membership change** mechanics — how you add and remove replicas without ever, even momentarily, allowing two disjoint majorities to form (which would be split-brain). The two main techniques are *joint consensus* (Raft's original two-phase approach, where a transitional configuration requires agreement from both the old and new majorities) and *single-server changes* (adding or removing one node at a time, which is simpler and safe because any old majority and any new majority still overlap). We cover both in §5.9.

### 1.4 Formal framing: linearizability as the target

To design rigorously, we need a precise target, and for a CP key-value store that target is **linearizability** (also called atomic consistency or strong consistency). Informally, linearizability says the distributed system behaves as if there were a single copy of the data and every operation happened atomically at some single point in time between when the client sent the request and when it received the response. Formally, an execution is linearizable if there exists a total order of all operations such that (a) the total order is consistent with the *real-time* order — if operation A completed before operation B began, A precedes B in the order — and (b) each read returns the value written by the most recent preceding write in that order. The existence of *some* such total order that respects real time and the sequential specification of the data type is exactly what linearizability demands.

Two aspects of this definition deserve emphasis because they are frequently misunderstood. First, linearizability is a *real-time* guarantee: it constrains the order of operations that do not overlap in time, based on the actual wall-clock moments of their invocation and response. This is stronger than **sequential consistency**, which requires only *some* total order consistent with each client's program order, without regard to real time across clients. The real-time constraint is what makes linearizability feel like "a single machine" — if you tell a friend on the phone "I just updated the config," and they then read the config, they are guaranteed to see your update, because your write completed (in real time) before their read began. Sequential consistency makes no such cross-client promise.

Second, linearizability is a *local* (composable) property: if every individual object (every key, say) is linearizable, the whole system is linearizable with respect to operations on individual objects. This composability is why we can reason about the store one key at a time and is a large part of why linearizability is such a beloved correctness criterion. The catch is that it composes *per object* — linearizability of individual keys does *not* give you atomicity across multiple keys. A multi-key atomic operation needs a transaction (a `Txn` primitive that runs several comparisons and mutations as one linearizable log entry), which is why real stores add exactly that.

A practical way to *test* for linearizability, which also sharpens the intuition, is to record a history of concurrent operations (each with its invocation time, response time, arguments, and result) and then ask whether there exists *any* assignment of a single "linearization point" to each operation — some instant between its invocation and response — such that executing the operations in that point-order matches a valid sequential execution of the data type. Tools like Porcupine and Knossos do exactly this: they search the space of possible linearization orders for one that is legal, and if none exists, they report a violation with a concrete counterexample. This testable definition is worth internalizing because it demystifies linearizability: it is not a mystical property but a concrete, checkable claim about whether a recorded history *could* have been produced by a single machine. When you build the store (Exercise 5), running its recorded histories through such a checker is the single most convincing way to gain confidence that your implementation is actually linearizable rather than merely appearing so in the cases you happened to test by hand.

It is also worth naming the *cost* linearizability imposes, because it is fundamental rather than incidental. There is a theorem (Attiya and Welch) that in an asynchronous network, any linearizable implementation of a read/write register must have operation latency proportional to the *uncertainty in message delay* — intuitively, to be sure your read reflects the latest write, you must wait long enough to rule out an in-flight write you have not heard about yet. This is why a linearizable read fundamentally cannot be free: the ReadIndex heartbeat round trip is precisely the "wait long enough to be sure" made concrete. Sequential consistency, lacking the real-time constraint, escapes this lower bound, which is exactly why it can be cheaper. Understanding that the cost of linearizability is *theoretically necessary*, not merely an artifact of our particular design, helps you resist the temptation to believe some clever trick could make it free — none can, and the design's job is to pay that unavoidable cost as efficiently as possible (ReadIndex over log-writes, leases over ReadIndex when clocks permit) rather than to eliminate it.

It is illuminating to contrast linearizability with **serializability**, because the two are often conflated. Serializability is a *transaction*-isolation property: it says a set of multi-operation transactions has some equivalent serial execution. Linearizability is a *single-operation, single-object* property about real-time ordering. They are orthogonal: a system can be serializable but not linearizable (transactions serialize to *some* order, but perhaps not one respecting real time), or linearizable but not serializable (single operations are real-time-ordered, but there is no multi-operation transaction concept at all). The gold standard "strict serializability" is the combination of both. Our core key-value store targets linearizability per key; adding transactions moves us toward strict serializability.

### 1.5 Safety and liveness invariants

A distributed protocol's correctness is customarily decomposed into **safety** properties ("nothing bad ever happens") and **liveness** properties ("something good eventually happens"). This decomposition, due to Lamport, is not mere pedantry — it shapes how you test (safety violations are found by exploring reachable states; liveness violations require reasoning about *eventual* progress under fairness assumptions) and it clarifies exactly what a protocol promises. For our Raft-based store, the safety invariants are inherited from Raft (Ongaro & Ousterhout) and extended to the state machine layer.

Raft guarantees five key safety invariants, each of which we rely on. **Election Safety:** at most one leader can be elected in a given term. **Leader Append-Only:** a leader never overwrites or deletes entries in its own log; it only appends. **Log Matching:** if two logs contain an entry with the same index and term, then the logs are identical in all entries up through that index. **Leader Completeness:** if a log entry is committed in a given term, that entry will be present in the logs of all leaders of all higher terms. **State Machine Safety:** if a server has applied a log entry at a given index to its state machine, no other server will ever apply a *different* entry for the same index. That last invariant is the one that directly guarantees the replicas' state machines never diverge — the foundation of the "single copy" illusion.

Layered on top, the key-value state machine adds its own safety invariants. **Apply Order:** entries are applied to the state machine in strictly increasing log-index order, with no gaps, so that the state machine's state at index *i* is a deterministic function of the log prefix `[0, i]`. **Determinism:** applying the same log prefix on any replica produces the same state — which requires the state machine's `apply` function to be a pure deterministic function of the entry and current state (no reading of wall-clock time, no random numbers, no nondeterministic map iteration order affecting results). **Commit-before-apply:** an entry is applied only after it is committed (durably replicated to a majority), never before — applying uncommitted entries risks applying an entry that later gets overwritten during leader change, corrupting state.

The distinction between safety and liveness has a practical consequence for how you build confidence in the system, and it is worth making explicit because it shapes the entire testing strategy. Safety violations are *finite-witnessed*: a single bad state or a single bad finite execution proves the violation, so you find them by *exploring reachable states* — driving the system through many interleavings and failures and checking, at every step, that no invariant is broken. This is what deterministic simulation and model checking do. Liveness violations, by contrast, are *infinite-witnessed*: proving the system *never* makes progress requires reasoning about infinite executions, so you cannot find them by finite exploration alone; instead you reason under *fairness assumptions* (eventually messages get through, eventually a node stays up long enough) and check that progress follows. In practice you approximate liveness testing by running long, chaotic executions and asserting that progress resumes within a bounded time after faults heal. Keeping the two categories separate in your mind tells you *which testing technique applies to which property* — a distinction that saves enormous effort and prevents the common mistake of trying to "test liveness" with a technique that can only find safety bugs.

The liveness invariants are, by the nature of consensus, *conditional*. The FLP impossibility result tells us that in a purely asynchronous system (no timing assumptions) with even one crash failure, no consensus algorithm can guarantee termination. Raft, like all practical consensus, sidesteps this by assuming *partial synchrony*: message delays and clock rates are bounded, eventually, even if we do not know the bounds in advance. Under partial synchrony, Raft guarantees **Leader Liveness** (eventually a leader is elected and stays elected as long as it can reach a majority) and thus **Progress** (client requests eventually complete as long as a majority is reachable and stable enough for one election to complete). Note the escape hatch: if the network is so unstable that elections never complete (perpetual "election storms"), liveness can be lost even though safety is never violated. Randomized election timeouts are Raft's mechanism to make such storms improbable.

### 1.6 The replicated state machine model

The conceptual engine underneath our design is the **replicated state machine (RSM)**, a model that predates Raft and unifies almost all consensus-based systems. The idea is elegant: if you start several deterministic state machines in the same initial state and feed them the *same sequence of commands in the same order*, they will pass through the same sequence of states and produce the same outputs. Therefore, the problem of "keep several replicas of some data structure identical" reduces to the problem of "agree on an ordered log of commands" — which is exactly what consensus provides. The data structure (here, the key-value map) is the *state machine*; the ordered log of `Put`/`Delete`/`CAS` commands is the *replicated log*; consensus keeps the logs identical; determinism keeps the states identical.

This decomposition is powerful because it cleanly separates concerns. The *consensus layer* (Raft) knows nothing about keys and values; it only knows how to replicate an opaque, totally-ordered log of byte-blobs and tell you which prefix is committed. The *state machine layer* knows nothing about elections or quorums; it only knows how to take a committed command and mutate the key-value map deterministically. This separation is not just conceptual tidiness — it is how real systems are actually built (etcd's `raft` package is generic and the key-value store is a separate `apply` layer), and it is why you can reuse a well-tested Raft library and only write the small, domain-specific state machine yourself. The interface between the layers is narrow: the state machine hands proposals down ("please replicate this command"), and the consensus layer hands committed entries up ("this command at this index is now committed; apply it").

The replicated-state-machine model also clarifies a question beginners often ask: "if all replicas apply the same commands, why do we even need the leader to *apply* — couldn't clients just read the log and compute the state themselves?" The answer illuminates why the state machine is a distinct, valuable layer. The log is a *history of changes*; the state machine is the *current answer*. Reconstructing the current value of a key from the entire log would require replaying every command ever issued for that key — unboundedly expensive as the log grows. The state machine is precisely the *materialized*, incrementally-maintained current state, so a read is an O(1) map lookup rather than an O(history) replay. Snapshots (§5.10) then let us *discard* the old log entries the state machine has already absorbed, bounding storage. So the log and the state machine are complementary: the log is the authoritative, replicable, ordered *source of truth about changes*, and the state machine is the compact, queryable *derived answer*. This same log-versus-materialized-view duality reappears throughout data systems (event sourcing, change-data-capture, database WALs feeding B-trees), and recognizing it here helps you see the pattern elsewhere.

A subtle but essential requirement of the RSM model is that the state machine's `apply` be *deterministic and side-effect-controlled*. Any nondeterminism — reading the local clock, generating a random number, iterating a Go map in unspecified order and letting that order affect the result, calling out to an external service — will cause replicas to diverge, because different replicas will compute different results from the same command. This is a common source of insidious bugs: the code "works" in a single-node test and diverges only in a multi-node cluster under specific timing, making it hard to reproduce. The discipline is strict: `apply` takes the current state and the committed command and returns the new state, deterministically, with any needed nondeterministic inputs (timestamps, IDs) *captured into the command at proposal time* so that every replica applies the same captured value.

### 1.7 Worked framing example: a single Put's journey

Let us frame, at a high level (details in §5 and §7b), the journey of a single `Put(key="config/timeout", value="30s")` through a three-node CP store, to make the abstract model concrete. Suppose the cluster is nodes N1, N2, N3, with N1 the current leader in term 7, and the log currently committed up through index 11. A client sends the `Put` to N1. N1 does *not* immediately change its key-value map — that would be applying before committing, a cardinal sin. Instead, N1 appends the command as a new log entry at index 12, term 7, and durably writes that entry (and its current term) to its own write-ahead log with an `fsync` before proceeding.

N1 then sends `AppendEntries` RPCs to N2 and N3 carrying the new entry (plus a `prevLogIndex`/`prevLogTerm` consistency check so followers can verify their logs match up to index 11). Each follower, upon receiving the entry, checks the consistency invariant, appends the entry to *its* log, `fsync`s it, and replies success. The moment N1 has received success from a *majority* — itself plus one follower, so two of three — index 12 is **committed**. Commitment is the pivotal event: it is the instant at which the write becomes durable and irrevocable, because any future leader is guaranteed (by Leader Completeness) to also have this entry.

Only *after* index 12 is committed does N1 advance its `commitIndex` to 12 and apply the command to its key-value state machine, setting `config/timeout = 30s` at revision 12. N1 then returns success (with version 12) to the client. Meanwhile, N1 piggybacks the new `commitIndex` on its next heartbeat to N2 and N3, which then also apply the command to *their* state machines, reaching the same state. If the client's connection dropped and it retries the `Put`, the request ID lets N1 recognize the duplicate and return the original result (version 12) without appending a second entry. This single trace already exhibits every major theme: log-before-apply, majority commit, `fsync` durability, commit-then-apply ordering, and idempotent retry. Everything else in the file elaborates the edges and failures of this happy path.

### 1.8 Worked framing example: why the majority (quorum) rule works

The reason a *majority* is the magic number deserves a careful framing, because it is the mathematical heart of why the design is safe. A **quorum** is a subset of replicas large enough that certain operations must use it. In majority-quorum consensus, both writing a committed entry and electing a leader require a majority (more than half) of the nodes. The crucial property is that *any two majorities of the same set must intersect in at least one node*. With N=5, any two subsets of size 3 share at least one member, because 3 + 3 = 6 > 5. This **quorum intersection** is what prevents split-brain and lost data.

Consider why intersection matters for leadership. If a leader is elected only with a majority vote, and a committed entry is replicated only to a majority, then the "commit majority" and any future "election majority" must overlap in at least one node — and that overlapping node, having the committed entry in its log, forces the new leader to also have it (Raft's voting rule refuses to vote for a candidate whose log is less up-to-date). Thus no committed entry can be lost across a leader change, and no two leaders can be simultaneously elected in the same term (two majorities in one term would have to overlap, but a node votes at most once per term). The whole safety edifice rests on this simple counting fact: *you cannot have two disjoint majorities.*

This is also why fault tolerance follows the formula **a cluster of N nodes tolerates ⌊(N−1)/2⌋ failures**. With N=3 you tolerate 1 failure (a majority of 2 remains); with N=5 you tolerate 2; with N=7 you tolerate 3. Notice that *even* numbers are wasteful: N=4 tolerates only 1 failure (same as N=3) because a majority of 4 is 3, so losing 2 leaves only 2, not a majority — you paid for an extra node and got no extra fault tolerance, while *increasing* the number of nodes that must acknowledge each write (hurting latency). This is why production clusters are almost always sized to an odd number: 3, 5, or 7. Larger clusters tolerate more failures but make every write slower (more nodes to wait for) — a durability-versus-latency trade-off we quantify in §9.

A concrete way to feel the intersection property is to enumerate it for a small cluster. Take N=3 with nodes {A, B, C}; the majorities are {A,B}, {A,C}, and {B,C}. Pick any two of these three sets and check: {A,B} ∩ {A,C} = {A}; {A,B} ∩ {B,C} = {B}; {A,C} ∩ {B,C} = {C}. Every pair overlaps in exactly one node, and there is no way to choose two of these sets that are disjoint. This is not luck; it is forced by counting, because two disjoint size-2 subsets would need 4 distinct nodes and we have only 3. Now extend to N=5: majorities are size-3 subsets, two of which would need 6 distinct nodes to be disjoint, but only 5 exist, so overlap is again forced. The pattern generalizes to any N: two majorities each exceed N/2, so together they exceed N and cannot fit into N distinct nodes without sharing at least one. Working this enumeration by hand, even once, converts the quorum-intersection property from a memorized fact into an obvious consequence of pigeonhole counting — and that felt obviousness is what lets you reason confidently about safety in the middle of a complicated failure scenario.

The intersection property is also the reason the design degrades *gracefully* rather than catastrophically as failures accumulate. With N=5 and one node down, you still have 4 alive, a majority of 3 is available, and everything proceeds normally — you have simply spent one of your two units of fault tolerance. With two nodes down, you have 3 alive, exactly a majority, and the cluster still commits (though now with zero remaining slack — a third failure stops progress). With three down, only 2 remain, no majority is possible, and the cluster correctly *refuses to make progress* rather than risk split-brain — it becomes unavailable but never incorrect. This staircase — full function, reduced slack, no slack, safe unavailability — is exactly the behavior you want from a correctness-critical system, and it falls directly out of the majority rule. Contrast this with a naive "any-node-can-decide" scheme, which does not degrade gracefully at all; it stays available right up until it silently produces two conflicting truths.

Now contrast with the AP/Dynamo world, where the same quorum arithmetic appears but is *tunable per operation* rather than fixed at "majority." There, you choose a write quorum W and a read quorum R out of N replicas, and the safety condition for read-your-writes is `R + W > N`, which guarantees the read set and write set overlap in at least one node that has the latest value. Setting W=N, R=1 optimizes reads at the cost of write availability; W=1, R=N does the opposite; W=R=⌈(N+1)/2⌉ (majority for both) is the balanced choice that also gives the strongest single-object consistency achievable in the leaderless model. The same intersection logic — overlap guarantees you see the latest write — underlies both worlds; consensus just fixes the quorum at a majority and adds leader-based ordering on top.

One more consequence of quorum sizing is worth stating because it surprises people and drives real deployment decisions: *the latency of a write is governed by the slowest node in the acknowledging majority, not the fastest*. With N=3, a write commits when 2 of 3 nodes have acked, so it waits for the *second-fastest* node — meaning one slow or distant node can be tolerated without hurting latency. With N=5, a write waits for the third-fastest of five, which is more forgiving of stragglers. This "wait for the majority-th, not the last" behavior is a genuine advantage of quorum replication over schemes that wait for *all* replicas: a single slow disk, a single overloaded node, or a single distant replica does not drag down every write, because the majority can form without it. It is also why replica *placement* matters so much — if you spread five replicas across three data centers, the majority can usually be formed within the two nearest centers, keeping write latency low while still tolerating the loss of the farthest one. Quorum arithmetic thus shapes not only safety but the very latency profile operators experience.

### 1.9 Worked framing example: the read that must not be stale

A framing example that surprises newcomers: in a single-leader CP store, *even reading from the leader can return stale data* unless you take extra care. Suppose N1 believes it is the leader in term 7 and a client asks it to `Get("config/timeout")`. N1 has the value in its state machine, so it is tempting to just return it. But consider: what if, unbeknownst to N1, a network partition has isolated it, and the other nodes have already elected N5 as leader in term 8 and committed a *new* value for `config/timeout`? N1, still thinking itself leader, would return the *old* value — a stale read that violates linearizability, because a write completed (on the N5 side) before this read began.

The fix reveals a deep truth: *leadership is not a fact a node can know locally; it can only be confirmed by communication.* To serve a linearizable read, the leader must *prove it is still the leader at the moment of the read*. The **ReadIndex** technique does this: the leader records its current commit index, sends a round of heartbeats, and waits for a majority to acknowledge that they still recognize it as leader (and have not voted for anyone in a higher term). If a majority still follows it, the leader knows no other leader could have committed anything it does not know about, so it can safely serve the read once its state machine has applied up to the recorded index. This costs one round trip of heartbeats but *no* log write.

An even cheaper option, the **lease read**, trades a timing assumption for the round trip: if the leader knows (from its last successful heartbeat round) that it holds a *leadership lease* valid until time T, and the current time is safely before T (accounting for maximum clock skew), then it knows no other leader can exist yet — because a new leader could only be elected after a follower's election timeout, and the lease is set shorter than that timeout. So the leader can serve the read immediately, no round trip. The cost is a dependence on bounded clock skew: if a leader's clock runs slow, it might believe its lease is still valid after a new leader has actually been elected, risking a stale read. This is the classic *safety-versus-latency* dial in read serving, and choosing where to set it (ReadIndex for maximal safety, lease for minimal latency) is a real design decision, covered in §5.6–§5.7.

---

## 2. Why does it matter?

A fair question at this point is: given that excellent replicated key-value stores already exist (etcd, Consul, ZooKeeper), why invest in understanding the *design* rather than simply learning to use one of them as a black box? The answer has several layers, developed in the subsections below, but the short version is that the abstractions leak, the trade-offs are yours to make, and the concepts are reusable far beyond any single product. A store used as a black box will betray you the moment its behavior under failure surprises you — and it *will* surprise you, because distributed failure modes are exactly the situations black-box mental models fail to predict. Understanding the design is what converts "the store did something weird during the outage" into "of course it did that; here is why, and here is what I should have configured differently."

### 2.1 It is the substrate of modern infrastructure

The replicated key-value store matters because it is, quietly, one of the most load-bearing components in the entire edifice of modern distributed infrastructure. When you run a Kubernetes cluster, the *entire* desired and observed state of your cluster — every pod, service, secret, config map, and node — lives in **etcd**, a replicated key-value store built on Raft. When you use HashiCorp Consul for service discovery and configuration, you are using a replicated key-value store. When a big-data system needs to elect a coordinator, track which servers are alive, or store its metadata, it very often reaches for **ZooKeeper**, which is a replicated key-value-ish store built on the Zab consensus protocol. The pattern recurs because the problem recurs: countless systems need a small amount of *critical* state to be stored *reliably* and read *consistently*, and a replicated key-value store is the canonical solution.

Understanding this design therefore matters far beyond the narrow goal of "building a database." It is the key that unlocks how the infrastructure you use every day actually works. Once you understand that etcd is a Raft state machine, the behavior of Kubernetes during a control-plane failure stops being mysterious: you understand why the API server becomes read-only or unavailable when etcd loses quorum, why an odd number of etcd members is recommended, why etcd's disk latency (`fsync` speed) is the single biggest driver of Kubernetes control-plane performance, and why "just add more etcd nodes" makes writes *slower*, not faster. This mechanical sympathy — understanding the machine well enough to predict its behavior — is what separates operators who can reason about failures from those who can only reboot and pray.

### 2.2 It forces you to confront the hard problems head-on

The second reason it matters pedagogically is that this single design *forces a confrontation with every hard problem in distributed systems at once*, and — critically — forces you to make them work *together*, which is where the real learning lives. It is one thing to understand Raft in isolation, or to understand `fsync` semantics in isolation, or to understand linearizability in isolation. It is another thing entirely to understand how the read path interacts with the commit index, how snapshotting interacts with log truncation and with a lagging follower, how membership changes interact with quorum counting, or how idempotency interacts with log replay after a crash. These *interactions between subsystems* are where production bugs hide, and a replicated key-value store is the smallest complete system that exhibits all of them.

There is a well-known phenomenon in distributed systems: components that are individually correct can combine into an incorrect whole, because each was verified against assumptions the others silently violate. A Raft library might be perfectly correct, and a storage engine might be perfectly correct, yet a store built from both can lose data if, say, the storage engine acknowledges a write to Raft before the data is actually `fsync`'d, breaking an assumption Raft's durability argument relied on. Designing the whole store — and, more importantly, *documenting the guarantees at every seam* as the project conventions demand — is how you learn to see and defend these cross-component assumptions. That skill transfers to every distributed system you will ever build or operate.

### 2.3 It teaches the true cost of consistency

The third reason it matters is that building the store viscerally teaches you the *cost* of the guarantees you casually ask for. In a single-machine program, a read is nanoseconds and a write is nanoseconds; consistency is free because there is only one copy. In a replicated store, a linearizable write costs at minimum a round trip to a majority of nodes plus a disk `fsync` on each — potentially milliseconds, thousands of times slower. A linearizable read costs a round trip too (ReadIndex) unless you accept a clock-skew assumption (lease) or weaker freshness (follower reads). Every guarantee has a price in latency, throughput, or availability, and building the store is how you develop an intuitive feel for those prices.

This matters because the most common and most expensive distributed-systems mistake is *asking for stronger guarantees than you need, or weaker guarantees than you need, out of ignorance of the trade-off*. A team that puts high-throughput, latency-sensitive, eventually-consistent-tolerant data (say, view counts or telemetry) into a linearizable Raft store will suffer needless latency and a throughput ceiling. A team that puts safety-critical coordination data (say, "who holds the lock on this resource") into an eventually-consistent AP store will suffer split-brain and correctness violations. The design knowledge in this file is exactly what lets you match the guarantee to the requirement, and to explain the trade-off to stakeholders in terms of concrete costs rather than hand-waving.

### 2.4 It is the gateway to coordination and transactions

Finally, it matters because a linearizable key-value store is the *gateway* to almost all higher-level distributed coordination. A distributed lock is a key you compare-and-swap from "free" to "held-by-me," with a lease/TTL so it auto-releases if you crash, and — critically — a **fencing token** (the version number) that downstream resources check to reject a holder who was paused and lost the lock without noticing. Leader election is a lock. Distributed configuration is a watched key. Service discovery is a set of keys under a prefix with TTLs. Distributed transactions can be layered on top via a mini-transaction primitive or via two-phase commit coordinated through the store. Barrier synchronization, sequence-number generation, membership lists — all of these reduce to operations on a linearizable key-value store.

This is why mastering the design pays compounding dividends: it is not one tool but the *foundation* on which a whole toolbox is built. When you later need a distributed lock, you will not reach for a naive Redis `SETNX` (which, as Kleppmann famously argued, is unsafe without fencing) — you will understand precisely what guarantees you need (linearizability, a fencing token, lease-based liveness) and why, and you will recognize which systems provide them. The concepts here — quorums, fencing tokens, idempotency, linearizability, the commit-then-apply discipline — are the vocabulary in which all distributed coordination is expressed.

### 2.5 It builds transferable debugging intuition

There is one more reason the design matters that is easy to overlook: building and operating a replicated store trains a *debugging intuition* that transfers to every distributed system you will ever touch. Distributed bugs are qualitatively different from single-process bugs. They are frequently *heisenbugs* — they appear only under specific interleavings of concurrent events and specific failure timings, so they vanish when you attach a debugger (which changes the timing) and refuse to reproduce on demand. They are frequently *emergent* — no single component is at fault, and the bug lives in the *interaction* between correct components. And they are frequently *silent* — the system returns plausible-looking wrong answers rather than crashing, so the bug can lurk for months before a customer notices data is subtly wrong. Learning to reason about the replicated store — to think in terms of message orderings, quorum overlaps, commit points, and invariant violations — is precisely the training that lets you find such bugs, because the tools of the trade (invariant checking, linearizability checkers, deterministic simulation, fault injection) are exactly the tools this design teaches you to wield.

The specific mental habits are worth naming because they are so broadly useful. First, *think in invariants*: identify the properties that must always hold (`lastApplied ≤ commitIndex`, "no two leaders per term," "no acknowledged write ever lost") and hunt for the code path that could violate one. Second, *think adversarially about timing*: for any sequence of steps, ask "what if a message is delayed until *here*? what if this node pauses until *there*? what if power is cut between these two lines?" Third, *distrust wall-clock reasoning*: any argument that relies on "this happens before that because it started earlier" is suspect unless a logical clock or a quorum enforces the order. These habits, forged while building the store, are the same habits that let you reason about a message queue, a cache-invalidation scheme, or a leader-election protocol you have never seen before — which is why the time invested here compounds across your entire career in distributed systems.

---

## 3. What happens without it?

Before enumerating specific anomalies, it is worth establishing the general principle that makes them predictable. Distributed anomalies are not random misfortunes; they are the *lawful consequences* of removing a specific safeguard, and each one can be summoned deterministically by an adversary who controls timing and failures. This is why the discipline of *fault injection* — deliberately dropping, delaying, duplicating, and reordering messages, and crashing nodes at chosen instants — is so central to the field: an anomaly that "almost never happens" in production is actually happening constantly in the space of possible executions, and it merely requires an unlucky-but-legal interleaving to surface. The sections below each describe an anomaly, but the deeper lesson is that for every safeguard you contemplate removing, there exists a concrete, reproducible execution that turns the removal into a visible failure — and a good test suite finds those executions on purpose rather than waiting for production to find them by accident.

A second general principle: the anomalies compound. A system missing several safeguards does not merely admit several independent failures; the failures *interact*, often catastrophically. A store that both reads from a possibly-deposed leader (stale reads) *and* lacks fencing tokens can let a paused old leader serve a stale read of a lock and then act on it, combining two anomalies into a correctness disaster neither would cause alone. This is why the design is presented as an integrated whole rather than a menu of optional features: the safeguards are load-bearing individually, and they are *jointly* load-bearing in ways that make removing any one riskier than it first appears. Keep this compounding in mind as you read the individual anomalies; each is dangerous alone and more dangerous in company.

### 3.1 Lost updates: the anomaly of the vanishing write

To appreciate what a correctly-designed replicated store buys you, it helps to walk through the specific anomalies that arise when the design is *absent or wrong*. The most fundamental is the **lost update**, and it can occur even on a single machine, which is why it is the first thing every concurrency-aware store must prevent. The scenario: two clients, A and B, both want to increment a counter stored at key `counter`. Client A reads the value 10. Client B also reads 10 (before A has written back). A computes 11 and writes it. B computes 11 and writes it. The counter is now 11, but it should be 12 — one increment has silently vanished. Neither client saw an error; the data is simply, quietly wrong.

The lost-update anomaly is insidious precisely because it is silent and it depends on timing, so it may not appear in testing and may appear only rarely and unreproducibly in production. Without a store that offers an atomic read-modify-write — a **CompareAndSwap** — application code that does "read, modify, write" is fundamentally racy under concurrency. The correct pattern is: A reads value 10 *with version v1*; A does `CAS(key, expected=10-at-v1, new=11)`, which succeeds and bumps the version to v2; B does `CAS(key, expected=10-at-v1, new=11)`, which *fails* because the current version is now v2, not v1; B re-reads (now 11 at v2), recomputes 12, and CAS-succeeds. No update is lost. This is why CAS is not a luxury feature but a *correctness necessity* for any concurrently-mutated value, and why a store lacking a linearizable CAS is dangerous for coordination.

### 3.2 Split-brain: two truths where there can be only one

The most catastrophic distributed anomaly is **split-brain**: a network partition divides the cluster into two (or more) groups that cannot communicate, and *each group independently continues to operate as if it were the whole system* — each electing its own leader, each accepting writes, each believing it holds the truth. When the partition heals, you have two divergent histories that cannot be reconciled without data loss, because each side accepted writes the other never saw, possibly to the same keys with conflicting values. In a coordination context, split-brain is worse than data loss: if both sides think they hold the lock on a shared resource, or both think they are the primary database, you can get *double execution* of actions that must happen at most once — two nodes writing to the same storage volume and corrupting it, two processes both charging a customer, two schedulers both launching a job.

The reason a properly-designed CP store cannot suffer split-brain is, again, the quorum intersection property. Because both leadership and commitment require a *majority*, and two disjoint groups cannot both contain a majority (they would sum to more than N nodes), *at most one side of any partition can have a majority*. The majority side continues to operate; the minority side cannot elect a leader, cannot commit writes, and — if it configures its reads correctly — refuses to serve stale reads. It becomes unavailable rather than incorrect. This is the CAP trade-off made concrete: to avoid split-brain, the minority *sacrifices availability*. A system that does *not* enforce quorum — that lets a minority keep operating — is trading correctness for availability, which is sometimes the right choice (AP systems) but must be a *conscious* choice with conflict resolution designed in, not an accident.

A vivid way to appreciate split-brain's danger is to notice that it is *self-consistent from the inside*. Each partitioned group sees a perfectly coherent world: its nodes agree with each other, its reads and writes succeed, its logs are internally consistent. Nothing looks wrong *within* a group; the inconsistency exists only in the *relationship between* the groups, which no single node can observe. This is why split-brain is so treacherous — there is no local symptom, no error, no alarm from the perspective of any individual node. The system is confidently, coherently wrong in two places at once. Detecting split-brain after the fact often requires an external observer comparing the groups, and *reconciling* it means choosing which group's writes to keep and which to discard — an inherently lossy operation. The only robust defense is to prevent it entirely with the quorum rule, which is precisely why CP systems make the minority *unavailable*: unavailability is a visible, honest failure that operators and clients can detect and route around, whereas split-brain is an invisible correctness failure that silently corrupts. Trading visible unavailability for invisible corruption is, for critical data, always the right trade.

Split-brain also motivates the **fencing token**. Even with quorum leadership, a subtle split-brain-like hazard remains: a leader might be paused (a long garbage-collection pause, a VM being live-migrated, a `SIGSTOP`) for longer than its lease, during which a new leader is legitimately elected. The old leader then wakes up *still believing it is leader* and tries to act (e.g., write to shared storage). If shared resources accept its writes, you get two-writers corruption even though the *store* never had two leaders simultaneously "live." The defense is that every write to a fenced resource must carry the leader's monotonically-increasing epoch/term (the fencing token), and the resource rejects any token lower than the highest it has seen. The paused old leader's token is now stale, so its late writes are rejected. Without fencing, quorum leadership alone does not fully protect external resources.

### 3.3 Stale reads: the illusion of freshness

A subtler failure than split-brain, but far more common, is the **stale read**: a read that returns a value older than a write that already completed, silently violating the freshness a caller assumed. Stale reads arise in many ways. In an asynchronously-replicated system, reading from a follower that has not yet received the latest write returns old data. In a single-leader system, a *deposed* leader that has not yet realized it lost leadership (the §1.9 scenario) returns old data. In a caching layer, a stale cache entry returns old data. The common thread is that the reader had *no way to know* the data was stale — it looked perfectly valid.

The word "stale" deserves a precise definition, because casual usage blurs an important distinction. A read is *stale* not merely if it returns an old value, but if it returns a value older than a write that had already *completed* (been acknowledged) before the read was invoked. If a write is still in flight — not yet acknowledged — when a read begins, then returning the pre-write value is *not* a staleness violation; linearizability only requires seeing writes that completed before the read started, and it permits either outcome for writes concurrent with the read. This precision matters when reasoning about whether a given behavior is actually a bug: an engineer chasing a "stale read" must first establish that the missed write had genuinely completed before the read began, because a read that misses a concurrent (still-in-flight) write is perfectly legal. Sharpening this definition prevents both false alarms (flagging legal concurrent behavior as a bug) and missed bugs (dismissing a real staleness violation because "the write was recent").

Stale reads are dangerous because so much application logic implicitly assumes read-your-writes and monotonic reads. Consider a user who changes their account settings and immediately reloads the page: a stale read shows the old settings, and the user, confused, changes them again — or worse, believes the system is broken. Consider a workflow that writes "step 1 complete" and then a different node reads the workflow state to decide whether to run step 2: a stale read might re-run step 1 or skip a needed check. Consider a lock: a stale read of the lock's holder could let a second process believe the lock is free. The design work to *prevent* stale reads — ReadIndex, leases, bounded-staleness contracts — exists precisely because unbounded, undocumented staleness is a correctness landmine. Note the nuance: staleness is not always wrong; it is wrong only when the caller was promised freshness it did not get. A properly-designed store either provides freshness (linearizable reads) or *documents the bound* on staleness so callers can decide.

### 3.4 Data loss without a write-ahead log

The most brutal failure is outright **data loss**, and its most common cause in a naive design is the absence — or misuse — of a **write-ahead log (WAL)** with proper `fsync` discipline. The scenario: a node accepts a write, updates its in-memory data structure, acknowledges success to the client, and *only later* (or never) writes the data to disk. Then the node crashes (power failure, kernel panic, OOM kill). On restart, the in-memory data is gone, and because it was never durably persisted, the acknowledged write is *lost forever*. The client was told the write succeeded; from its perspective the data should be there; but it is not. This is a violation of durability, one of the most sacred promises a store can make.

The fix is the write-ahead log: *before* acknowledging any write (and, in a consensus system, before considering a log entry replicated), append the operation to an on-disk log and `fsync` it, so that even a crash immediately after cannot lose it. On restart, the node *replays* the WAL to reconstruct its state. The word "ahead" is the key: the log write happens *ahead of* (before) the acknowledgement and before the in-memory mutation is considered durable. In a Raft store, the WAL holds the replicated log entries plus the durable metadata (`currentTerm`, `votedFor`) that Raft's safety proof *requires* be persisted before responding to RPCs — persist `votedFor` before granting a vote, or a crashed-and-restarted node might vote twice in one term and break Election Safety.

It is worth pausing on the phrase "acknowledged write" because it is the crux of the durability contract. Durability is not a property of writes in general; it is a promise about *acknowledged* writes specifically. A store is free to lose a write it never acknowledged — the client, having received no confirmation, must assume the write may not have happened and retry (safely, thanks to idempotency). What a store must *never* do is lose a write it *told the client succeeded*, because the client has moved on believing the data is safe. This is why the durability discipline centers on the *ordering* of `fsync` and acknowledgement: the acknowledgement must come *after* the data is durable, never before. A store that acknowledges first and persists later has not made durability weaker by a little — it has broken the durability contract entirely, because the very writes it promised to keep are exactly the ones a crash-in-the-window will lose. The precise, defensible statement of the guarantee is therefore not "we persist writes" but "we do not acknowledge a write until it is durable on a majority," and that ordering is the whole ballgame.

But the WAL alone is not enough; the `fsync` must actually reach stable storage, and here lurks a notorious class of data-loss bugs. Operating systems and disks buffer writes; a `write()` syscall returns after copying to the OS page cache, *not* after the data is on the physical medium. Only `fsync()` (and only if the disk is not lying about completing it, and only if write caching is configured safely) guarantees durability across power loss. Systems that call `write()` but forget `fsync()`, or that `fsync()` the data file but not the directory entry, or that acknowledge before the `fsync` returns, all appear to work in normal operation and lose data only in a real crash — the worst possible failure mode, because it is invisible until it is catastrophic. Correct durability is therefore not "have a WAL" but "have a WAL, `fsync` it before ack, and never let a majority's acknowledgements outrun their durable state" — a discipline we make explicit in §5 and §8.

### 3.5 The cumulative picture: why the whole design is necessary

Taken together, these anomalies paint a clear picture of *why* the entire, seemingly elaborate design exists. Every piece of it defends against a specific catastrophe. The consensus log and majority commit defend against split-brain and lost committed writes. The commit-then-apply discipline defends against applying entries that later get rolled back. Compare-and-swap defends against lost updates. ReadIndex/lease reads defend against stale reads from deposed leaders. The write-ahead log and `fsync`-before-ack defend against crash data loss. Fencing tokens defend against paused-leader corruption of external resources. Idempotency and request deduplication defend against double-application under at-least-once retry. Snapshots and log compaction defend against unbounded disk growth. Remove any one of these and a specific, nameable disaster becomes possible.

### 3.6 Monotonicity violations and the "time-travel" read

A more subtle failure than an outright stale read is a *non-monotonic* read sequence, where a single client's successive reads appear to move *backward* in time. Imagine a client reads key `x` and sees version 20, then a moment later reads `x` again and sees version 15. Logically impossible for a single copy, yet trivially possible in a replicated system: the first read happened to land on a caught-up follower (or the leader), and the second landed on a lagging follower that had not yet applied versions 16–20. From the client's perspective, data *time-traveled backward* — a change it had already observed seemingly un-happened. This anomaly is deeply confusing to users and to application logic that assumes a value it has seen will not regress; a workflow that read "step 3 complete" and later reads "step 1 complete" might redundantly re-run steps or, worse, make a decision on regressed state. The defense is the **monotonic-reads** session guarantee: the client remembers the highest version it has ever seen and refuses (or the store refuses on its behalf) to accept a read older than that, forcing a wait or a redirect to a fresher replica. This is cheap to provide and eliminates an entire class of baffling user-facing bugs, which is why session guarantees are among the highest-value, lowest-cost consistency features a store can offer.

### 3.7 The cumulative picture: why the whole design is necessary

This is the deep lesson of the section: a production replicated store is not "over-engineered"; each mechanism is the scar tissue of a real failure that the mechanism prevents. When you are tempted to skip a piece — "do I really need `fsync`? do I really need fencing? can I just read from the leader?" — the disciplined response is to name the anomaly you would be re-admitting and decide, consciously and documented, whether your application can tolerate it. Sometimes it can (a cache that tolerates stale reads legitimately skips ReadIndex), and the trade-off is worth it. But the decision must be *informed by knowing the anomaly*, which is exactly what this section equips you to do.

There is a useful way to hold all of these anomalies together, which is to notice that they cluster into three families, each defended by a distinct kind of mechanism. The first family is *agreement failures* — split-brain and lost committed writes — where different nodes disagree about the truth; these are defended by *quorum consensus and its intersection property*, which mathematically guarantees a single agreed history. The second family is *durability failures* — data loss on crash — where the truth is agreed but not preserved; these are defended by *the write-ahead log and `fsync`-before-ack*, which make agreed facts survive power loss. The third family is *visibility and application-timing failures* — stale reads, non-monotonic reads, lost updates, double-application — where the truth is agreed and preserved but exposed to clients incorrectly; these are defended by *the read strategies, CAS, and idempotency*. Seeing the anomalies in these three families, and mapping each family to its defending mechanism, is a compact way to remember *why every part of the design exists*, and it doubles as a diagnostic checklist: when something goes wrong, ask which family the symptom belongs to, and you have immediately narrowed the search to the mechanisms that guard that family.

---

## 4. Side-by-side comparison

A caution before the tables: comparison tables compress rich trade-offs into terse cells, and terseness can mislead if you read a cell as a verdict rather than as a pointer to a nuanced discussion. Treat each row as a *question to investigate for your workload* rather than a rule. "AP stays available under partition" is true, but the availability comes bundled with conflicts you must design to resolve; "CP is linearizable" is true, but only if you serve reads correctly and `fsync` before ack. The tables are maps, not the territory, and the surrounding prose in §1, §3, and §5 is where the territory actually lives. With that caveat stated, the tables remain the fastest way to hold the whole design space in view at once, and returning to them after reading the detailed sections is a good way to consolidate.

Comparison tables are the fastest way to internalize a design space, because they force the trade-offs into direct, parallel view. The tables below cover the major forks introduced in §1.3. Read each not as "which is best" but as "which fits which requirement," because the honest answer is almost always *it depends on what you are optimizing for*.

### 4.1 CP-via-Raft versus AP-via-quorums

The first and most fundamental comparison is between the two philosophies of replication: consensus-based CP and leaderless-quorum AP. This is the CAP fork, and it colors everything downstream.

| Dimension | CP via Raft (single-leader consensus) | AP via quorums (leaderless, Dynamo-style) |
|---|---|---|
| Consistency model | Linearizable (per key) by default | Eventual; tunable toward strong with `R+W>N` but still not linearizable in general |
| Behavior under partition | Minority side becomes unavailable (refuses writes/linearizable reads) | All sides stay available; divergence resolved later |
| Ordering | Total order via the leader's log | No global order; per-key causal ordering via version vectors |
| Conflict handling | No conflicts possible (single writer sequences all writes) | Conflicts happen; resolved by LWW, app merge, or CRDTs |
| Write path | Client → leader → majority replicate → commit → apply | Client → coordinator → W replicas ack in parallel |
| Read path | Leader read / ReadIndex / lease / follower reads | Read from R replicas, reconcile, read-repair |
| Failover | Election gap (hundreds of ms) on leader failure | No failover; any node serves |
| Throughput ceiling | Leader is a bottleneck; scale by sharding | Load spread across all nodes naturally |
| Best for | Coordination, config, metadata, locks, small critical state | High-availability, high-volume data tolerant of eventual consistency |
| Canonical systems | etcd, Consul, ZooKeeper, TiKV, CockroachDB (per-range) | Dynamo, Cassandra, Riak, Voldemort |

The essential insight from this table is that the two columns optimize opposite quantities. CP optimizes *correctness and simplicity of reasoning* (there are no conflicts to resolve because there is only ever one writer of record) at the cost of availability under partition and a throughput ceiling per group. AP optimizes *availability and horizontal write scalability* at the cost of admitting conflicts that the application must be prepared to resolve. Most real large systems use *both*, at different layers: a CP store for the small critical metadata (which shard is where, who is the leader) and an AP store or a sharded-CP arrangement for the bulk data. Recognizing which kind of data you have — critical-and-small versus voluminous-and-conflict-tolerant — is the first design decision.

### 4.2 Single-leader versus leaderless versus multi-leader

Even after choosing a consistency posture, the *topology of who-may-write* is a separate axis worth comparing directly, because it drives throughput, latency, and complexity.

| Dimension | Single-leader | Leaderless | Multi-leader |
|---|---|---|---|
| Who accepts writes | One elected leader | Any replica (via coordinator) | One leader per region/site |
| Write ordering | Global total order | Per-key, reconciled | Per-leader order; cross-leader async |
| Consistency | Easy to make linearizable | Eventual; strong is hard | Eventual across leaders |
| Conflict resolution | Not needed | Needed (version vectors) | Needed (region conflicts) |
| Read scalability | Followers can serve (with staleness) | Naturally distributed | Local-region reads are fast |
| Write scalability | Bottlenecked at leader | High | High (per region) |
| Failover complexity | Election required | None | Per-region election |
| Geo-latency | Cross-region writes slow | Depends on quorum placement | Local writes fast; convergence delayed |
| Typical use | Consensus stores, primary DBs | Highly-available KV stores | Geo-distributed, offline-tolerant apps |

The single-leader model is the workhorse of CP stores precisely because a single sequencer makes total ordering trivial, which makes linearizability tractable. Its weaknesses — the leader bottleneck and the failover gap — are addressed not by abandoning it but by *sharding* (many independent single-leader groups, each owning a slice of the keyspace, so aggregate throughput scales with the number of groups) and by *fast elections* (short, randomized timeouts, pre-vote to avoid disruptive elections). Multi-leader shines only when geography or offline operation forces you to accept writes in multiple places; its convergence complexity is real and should not be taken on lightly.

### 4.3 Read strategies within a single-leader CP store

The read path deserves its own comparison because, as §1.9 showed, "just read from the leader" is subtly wrong, and the alternatives trade freshness, latency, load, and assumptions differently.

| Strategy | Freshness | Latency | Extra load | Assumption relied on | When to use |
|---|---|---|---|---|---|
| Naive leader read | May be stale (deposed leader) | Lowest | None | (Unsafe — none valid) | Never for linearizable reads |
| ReadIndex read | Linearizable | +1 heartbeat round trip | Heartbeat traffic | None beyond Raft | Default safe linearizable read |
| Lease read | Linearizable (if clocks bounded) | Lowest (no round trip) | None | Bounded clock skew | Latency-critical, trusted clocks |
| Follower read (bounded staleness) | Stale by ≤ bound | Low; local | None on leader | Follower tracks leader commit | Read scaling, geo-locality |
| Follower read (read-your-writes) | Fresh for your writes | Low + wait for index | Client tracks version | Client passes min version | Session consistency |
| Quorum read (leaderless-style) | Latest of R replicas | +R round trips | Read amplification | `R+W>N` | AP stores |

The subtle star of this table is the **ReadIndex** strategy, because it achieves linearizable reads *without writing to the log* — a huge efficiency win, since log writes require `fsync` and majority replication, whereas ReadIndex requires only a lightweight heartbeat round trip to confirm continued leadership. The **lease read** goes further, eliminating even the round trip, but *only* under a bounded-clock-skew assumption that must be honored operationally (NTP configured, skew monitored). **Follower reads** are how you scale reads and serve them with low latency in far-away regions, at the documented cost of bounded staleness — perfectly acceptable for many read-mostly workloads (e.g., reading configuration that changes rarely), and dangerous only if a caller silently assumed freshness.

### 4.4 Durability options: when do you `fsync` and when do you ack?

Durability is a spectrum, not a binary, and the choice of where on the spectrum to sit is one of the most consequential and least-understood operational decisions.

| Policy | Ack after | Survives single crash | Survives correlated crash (power loss to all) | Latency | Notes |
|---|---|---|---|---|---|
| `fsync` on majority before ack | Data on stable storage of a majority | Yes | Yes (majority disks hold it) | Highest | Strongest; etcd/ZooKeeper default posture |
| `fsync` on leader only before ack | Leader's disk + majority memory | Usually | Only if leader survives | Medium | Weaker; risky under correlated failure |
| Ack on majority memory (no `fsync` yet) | Data in a majority's RAM | Yes (a majority won't all crash) | No | Low | Fast; loses data on simultaneous power loss |
| Async replication, ack on leader memory | Leader RAM only | No | No | Lowest | Not for critical data |
| Group commit / batched `fsync` | Batch of entries `fsync`'d together | Yes | Yes | Amortized | Best throughput with full durability |

The critical row is the first one, and it embodies the project's `fsync`-before-ack convention: acknowledge a write only after it is durably on the disks of a *majority* of nodes. This survives even a total power loss to the datacenter, because when power returns, a majority of nodes will replay their WALs and reconstruct the acknowledged write. The tempting optimization of acknowledging on *memory* majority is faster and survives *independent* crashes (a majority of nodes will not independently crash in the tiny window before flushing), but it does *not* survive a *correlated* crash such as a rack-wide power failure — precisely the kind of failure that is more likely than independent failures because of shared power and cooling. **Group commit** (batching many entries into one `fsync`) is the professional way to get full durability without paying a `fsync` per operation, amortizing the expensive disk sync across many concurrent writes.

### 4.5 Consistency models offered to clients

Finally, it is worth comparing the *menu* of consistency models a mature store can offer clients per-operation, since a single store often exposes several and lets callers choose.

| Model | Guarantee | Cost | Client-visible anomaly it prevents |
|---|---|---|---|
| Linearizable | Real-time order; read sees latest completed write | Round trip / lease | Stale reads, lost updates (with CAS) |
| Sequential | Some total order respecting per-client order | Cheaper than linearizable | Reordering within a client |
| Causal | Causally-related ops seen in order | Version tracking | Reading effect before cause |
| Read-your-writes (session) | A client sees its own writes | Client tracks version | "My change vanished" |
| Monotonic reads (session) | Reads never go backward in time | Client tracks version | Time-travel on refresh |
| Bounded staleness | Reads lag by ≤ Δ | Follower tracking | Unbounded staleness |
| Eventual | Replicas converge if writes stop | Cheapest | (Prevents nothing strong) |

This menu makes explicit that consistency is *not* one thing but a lattice of guarantees, and that a well-designed store lets the caller pick the weakest one that still satisfies their correctness needs — because weaker is almost always cheaper and more available. The session guarantees (read-your-writes, monotonic reads) are especially valuable in practice: they are much cheaper than full linearizability (the client just remembers the highest version it has seen and asks reads to be at least that fresh) yet they eliminate the anomalies users actually notice ("I saved it and it disappeared"). A sophisticated design offers this whole menu and documents each item's guarantee, ordering, and cost, so callers can make informed choices — the essence of the project's "document your guarantees" convention.

---

## 5. How it works — step by step

We now assemble the store, piece by piece, in idiomatic Go pseudocode. Before the code, a brief orientation to the shape of what follows will make each piece easier to place. The walkthrough proceeds *bottom to top* through the write path and then covers the read path and the maintenance paths. We start with the state machine and its `apply` function (the deterministic core), then the write proposal (how a client request becomes a log entry), then replication and commit (how a majority makes the entry durable and irrevocable), then the apply loop (how committed entries flow into the state machine), then the read strategies (ReadIndex, lease, follower), then membership changes, then snapshots and compaction, and finally the driving loop that couples all the layers. Reading in this order lets each piece build on the last, and it mirrors the natural direction of data flow: a command enters at the top, travels down into the log and out to the majority, and then flows back up as a committed, applied result.

A word on what the pseudocode elides and why. Real Raft implementations are thousands of lines because they handle every edge of election, log reconciliation (backing up `nextIndex` on rejection, handling conflicting entries), flow control, and a dozen optimizations. We deliberately omit most of that to keep the *store's* logic visible, because the goal is to teach how the KV layer sits on top of consensus, not to reproduce a Raft library. Where an elided detail is safety-critical (the current-term commit rule, durable-before-ack ordering, the term check on apply), we call it out explicitly in prose even when the code is simplified, so you never mistake a pedagogical simplification for a permissible shortcut. When you build the real thing (Exercise 5), reach for a well-tested Raft library and write only the state machine — that is exactly the division of labor the case studies in §7c reveal every production system uses.

The goal is not a complete production system (that is thousands of lines) but a *faithful skeleton* that shows how the Raft consensus layer and the key-value state machine layer fit together at each critical seam. Throughout, notice the recurring disciplines the project conventions demand: durable state before responding, `context.Context` deadlines on every blocking call, bounded concurrency (no unbounded goroutines), idempotency via request IDs, and explicit documentation of the guarantee each step provides. Read the code, but read the surrounding prose more carefully — the prose is where the *why* lives.

### 5.1 The API and the state machine

We begin at the top, with the client-facing API and the deterministic state machine it drives. The state machine is deliberately tiny: a map from key to a versioned value, plus a table for deduplicating client requests (so retries are idempotent). Everything the state machine does must be a *pure deterministic function of the committed command*, so it holds no clocks, no randomness, and no I/O — any such input is captured into the command at proposal time.

```go
// Command is the unit that gets replicated through the Raft log.
// It is serialized (e.g., protobuf) and stored opaquely by the consensus layer.
type Command struct {
    Op        OpType // Put, Delete, CAS, (Get is served without a log entry)
    Key       string
    Value     []byte
    Expected  []byte // for CAS: the value that must currently be present
    ClientID  uint64 // identifies the client session (for dedup)
    ReqSeq    uint64 // monotonically increasing per-client sequence number
}

// versioned is the value plus the log index at which it was written.
type versioned struct {
    value   []byte
    version uint64 // == Raft log index that wrote it; monotonic, gap-free per key
}

// KVStateMachine is the deterministic state machine. Guarded by mu because
// apply (from the Raft goroutine) and linearizable reads may touch it.
type KVStateMachine struct {
    mu      sync.RWMutex
    data    map[string]versioned
    // dedup: last applied (result) per client, so a replayed/retried command
    // is recognized and its original result returned, never re-applied.
    lastApplied map[uint64]appliedResult // clientID -> last result
}

type appliedResult struct {
    reqSeq  uint64
    ok      bool
    version uint64
}
```

The `dedup`/`lastApplied` table is the heart of idempotency, and it deserves emphasis because it is the single most commonly-omitted piece in naive implementations. Under at-least-once delivery — which is *the* delivery model of a retrying client over an unreliable network — the *same* command can be delivered and committed to the log more than once if the client retries after its response was lost. Without deduplication, a "retried" increment or a non-idempotent operation would be applied twice, corrupting state. By recording, per client, the sequence number and result of the last applied command, the state machine can recognize a duplicate at apply time and skip re-application while still returning the correct (original) result. This table itself is part of the replicated state (it lives in the state machine and is captured by snapshots), so every replica dedups identically — a crucial detail, because dedup state that lived only on the leader would be lost on failover.

### 5.2 Applying a committed command deterministically

The `apply` method is where committed commands mutate the state machine. It is called *only* for committed entries, *only* in strict index order, and it must be deterministic. Note carefully that it first checks the dedup table: if this exact `(ClientID, ReqSeq)` was already applied, it returns the recorded result without mutating anything. This is what makes replay-after-crash and client-retry safe.

```go
// apply mutates the state machine for one committed command at the given index.
// PRECONDITION: called in strict, gap-free, increasing index order; entry is committed.
// GUARANTEE: deterministic — same (state, cmd) yields same (newState, result) on every replica.
func (sm *KVStateMachine) apply(index uint64, cmd Command) appliedResult {
    sm.mu.Lock()
    defer sm.mu.Unlock()

    // Idempotency: a retried/replayed command returns its original result.
    if prev, ok := sm.lastApplied[cmd.ClientID]; ok && prev.reqSeq >= cmd.ReqSeq {
        return prev // already applied; do NOT mutate again
    }

    res := appliedResult{reqSeq: cmd.ReqSeq}
    switch cmd.Op {
    case OpPut:
        sm.data[cmd.Key] = versioned{value: cmd.Value, version: index}
        res.ok, res.version = true, index
    case OpDelete:
        // A tombstone-free delete; real systems keep tombstones until every
        // replica has observed them, then GC. See §8 on tombstone GC.
        delete(sm.data, cmd.Key)
        res.ok, res.version = true, index
    case OpCAS:
        cur, exists := sm.data[cmd.Key]
        if (!exists && cmd.Expected == nil) || (exists && bytes.Equal(cur.value, cmd.Expected)) {
            sm.data[cmd.Key] = versioned{value: cmd.Value, version: index}
            res.ok, res.version = true, index
        } else {
            res.ok = false // precondition failed; caller should re-read and retry
        }
    }
    sm.lastApplied[cmd.ClientID] = res
    return res
}
```

Observe that the `apply` method acquires the state machine's write lock for its entire duration and holds no other lock, which is a deliberate and important choice for avoiding deadlock. The project conventions call for a documented lock hierarchy and the smallest possible critical sections, and here the discipline is simple because apply runs on a single goroutine (§5.5): the only concurrency the lock guards against is *linearizable reads* touching the same map, so a short exclusive section suffices. There is no lock ordering hazard because `apply` never reaches back into the Raft layer while holding the state-machine lock — the two layers communicate only through the narrow, one-directional channels (proposals down, committed entries up) described in §1.6. Keeping the state-machine lock strictly *below* the Raft lock in the hierarchy, and never calling upward while holding it, is exactly the kind of documented lock ordering that prevents the deadlocks which otherwise plague systems with multiple interacting locked subsystems.

The single most important line above is the version assignment `version: index`: the value's version *is* the Raft log index at which it was written. This is a beautiful reuse of the log's total order — the index is globally unique, monotonically increasing, and gap-free, so it makes a perfect version number for optimistic concurrency (CAS on version) and for change detection (a watcher can ask "anything newer than version V?"). It also means version numbers are *comparable across keys* in a way that reflects real commit order, which is occasionally useful. The determinism requirement shows up subtly here too: because the index is the same on every replica (it is assigned by the consensus layer, not locally), every replica computes the same version — whereas if we had used a local wall-clock timestamp, replicas would disagree.

### 5.3 Proposing a write: log append on the leader

When the leader receives a write request, it does *not* mutate the state machine. It constructs a `Command`, hands it to the Raft layer to be appended to the log, and then *waits* for that log index to be committed and applied before responding. The wait is coordinated with a per-index notification channel so the request-handling goroutine blocks (with a deadline) until its entry has been applied.

```go
// Put handles a client Put. GUARANTEES: linearizable write; idempotent under
// retry (via ClientID/ReqSeq); durable on a majority before returning success.
func (s *Server) Put(ctx context.Context, key string, value []byte, cid, seq uint64) (uint64, error) {
    if !s.raft.IsLeader() {
        return 0, ErrNotLeader // client must redirect to the current leader
    }
    cmd := Command{Op: OpPut, Key: key, Value: value, ClientID: cid, ReqSeq: seq}

    // Propose: appends to the leader's log, fsyncs it, and begins replication.
    // Returns the index/term at which the entry was placed (not yet committed).
    index, term, err := s.raft.Propose(encode(cmd))
    if err != nil {
        return 0, err // e.g., lost leadership between the check and the propose
    }

    // Register a one-shot notifier for this index, then wait (bounded by ctx).
    ch := s.notifier.register(index)
    defer s.notifier.unregister(index)

    select {
    case res := <-ch:
        // The entry at `index` was committed and applied. But we must verify the
        // term matches: if leadership changed, a DIFFERENT entry may occupy this
        // index (a stale-leader hazard). See §8.1.
        if res.term != term {
            return 0, ErrLostLeadership
        }
        if !res.ok {
            return 0, ErrPreconditionFailed
        }
        return res.version, nil
    case <-ctx.Done():
        return 0, ctx.Err() // deadline exceeded; the write may or may not commit
    }
}
```

Notice also the very first check, `if !s.raft.IsLeader()`, and the honest limitation it carries. This check is a fast-path optimization, not a correctness guarantee: leadership can change between the check and the subsequent `Propose`, which is exactly why `Propose` can *itself* return an error if the node has lost leadership, and why the later term check on the applied entry is the real safety net. This layered defense — a cheap early check that avoids obviously-futile work, backed by an authoritative later check that actually guarantees correctness — is a recurring pattern in the design, and it mirrors the two-place idempotency check of §7 (a fast-path dedup lookup backed by the authoritative apply-time check). The lesson is to be clear-eyed about which checks are optimizations and which are guarantees; conflating them, and relying on an early optimistic check for correctness, is a classic source of races where the checked condition changes before it is acted upon.

Two subtleties in this code repay close attention. First, the `ctx.Done()` case: if the client's deadline expires before the entry is applied, we return an error — but note the honest comment that *the write may or may not eventually commit*. This is an unavoidable property of distributed systems: a timeout tells you the operation did not complete *in time*, not that it did not happen. This is exactly why idempotency matters — the client will retry, and the `ClientID/ReqSeq` dedup ensures the retry is safe even if the original write actually did commit. Second, the term check on the notification: because a different leader could theoretically have overwritten the entry at `index` during a leadership change, we must confirm the applied entry at that index is *our* entry (same term) before claiming success. Skipping this check is a classic and dangerous bug (§8.1).

### 5.4 Replicating to a majority and advancing the commit index

Inside the Raft layer, the leader replicates each new entry to followers via `AppendEntries` RPCs and advances the commit index once a majority has stored the entry. This is the safety-critical core, and it embodies the quorum-intersection logic of §1.8. The leader tracks, for each follower, `matchIndex` (the highest log index known to be replicated on that follower) and `nextIndex` (the next index to send). The commit index advances to the highest index N such that a *majority* of `matchIndex` values are ≥ N — with the crucial caveat that N must be from the *current term* (Raft's commit rule, which prevents a subtle safety violation with entries from prior terms).

```go
// advanceCommitIndex is called after matchIndex updates. It advances commitIndex
// to the largest N replicated on a majority, but ONLY for entries in the current
// term. Persisting-before-ack and the current-term rule are what make this safe.
func (r *Raft) advanceCommitIndex() {
    // Collect matchIndex for all peers, plus the leader's own lastLogIndex.
    matches := make([]uint64, 0, len(r.peers)+1)
    matches = append(matches, r.log.lastIndex()) // leader has all its own entries
    for _, p := range r.peers {
        matches = append(matches, r.matchIndex[p])
    }
    sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })

    // The value at the "majority-th" position is the highest index on a majority.
    majorityIdx := matches[len(matches)/2] // median for odd N = majority threshold

    // SAFETY: only commit entries from the current term (Raft §5.4.2). Committing
    // a prior-term entry solely because it's on a majority can be unsafe.
    if majorityIdx > r.commitIndex && r.log.term(majorityIdx) == r.currentTerm {
        r.commitIndex = majorityIdx
        r.signalApply() // wake the apply loop to apply [lastApplied+1, commitIndex]
    }
}
```

The current-term commit rule (`r.log.term(majorityIdx) == r.currentTerm`) is one of the most subtle points in all of Raft, and it is worth internalizing *why* it exists. Imagine a leader replicates an entry from an *old* term to a majority but crashes before committing it; a new leader arises, and if the new leader were allowed to commit that old entry merely because it sits on a majority, a later sequence of events (documented in Figure 8 of the Raft paper) could cause a committed entry to be *overwritten* — a catastrophic State Machine Safety violation. The fix is that a leader only *directly* commits entries from its own term; older entries get committed *indirectly* once a current-term entry above them is committed (Log Matching then guarantees the older ones are safe). This is the kind of interaction bug that a from-scratch implementation almost always gets wrong, and the reason the conventions urge reusing a well-tested Raft library.

### 5.5 The apply loop: committed entries flow to the state machine

A dedicated, single apply goroutine (one, not many — bounded concurrency, and single so that apply order is trivially serial) consumes committed entries in order and feeds them to the state machine, then notifies any waiting request handlers. Running apply on exactly one goroutine is the simplest way to guarantee the Apply-Order invariant (§1.5) without additional locking gymnastics.

```go
// applyLoop applies committed-but-not-yet-applied entries in strict order.
// Exactly ONE such goroutine runs per node (bounded concurrency; serial apply).
func (s *Server) applyLoop(ctx context.Context) {
    for {
        select {
        case <-ctx.Done():
            return // clean shutdown via context cancellation, not a stop flag
        case <-s.raft.applySignal():
            // Apply everything newly committed, in order, with no gaps.
            for s.lastApplied < s.raft.commitIndex() {
                idx := s.lastApplied + 1
                entry := s.raft.log.get(idx)
                if entry.Type == EntryConfig {
                    s.applyConfigChange(entry) // membership change; see §5.9
                } else if entry.Type == EntryNormal {
                    cmd := decode(entry.Data)
                    res := s.sm.apply(idx, cmd) // deterministic mutation
                    res.term = entry.Term
                    s.notifier.notify(idx, res) // wake the waiting Put/CAS handler
                }
                s.lastApplied = idx // advance ONLY after successful apply
                if s.lastApplied%s.snapshotEvery == 0 {
                    s.maybeSnapshot() // trigger compaction; see §5.10
                }
            }
        }
    }
}
```

The invariant to hold in mind here is `lastApplied ≤ commitIndex` at all times, and the loop advances `lastApplied` *only after* the apply succeeds — never before. This ordering (`commitIndex` set by the Raft layer once durable-on-majority, then `lastApplied` chases it here) is the physical manifestation of the commit-then-apply discipline. If you were to apply an entry before it was committed (before `commitIndex` reached it), and that entry later got overwritten during a leadership change, your state machine would have applied a mutation that "never happened" — irrecoverable corruption. The single-goroutine design also means no two entries are ever applied concurrently, so the state machine's internal locking only needs to guard against concurrent *reads* (linearizable Gets), not concurrent applies.

### 5.6 Linearizable leader read via ReadIndex

Now the read path. To serve a linearizable `Get` without appending to the log, the leader uses **ReadIndex**: it (1) records the current `commitIndex` as the read index, (2) confirms it is still the leader by exchanging heartbeats with a majority, and (3) waits until its state machine has applied up to the read index, then reads. Step (2) is what guarantees no other leader has committed anything the reader is unaware of; step (3) guarantees the value being read reflects all writes committed as of the read's start.

```go
// Get serves a LINEARIZABLE read via ReadIndex. GUARANTEE: returns a value at
// least as fresh as any write that completed before this Get was invoked.
func (s *Server) Get(ctx context.Context, key string) ([]byte, uint64, bool, error) {
    if !s.raft.IsLeader() {
        return nil, 0, false, ErrNotLeader
    }
    // (1) Snapshot the current commit index as the read index.
    readIndex := s.raft.commitIndex()

    // (2) Confirm still-leader by a heartbeat round to a majority (bounded by ctx).
    //     If a majority does not confirm, we may have been deposed -> error.
    if err := s.raft.confirmLeadershipViaHeartbeat(ctx); err != nil {
        return nil, 0, false, err
    }

    // (3) Wait until the state machine has applied up to readIndex.
    if err := s.waitApplied(ctx, readIndex); err != nil {
        return nil, 0, false, err
    }

    // Now a plain read is linearizable.
    s.sm.mu.RLock()
    defer s.sm.mu.RUnlock()
    v, ok := s.sm.data[key]
    return v.value, v.version, ok, nil
}
```

There is a further, easily-missed subtlety in step (3): the leader must wait until its state machine has *applied* up to the read index, not merely until the read index is *committed*. These can differ, because commit (a Raft-layer event) and apply (a state-machine-layer event) are decoupled by the apply loop, which may lag briefly under load. If the leader read the state machine before it had applied up to the recorded read index, it might return a value that predates a write already committed as of the read's start — a stale read despite the leadership confirmation. This is a perfect example of why the two layers' pointers (`commitIndex` and `lastApplied`) must both be reasoned about: linearizability is a property of what the *state machine* returns, so the freshness proof must reach all the way to the applied state, not stop at the committed log. Getting this wrong produces a read path that is *almost* linearizable — correct except under load when apply lags — which is the most dangerous kind of bug, because it passes light testing and fails exactly when the system is busiest.

The reason ReadIndex is such an important optimization bears repeating: a linearizable read *feels* like it should require going through the log (write a "read marker" entry, commit it, then read), and indeed that naive approach works but is expensive — it needs an `fsync` and full replication per read. ReadIndex achieves the *same* linearizability guarantee with only a heartbeat round trip (no disk, no log growth), because the heartbeat is sufficient to prove continued leadership, and continued leadership plus "applied up to the commit index at read start" is exactly the condition for a fresh read. This is a wonderful example of how understanding *why* a guarantee holds lets you achieve it far more cheaply than the obvious method.

### 5.7 Lease read: trading a clock assumption for zero round trips

The **lease read** eliminates even the heartbeat round trip of ReadIndex by relying on a *leader lease*: whenever the leader completes a successful heartbeat round, it knows it was leader as of that moment, and it grants itself a lease valid for `electionTimeout − maxClockSkew` into the future. Within that lease window, no other node could have won an election (a challenger must wait a full election timeout of silence before campaigning, and the lease is shorter than that), so the leader can serve reads immediately without re-confirming.

```go
// GetLease serves a linearizable read WITHOUT a round trip, relying on a valid
// leader lease. GUARANTEE: linearizable ONLY IF clock skew ≤ maxClockSkew.
// Document this assumption loudly; it is the price of the lower latency.
func (s *Server) GetLease(ctx context.Context, key string) ([]byte, uint64, bool, error) {
    if !s.raft.IsLeader() {
        return nil, 0, false, ErrNotLeader
    }
    // The lease was set to (lastHeartbeatSuccess + electionTimeout - maxClockSkew).
    if !s.raft.leaseValid(time.Now()) {
        // Lease expired; fall back to the safe ReadIndex path.
        return s.Get(ctx, key)
    }
    readIndex := s.raft.commitIndex()
    if err := s.waitApplied(ctx, readIndex); err != nil {
        return nil, 0, false, err
    }
    s.sm.mu.RLock()
    defer s.sm.mu.RUnlock()
    v, ok := s.sm.data[key]
    return v.value, v.version, ok, nil
}
```

The lease read is a textbook example of the project's warning to *treat clock skew as a first-class failure mode and bound it explicitly where relied upon*. The correctness of a lease read hinges entirely on the assumption that no clock in the cluster drifts by more than `maxClockSkew` relative to the others during the lease window. If a leader's clock runs slow, it may believe its lease is still valid *after* a new leader has actually been elected and committed new writes — and then serve a stale read, silently violating linearizability. This is why lease reads are safe only when clocks are disciplined (NTP, monitored skew) and why the safer ReadIndex path exists as a fallback. The design should make the assumption explicit and offer both, letting operators choose latency-with-a-clock-assumption or safety-without-one.

### 5.8 Follower reads with bounded staleness

To scale reads and serve them with low latency near clients, followers can serve reads directly — but only with *bounded staleness*, and the bound must be documented. A follower knows its own `lastApplied`; the leader periodically tells followers the current commit index and a timestamp. A follower can then answer "my data is current as of commit index X, which the leader had at time T" and either serve reads with that staleness disclosed, or enforce a maximum staleness by refusing to serve if it has fallen too far behind.

```go
// GetFollower serves a possibly-stale read from a follower.
// GUARANTEE: bounded staleness — value is current as of the follower's lastApplied,
// which lags the leader by at most maxStaleness (else we refuse and redirect).
func (s *Server) GetFollower(ctx context.Context, key string, minVersion uint64) ([]byte, uint64, bool, error) {
    applied := s.raft.lastApplied()

    // Read-your-writes: if the client passed a minVersion it must observe, and
    // this follower hasn't caught up to it, wait briefly or redirect to leader.
    if minVersion > applied {
        if err := s.waitAppliedOrTimeout(ctx, minVersion, s.followerWaitBudget); err != nil {
            return nil, 0, false, ErrTooStale // caller should retry on leader
        }
        applied = s.raft.lastApplied()
    }

    // Enforce the staleness bound using the leader's last-known commit + time.
    if s.raft.estimatedLeaderCommit()-applied > s.maxStalenessEntries {
        return nil, 0, false, ErrTooStale
    }

    s.sm.mu.RLock()
    defer s.sm.mu.RUnlock()
    v, ok := s.sm.data[key]
    return v.value, v.version, ok, nil
}
```

It is worth being precise about *how* a follower can know its staleness, because the mechanism is subtler than it first appears and getting it wrong reintroduces the very unbounded staleness it aims to prevent. A follower always knows its own `lastApplied`, but that alone does not tell it how *stale* it is — staleness is the gap between its state and the *leader's* latest committed state, and the follower cannot directly observe the leader's state. The practical approach is for the leader to piggyback its current commit index (and optionally a physical timestamp) on the heartbeats it already sends; the follower then estimates its staleness as the difference between the leader's last-reported commit index and its own `lastApplied`. But this estimate is itself stale (the heartbeat took time to arrive, and the leader has committed more since), so a careful implementation adds a margin, and a very careful one uses a bounded-clock-skew argument to convert "the leader was at commit index X at its time T" into a defensible time-based staleness bound. The takeaway is that bounded staleness is a *guarantee the follower must be able to justify*, not merely a hope — and justifying it requires the follower to have a recent, trustworthy estimate of the leader's progress, which is why the heartbeat channel carries commit information and why a follower that has not heard from the leader recently must widen its staleness estimate or refuse to serve.

Follower reads illustrate the crucial principle that *staleness is acceptable when it is bounded and documented*. The `minVersion` parameter implements session consistency (read-your-writes and monotonic reads): a client remembers the highest version it has ever seen from any write or read, and passes it as `minVersion`, so the follower guarantees to return data at least that fresh (waiting or redirecting if it has not caught up). This gives the anomaly-free experience users care about ("my write is visible to me") at a fraction of the cost of full linearizability, and it scales reads across all followers. The `maxStalenessEntries` bound protects against a badly-lagging follower serving wildly outdated data. This whole path is *opt-in per read*: linearizable-sensitive reads use the leader, scalable read-mostly traffic uses followers, and the caller chooses knowingly.

### 5.9 Membership changes without split-brain

Adding or removing a replica is dangerous because, done naively, it can momentarily create two disjoint majorities and thus split-brain. Raft offers two safe mechanisms. The simplest, **single-server membership change**, adds or removes *one* node at a time; this is always safe because any majority of the old configuration and any majority of the new configuration overlap (changing by one cannot create disjoint majorities). The more general **joint consensus** allows arbitrary configuration changes by passing through a transitional "joint" configuration that requires agreement from *both* the old and new majorities simultaneously, so no decision can be made without an overlap that spans the change.

```go
// AddServer performs a SAFE single-server addition. The config change is itself
// a log entry, so it is replicated and committed like any other command, which
// serializes it with normal operations and guarantees a single, agreed ordering.
func (s *Server) AddServer(ctx context.Context, node NodeID, addr string) error {
    if !s.raft.IsLeader() {
        return ErrNotLeader
    }
    // 1. Bring the new node up to date first (stream a snapshot + tail of log)
    //    as a NON-VOTING learner, so adding it as a voter doesn't stall commits.
    if err := s.raft.addLearnerAndCatchUp(ctx, node, addr); err != nil {
        return err
    }
    // 2. Propose the config-change entry promoting the learner to a voter.
    //    Committing this entry atomically switches the quorum definition.
    cfg := s.raft.config().WithVoter(node)
    index, term, err := s.raft.ProposeConfig(cfg)
    if err != nil {
        return err
    }
    // 3. Wait for the config entry to commit (new quorum in effect thereafter).
    return s.waitCommittedTerm(ctx, index, term)
}
```

A cautionary note specific to removing the *current leader* from the configuration, which is an easy edge to overlook: when a leader proposes a config change that removes itself, it must continue to act as leader until that config entry *commits* (using the *old* configuration's quorum to commit it), and only then step down — because until the change commits, the old configuration is still in force and the leader is still responsible for it. Stepping down prematurely can stall the cluster (there is no leader to commit the very change that removes the old leader). Similarly, removing a node that is *not* the leader is simpler but still must flow through the log so the quorum definition changes atomically at a single committed point. These leader-removal subtleties are a frequent source of reconfiguration bugs, and they are another reason the safe, boring path — single-server changes, one at a time, each committed before the next — is strongly preferred over clever bulk reconfigurations.

The two design decisions above are both important. First, the config change is *itself a log entry* — it flows through the exact same replicate-commit-apply machinery as a `Put`, which is what serializes it with normal operations and gives a single, unambiguous point (its commit) at which the quorum definition changes. This is far safer than an out-of-band configuration protocol, because it inherits all of Raft's ordering and safety guarantees. Second, the *learner* (non-voting) phase: a freshly-added node may be far behind, and if we immediately made it a voter, the cluster's quorum would now include a node that cannot yet vote for recent entries, potentially stalling commits until it catches up. By first adding it as a non-voting learner that catches up via snapshot + log tail, then promoting it once current, we avoid a availability dip. This learner pattern is standard in etcd and TiKV precisely for this reason.

### 5.10 Snapshots and log compaction

A log that only grows will eventually exhaust disk and make restarts (which replay the log) unbearably slow. **Snapshotting** solves this: periodically, a node serializes its entire state machine into a compact snapshot, records the last log index/term the snapshot covers, and then *truncates* the log by discarding all entries at or before that index. On restart, the node loads the snapshot and replays only the (short) log tail after it. A slow or newly-added follower whose required entries have already been truncated on the leader cannot be caught up with `AppendEntries`; instead the leader sends the whole snapshot via `InstallSnapshot`.

```go
// maybeSnapshot captures the state machine and truncates the log if it has grown
// past the threshold. GUARANTEE: the snapshot is a consistent point-in-time image
// at a specific (index, term); the log is only truncated AFTER the snapshot is durable.
func (s *Server) maybeSnapshot() {
    if s.raft.logSizeBytes() < s.snapshotThresholdBytes {
        return
    }
    snapIndex := s.lastApplied
    snapTerm := s.raft.log.term(snapIndex)

    // Serialize state machine + dedup table (both are part of replicated state!).
    s.sm.mu.RLock()
    blob := serializeSnapshot(s.sm.data, s.sm.lastApplied)
    s.sm.mu.RUnlock()

    // Persist the snapshot durably (fsync) BEFORE truncating the log — otherwise
    // a crash between truncate and durable-snapshot loses everything.
    if err := s.storage.saveSnapshotDurably(snapIndex, snapTerm, blob); err != nil {
        s.log.Warn("snapshot failed; keeping full log", "err", err)
        return
    }
    // Only now is it safe to discard log entries covered by the snapshot.
    s.raft.log.truncatePrefix(snapIndex)
}

// InstallSnapshot handler (follower side): replaces state wholesale when the
// leader has truncated past what this follower needs.
func (s *Server) InstallSnapshot(ctx context.Context, snap SnapshotRPC) error {
    if snap.Term < s.raft.currentTerm {
        return ErrStaleTerm // reject snapshots from a stale leader (fencing by term)
    }
    if snap.LastIndex <= s.lastApplied {
        return nil // already have this or newer; idempotent no-op
    }
    if err := s.storage.saveSnapshotDurably(snap.LastIndex, snap.LastTerm, snap.Data); err != nil {
        return err
    }
    s.sm.restoreFromSnapshot(snap.Data)   // replace state machine wholesale
    s.raft.log.discardThrough(snap.LastIndex) // drop now-superseded log
    s.lastApplied = snap.LastIndex
    return nil
}
```

Two ordering rules in this code are load-bearing and frequently botched. First, **persist the snapshot durably before truncating the log**: if you truncate first and crash before the snapshot is on disk, you have destroyed both the log entries *and* the snapshot — total data loss for that node. The safe order is always "make the new durable thing durable, *then* discard the old thing." Second, the `InstallSnapshot` handler must include a **term check** (rejecting snapshots from a stale leader) and be **idempotent** (a re-sent snapshot for an index we already have is a harmless no-op). The dedup/`lastApplied` table must be *included in the snapshot* — a subtle but essential point, because if it were omitted, a follower restored from snapshot would lose its idempotency memory and could re-apply retried commands after recovery. Every seam here rewards the same discipline: order durable-before-discard, fence by term, and make handlers idempotent.

### 5.11 Tying the layers together: the driving loop

Having seen each piece in isolation, it is worth stepping back to see how they are *driven* — the loop that ties the consensus layer, the storage layer, and the state machine layer into a running node. In the etcd-style architecture, the consensus layer is a passive state machine that, when ticked and fed messages, emits a `Ready` bundle describing everything the application must do next: entries to persist durably, messages to send to peers, committed entries to apply, and (optionally) a snapshot to install. The application runs a single loop that processes each `Ready`, in a strict order that is itself safety-critical.

```go
// driveNode is the single loop that couples Raft, storage, and the state machine.
// The ORDER of steps in each Ready is safety-critical and must not be reordered.
func (s *Server) driveNode(ctx context.Context) {
    ticker := time.NewTicker(s.tickInterval)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return
        case <-ticker.C:
            s.raft.Tick() // drives election/heartbeat timers
        case rd := <-s.raft.Ready():
            // 1. Persist durably FIRST: hard state (term/vote) + new log entries,
            //    with fsync, BEFORE sending any messages or applying anything.
            s.storage.SaveDurably(rd.HardState, rd.Entries) // fsync inside
            // 2. THEN send messages to peers (safe now that our state is durable).
            s.transport.Send(ctx, rd.Messages)
            // 3. Install a snapshot if one arrived (durable-before-use).
            if !rd.Snapshot.IsEmpty() {
                s.storage.SaveSnapshotDurably(rd.Snapshot)
                s.sm.restoreFromSnapshot(rd.Snapshot.Data)
            }
            // 4. Apply committed entries to the state machine, in order.
            for _, e := range rd.CommittedEntries {
                s.applyEntry(e)
            }
            // 5. Tell Raft we've handled this Ready so it can produce the next.
            s.raft.Advance()
        }
    }
}
```

The ordering of the five steps in the loop above is not stylistic — it is the *durability contract* between the layers, and reordering it introduces data-loss or safety bugs. Persistence must come *first*: the node must durably record its updated term/vote and new log entries (with `fsync`) *before* it sends any message that relies on them, because a message tells a peer "I have this durably," and if a crash then erased it, the peer's belief would be false — potentially causing a committed entry to be lost or two votes to be cast in one term. Sending messages comes *after* persistence for exactly this reason. Applying committed entries comes *after* both, honoring commit-then-apply. And a snapshot, if present, must be made durable before the state machine is restored from it. This single loop is where all the disciplines of §5 converge, and understanding *why its steps are ordered as they are* is the capstone of understanding how the layers fit — it is, quite literally, the place where consensus, storage, and state machine meet, and the correctness of the whole store depends on getting these five steps in exactly this sequence.

---

## 6. Mental models / diagrams

Diagrams are indispensable for distributed systems because the interesting behavior is *temporal and spatial* — messages crossing between nodes over time — and prose alone struggles to convey it. The ASCII diagrams below capture the five mental models most worth carrying in your head. Study each until you can redraw it from memory; that redrawing ability is a good proxy for genuine understanding.

### 6.1 The write path timeline

This timeline shows a single `Put` propagating through a three-node cluster (leader L, followers F1, F2), with time flowing downward. Notice the exact moment of *commit* (when a majority has durably stored the entry) and that the client ack comes *after* commit-and-apply, never before.

```
 CLIENT            LEADER (L)              FOLLOWER F1          FOLLOWER F2
   |                  |                        |                    |
   |  Put(k,v)        |                        |                    |
   |----------------->|                        |                    |
   |                  | append entry@12,term7  |                    |
   |                  | fsync WAL  (durable L)  |                    |
   |                  |--AppendEntries(12)----->|                    |
   |                  |--AppendEntries(12)----------------------->  |
   |                  |                        | fsync WAL           |
   |                  |                        |--ack(12)-->         |
   |                  |<--ack(12)--------------|                    |
   |                  |   *** MAJORITY (L+F1) has 12 => COMMIT ***   |
   |                  | commitIndex=12                              |
   |                  | apply@12: k=v (rev 12)                      |
   |  ok, version=12  |                        |     (F2 acks later, then applies)
   |<-----------------|                        |                    |
   |                  |--heartbeat(commit=12)->| apply@12           |
   |                  |--heartbeat(commit=12)----------------->  apply@12
   |                  |                        |                    |
```

Trace the diagram once more with an eye on *where the client's latency actually goes*, because it dispels a common misconception that "the write is slow because it waits for all replicas." It does not wait for all replicas — it waits for the *majority-th* acknowledgement. In the three-node case, the client's response is unblocked the instant L and F1 have durably stored the entry and L has applied it; F2's acknowledgement and apply happen *after* the client already has its answer. So the latency the client experiences is: leader append + leader `fsync` + one network round trip to the fastest follower + that follower's `fsync` + leader apply + response. F2 being slow, distant, or briefly dead contributes *nothing* to this latency. This is the concrete, timeline-level reason quorum replication tolerates stragglers gracefully (§1.8), and reading it off the diagram makes the abstract "wait for majority, not all" claim tangible.

The single most important thing this diagram teaches is the *placement of the commit point*: it is the instant a majority (here L + F1, two of three) has durably stored the entry — not when the leader appended it, and not when *all* nodes have it. F2 can be slow or temporarily unreachable, and the write still commits and acks, because L + F1 already form a majority. This is exactly why the cluster tolerates one failure: any single node (including F2 here) can lag or die without blocking progress. The client ack strictly *follows* commit and apply, which is what makes an acknowledged write both durable and visible to subsequent linearizable reads.

### 6.2 The read path options

This diagram contrasts the four read strategies side by side, showing what each does and does not require. The trade-off is freshness/safety versus latency/load.

```
                          READ STRATEGIES (single-leader CP store)

  (a) NAIVE LEADER READ            (b) READINDEX READ
      client -> L                     client -> L
      L returns local value           L records readIndex = commitIndex
      [UNSAFE: L may be deposed]       L -- heartbeat --> majority (confirm leader)
                                       L waits applied >= readIndex
                                       L returns value   [LINEARIZABLE]

  (c) LEASE READ                   (d) FOLLOWER READ (bounded staleness)
      client -> L                     client -> F
      if lease valid (clock-bounded): F checks lastApplied, staleness bound
        L returns value immediately   F returns value if within bound
      [LINEARIZABLE if skew bounded]  [STALE by <= bound; scalable/local]
      else fall back to (b)           [+ minVersion => read-your-writes]
```

The key mental move this diagram encourages is to see the four options as points on a *spectrum from "prove freshness" to "assume freshness"*. Option (a) assumes freshness with no justification (unsafe). Option (b) proves it via communication (a heartbeat round). Option (c) proves it via a clock assumption plus prior communication (the lease). Option (d) explicitly gives up strict freshness for a documented, bounded staleness in exchange for scalability and locality. A mature store offers (b), (c), and (d) and lets the caller choose per read; only (a) is simply wrong and should never ship.

### 6.3 The log → commit → apply pipeline

This diagram shows the internal pipeline on a single node: entries enter the log, a prefix becomes committed once replicated to a majority, and a (never-longer) prefix becomes applied to the state machine. The three pointers — `lastLogIndex ≥ commitIndex ≥ lastApplied` — are the vital signs of a Raft node.

```
   LOG (append-only)          POINTERS                 STATE MACHINE
  +----+----+----+----+
  | 9  | 10 | 11 | 12 |  <- lastLogIndex = 12 (leader appended, maybe uncommitted)
  +----+----+----+----+
  | 9  | 10 | 11 |         <- commitIndex  = 11 (durably on a majority)
  +----+----+----+
  | 9  | 10 |               <- lastApplied = 10 (fed to state machine so far)
  +----+----+
                             INVARIANT:  lastApplied <= commitIndex <= lastLogIndex

     entries [lastApplied+1 .. commitIndex]  ==>  apply loop  ==>  { k: v, ... }
     (index 11 is committed but not yet applied; the apply loop will apply it next)
```

The invariant chain `lastApplied ≤ commitIndex ≤ lastLogIndex` is the single most useful diagnostic in a Raft system. If `commitIndex` stops advancing, replication to a majority has stalled (a follower is down or slow, or the leader lost quorum). If `lastApplied` falls far behind `commitIndex`, the apply loop is stuck (a slow or deadlocked state machine). If `lastLogIndex` races far ahead of `commitIndex`, the leader is accepting proposals faster than it can replicate them (backpressure needed). Learning to read these three numbers is like learning to read a patient's vital signs — most problems announce themselves as an abnormal relationship among them.

### 6.4 Cluster topology and quorum intersection

This diagram illustrates why a partition cannot cause split-brain in a five-node cluster: any partition leaves at most one side with a majority, and any two majorities must share a node.

```
        BEFORE PARTITION (N=5, majority=3)
              N1 --- N2 --- N3
               \    /  \    /
                \  /    \  /
                 N4 ---- N5     (all connected; leader = N1)

        DURING PARTITION  ||  = severed link
              N1    N2   ||   N3
               \   /     ||    |
                N4       ||    N5
           LEFT = {N1,N2,N4}   RIGHT = {N3,N5}
           |LEFT| = 3 (MAJORITY)  |RIGHT| = 2 (minority)
           -> LEFT can elect a leader & commit; RIGHT cannot.
           -> RIGHT becomes unavailable (CP choice), no split-brain.

        WHY NO TWO LEADERS: any two size-3 subsets of {1..5} overlap
        (3+3=6 > 5), and a node votes once per term => one leader per term.
```

This is the picture to summon whenever someone proposes a scheme that "keeps both sides available during a partition." The quorum-intersection arithmetic (`3 + 3 > 5`) is not a heuristic; it is a *proof* that two disjoint majorities cannot exist, which is precisely why the minority must yield. Any design that keeps both sides writable during a partition has, by definition, abandoned this property and must therefore handle conflicts (the AP path). There is no free lunch: you either sacrifice minority availability (CP) or accept conflicts (AP). The diagram makes the fork unmistakable.

### 6.5 Snapshot + WAL on-disk layout

This diagram shows how durable state is organized on disk: a snapshot capturing the state machine up to some index, plus a WAL holding the log entries after the snapshot, plus the small durable Raft metadata.

```
   DISK LAYOUT (per node)
   +--------------------------------------------------------------+
   | raft-meta:  currentTerm=7   votedFor=N1   (fsync'd on change)|
   +--------------------------------------------------------------+
   | snapshot:   [state machine image @ index 10, term 6]         |
   |             { "config/timeout":"20s"@8, "leader":"N1"@10 }   |
   |             + dedup table { client42: seq=17 }               |
   +--------------------------------------------------------------+
   | WAL (log tail after snapshot):                                |
   |   index 11 (term 7): Put config/timeout=25s                   |
   |   index 12 (term 7): Put config/timeout=30s   <- committed    |
   |   index 13 (term 7): CAS ...                  <- not committed |
   +--------------------------------------------------------------+

   RESTART RECOVERY:  load raft-meta -> load snapshot (state @10)
                      -> replay WAL 11..12 -> lastApplied=12
                      (index 13 kept in log but not applied until committed)
```

This layout diagram ties together durability (§5.10) with recovery. On restart, a node reconstructs its state by loading the durable metadata (so it remembers its term and vote, preserving Election Safety), loading the snapshot (state up to index 10), and replaying the short WAL tail (indices 11–12) to reach `lastApplied = 12`. Notice that the *dedup table lives inside the snapshot* — this is what preserves idempotency across restarts, so a client's retried command is still recognized as a duplicate after the node recovers. Notice too that the uncommitted entry (index 13) is present in the WAL but *not* applied on recovery; it will only be applied if a leader later commits it, or it may be overwritten if a different leader wins — exactly the commit-then-apply discipline enforced through a crash.

---

## 7. Code snippet

Below is a single, coherent, race-free Go example that ties the write path together end to end: a client proposes a command, it is appended to a log, replicated to a simulated majority, committed, applied to a state machine, and acknowledged — all with `context.Context` deadlines, bounded goroutines, and idempotency. It elides the full Raft election machinery (using a simplified replication step) to keep the focus on the *store's* seams, but the concurrency structure and the ordering discipline are faithful and would pass the race detector.

```go
package kvstore

import (
	"context"
	"errors"
	"sync"
)

var (
	ErrNotLeader = errors.New("not leader")
	ErrTimeout   = errors.New("apply timed out")
)

// entry is one replicated log record.
type entry struct {
	index uint64
	term  uint64
	cmd   Command
}

// Store is a simplified single-group replicated KV store (leader side).
type Store struct {
	mu          sync.Mutex
	log         []entry
	commitIndex uint64
	lastApplied uint64
	term        uint64
	isLeader    bool

	data        map[string]versioned
	dedup       map[uint64]appliedResult // clientID -> last result (idempotency)
	waiters     map[uint64]chan appliedResult
	replicate   func(ctx context.Context, e entry) (acked bool) // to a majority
	applyCh     chan struct{}
}

func NewStore(replicate func(context.Context, entry) bool) *Store {
	s := &Store{
		data:      make(map[string]versioned),
		dedup:     make(map[uint64]appliedResult),
		waiters:   make(map[uint64]chan appliedResult),
		replicate: replicate,
		applyCh:   make(chan struct{}, 1),
		isLeader:  true,
		term:      7,
	}
	return s
}

// Run starts the single apply goroutine (bounded concurrency: exactly one).
func (s *Store) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.applyCh:
			s.drainApply()
		}
	}
}

// Propose handles a write end to end and blocks (bounded by ctx) until applied.
func (s *Store) Propose(ctx context.Context, cmd Command) (uint64, error) {
	s.mu.Lock()
	if !s.isLeader {
		s.mu.Unlock()
		return 0, ErrNotLeader
	}
	// Fast-path idempotency: a duplicate already applied returns its old result.
	if prev, ok := s.dedup[cmd.ClientID]; ok && prev.reqSeq >= cmd.ReqSeq {
		s.mu.Unlock()
		return prev.version, nil
	}
	idx := uint64(len(s.log)) + 1
	e := entry{index: idx, term: s.term, cmd: cmd}
	s.log = append(s.log, e) // (in real code: fsync WAL here before replicating)
	ch := make(chan appliedResult, 1)
	s.waiters[idx] = ch
	term := s.term
	s.mu.Unlock()

	// Replicate to a majority (bounded by ctx). Only then is it safe to commit.
	if !s.replicate(ctx, e) {
		return 0, ctx.Err()
	}

	s.mu.Lock()
	if idx > s.commitIndex && s.term == term {
		s.commitIndex = idx
	}
	s.mu.Unlock()
	s.signalApply()

	select {
	case res := <-ch:
		if !res.ok {
			return 0, ErrPreconditionFailed
		}
		return res.version, nil
	case <-ctx.Done():
		return 0, ErrTimeout
	}
}

func (s *Store) signalApply() {
	select {
	case s.applyCh <- struct{}{}:
	default: // already signaled; coalesce
	}
}

// drainApply applies committed-but-unapplied entries in strict order.
func (s *Store) drainApply() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.lastApplied < s.commitIndex {
		e := s.log[s.lastApplied] // 0-based slice, 1-based index
		res := s.applyLocked(e.index, e.cmd)
		s.lastApplied = e.index
		if ch, ok := s.waiters[e.index]; ok {
			ch <- res
			delete(s.waiters, e.index)
		}
	}
}

// applyLocked deterministically mutates state. Caller holds s.mu.
func (s *Store) applyLocked(index uint64, cmd Command) appliedResult {
	if prev, ok := s.dedup[cmd.ClientID]; ok && prev.reqSeq >= cmd.ReqSeq {
		return prev // idempotent replay
	}
	res := appliedResult{reqSeq: cmd.ReqSeq}
	switch cmd.Op {
	case OpPut:
		s.data[cmd.Key] = versioned{value: cmd.Value, version: index}
		res.ok, res.version = true, index
	case OpDelete:
		delete(s.data, cmd.Key)
		res.ok, res.version = true, index
	case OpCAS:
		cur, exists := s.data[cmd.Key]
		if (!exists && cmd.Expected == nil) ||
			(exists && bytesEqual(cur.value, cmd.Expected)) {
			s.data[cmd.Key] = versioned{value: cmd.Value, version: index}
			res.ok, res.version = true, index
		}
	}
	s.dedup[cmd.ClientID] = res
	return res
}
```

The concurrency structure of this snippet is worth dissecting because it embodies the project's rules. There is exactly *one* apply goroutine (`Run` → `drainApply`), so applies are serial and gap-free without any special ordering logic — the simplest possible way to guarantee the Apply-Order invariant. All shared state (`log`, `commitIndex`, `lastApplied`, `data`, `dedup`, `waiters`) is guarded by a single mutex `s.mu`, and every access holds it, so the race detector stays clean. The `applyCh` is a *buffered channel of size one* used as a coalescing signal ("there is work to do") rather than a queue, which avoids unbounded buffering. Every blocking wait — for replication and for the apply notification — is bounded by `ctx`, so no goroutine can block forever and the client's deadline is always honored. And idempotency appears in *two* places (a fast-path check in `Propose` and the authoritative check in `applyLocked`), because the fast path is only an optimization; the apply-time check is the one that actually guarantees correctness under replay after crash.

---

## 7b. Worked example (trace, step by step)

Nothing solidifies understanding like tracing a real operation through concrete state, message by message, watching every pointer move. Below we trace a `Put("x", "1")` from client C through a three-node cluster (leader L in term 7, followers F1 and F2) that is currently committed up to index 5. We annotate every node's `log`, `commitIndex` (ci), and `lastApplied` (la) at each step. Follow slowly; the goal is to *feel* the ordering constraints rather than merely read them.

**Initial state (t0).** All three nodes agree on the log through index 5, and all have applied it.

```
 L : log[..5]  ci=5  la=5   (leader, term 7)   x is absent from the state machine
 F1: log[..5]  ci=5  la=5
 F2: log[..5]  ci=5  la=5
```

**Step 1 — client sends Put (t1).** C sends `Put(x=1, clientID=C, reqSeq=1)` to L. L is the leader, so it accepts the request. Before doing anything else, L checks its dedup table for `(C, 1)`; it is not present, so this is a fresh command, not a retry. L constructs `Command{Op:Put, Key:"x", Value:"1", ClientID:C, ReqSeq:1}`. Crucially, L does **not** yet touch its key-value map — applying now would violate commit-then-apply.

**Step 2 — leader appends and fsyncs (t2).** L appends the command as `entry{index:6, term:7}` to its log and `fsync`s its WAL so the entry is durable on L's disk before L asks anyone else to store it. L now has `log[..6]` but `ci=5` still (index 6 is not yet committed — it is on only one node). L registers a waiter channel for index 6 and begins replication.

```
 L : log[..6]  ci=5  la=5   (entry 6 durable on L only; NOT committed)
 F1: log[..5]  ci=5  la=5
 F2: log[..5]  ci=5  la=5
```

**Step 3 — leader sends AppendEntries (t3).** L sends `AppendEntries{term:7, prevLogIndex:5, prevLogTerm:7, entries:[entry6], leaderCommit:5}` to both F1 and F2 in parallel, each call carrying a `context` deadline. The `prevLogIndex/prevLogTerm` fields let each follower verify (Log Matching) that its log agrees with L's through index 5 before appending index 6.

**Step 4 — F1 accepts, fsyncs, acks (t4).** F1 checks: its log has index 5 at term 7, matching `prevLogTerm`. Good. F1 appends entry 6, `fsync`s its WAL, and replies `ackAppend{term:7, success:true, matchIndex:6}`. F2 is momentarily slow (a GC pause) and has not yet replied — but that will not matter.

```
 L : log[..6]  ci=5  la=5    matchIndex{F1:6, F2:5}
 F1: log[..6]  ci=5  la=5    (entry 6 durable on F1)
 F2: log[..5]  ci=5  la=5    (still processing / paused)
```

**Step 5 — the commit point (t5).** L receives F1's ack and updates `matchIndex[F1]=6`. Now L runs `advanceCommitIndex`: the match indices are `{L:6, F1:6, F2:5}`; sorted descending that is `[6, 6, 5]`, and the majority-th (median) value is `6`. Since `6 > ci(5)` and `entry6.term == currentTerm(7)`, L advances `ci=6`. **This is the commit point** — the instant a majority (L + F1, two of three) has durably stored entry 6. The write is now irrevocable: any future leader is guaranteed to have entry 6, by quorum intersection.

```
 L : log[..6]  ci=6  la=5    *** entry 6 COMMITTED (majority L+F1) ***
 F1: log[..6]  ci=5  la=5
 F2: log[..5]  ci=5  la=5
```

**Step 6 — leader applies (t6).** L's apply loop notices `la(5) < ci(6)`, so it applies entry 6: it checks dedup (`(C,1)` still absent → apply), sets `data["x"] = {value:"1", version:6}`, records `dedup[C] = {reqSeq:1, ok:true, version:6}`, and advances `la=6`. The apply loop then notifies the waiter channel for index 6 with the result `{ok:true, version:6}`.

```
 L : log[..6]  ci=6  la=6    data: x="1"@6   dedup: C->seq1,v6
 F1: log[..6]  ci=5  la=5
 F2: log[..5]  ci=5  la=5
```

**Step 7 — leader acks the client (t7).** The `Put` handler, unblocked by the waiter notification, verifies the applied entry's term matches the term at which it proposed (7 == 7, good — no leadership change stole the index), sees `ok:true`, and returns `(version=6, nil)` to client C. From C's perspective, the write is now complete, durable, and linearizable.

**Step 8 — followers learn the commit (t8).** On L's next heartbeat, it sends `AppendEntries{..., leaderCommit:6}` to F1 and F2. F1 (which already has entry 6) sets `ci=6`, applies entry 6, and reaches `la=6`. F2, which had paused, now receives entry 6 *and* `leaderCommit:6` together: it appends entry 6, `fsync`s, sets `ci=6` (capped at its own last index, which is now 6), applies, and reaches `la=6`. All three nodes have converged.

```
 L : log[..6]  ci=6  la=6    x="1"@6
 F1: log[..6]  ci=6  la=6    x="1"@6
 F2: log[..6]  ci=6  la=6    x="1"@6   (converged)
```

**Step 9 — the retry that changes nothing (t9).** Suppose C never received the ack in step 7 (the response packet was dropped) and retries `Put(x=1, clientID=C, reqSeq=1)`. L receives it, checks dedup, finds `dedup[C] = {reqSeq:1, version:6}` with `reqSeq >= 1`, and immediately returns `(version=6, nil)` **without appending a second entry**. The retry is a safe no-op that returns the original result — idempotency in action. Had L instead appended a second entry, `x` would have been written twice (harmless for a blind Put, but corrupting for a counter increment or any non-idempotent operation), which is exactly the anomaly the dedup table prevents.

**Step 10 — a leadership change mid-flight (a harder variant).** To cement the safety argument, consider a nastier timeline branching off after step 5. Suppose L commits entry 6 (step 5) and acks the client (step 7), but then L is partitioned away *before* its heartbeat reaches F1 and F2 with the commit (before step 8). F1 still has entry 6 in its log (from step 4) but has not learned it is committed; F2 never received it. Now an election occurs on the {F1, F2} side. Who can win? Raft's voting rule says a node grants its vote only to a candidate whose log is *at least as up-to-date* as its own (compared by last-entry term, then index). F1's last entry is index 6, term 7; F2's is index 5, term 7. So F1's log is more up-to-date than F2's. F2 will vote for F1 (F1's log dominates), but F1 will *not* vote for F2 (F2's log is behind). Therefore only F1 can gather a majority and become leader — and F1 *has entry 6*. The committed write survives the leadership change, exactly as Leader Completeness promises. Had we tried to elect F2, it could not get F1's vote, so it could never win with entry 6 committed elsewhere. This branch is the whole safety argument made concrete: the committed entry lived on a majority (L + F1), that majority overlaps any election majority, and the overlapping node's up-to-date log forces the new leader to carry the committed entry forward.

This nine-step trace (plus its tenth-step variant) exhibits, in miniature, every discipline the design rests on: dedup-checked-before-append (idempotency), append-and-fsync-before-replicate (durability), majority-and-current-term-before-commit (safety), commit-before-apply (correctness), term-check-before-ack (stale-leader defense), and apply-then-notify (visibility before acknowledgement). If you can reproduce this trace on paper, you understand the write path. As an exercise, re-run it with F1 *also* failing right after step 5 but before step 8, and convince yourself that entry 6 is still safe because L + (recovered F1 or F2 catching up) will always reconstruct a majority containing entry 6.

## 7c. Real-world case studies

Abstract designs come alive when you see how real, battle-tested systems instantiate them. Each system below makes the forks of §1.3 differently, and studying the *differences* is as instructive as studying any single system, because it reveals which choices are essential and which are matters of taste or context.

A useful lens for reading these case studies is to look for *convergence* and *divergence*. Where independent systems, designed by different teams in different decades for different purposes, all made the *same* choice, that choice is almost certainly essential — a hard requirement of the problem rather than a preference. All five systems below (even Redis, in its stronger modes) use single-leader replication with a totally-ordered log for their consistent data; that convergence is strong evidence that single-leader-plus-log is the natural solution for linearizable replication. Conversely, where the systems *diverge* — in their read-freshness defaults, their durability postures, their data models, their sharding strategies — those are the genuine design *choices*, the dials that a designer sets according to context. Training yourself to see which is which, across many systems, is how you develop the judgment to make these choices well in your own designs.

### etcd (and the generic etcd/raft library)

**etcd** is the canonical modern Raft-based key-value store, and it is the memory of every Kubernetes cluster. Its design is almost exactly the CP/single-leader/linearizable synthesis this file describes, which is no coincidence — etcd's authors were among those who popularized the clean separation of a *generic Raft library* (the `go.etcd.io/etcd/raft` package) from the *application state machine* (etcd's MVCC key-value store built on BoltDB/bbolt). This separation is the single most influential architectural idea in the modern Raft ecosystem: the Raft library is a pure state machine that takes in messages and ticks and emits a `Ready` struct describing what the application must do (persist these entries, send these messages, apply these committed entries), while remaining completely ignorant of what the entries *mean*. Applications drive it in a loop, which makes the library testable in isolation and reusable across wildly different state machines.

etcd serves linearizable reads via ReadIndex by default and offers a `serializable` read option for cheaper, possibly-stale reads — exactly the read-strategy menu of §4.3. It persists the Raft WAL and periodically snapshots the state machine, compacting the log, as in §5.10. It exposes a rich `Txn` primitive (compare-and-then-do, bundling multiple comparisons and mutations atomically) that generalizes CAS to multi-key mini-transactions, and a `Lease` mechanism with TTLs that underpins its `Lock` and leader-election recipes. Critically, etcd assigns every key a global monotonically-increasing *revision* (essentially the log index), which serves as both a version for CAS and a cursor for its `Watch` streams — precisely the "version = log index" idea from §5.2. etcd's well-known operational sensitivity to disk `fsync` latency is a direct, visible consequence of its `fsync`-before-ack durability posture: because it will not acknowledge a write until it is durable, slow disks directly slow the control plane, which is why etcd deployment guides obsess over SSDs and disk latency.

### HashiCorp Consul

**Consul** is a service-discovery, configuration, and coordination system that, like etcd, uses Raft (via HashiCorp's own well-regarded `hashicorp/raft` Go library) for its strongly-consistent key-value store and catalog. Consul is instructive because it *layers multiple consistency levels* on top of the same Raft core and exposes them explicitly to clients, embodying the "menu of guarantees" idea of §4.5. A Consul read can be `default` (leader read via lease, fast, linearizable-if-clocks-behave), `consistent` (ReadIndex-style, pays a round trip to guarantee linearizability without the clock assumption), or `stale` (any follower answers, scalable, bounded staleness). This trio maps almost one-to-one onto §4.3's lease/ReadIndex/follower-read strategies, and Consul's documentation is unusually candid about the trade-offs, making it a great real-world reference for how to *communicate* consistency choices to users.

Consul also illustrates the pattern of a *small Raft-replicated core serving as the trust anchor for a larger, more available system*. The Raft group holds the authoritative catalog and KV data, but Consul agents run on every node and cache/gossip health information via a separate SWIM-based gossip protocol (Serf), which is AP and highly available. This hybrid — CP for the authoritative data, AP gossip for scalable failure detection and membership dissemination — is a common and pragmatic architecture: use consensus only for the state that truly needs it, and use cheaper eventually-consistent mechanisms for everything else. Consul's fencing and session mechanisms (sessions tied to health checks and TTLs, with locks acquired via CAS on session-held keys) show the fencing-token and lease-liveness ideas of §2.4 and §3.2 in a production API.

### Apache ZooKeeper

**ZooKeeper** predates etcd and Consul and is the grandparent of the coordination-service genre; a vast amount of the big-data ecosystem (Kafka historically, HBase, Hadoop, Solr, and many more) has leaned on it. ZooKeeper uses **Zab** (ZooKeeper Atomic Broadcast) rather than Raft — a protocol very similar in spirit (a single leader totally-orders a log of state changes and replicates to a majority) but with its own history and terminology (epochs, the "primary order" guarantee). Studying ZooKeeper is valuable because it shows the *same fundamental design* (single-leader, majority-quorum, replicated log, deterministic state machine) reached by an independent lineage, which is strong evidence that the design is not an accident of Raft but a deep, convergent solution to the problem.

ZooKeeper's data model is a hierarchical namespace of *znodes* (like a filesystem), which is a richer surface than a flat key-value map but rests on the same replicated-log core. Its consistency model has an important and frequently-misunderstood nuance: ZooKeeper writes are linearizable, but *reads are served locally by any server and are only sequentially consistent by default* — a client may read stale data unless it issues a `sync` operation first (which forces the connected server to catch up to the leader before the read). This is exactly the stale-follower-read hazard of §3.3, exposed as a deliberate performance choice, with `sync` as the opt-in linearizability escape hatch. ZooKeeper's *watches* (one-shot notifications of znode changes) and *ephemeral znodes* (auto-deleted when the creating session ends) are the primitives on which leader election, locks, and membership are built — and the ephemeral-node-plus-sequential-number recipe for locks is the canonical, fencing-aware distributed-lock pattern that Kleppmann's fencing-token discussion refers to.

### TiKV

**TiKV** is the distributed transactional key-value store underneath TiDB, and it demonstrates how the single-group design of this file scales to a large dataset via **sharding into many Raft groups**. TiKV partitions the keyspace into *Regions* (contiguous key ranges), and *each Region is its own independent Raft group* with its own leader and its own replicas spread across the cluster. This "multi-Raft" architecture is the standard answer to the single-leader throughput bottleneck of §4.2: instead of one leader sequencing all writes, you have thousands of leaders, each sequencing writes for a slice of the keyspace, so aggregate throughput scales with the number of Regions and the cluster spreads leadership load across all nodes. A placement driver (PD) component tracks where Regions live and orchestrates rebalancing and splitting/merging as data grows — the operational machinery that makes sharded consensus practical.

TiKV is also a superb case study in the *learner/follower-read* and *lease-read* optimizations. It uses Raft learners (non-voting replicas that catch up before promotion) exactly as described in §5.9 to add replicas without availability dips, and it implements lease-based and follower reads to serve read-heavy workloads without funneling everything through Region leaders. Because TiKV supports distributed *transactions* (via a Percolator-style two-phase commit layered over the per-Region linearizable KV operations), it also shows how the per-key linearizability of the core store composes upward into cross-key, cross-Region serializable transactions — the "gateway to transactions" theme of §2.4 realized at scale. Studying TiKV answers the natural question "but how does this scale beyond one small group?" — the answer is *many* small groups, coordinated by a control plane.

### Redis (and the contrast it provides)

**Redis** is included deliberately as a *contrast*, because its default replication makes very different choices and understanding those differences sharpens your judgment. Classic Redis replication is *asynchronous* single-leader: the primary acknowledges a write to the client *immediately*, before the write has reached any replica, and replicates in the background. This is blazingly fast and gives excellent latency, but it means an acknowledged write can be *lost* if the primary crashes before the write propagates — a conscious durability-versus-latency trade toward the "ack on leader memory" end of §4.4's spectrum. Redis Sentinel adds automatic failover, but the asynchronous replication means failover can lose recently-acknowledged writes, and Redis's own documentation and Kleppmann's critique both warn that Redis-based distributed locks (Redlock) are *not* safe for correctness-critical fencing without additional care, precisely because the underlying replication is not linearizable.

It is worth adding that Redis has, over time, added options that move it *toward* stronger guarantees when needed — the `WAIT` command lets a client block until a write has propagated to a given number of replicas, `appendonly` (AOF) persistence with `appendfsync always` provides real durability at a latency cost, and Redis Cluster adds sharding. These options let Redis span a wider slice of the trade-off spectrum. But the important pedagogical point is that these are *opt-in* and come with the same costs as everywhere else: `WAIT` adds latency, `appendfsync always` adds a `fsync` per write, and even with them Redis's replication is not a linearizable consensus protocol, so it should still not be trusted for correctness-critical fencing without external safeguards. The existence of these knobs reinforces the file's central theme rather than contradicting it: every system exposes a position on the consistency/durability/latency trade-off surface, and the mature engineer reads the knobs, understands what each costs, and dials in exactly the guarantee the data requires — no stronger, no weaker.

The lesson of the Redis contrast is not that Redis is "wrong" — for its primary use cases (caching, rate limiting, ephemeral state, high-throughput low-criticality data) its choices are excellent, and it is one of the most successful data systems ever built. The lesson is that *the right consistency/durability posture depends entirely on what the data is for*. Redis optimizes latency and throughput for data that can tolerate rare loss; etcd/Consul/ZooKeeper/TiKV optimize consistency and durability for data that cannot. Using Redis for Kubernetes cluster state would be reckless; using etcd for a hot cache of rendered web pages would be needlessly slow and would waste etcd's expensive consistency on data that does not need it. The mature engineer's skill — the one this whole file is building — is to look at a piece of data, identify its true consistency and durability requirements, and match it to a system whose trade-offs fit. Redis in the lineup is a permanent reminder that "strongest consistency" is not "best"; *appropriate* consistency is best.

---

## 8. Common pitfalls & gotchas

The gap between a design that looks correct on a whiteboard and one that survives production is filled with subtle, specific mistakes. Each pitfall below has caused real outages and data loss in real systems; each is easy to make and hard to detect, because the buggy code usually works in normal operation and fails only under specific timing or failure conditions. Learn to smell these before they bite you.

A recurring meta-pattern connects almost all of these pitfalls: each one is a case of *trusting something that cannot be trusted*. Trusting that a `write()` reached the disk (§8.7). Trusting that "I am the leader" is a fact knowable without communication (§8.1). Trusting that a lock alone protects a resource (§8.2). Trusting that a clock is accurate enough (§8.8). Trusting that a message will return (§8.9). Trusting that the log can grow forever (§8.3). Trusting that `apply` is deterministic when it secretly reads a clock (§8.10). The corrective discipline, in every case, is the same: identify what your correctness argument is trusting, ask whether that trust is *justified* under adversarial timing and failures, and if it is not, replace the trust with a mechanism that *establishes* the fact (a `fsync`, a heartbeat, a fencing token, a bounded lease, a deadline, a compaction, a captured timestamp). Reading the pitfalls through this lens — "what is being trusted, and is that trust earned?" — turns a list of specific gotchas into a single transferable habit of mind.

### 8.1 Stale leader reads (the deposed leader that doesn't know it)

The most seductive pitfall is serving a read directly from a node that *believes* it is the leader without confirming that belief. As §1.9 explained, leadership is not knowable locally — a leader can be deposed by a partition, with a new leader elected and new writes committed, all without the old leader learning of it until its next failed heartbeat. A read served by the deposed leader returns stale data, silently violating linearizability. The bug is insidious because the code path looks obviously correct ("I'm the leader, I have the data, I return it") and works perfectly in the common case where the leader really is still leading. The fix is to *never* serve a linearizable read without a freshness proof: ReadIndex (heartbeat confirmation) or a valid lease. The related sub-pitfall is the *stale-leader write*: an old leader can even append entries, but those entries will never commit (the new leader's higher term causes them to be rejected or overwritten), which is why the §7 code and §5.3 check the *term* of the applied entry before acking — an entry that was overwritten by a new leader must not be reported as a successful write.

### 8.2 Forgetting fencing tokens / epochs

A quorum-based store correctly prevents two *simultaneous* leaders, but that is not the same as preventing a *stale actor* from causing damage to *external* resources. The classic scenario: a leader acquires a lock (or a lease on some external system), then suffers a long stop-the-world GC pause or a VM live-migration freeze that exceeds its lease. During the freeze, its lease expires, a new leader is elected, and the new leader proceeds. Then the frozen old leader thaws — *still believing it holds the lock* — and issues a write to the shared external resource (a storage volume, a database, a message broker). If that resource accepts the write, you have two-writers corruption despite the store never having had two live leaders. The defense is a **fencing token**: every operation against the fenced resource carries the leader's monotonically-increasing epoch/term, and the resource rejects any token lower than the highest it has seen. The thawed old leader's token is now stale, so its late write is rejected. Forgetting the fencing token — relying on the lock alone — is one of the most common and most dangerous distributed-systems mistakes, precisely because it works in every test that does not inject a long pause. This is the heart of Kleppmann's famous critique of naive distributed locks.

### 8.3 Unbounded log growth (forgetting to compact)

A Raft log is append-only, so without compaction it grows without bound, and two bad things happen: the disk fills up (an outage), and restart-recovery time grows linearly with the log (a node that must replay ten million entries takes minutes to rejoin, extending the window of reduced fault tolerance). The fix is snapshotting and log truncation (§5.10), triggered by a size or count threshold. But the compaction itself has gotchas: you must not truncate a log prefix that a *slow follower still needs* without being prepared to send that follower a snapshot instead (InstallSnapshot); you must persist the snapshot durably *before* truncating (or a crash loses everything); and you must not let snapshotting block the apply loop for so long that the node appears dead and triggers an election (large state machines should snapshot asynchronously, from a copy-on-write or forked view of the state). A subtle related gotcha is *tombstone accumulation*: deletes leave tombstones that must be retained until every replica has observed them but garbage-collected thereafter, and getting the GC-safety condition wrong either leaks tombstones forever or resurrects deleted keys on a lagging replica.

### 8.4 Applying entries before they are committed

A tempting "optimization" is to apply a log entry to the state machine as soon as it is appended locally, before it is committed on a majority, to shave latency. This is catastrophically wrong. An uncommitted entry can be *overwritten* during a leader change (a new leader with a different log for that index wins), and if you have already applied it, your state machine now reflects a mutation that "never happened" and cannot be undone — irrecoverable divergence from the other replicas. The temptation to apply early is strong precisely because, in the *common* case, uncommitted entries do eventually commit unchanged, so the early apply "usually works" — which is exactly what makes it a dangerous bug rather than an obviously-wrong one. It fails only during a contested leadership change, which is rare in normal operation but *guaranteed* to happen eventually (that is why you have a consensus protocol at all). A bug that manifests only during leadership changes will pass every test that does not deliberately induce a contested election at the wrong moment, and will then corrupt data in production during exactly the kind of failure the system was supposed to handle gracefully. This is a recurring shape among the deadliest distributed bugs: they hide in the failure-handling paths, which are the least-exercised and most-important paths in the system. The discipline of *never* applying before commit, enforced structurally by the apply loop rather than trusted to careful coding, is how you keep this latent bug out entirely.

The commit-then-apply ordering (`apply only entries ≤ commitIndex`) is not a suggestion; it is the invariant that makes State Machine Safety hold. The §5.5 apply loop enforces it structurally by advancing `lastApplied` only up to `commitIndex`. Any code that mutates the state machine outside this loop, or that advances `lastApplied` past `commitIndex`, is a bug waiting to corrupt data on the next contested election.

### 8.5 Non-idempotent apply on replay

After a crash, a node replays its WAL to reconstruct state, and under at-least-once client delivery, the log may legitimately contain a retried command that was *also* applied before the crash was acknowledged — or a client may retry after recovery. If `apply` is not idempotent, replay or retry re-applies the operation, double-counting an increment, re-charging a payment, or re-running a side effect. The fix is the per-client dedup table (§5.1–§5.2), which must itself be part of the replicated/snapshotted state so every replica dedups identically and the memory survives restarts. The classic mistake is to keep dedup state only in the leader's memory: on failover, the new leader has no memory of which requests were already applied, and retried commands get re-applied. Idempotency is not an add-on; for any operation with a cumulative or side-effecting nature it is a correctness requirement, and it must live in the durable, replicated state machine.

### 8.6 Membership-change split-brain

Changing cluster membership incorrectly can momentarily create two disjoint majorities and thus split-brain — the very thing quorum consensus exists to prevent. The classic bug is a "big bang" reconfiguration that switches directly from an old configuration to a new one without a transitional overlap: for a window, the old-config majority and the new-config majority can be disjoint, and each can independently make decisions, producing divergence. The safe approaches are single-server changes (add/remove one node at a time, so old and new majorities always overlap) or joint consensus (a transitional configuration requiring both old and new majorities to agree). A related gotcha is adding a far-behind node directly as a *voter*: it counts toward quorum but cannot yet vote for recent entries, stalling commits — hence the learner phase (§5.9). Membership changes must flow through the log like any other entry so they are totally ordered with normal operations; an out-of-band reconfiguration bypasses Raft's safety and is a frequent source of split-brain.

### 8.7 Omitting fsync (the durability that isn't)

The most heartbreaking pitfall, because it is invisible until a real crash, is failing to actually make writes durable. A `write()` syscall returns after copying data to the OS page cache, *not* after it reaches stable storage; only `fsync()` (on a disk that honors it, with write caching configured safely) guarantees survival across power loss. Systems that append to the WAL with `write()` but forget `fsync()`, or that `fsync` the data file but not its parent directory (so the file's directory entry is lost), or that acknowledge the write to Raft *before* the `fsync` returns, all appear to work flawlessly in normal operation and lose acknowledged data only in a real crash — the worst failure mode, because it destroys the store's most fundamental promise at the worst possible time. Compounding this, some virtualized or networked storage layers *lie* about `fsync` completion for performance, so durability must be validated end to end (e.g., with power-cut testing or tools like `diskchecker`). The rule is absolute: for any acknowledged write, the data must be `fsync`'d to a majority's stable storage *before* the acknowledgement, and the durable Raft metadata (`currentTerm`, `votedFor`) must be `fsync`'d before responding to the RPCs that depend on it — persist `votedFor` before granting a vote, or a crashed-and-restarted node may vote twice in a term and break Election Safety.

### 8.8 Clock-dependence in lease reads and leases that outlive their assumption

A pitfall specific to the latency optimizations of §5.7 is over-trusting clocks. A lease read is safe only if no clock in the cluster drifts by more than the assumed maximum skew during the lease window; if a leader's clock runs slow, it can believe its lease is still valid after a new leader has already been elected and committed writes, and it will then serve a stale read that silently violates linearizability. The gotcha is that this failure is *timing-dependent and rare*, so it passes every normal test and manifests only during real clock anomalies — a VM whose clock jumps after live migration, an NTP misconfiguration, a leap-second bug, or a virtualized clock that stalls under host contention. The defenses are layered: keep leases short relative to election timeouts, subtract a generous max-skew margin, monitor actual clock skew across the fleet and alert when it approaches the assumed bound, and *always* provide the ReadIndex fallback so that when a lease cannot be safely proven valid, the system degrades to the slower-but-safe path rather than to an incorrect one. The meta-lesson is the project convention made concrete: treat clock skew as a first-class failure mode, bound it explicitly wherever correctness relies on it, and never let a correctness argument rest on unbounded clock accuracy.

### 8.9 Blocking on RPCs without a context deadline

A quieter but pervasive pitfall is issuing a network call — an `AppendEntries`, a `RequestVote`, a snapshot transfer, a read forwarded to the leader — without a `context` deadline. In a healthy network such a call returns quickly, so the omission is invisible in testing. But networks are not always healthy: a peer can become unreachable in a way that neither succeeds nor fails cleanly (a black-hole route, an overloaded peer that accepts the connection but never replies). A call without a deadline can then block *forever*, and if that call holds a lock or occupies a goroutine from a bounded pool, the block can cascade into a stall of the whole node — a liveness failure that looks, from the outside, like a crash but leaves no crash log. The rule from the project conventions is absolute: every blocking or RPC call takes a `context.Context` with a deadline or is cancellable, so that a hung peer degrades into a bounded, retryable error instead of an unbounded hang. Paired with this, retries must use exponential backoff with jitter (so a recovering peer is not immediately swamped by a synchronized retry storm) and must be idempotent (so a retry after a timeout — where the original may actually have succeeded — is safe). Together these turn the inevitable partial network failures into recoverable, bounded events rather than silent stalls.

### 8.10 Nondeterminism in the state machine

A final, subtle pitfall: any nondeterminism in the `apply` function causes replicas to diverge, because they compute different results from the same command. Reading the wall clock, generating a random number, iterating a Go map and letting the (randomized) iteration order affect the result, depending on floating-point rounding that differs across CPUs, or calling an external service during apply — all of these produce divergence that manifests only in a multi-node cluster under specific conditions, making it maddening to reproduce. The discipline is strict: `apply` must be a pure deterministic function of `(state, command)`, and any nondeterministic input must be *captured into the command at proposal time* (the leader reads the clock once, puts the timestamp in the command, and every replica applies that same captured timestamp). This is why the §5.2 code assigns `version: index` (the deterministic log index) rather than a local timestamp, and why generating IDs or timestamps inside `apply` is forbidden.

---

## 9. Best practices & when to use vs. not

Design knowledge is only useful if it translates into good decisions. This section is a decision guide: when to reach for a linearizable replicated store, when *not* to, how to size it, and how to reason about its capacity with back-of-envelope arithmetic.

### 9.1 When to use a CP linearizable store

There is a sharper heuristic that captures most of these cases in one phrase: *use a linearizable CP store for the data that other systems' correctness depends on.* Configuration that determines which code runs, membership that determines who is in the cluster, locks that determine who may act, leader records that determine who is in charge — these are all "meta" data whose corruption cascades into the correctness of everything downstream. Such data is almost always small (there is not much of it), almost always read far more than written (the config changes rarely but is consulted constantly), and absolutely cannot tolerate the anomalies of §3. That profile is the sweet spot for consensus, and it is no accident that the canonical consensus stores are all marketed as *coordination* services rather than general databases: coordination data is precisely the "correctness-critical, small, read-mostly" data that consensus serves best. If you can articulate why a given piece of data is or is not "data that other systems' correctness depends on," you have most of the decision already made.

Reach for a CP, linearizable, Raft-based store when the data is **critical, small, and read-mostly-with-occasional-critical-writes**, and when correctness under partition matters more than availability under partition. The archetypal fit is *coordination and metadata*: cluster configuration, service discovery, leader election, distributed locks (with fencing tokens), feature flags, membership lists, and the "control plane" state of larger systems. These share a profile — the data is precious (losing it or getting it wrong is catastrophic), the volume is modest (kilobytes to gigabytes, not petabytes), and the write rate is moderate (thousands per second per group, not millions). For this profile, the latency cost of consensus (a round trip plus `fsync`) is entirely acceptable, and the correctness guarantee is worth everything. This is why etcd, Consul, and ZooKeeper occupy exactly this niche.

### 9.2 When NOT to use it

Do *not* use a single linearizable Raft group for **high-volume, latency-critical, or conflict-tolerant** data. If you are storing petabytes, one Raft group cannot hold it — you need sharding (many groups) or an AP store. If your write rate exceeds what one leader can sequence and `fsync` (tens of thousands per second, depending on hardware), one group will bottleneck — shard it, or reconsider whether you need linearizability at all. If your data can tolerate eventual consistency (caches, telemetry, view counts, session data, activity feeds), a linearizable store wastes expensive consistency and needlessly sacrifices availability and latency — an AP store (Cassandra, Dynamo-style) or even a simple cache (Redis) is a better fit. And if you need cross-region low-latency writes with local availability during a partition, a single Raft group spanning regions will suffer WAN-latency writes and unavailability of the minority region — consider multi-leader or region-local groups. The meta-rule: *match the consistency and durability posture to the data's true requirements*, and resist the temptation to use the strongest guarantee "just to be safe," because strong guarantees have real, ongoing costs in latency, throughput, and availability.

### 9.3 Sizing N, R, W, and the cluster

For a CP Raft store, the primary sizing knob is **N**, the number of replicas per group, and the guidance is crisp: use an *odd* number, almost always **3, 5, or 7**. N=3 tolerates 1 failure and needs 2 acks per write; N=5 tolerates 2 failures and needs 3 acks; N=7 tolerates 3 and needs 4. Even numbers are wasteful (N=4 tolerates only 1, like N=3, but needs more acks). The trade-off is stark: larger N gives more fault tolerance but *slower writes* (more nodes must `fsync` and reply before commit) and no read benefit on the leader path. Most production clusters use **N=5** as the sweet spot: it tolerates two simultaneous failures (enough to survive a node death during a maintenance window on another node), while still committing on 3 acks. Use N=3 for cost-sensitive or lower-criticality deployments, and N=7 only when you genuinely need to tolerate three simultaneous failures (rare). Spread replicas across failure domains (racks, availability zones) so that a single domain failure cannot take out a majority.

For an AP quorum store, the knobs are **N, R, W** per operation, governed by the overlap rules. `R + W > N` guarantees read-your-writes (the read set and write set overlap). `W > N/2` guarantees no two conflicting writes both succeed without overlap (write-write intersection). The common balanced choice is `N=3, R=2, W=2` (tolerates one failure for both reads and writes, with `R+W=4 > 3`). For read-heavy workloads, `R=1, W=3` makes reads fast and single-node-available while writes need all replicas (write availability drops). For write-heavy, `R=3, W=1` does the opposite. The art is choosing R and W per workload while keeping `R+W>N` if you need the overlap guarantee — and documenting loudly when you *don't* (e.g., `R=1, W=1` is fast but gives no consistency).

### 9.4 Back-of-envelope capacity planning (a worked calculation)

Let us make capacity concrete with a worked example, because intuition about consensus performance is often wildly off. Suppose we run a **5-node etcd-style cluster** on servers with NVMe SSDs whose `fsync` latency is about **1 ms** (a good SSD; spinning disks are 10 ms, cloud network disks can be worse). We want to estimate write throughput and latency.

*Write latency* is dominated by two serial costs: the leader's `fsync` and one network round trip to replicate to a majority (which itself includes the followers' `fsync`, done in parallel with each other). Roughly: `latency ≈ leader_fsync + network_RTT + follower_fsync`. With a 1 ms `fsync` and a 0.5 ms intra-datacenter RTT, a single write commits in roughly `1 + 0.5 + 1 ≈ 2.5 ms`. That is the *floor* for one write done in isolation. This immediately tells us that a naive client doing writes one at a time, waiting for each, tops out at about `1000 / 2.5 = 400 writes/second` — shockingly low! This is the number that surprises people: a "fast" consensus store does only hundreds of *serial* writes per second, because each write pays a `fsync` and a round trip.

*Throughput*, however, is much higher than that floor because of **batching and pipelining**. The leader does not `fsync` one entry at a time; it uses **group commit**, batching all entries proposed within a small window (say 1 ms) into a *single* `fsync` and a single `AppendEntries` round. If 100 clients each propose concurrently, the leader batches ~100 entries per `fsync`, so the per-`fsync` cost (still ~1 ms) is amortized across 100 writes: effective throughput becomes `100 entries / 1 ms = 100,000 writes/second` in the ideal batched case, bounded in practice by CPU, serialization cost, and network bandwidth. This is why real etcd clusters do tens of thousands of writes per second despite the multi-millisecond per-write latency floor — *concurrency plus group commit* is the reconciliation. The design lesson: to get throughput from a consensus store, you must issue writes *concurrently* (many in flight) so the server can batch them; a single-threaded client doing one synchronous write at a time will see only the sad ~400/s floor.

The batching insight generalizes into a principle worth stating on its own: *in a consensus store, latency and throughput are decoupled, and you optimize them with different techniques.* Latency per write is bounded below by the physics of one `fsync` plus one round trip and cannot be improved much beyond faster disks and closer replicas. Throughput, however, is bounded by how many writes you can *batch* per `fsync`/round trip, and it scales with concurrency until you saturate CPU, serialization, or bandwidth. This is why the two most important tuning levers point in different directions: to reduce latency, buy faster SSDs and colocate replicas; to increase throughput, increase client concurrency and enlarge the group-commit batch window (accepting a tiny latency increase to gather bigger batches). A team that conflates the two — trying to raise throughput by chasing lower latency, or expecting low latency from a system tuned for batch throughput — will be frustrated. Naming the decoupling explicitly, and knowing which lever moves which quantity, is the difference between principled tuning and guesswork.

It also follows that the *shape* of a benchmark matters enormously and is a frequent source of misleading numbers. A benchmark with a single client issuing synchronous writes measures the *latency floor* (~400 writes/second in our example) and will make the store look pathetically slow. A benchmark with hundreds of concurrent clients measures the *batched throughput* (tens of thousands per second) and shows the store's real capacity. Neither number is "wrong," but each answers a different question, and reporting one while implying the other is how vendors and blog posts mislead. When you benchmark your own deployment, always report the concurrency level alongside the numbers, sweep concurrency to find where throughput saturates and where latency starts climbing (the classic latency-versus-throughput knee), and match the benchmark's concurrency to your actual workload's concurrency — otherwise the numbers, however precise, will not predict production behavior.

*Storage sizing* follows from the data and log/snapshot policy. If each key-value pair averages 1 KB and you store 1 million keys, the state machine is ~1 GB. The WAL between snapshots holds the entries since the last snapshot; if you snapshot every 100,000 entries and each entry is ~1 KB, the WAL peaks at ~100 MB before compaction. Each of the 5 nodes holds a full copy (~1.1 GB), so the cluster's total storage is ~5.5 GB — consensus stores full copies on every replica (no erasure coding at this layer), which is why they are unsuitable for petabyte-scale data and why you shard when data grows. *Read capacity* on the leader path is bounded similarly to writes (ReadIndex needs a heartbeat round, though no `fsync`), but follower reads scale *linearly* with the number of nodes for stale-tolerant traffic — with 5 nodes, follower reads can serve roughly 5× the read throughput of a leader-only path, which is exactly why read-heavy systems lean on follower/stale reads. These envelopes are approximate, but the *shape* they reveal — low serial-write rate, high batched-write throughput, full-copy storage, scalable stale reads — is the correct mental model, and it should guide every capacity decision.

### 9.5 A decision flow for choosing a consistency posture

Because the "when to use what" decision is so consequential, it helps to have an explicit decision flow to walk through for any new piece of state. Begin with the most discriminating question: *what is the cost of a wrong or lost value?* If the answer is "catastrophic" — two processes acting on a stale lock, a scheduler double-launching a job, a control plane losing its record of what should be running — then you are in linearizable-CP territory, full stop; do not let latency or throughput arguments talk you out of correctness for data whose corruption is catastrophic. If the answer is "recoverable or tolerable" — a cache that can be recomputed, telemetry that can drop a few points, a feed that can lag — then you have the freedom to trade consistency for availability and latency, and an AP store or a cache is likely a better fit.

The second question is *how large and how hot is the data?* Small (kilobytes to a few gigabytes) and moderate write rate (up to low tens of thousands per second) fits comfortably in a single Raft group. Large or very hot data forces a decision: shard into many Raft groups (if you still need per-key linearizability, as TiKV and CockroachDB do) or move to an AP quorum store (if eventual consistency is acceptable). The third question is *what freshness do reads actually need?* If reads must always reflect the latest write, budget for ReadIndex or lease reads on the leader path. If reads can tolerate bounded staleness — which is true far more often than teams initially assume — then follower reads unlock read scalability and geographic locality at a fraction of the cost. The fourth question is *what is the geographic footprint?* A single group spanning continents will suffer WAN-latency writes and minority-region unavailability; if low-latency local writes matter more than global linearizability, region-local groups or a multi-leader design may be warranted. Walking these four questions in order — criticality, size/heat, freshness, geography — will steer almost any piece of state to an appropriate design, and, just as importantly, will produce a *documented rationale* you can defend and revisit as requirements change.

### 9.6 Operational best practices checklist

Beyond sizing, a set of operational disciplines separates a store that stays healthy from one that surprises you. The overriding principle behind all of these disciplines is *make the system observable enough that failures announce themselves before they become outages*. Distributed systems fail gradually and then suddenly: a disk slows before it dies, a follower lags before it falls out of quorum, clock skew grows before it invalidates a lease, the log grows before it fills the disk. Every one of these has a leading indicator that good instrumentation surfaces, and the difference between a smooth operation and a 3 a.m. page is usually whether someone was watching the leading indicator. Instrument the vital-signs pointers, the `fsync` latency, the election rate, the clock skew, and the log/snapshot sizes; alert on trends, not just on thresholds; and rehearse the failure responses (leader kill, partition, restore-from-snapshot) so that when the real thing happens, it is a practiced procedure rather than an improvised panic.

Always place replicas across independent failure domains so no single rack, zone, or power circuit holds a majority. Monitor the three vital pointers (`lastLogIndex`, `commitIndex`, `lastApplied`) and alert when they diverge abnormally, which is the earliest signal of replication or apply stalls. Monitor `fsync` latency directly, because it is the hidden governor of write performance and its degradation is a leading indicator of trouble. Use pre-vote (a Raft extension where a candidate checks it could win before incrementing its term) to prevent a partitioned-then-rejoined node from disrupting a healthy leader with a spurious election. Keep election timeouts comfortably larger than the heartbeat interval and larger than typical GC pauses to avoid needless elections. Configure and test snapshot/compaction so the log never grows unbounded, and *test restart-from-snapshot* regularly. Configure clients to retry with idempotent request IDs and exponential backoff with jitter, and to discover/redirect to the current leader on `ErrNotLeader`. Finally, test the failure paths — kill the leader, partition the cluster, cut power mid-`fsync` — because the happy path always works; it is the failure paths that reveal whether your design is actually correct.

---

## 10. Glossary

The following table defines the key terms used throughout this file. Distributed systems are notorious for overloaded and inconsistent terminology, so precise definitions matter; when reading other sources, be alert that some of these words are used differently elsewhere. A few pairs are especially prone to confusion and worth pre-emptively distinguishing: *commit* versus *apply* (commit is durability-on-a-majority in the consensus layer; apply is mutation of the state machine, which happens strictly after commit); *term* versus *index* (term is the leadership epoch, index is the position in the log — an entry is identified by both); *durable* versus *visible* (a write can be durable — on disk — before it is visible — applied and readable, or vice versa if a bug reverses the order); and *leader* versus *master/primary* (different systems use different words for the same role). Holding these distinctions crisply is a large part of reading distributed-systems literature without getting lost, because authors frequently use these words loosely and expect you to disambiguate from context.

| Term | Definition |
|---|---|
| **Replicated key-value store** | A distributed store mapping keys to values, keeping multiple coherent copies across machines for durability and availability. |
| **Replica** | One copy of the data, hosted on one node; the cluster holds N replicas per replication group. |
| **Leader** | The single node (in single-leader designs) that sequences all writes into a totally-ordered log for a given term. |
| **Follower** | A non-leader replica that accepts entries from the leader, votes in elections, and can serve stale reads. |
| **Learner** | A non-voting replica that receives log entries to catch up before being promoted to a voting member. |
| **Term** | A monotonically increasing epoch number in Raft; at most one leader per term. Doubles as a fencing token. |
| **Log** | The append-only, totally-ordered sequence of commands that consensus replicates; the source of truth for state. |
| **Log entry** | One record in the log, identified by (index, term), carrying a command. |
| **Index** | The position of an entry in the log; monotonic, gap-free; often reused as a value's version number. |
| **commitIndex** | The highest log index known to be durably replicated on a majority; entries ≤ it are irrevocable. |
| **lastApplied** | The highest log index that has been applied to the local state machine; always ≤ commitIndex. |
| **matchIndex** | Per-follower: the highest log index the leader knows is replicated on that follower. |
| **nextIndex** | Per-follower: the next log index the leader will try to send to that follower. |
| **Commit** | The event of an entry becoming durably stored on a majority; the point at which a write is irrevocable. |
| **Apply** | Feeding a committed command to the deterministic state machine to mutate its state. |
| **State machine** | The deterministic data structure (here, the KV map) that the log's commands drive; identical across replicas. |
| **Replicated state machine (RSM)** | The model: identical deterministic state machines fed the same ordered commands stay identical. |
| **Quorum** | A subset of replicas large enough to make a decision; here, a majority (> N/2). |
| **Quorum intersection** | The property that any two majorities share a node, preventing split-brain and lost committed data. |
| **Linearizability** | Strongest single-object consistency: operations appear atomic at a point between invocation and response, respecting real time. |
| **Sequential consistency** | A total order respecting each client's program order, but not necessarily real time across clients. |
| **Eventual consistency** | Replicas converge to the same value if writes stop; no freshness guarantee meanwhile. |
| **Bounded staleness** | Reads may lag the latest write by at most a documented bound (time or entries). |
| **CAP** | The theorem that under a network Partition you must choose between Consistency and Availability. |
| **PACELC** | Extension of CAP: under Partition choose A or C; Else (normally) choose Latency or Consistency. |
| **CP / AP** | Consistent-under-partition (sacrifices availability) / Available-under-partition (sacrifices consistency). |
| **Write-ahead log (WAL)** | An on-disk log written (and `fsync`'d) before acknowledging a write, ensuring durability across crashes. |
| **fsync** | The syscall that forces buffered data to stable storage; required before acking for true durability. |
| **Group commit** | Batching many entries into one `fsync`/replication round to amortize durability cost. |
| **Snapshot** | A compact point-in-time image of the state machine, used to compact the log and catch up slow replicas. |
| **Compaction / truncation** | Discarding log entries covered by a durable snapshot to bound log growth. |
| **InstallSnapshot** | The RPC by which a leader ships a full snapshot to a follower whose needed entries were already truncated. |
| **ReadIndex** | A technique for linearizable reads without a log write: confirm leadership via heartbeat, then read at commitIndex. |
| **Lease read** | A linearizable read that skips the heartbeat by relying on a time-bounded leadership lease (assumes bounded clock skew). |
| **Follower read** | A read served by a follower with bounded staleness, used to scale read throughput and locality. |
| **Compare-and-swap (CAS)** | Atomic conditional write: set new value only if current equals expected; prevents lost updates. |
| **Tombstone** | A marker recording that a key was deleted, retained until all replicas observe it, then garbage-collected. |
| **Fencing token** | A monotonically increasing number (e.g., term) attached to actions so stale actors' late actions are rejected. |
| **Split-brain** | Two partitions each acting as the whole system, producing divergent, conflicting histories. |
| **Idempotency** | The property that applying an operation more than once has the same effect as applying it once. |
| **Dedup table** | Per-client record of last-applied request, part of the state machine, ensuring idempotent apply under retry. |
| **Joint consensus** | Raft's two-phase reconfiguration through a transitional config requiring both old and new majorities. |
| **Pre-vote** | A Raft extension: a candidate checks it could win before incrementing its term, avoiding disruptive elections. |
| **Election Safety** | Raft invariant: at most one leader is elected per term. |
| **Log Matching** | Raft invariant: identical (index, term) implies identical log prefixes. |
| **State Machine Safety** | Raft invariant: no two servers apply different commands at the same index. |
| **FLP impossibility** | Result that no deterministic async consensus can guarantee termination with even one crash failure. |
| **Partial synchrony** | The timing model (bounded delays eventually) under which practical consensus achieves liveness. |

---

## 11. Further reading

One organizing suggestion before the list: read *in layers of increasing formality*, matching your current need. When you want intuition and breadth, start with Kleppmann's DDIA, which is deliberately accessible and connects everything to real systems. When you want to *build*, move to the Raft paper and the etcd source, which are engineering-oriented and implementable. When you want to understand *why* the guarantees are theoretically necessary or impossible, reach for the foundational papers (Lamport, Herlihy–Wing, FLP). And when you want to see how the theory survives contact with reality, read the Jepsen analyses, which are where beautiful designs meet ugly failures. Matching the source's formality to your immediate goal keeps you from bouncing off a dense proof when you needed intuition, or from being under-served by an intuition-building text when you needed rigor. The list below is roughly ordered from most-practical to most-theoretical for exactly this reason.

The literature on replicated stores is deep, but a focused core will take you most of the way. Read it in roughly the order below, and — this is the key to using such a list well — do not merely *read* these; *implement or trace* the ideas as you go. The Raft paper in particular is designed to be implementable, and the single best way to internalize this whole file is to build a small Raft and a KV state machine on top of it, then attack it with fault injection. A reading list absorbed passively yields recognition; a reading list worked through actively yields understanding, and only understanding survives contact with a production incident at 3 a.m.

- **Diego Ongaro & John Ousterhout, "In Search of an Understandable Consensus Algorithm (Raft)" (2014).** The foundational paper for the CP design in this file. Read it in full, including the safety argument (§5.4) and the membership-change and log-compaction sections (§6–§7). Ongaro's PhD dissertation expands every detail and is the definitive reference for a real implementation. Pay special attention to the current-term commit rule (Figure 8) — the subtle safety point from §5.4 of this file.
- **Martin Kleppmann, *Designing Data-Intensive Applications* (DDIA), especially Chapter 5 (Replication) and Chapter 9 (Consistency and Consensus).** The best single book for building intuition about everything in this file. Chapter 5 covers single-leader/multi-leader/leaderless replication and quorums; Chapter 9 covers linearizability, ordering, and consensus. Kleppmann's discussion of fencing tokens and the critique of naive distributed locks (also a famous blog post, "How to do distributed locking") is directly relevant to §8.2.
- **The etcd documentation and source code (`go.etcd.io/etcd`).** The `raft` package is a gold-standard implementation of the generic Raft library with the clean state-machine interface described in §7c; reading its README and the `raftexample` demo shows the library-plus-application pattern concretely. The operational docs on tuning, disk requirements, and maintenance illuminate the real-world consequences of the durability choices in §4.4.
- **Giuseppe DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store" (2007).** The foundational AP paper — the other side of the fork in §4.1. It introduces tunable `R`/`W`/`N` quorums, consistent hashing, vector clocks for conflict detection, hinted handoff, and read repair. Reading it clarifies exactly what you give up (and gain) by choosing availability over consistency.
- **James Corbett et al., "Spanner: Google's Globally-Distributed Database" (2012).** Shows how far the ideas here scale — sharded Paxos groups, plus the TrueTime API that bounds clock uncertainty to enable globally-consistent, externally-consistent transactions. It is the definitive example of *bounding clock skew explicitly* (§5.7's lease-read assumption taken to its rigorous extreme).
- **Leslie Lamport, "The Part-Time Parliament" (Paxos, 1998) and "Paxos Made Simple" (2001).** The intellectual ancestor of all consensus. Harder to implement than Raft, but reading "Paxos Made Simple" deepens your understanding of *why* consensus works at all.
- **Leslie Lamport, "Time, Clocks, and the Ordering of Events in a Distributed System" (1978).** The origin of logical clocks and the happens-before relation; essential background for reasoning about ordering, and for understanding why wall-clock time is dangerous for cross-node ordering.
- **Maurice Herlihy & Jeannette Wing, "Linearizability: A Correctness Condition for Concurrent Objects" (1990).** The original, rigorous definition of linearizability from §1.4. Dense but foundational.
- **The Jepsen analyses (jepsen.io).** Kyle Kingsbury's empirical testing of real distributed databases under partition and fault injection. Reading a few Jepsen reports (etcd, Consul, ZooKeeper) shows exactly how the pitfalls of §8 manifest in real systems and how they are found — indispensable for developing a testing mindset.

---

## 12. Test your understanding

Work these without looking back first; struggling to recall is what builds durable memory. Answers are provided for several so you can check yourself, but resist peeking until you have committed to an answer.

### Conceptual

1. Why must an entry be *committed* (replicated to a majority) before it is *applied* to the state machine, and what specifically goes wrong if you apply first?

<details><summary>Answer</summary>
An uncommitted entry can be overwritten during a leader change — a new leader with a different entry at that index may win the election, and Log Matching then forces the old, uncommitted entry to be replaced. If you applied it before commit, your state machine has executed a mutation that "never happened" in the agreed-upon history, and it cannot be undone, so your replica diverges from the others — a State Machine Safety violation. Applying only committed entries guarantees that once applied, an entry is permanent (any future leader has it, by quorum intersection and Leader Completeness), so no application is ever wrong.
</details>

2. Explain, using quorum intersection, why a five-node cluster cannot suffer split-brain during a partition.

<details><summary>Answer</summary>
Both leadership and commitment require a majority (3 of 5). Any two subsets of size 3 drawn from 5 nodes must share at least one node, because 3 + 3 = 6 > 5. Therefore two disjoint majorities cannot exist: at most one side of any partition can contain a majority, so at most one side can elect a leader and commit writes; the other side becomes unavailable. Additionally, a node votes at most once per term, so two candidates cannot both gather majorities in the same term. Hence no two leaders coexist and no divergent committed histories form.
</details>

3. What is the difference between linearizability and sequential consistency, and why does the difference matter for a user who saves a setting and immediately tells a colleague to check it?

<details><summary>Answer</summary>
Linearizability includes a *real-time* constraint: if operation A completes before operation B begins (in wall-clock time), A precedes B in the agreed order, even across different clients. Sequential consistency only requires *some* total order consistent with each client's own program order, with no cross-client real-time guarantee. For the save-then-tell-colleague scenario: linearizability guarantees the colleague's subsequent read sees the saved setting (the save completed in real time before the read began). Sequential consistency makes no such promise — the colleague might see the old value — so it does not match the intuitive "single machine" behavior users expect.
</details>

### Applied

4. Your team wants linearizable reads but is unhappy with the latency of a heartbeat round trip on every read. Two engineers propose (a) lease reads and (b) reading from any follower. Evaluate each proposal's correctness and cost.

<details><summary>Answer</summary>
(a) Lease reads *are* linearizable and eliminate the round trip, but only under a bounded-clock-skew assumption: the leader serves reads immediately while its lease (set shorter than the election timeout minus max skew) is valid. If clocks drift beyond the assumed bound, a deposed leader might serve a stale read. So (a) is correct *if and only if* clock skew is operationally bounded (NTP, monitoring), and it should fall back to ReadIndex when the lease is invalid. (b) Reading from any follower is *not* linearizable — followers lag the leader, so this returns possibly-stale data. It is only acceptable if the caller explicitly wants bounded-staleness/session consistency, not linearizability. So (a) is a valid latency optimization with a documented assumption; (b) changes the guarantee and must not be sold as linearizable.
</details>

5. A client's `Put` returns a timeout error. Can the client conclude the write did not happen? What should it do, and what store-side mechanism makes that safe?

<details><summary>Answer</summary>
No — a timeout means the operation did not *complete in time*, not that it did not happen; the write may have committed just after the deadline, or the ack may have been lost. The client should *retry* the same `Put` with the *same* client ID and request sequence number. This is safe because the store's dedup table (part of the replicated, snapshotted state machine) recognizes the retried `(clientID, reqSeq)` as already applied and returns the original result without re-applying — idempotency. Without that dedup mechanism, the retry could double-apply the operation (harmless for a blind overwrite, corrupting for a counter or any side-effecting op).
</details>

### Interview

6. Why are consensus clusters almost always sized to an odd number of nodes (3, 5, 7)? What does adding a node from 3 to 4 buy you?

<details><summary>Answer</summary>
Fault tolerance is ⌊(N−1)/2⌋: N=3 tolerates 1 failure, N=5 tolerates 2, N=7 tolerates 3. Even numbers waste a node: N=4 needs a majority of 3, so it still tolerates only 1 failure (same as N=3) while requiring an extra ack per write (worse latency) and an extra machine (more cost). So going from 3 to 4 buys *no* additional fault tolerance and *increases* write latency — strictly worse. Odd sizing maximizes fault tolerance per node and avoids paying for acks that give no safety benefit. N=5 is the common production choice: it survives two failures (enough to lose a node during maintenance on another) while committing on 3 acks.
</details>

7. Describe how you would build a correct distributed lock on top of this key-value store, and explain why the fencing token is essential.

<details><summary>Answer</summary>
Represent the lock as a key. To acquire: `CAS(lockKey, expected=<free/absent>, new=<holder-id + lease-expiry>)`; success means you hold it. Attach a *lease/TTL* so that if the holder crashes, the lock auto-expires and others can acquire it (liveness). The store returns a *version* (the log index of the acquiring write), which is the **fencing token**. Every operation the holder performs against the protected external resource must carry this token, and the resource must reject any token lower than the highest it has seen. The fencing token is essential because a holder can be paused (long GC, VM freeze) past its lease, during which a new holder legitimately acquires the lock with a *higher* token; when the old holder thaws and tries to act, its now-stale token is rejected by the resource, preventing two-writers corruption. Without fencing, quorum-correct locking still cannot protect an external resource from a paused-then-resumed old holder.
</details>

### Advanced / stretch

8. Raft's commit rule forbids a leader from directly committing an entry from a *previous* term merely because it is replicated on a majority; it must wait to commit an entry from its *current* term (which indirectly commits the earlier ones). Explain the failure scenario this rule prevents.

<details><summary>Answer</summary>
This is the Figure-8 scenario. Suppose leader L1 (term 2) replicates an entry E at index i to a minority, then crashes. L2 (term 3) is elected without E, appends its own entries but also crashes. L1 (or a node with E) is re-elected (term 4) and *finishes* replicating E to a majority. If L1 could commit E now merely because it is on a majority, E would be "committed." But then L1 crashes and L3 (term 5), which happened not to receive E, could be elected and overwrite index i with a different entry — *overwriting a committed entry*, a fatal State Machine Safety violation. The fix: a leader only directly commits entries from its *own* current term. Once a current-term entry above E commits (on a majority), Log Matching guarantees any future leader also has E (and everything below it), so E is now safe — committed *indirectly*. This subtlety is why the §5.4 code checks `term(majorityIdx) == currentTerm` before advancing commitIndex.
</details>

9. You observe that a healthy-looking cluster's `commitIndex` has stopped advancing even though the leader is up and accepting proposals (so `lastLogIndex` keeps rising). List the possible causes and how you would distinguish them.

<details><summary>Answer</summary>
`commitIndex` advances only when a majority has the entry, so a stalled `commitIndex` with a rising `lastLogIndex` means replication to a majority is not completing. Possible causes: (a) too many followers are down or unreachable, so no majority can ack — check follower liveness and `matchIndex` per follower; (b) followers are alive but rejecting `AppendEntries` due to a log-consistency mismatch (their logs diverged), so the leader is stuck backing up `nextIndex` — check for rejection responses and log-conflict metrics; (c) followers are alive but their `fsync` is pathologically slow (a failing disk), so acks trickle in below the majority threshold — check follower `fsync` latency; (d) a subtle one: the newest entries are from a *prior* term and the current-term commit rule forbids committing them until a current-term entry is committed — check whether the leader has proposed any entry in its own term. Distinguish by inspecting per-follower `matchIndex` (isolates which followers are behind), rejection/conflict counters (isolates log divergence), and `fsync` latency (isolates disk problems).
</details>

10. Why must the per-client deduplication table be part of the replicated state machine and included in snapshots, rather than kept in the leader's memory? Construct the failure that results from getting this wrong.

<details><summary>Answer</summary>
If the dedup table lived only in the leader's memory, then on leader failover (or leader crash-restart, or a follower being restored from a snapshot that omitted the table), the new authority would have *no memory of which client requests were already applied*. Failure construction: client C sends `Increment(clientID=C, reqSeq=5)`; leader L1 commits and applies it (counter goes 10→11), then crashes *before* the ack reaches C. C retries `reqSeq=5`. New leader L2 has no dedup memory of `(C,5)`, so it treats the retry as fresh, appends and applies it again (counter 11→12) — a double-applied increment, silent corruption. Because the dedup table is in the *replicated, snapshotted* state machine, L2 (and any snapshot-restored node) has `dedup[C]={reqSeq:5,...}` and recognizes the retry, returning the original result without re-applying. This is why idempotency memory must be durable replicated state, not leader-local (§5.1, §8.5).
</details>

Two further stretch questions to ponder without written answers: (11) How would you extend the single-key linearizable store to support atomic multi-key transactions, and what new failure modes does that introduce? (12) If you needed to serve reads in a region far from the leader with single-digit-millisecond latency while still bounding staleness to, say, 5 seconds, exactly what would you build, and how would you measure and enforce the staleness bound?

---

## 13. Hands-on exercises

A note on *how* to approach these exercises, because the approach matters as much as the code. Do not treat them as puzzles to solve once and abandon; treat each as a small laboratory for building intuition, and deliberately break your own working code to see what fails and how. After Exercise 2 works, remove the majority-commit check and watch a partition cause divergence. After Exercise 3 works, disable the term check on apply and construct the stale-leader acknowledgement bug. After Exercise 4 works, forget to include the dedup table in the snapshot and watch a retried command double-apply after catch-up. Each deliberate break, followed by observing the exact failure and then restoring the safeguard, teaches you *viscerally* why the safeguard exists — a far deeper lesson than reading that it exists. The engineers who reason best about these systems are the ones who have *felt* each anomaly happen in code they wrote, and these exercises are your chance to feel them in a safe sandbox rather than in a production incident.

Reading builds recognition; implementing builds understanding, and in distributed systems implementing-*and-attacking* builds the deep, hard-won intuition that lets you reason about failures. The exercises below climb from a warm-up to a real project. For every one, test under the race detector (`go test -race`) and, where the exercise involves multiple nodes, use *deterministic simulation* (a virtual clock and a controllable network) so your tests are reproducible despite concurrency — this is the single most valuable testing skill in the field.

### Exercise 1 — Starter: an idempotent in-memory KV with CAS

Implement a *single-node* key-value store supporting `Get`, `Put`, `Delete`, and `CompareAndSwap`, with per-client request deduplication (a `(clientID, reqSeq)` dedup table) so that retried operations are idempotent. Write table-driven tests that submit the same CAS twice and assert it is applied once.

*Why this matters:* before you can reason about *replicated* idempotency, you must nail *local* idempotency and the CAS semantics that prevent lost updates. This exercise isolates those two ideas from all the distributed complexity. When you write the test that submits a duplicate CAS and watch it correctly return the original result without a second mutation, you have internalized the mechanism (§5.2) that will later save you from double-applied writes after a crash. Extend it by simulating a "lost response then retry" and confirming the state is identical whether the response was lost or not — the definition of idempotency made executable.

### Exercise 2 — Intermediate: the commit-then-apply pipeline

Simulate a three-node cluster (in one process, with in-memory channels as the "network") with a fixed leader. Implement log append on the leader, `AppendEntries` to two followers, majority-commit detection, and a single apply goroutine per node. Assert the invariant `lastApplied ≤ commitIndex ≤ lastLogIndex` holds at all times, and that all three nodes' state machines converge after every operation.

*Why this matters:* this is the beating heart of the whole design (§5.3–§5.5, §6.3), and building it makes the commit point *tangible* — you will literally write the line that advances `commitIndex` once a majority acks, and you will feel why applying before that line is forbidden. Injecting a slow/paused follower and confirming that writes still commit on the remaining majority teaches the fault-tolerance property viscerally. This exercise is the bridge between "I read about Raft" and "I understand replicated state machines."

### Exercise 3 — Intermediate: linearizable reads via ReadIndex vs. the stale-leader bug

Extend Exercise 2 with a read path. First implement the *naive* leader read (return local state), then write a test that (a) partitions the old leader away, (b) elects a new leader on the majority side that commits a new value, and (c) shows the old leader returning the *stale* value — demonstrating the §8.1 bug. Then implement ReadIndex (heartbeat confirmation before serving) and show the same test now correctly refuses or returns fresh data.

*Why this matters:* nothing teaches *why* linearizable reads need a freshness proof like watching your own naive implementation return provably-wrong data, then fixing it. This exercise turns the abstract §1.9 argument into a failing test and a passing test — the most convincing form of understanding. It also builds the habit of *writing the test that exposes the anomaly first*, which is exactly how real correctness bugs are found (see the Jepsen reports in §11).

### Exercise 4 — Advanced: snapshots, compaction, and catch-up

Add snapshotting to your cluster: after every K committed entries, serialize the state machine (including the dedup table!) to a durable blob, record its (index, term), and truncate the log prefix. Then implement `InstallSnapshot` so that a follower which has fallen behind the leader's truncation point can be caught up by receiving the full snapshot. Test by starting a fresh follower, letting the leader compact past the follower's needs, and confirming the follower catches up correctly and its dedup table survives.

*Why this matters:* compaction and catch-up are where many from-scratch implementations quietly break (§5.10, §8.3), especially the two ordering rules (durable-before-truncate) and the easily-forgotten inclusion of the dedup table in the snapshot. Getting a fresh follower to converge via `InstallSnapshot` proves you understand how state, not just the log, is replicated — and forgetting the dedup table (then watching a retried command get double-applied after catch-up) is a lesson you will never forget once you have debugged it.

### Exercise 5 — Project: a fault-injected mini replicated KV store

Assemble the pieces into a small but complete replicated KV store: real (or well-simulated) leader election, the full write path with `fsync`'d WAL, ReadIndex and follower reads, single-server membership changes with a learner phase, snapshotting, and idempotent clients that redirect on `ErrNotLeader` and retry with backoff+jitter. Then *attack it*: build a deterministic simulator that drops, duplicates, reorders, and delays messages, partitions the cluster, and crashes/restarts nodes at arbitrary points — and assert, across thousands of seeded runs, that linearizability (checkable with a linearizability checker like Porcupine) and durability (no acknowledged write ever lost) hold.

*Why this matters:* this capstone integrates *everything* — consensus, durability, read strategies, membership, snapshots, idempotency, and testing — into the smallest complete system that exhibits all the field's hard problems (§2.2). Building it end to end is the difference between knowing the pieces and knowing how they fit under adversity. The fault-injection harness is the most important part: it is how the industry actually gains confidence in these systems (Jepsen, deterministic simulation testing à la FoundationDB), and running your store against a linearizability checker that *finds* a bug you introduced — then fixing it — is the single most educational experience in this entire subject. If you complete this exercise, you understand replicated key-value stores not as a reader but as a builder.

---

## 14. Common misconceptions

Each misconception below is one that trips up even experienced engineers, usually because it contains a grain of truth that makes the wrong version sound reasonable. Read slowly; if any "wrong" version feels right to you, that is the belief most worth correcting. A common thread runs through all five: each is a case of *under-appreciating what distributed systems cannot guarantee* — that a node can know its own leadership locally, that consensus alone protects external resources, that more nodes are always better, that a `write` is durable, that per-key linearizability composes into multi-key atomicity. The corrective in every case is to remember that distributed systems are defined by what they *cannot* assume (reliable networks, synchronized clocks, crash-free nodes), and that every guarantee must be *earned* by an explicit mechanism rather than assumed for free.

### Misconception 1: Reading from the leader is always fresh (linearizable)
- ❌ **Wrong:** The leader has the latest data, so reading from it always returns the most recent value.
- ✅ **Right:** A node that *believes* it is the leader may have been deposed by a partition without knowing it yet, while a new leader has committed newer writes. A naive leader read then returns stale data, violating linearizability. Leadership cannot be known locally — it must be *confirmed by communication* (ReadIndex heartbeat) or by a clock-bounded lease before a read can be guaranteed fresh (§1.9, §8.1).

### Misconception 2: Quorum consensus makes distributed locks completely safe
- ❌ **Wrong:** Since Raft guarantees a single leader, a lock built on it is safe against two processes acting at once.
- ✅ **Right:** Quorum consensus prevents two *simultaneously live* leaders, but a leader can be *paused* (long GC, VM freeze) past its lease, letting a new leader arise; when the old one thaws it may still act on an *external* resource. Only a **fencing token** (a monotonic epoch checked by the resource) prevents the stale actor's late action. Locking without fencing is unsafe no matter how good the consensus (§3.2, §8.2, DDIA / Kleppmann).

### Misconception 3: More replicas means faster and more available
- ❌ **Wrong:** Adding nodes to a consensus cluster improves both performance and availability.
- ✅ **Right:** More replicas means *more nodes must ack each write* before commit, so writes get *slower*, not faster. They tolerate more failures (better availability against node loss) but do not increase write throughput and do not help leader-path reads. Even numbers are strictly wasteful. Scaling *throughput* requires sharding into many groups, not enlarging one group (§4.2, §9.3, §9.4).

### Misconception 4: A successful `write()` to the WAL means the data is durable
- ❌ **Wrong:** Once I have written the entry to the log file, an acknowledged write will survive a crash.
- ✅ **Right:** `write()` only copies to the OS page cache; the data is *not* on stable storage until `fsync()` returns (and only if the disk honors it and the directory entry is also synced). Acknowledging before `fsync` completes, or forgetting `fsync` entirely, loses acknowledged data on power loss — invisibly, until a real crash. Durability requires `fsync`-before-ack on a majority (§3.4, §4.4, §8.7).

### Misconception 5: Linearizability across single keys gives you atomic multi-key operations
- ❌ **Wrong:** If every key is linearizable, I can safely update several keys together by writing them one after another.
- ✅ **Right:** Linearizability is a *per-object* (per-key) property; it composes across keys for *individual* operations but gives *no* atomicity across a *group* of operations on different keys. Between your writes to key A and key B, another client can observe A updated but B not — a torn multi-key state. Atomic multi-key updates require a *transaction* primitive (a single log entry bundling all the comparisons and mutations, like etcd's `Txn`), not a sequence of independent linearizable writes (§1.4, §7c).

---

## 15. Summary and connections

A replicated key-value store is where the whole of distributed systems theory stops being abstract and becomes an engineering artifact you can hold in your hands. Every major idea you have studied elsewhere converges here and must be made to work *together*: consensus (Raft) provides the totally-ordered, majority-committed log; the replicated-state-machine model turns that ordered log into identical copies of a data structure; consistency theory (linearizability) defines the illusion of a single machine that we are trying to project; durability engineering (`fsync`, WAL, group commit) makes acknowledged writes survive crashes; failure handling (elections, leases, membership changes, snapshots) keeps the system live and bounded through the inevitable partial failures; and idempotency, fencing, and quorum arithmetic defend the seams between these subsystems. The design's apparent complexity is not gratuitous — each mechanism is the precise, minimal defense against a specific, nameable catastrophe (§3), and removing any one re-admits a specific disaster.

A final synthesis worth carrying away is that the entire design can be read as a disciplined answer to one question asked over and over at every layer: *how do I turn a belief into a fact?* A leader *believes* it leads; ReadIndex turns that into a *fact* via a heartbeat round. A node *believes* a write is stored; a `fsync` turns that into a durable *fact*. A leader *believes* an entry is safe; a majority acknowledgement turns that into a committed *fact*. A client *believes* its write happened; the acknowledgement-after-apply turns that into an observable *fact*. Everywhere the design refuses to let an unverified belief drive an irreversible action, and everywhere it supplies a mechanism that *establishes* the fact the action depends on. This single lens — belief versus established fact — unifies the read strategies, the durability rules, the commit protocol, and the fencing discipline into one coherent philosophy, and internalizing it is perhaps the most transferable thing this file has to teach.

The deepest organizing principle, if you take away only one, is this: *an acknowledged fact must be a durable, agreed-upon fact, and every guarantee has a price.* The entire write path — log-before-apply, `fsync`-before-ack, majority-and-current-term-before-commit, commit-before-apply, term-check-before-ack — exists to ensure that when the store says "yes, it is written," that statement is irrevocably true even across crashes, partitions, and leader changes. And the entire read path — ReadIndex, leases, follower reads with bounded staleness — exists to let you *pay only for the freshness you actually need*, from full linearizability (a round trip) down to cheap bounded-staleness reads. The art of using such a store well is the art of matching each piece of data and each operation to the weakest guarantee that still satisfies its correctness needs, because weaker is cheaper, faster, and more available. This is why §4's comparison tables and §9's decision guide matter as much as the mechanisms themselves: knowing *how* to build linearizability is only half the skill; the other half is knowing *when not to*.

It is worth dwelling for a moment on how the *phases of consistency* map onto the machinery this file has built, because that mapping is the connective tissue between the abstract consistency lattice and the concrete store. Eventual consistency is what you get if you replicate asynchronously and never coordinate — the cheapest thing, and the default of the AP world. Causal consistency adds tracking of happens-before relationships (version vectors) so that effects never appear before their causes. Session guarantees (read-your-writes, monotonic reads, monotonic writes, writes-follow-reads) add per-client coherence cheaply, by having the client carry the highest version it has seen. Sequential consistency adds a single global order respecting each client's program order. And linearizability adds the real-time constraint on top of that global order. In our Raft store, the *log* is the mechanism that manufactures the global total order (sequential and stronger), the *majority commit plus ReadIndex/lease* is what adds the real-time freshness that lifts sequential to linearizable, and the *client-side version tracking* is what cheaply provides the session guarantees for reads that do not need full linearizability. Seeing each consistency phase as "which mechanism provides it, and at what cost" is the payoff of studying the store: consistency stops being a menu of intimidating academic terms and becomes a set of engineering dials, each wired to a concrete piece of the design.

These ideas connect outward in every direction. Downward, they rest on the consensus and consistency foundations (Raft's safety invariants, linearizability's real-time order, quorum intersection) that earlier chapters develop in depth; if any part of this file felt shaky, the real gap is likely in one of those foundations, and returning to them will pay off. Upward, this store is the substrate on which distributed *coordination* is built: locks (CAS plus fencing plus leases), leader election (a lock), configuration and service discovery (watched keys with TTLs), and — one layer further — distributed *transactions* (two-phase commit or Percolator-style coordination over the linearizable core, as TiKV demonstrates). Sideways, the CP design contrasts with the AP/Dynamo lineage (leaderless quorums, version vectors, CRDTs), and understanding both sides of that fork is what lets you choose deliberately rather than by default. The phases of consistency — from eventual through causal and session guarantees up to linearizability and strict serializability — are the ladder this store lets you climb one rung at a time, paying more for each rung.

Finally, a word on the mindset this material should cultivate. Distributed systems punish optimism: the happy path always works, and it is the failure paths — the partition, the paused leader, the power cut mid-`fsync`, the lost-then-retried request — that reveal whether a design is actually correct. The engineers who build and operate these systems well are the ones who have internalized *pessimism as a discipline*: they assume messages will be lost, duplicated, delayed, and reordered; they assume nodes will crash at the worst possible instant; they assume clocks lie and pauses happen; and they test against all of it with fault injection and deterministic simulation. This file has tried to instill both halves of the craft — the mechanisms that make correctness possible, and the adversarial mindset that verifies it. If, having read it, you can look at a piece of state, name its true consistency and durability requirements, choose the right system and read strategy for it, predict how it behaves under a partition, and describe how you would test that behavior, then you have achieved the practitioner's fluency this file set out to build — and you are ready to reason about, operate, and extend the replicated stores that quietly hold up the modern computing world.

---

## 16. Notation / quick reference

Consistent notation prevents confusion, and the symbols used throughout this file are collected here. A brief orientation to *why these particular symbols* recur: the quorum quantities (N, R, W, majority) govern safety and availability; the log quantities (term, index, commitIndex, lastApplied, lastLogIndex, matchIndex, nextIndex) govern the mechanics of replication and the pointer invariants; and the read quantities (readIndex, lease, Δ) govern the freshness/latency trade-offs of the read path. If you can group the symbols mentally into these three families — quorum, log, read — and recall what each family governs, you have a compact index into the whole design. Most diagnostic conversations about a running store are conducted in exactly this vocabulary, so fluency with these symbols is fluency with the operational language of the system. When reading other sources, be alert that terminology varies — some authors use "epoch" for Raft's "term," "ballot" for Paxos, or different letters for quorum sizes — but the underlying meanings are universal.

- **N** — the number of replicas in a replication group (per shard). Typically odd: 3, 5, or 7.
- **R** — the read quorum size (AP/leaderless model): number of replicas a read must consult.
- **W** — the write quorum size (AP/leaderless model): number of replicas a write must reach.
- **R + W > N** — the overlap condition guaranteeing a read sees the latest write (read-your-writes) in the quorum model.
- **W > N/2** — the write-write intersection condition ensuring two conflicting writes cannot both succeed disjointly.
- **majority = ⌊N/2⌋ + 1** — the quorum size in Raft/Paxos; e.g., 3 for N=5.
- **fault tolerance = ⌊(N−1)/2⌋** — the number of node failures a majority-quorum cluster survives.
- **term** — Raft's monotonically increasing epoch; at most one leader per term; doubles as a fencing token.
- **index** — a log entry's position; monotonic, gap-free; often reused as a value's **version**.
- **(index, term)** — the unique identity of a log entry; equal (index, term) implies identical log prefixes (Log Matching).
- **commitIndex** — highest index durably replicated on a majority; entries ≤ it are irrevocable.
- **lastApplied** — highest index applied to the local state machine; invariant `lastApplied ≤ commitIndex`.
- **lastLogIndex** — highest index in the local log; invariant `commitIndex ≤ lastLogIndex`.
- **matchIndex[p]** — highest index the leader knows is replicated on follower p.
- **nextIndex[p]** — next index the leader will send to follower p.
- **readIndex** — the commitIndex snapshotted at the start of a ReadIndex read, at which the read is served once applied.
- **lease** — a time interval (< election timeout − max clock skew) during which the leader may serve reads without re-confirming.
- **Δ (delta)** — a staleness bound (in time or entries) for bounded-staleness follower reads.
- **(clientID, reqSeq)** — the pair identifying a client request for idempotent deduplication.
- **fencing token** — a monotonically increasing number (usually the term or write index) attached to actions on external resources.
- **⌊·⌋** — the floor function, used in the fault-tolerance and majority formulas above.
- **→** — used in diagrams to denote a message sent from one node to another.
- **≤ , ≥** — used for the pointer invariants (`lastApplied ≤ commitIndex ≤ lastLogIndex`).

The invariant `lastApplied ≤ commitIndex ≤ lastLogIndex` is the one relationship to keep permanently in mind; it is the vital-signs monitor of any Raft node, and most malfunctions announce themselves as an abnormal gap somewhere in this chain (a stalled `commitIndex` means replication is stuck; a lagging `lastApplied` means the apply loop or state machine is stuck; a runaway `lastLogIndex` means the leader is outrunning replication and needs backpressure). If you can read those three numbers and explain what a divergence among them implies, you can diagnose most of what goes wrong in a replicated key-value store.



