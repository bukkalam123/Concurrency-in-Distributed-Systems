# 02 — Distributed Databases and Storage

> **Mental model:** Think of a distributed database as a *library that has outgrown its building*. A single reading room can only hold so many shelves, so many patrons, and so many librarians before the queue at the desk stretches out the door. The solution is to split the collection across many buildings (partitioning), to keep copies of the most-borrowed books in several buildings so a fire in one does not lose them (replication), and to agree on rules for how a patron who edits a book in one building sees that edit reflected everywhere else (consistency). Every design decision in this file is a trade-off between how fast a patron gets served, how many buildings can burn down before knowledge is lost, and how confusing it is when two patrons scribble in the same margin at the same time.

> **A second analogy:** Imagine a global bank with branches on every continent. Each branch keeps ledgers, but the "true" balance of your account is some agreed-upon fact across branches. If you withdraw in Tokyo and your spouse withdraws in London at the same instant, the bank must decide whether both succeed, one wins, or they queue behind a global order. A **CP** bank refuses the second withdrawal until the branches can talk (correct but sometimes unavailable); an **AP** bank lets both proceed and reconciles later (always available but occasionally overdrawn). TrueTime is the bank buying atomic clocks so branches can agree on "now" to within a few milliseconds; a quorum is requiring three of five branch managers to sign off before money moves. The storage engine is the filing cabinet inside each branch — whether it appends every transaction to a running journal (LSM) or edits the master ledger page in place (B-tree).

### Prerequisites
- Replication and consistency models (linearizable, sequential, causal, eventual)
- Consensus fundamentals (Paxos, Raft: leaders, terms, quorums, commit index)
- Logical and physical clocks (Lamport, vector clocks, hybrid logical clocks, clock skew)
- The CAP and PACELC theorems, and quorum arithmetic (`R + W > N`)
- Basic Go concurrency (goroutines, channels, `context.Context`, `sync` primitives)
- Transactions and the ACID properties from single-node databases

### Builds toward
- Designing sharded, replicated OLTP and OLAP systems end to end
- Choosing between AP and CP data stores for a given workload
- Tuning storage engines (LSM vs. B-tree) for read-heavy vs. write-heavy loads
- Reasoning about isolation anomalies and picking the right isolation level
- Global transactions with external consistency (Spanner, CockroachDB)
- Anti-entropy, repair, and operational health of large clusters

The "builds toward" list above is a sampling, not a boundary. Distributed databases sit at the confluence of nearly every prior topic in this curriculum: they *use* consensus to agree on writes, they *use* logical clocks to order events, they *depend on* the CAP trade-off to justify their architecture, and they *expose* consistency models to application programmers. If a later chapter on stream processing, caching, or geo-distributed system design feels slippery, the gap is often an unclear picture of how the database underneath actually stores and replicates bytes. Time spent here pays compounding dividends, because a database is the place where all the beautiful theory of consistency and consensus finally has to survive contact with disks, networks, and clocks that lie.

---

## 1. What is it?

### 1.1 Definition and scope

A **distributed database** is a database whose data is stored on, and served from, more than one machine, such that the collection of machines cooperates to present something that behaves — to varying degrees of fidelity — like a single logical database. The two structural techniques that make this possible are **partitioning** (also called sharding: splitting the dataset so each machine holds a disjoint subset) and **replication** (keeping copies of each subset on several machines). Almost every property that distinguishes one distributed database from another — its consistency model, its availability under partition, its write and read latency, its failure behavior — is a consequence of *how* it partitions, *how* it replicates, and *how* it coordinates writes across replicas.

It is worth being precise about the word "database" here, because the term spans a wide range of systems. At one end sit **key-value stores** (Dynamo, Riak) that expose little more than `get(key)` and `put(key, value)`. In the middle sit **wide-column stores** (Cassandra, Bigtable, HBase) that group columns into families and support range scans over ordered keys. At the other end sit **distributed SQL databases** (Spanner, CockroachDB, YugabyteDB) that offer the full relational model — joins, secondary indexes, multi-row transactions — while transparently sharding and replicating behind the scenes. All of these are "distributed databases," but their guarantees and their internal machinery differ enormously, and a large part of this file is teaching you to see those differences clearly.

The reason distributed databases are *hard*, and the reason they occupy an entire subfield, is that the moment data lives on more than one machine, you inherit every problem of distributed systems at once. Machines fail independently and partially. Networks drop, delay, duplicate, and reorder messages. Clocks on different machines disagree. There is no shared memory and no global "now." A single-node database can lean on the operating system's atomicity, on a single clock, and on the fact that if the machine is up, *all* of it is up. A distributed database can lean on none of these. Every guarantee it offers must be *constructed* from unreliable parts using the protocols you have studied — quorums, consensus, logical clocks — and every such construction costs latency, availability, or both.

A useful framing, and one we will return to repeatedly, is that a distributed database is fundamentally a **replicated, partitioned state machine with a query language bolted on top**. The "state machine" is the data plus the rules for mutating it. "Replicated" means several machines each hold a copy of (part of) that state and must be kept in agreement. "Partitioned" means the state is split so no single machine holds all of it. The "query language bolted on top" — SQL, CQL, a key-value API — is the interface programmers actually touch, but it is a thin veneer over the deep machinery of replication and partitioning. Keeping this framing in mind prevents you from being dazzled by surface syntax and helps you ask the questions that matter: how is this data partitioned, how is it replicated, and what does a write really cost?

### 1.2 Shared-nothing architecture

The dominant architecture for scalable distributed databases is **shared-nothing**: each node has its own CPU, its own memory, and — crucially — its own disks, and nodes communicate *only* by sending messages over the network. No node reaches into another node's memory or disk. This is in deliberate contrast to **shared-disk** architectures (where many nodes mount the same storage array) and **shared-memory** architectures (a single big machine with many cores). Shared-nothing is the architecture that scales horizontally to hundreds or thousands of commodity machines, because there is no central resource that becomes a bottleneck or a single point of failure as you add nodes.

The elegance of shared-nothing is that it turns the scaling problem into a *coordination* problem, which is a problem we know how to attack. Because nodes share nothing physically, the only way they influence each other is through explicit messages you can reason about, log, and test. There is no hidden channel — no cache coherence protocol silently synchronizing memory, no storage controller silently serializing writes. Everything that crosses a node boundary is a message, and every message is subject to the usual distributed-systems failure modes. This is simultaneously a curse (you must handle all those failures) and a blessing (the system's behavior is, at least in principle, fully described by the messages exchanged).

Shared-nothing has profound consequences for how you design data layout. Because each node holds only a slice of the data, a query that touches many keys may have to contact many nodes, and a *transaction* that modifies keys on different nodes becomes a distributed transaction requiring a commit protocol. The single most important design lever in a shared-nothing database is therefore the choice of **partition key**: it determines which data lands together on the same node, which in turn determines which queries and transactions are cheap (single-node) and which are expensive (cross-node). A well-chosen partition key co-locates the data that is accessed together; a poorly chosen one scatters related data across the cluster, turning every operation into a distributed fan-out.

> **Key idea:** In shared-nothing systems, *the network is the computer's bus*, and it is orders of magnitude slower and less reliable than a memory bus. Every design decision reduces to minimizing and taming cross-node communication. Co-locate data that is used together; replicate data that must survive failures; and coordinate across nodes only when you truly must, because coordination is the most expensive thing a distributed database does.

The shared-nothing model also shapes how failures manifest. In a shared-memory machine, a crash takes down everything at once — ugly, but simple. In shared-nothing, any subset of nodes can fail at any time, independently, and the rest of the cluster keeps running with a *partial* view of the data. This is exactly the "partial failure" that AGENTS.md warns you to design for: your database must remain correct, and ideally available, when one node, one rack, or one whole data center goes dark. Replication is what makes this survivable; consensus and quorums are what keep the surviving replicas in agreement about what the data actually is.

It is worth contrasting shared-nothing with its alternatives in enough detail to see why it won for scale-out data systems. **Shared-memory** systems — one large machine with many cores sharing RAM — are the simplest to program (any core can read any data), but they scale only as far as a single machine's cores, memory, and memory-bus bandwidth allow, and the whole machine is one failure domain. **Shared-disk** systems — many compute nodes mounting a common storage array — decouple compute from storage and allow adding compute nodes, but the shared storage layer becomes a bottleneck and a coordination problem (nodes must synchronize their access to shared pages, typically via a distributed lock manager that itself limits scale), and the storage array is a shared failure domain. **Shared-nothing** removes every shared resource: adding a node adds CPU, memory, *and* disk together, so throughput and capacity grow linearly, and no single resource caps the cluster or takes it all down at once. The price is programming difficulty — because nothing is shared, any operation spanning nodes must be an explicit, failure-aware message exchange — but that price buys effectively unbounded horizontal scale and independent failure domains, which is exactly the bargain large data systems need. Modern cloud-native designs sometimes revisit shared-disk ideas (disaggregated storage) now that networks are fast, but the shared-nothing partitioned model remains the foundation of scale-out databases.

### 1.3 The taxonomy: AP leaderless vs. CP consensus-per-shard

The single most important axis for classifying distributed databases is the one the CAP theorem forces: when a network partition splits the cluster, does the system prioritize **availability** (keep answering, possibly with stale or conflicting data) or **consistency** (refuse to answer rather than return something incorrect)? This choice is not a knob you can leave in the middle; a partition forces the system to pick, and the architecture is built around whichever it chose. Two broad families result, and almost every real system is a variation on one of them.

The first family is **AP, leaderless, quorum-based**, exemplified by Amazon Dynamo and Apache Cassandra. There is no leader for a piece of data; any replica can accept a read or a write. Coordination happens through **tunable quorums**: a write is sent to `N` replicas and considered successful once `W` of them acknowledge; a read queries `R` replicas and reconciles their answers. If you configure `R + W > N`, the read and write quorums are guaranteed to overlap in at least one replica, so a read will see the latest acknowledged write — but only if that replica participated and its clock/version comparison is trustworthy. Under partition, these systems stay *available*: a client that can reach `W` replicas can still write, even if the other replicas are unreachable. The price is that conflicting concurrent writes can occur and must be reconciled (via last-write-wins timestamps, vector clocks, or CRDTs), and reads may briefly return stale data.

The second family is **CP, consensus-per-shard**, exemplified by Google Spanner and CockroachDB. The dataset is partitioned into shards (ranges or key groups), and each shard is a small **replicated state machine driven by a consensus protocol** — Paxos in Spanner, Raft in CockroachDB. Within a shard there is a leader that orders all writes, and a write is committed once a *majority quorum* of the shard's replicas has durably logged it. Because consensus imposes a single total order on each shard's writes, reads can be **linearizable**: they reflect a real, agreed-upon history. Under partition, a shard whose leader is on the minority side becomes *unavailable* (it cannot form a majority), sacrificing availability to preserve consistency. Multi-shard transactions layer a **two-phase commit** across the per-shard consensus groups, giving serializable, and in Spanner's case *externally consistent*, transactions across the whole database.

| Dimension | AP leaderless (Dynamo/Cassandra) | CP consensus-per-shard (Spanner/CockroachDB) |
|---|---|---|
| Who accepts writes | Any replica (coordinator forwards) | Per-shard leader elected by consensus |
| Agreement mechanism | Tunable quorum `R + W > N` | Majority-quorum consensus (Paxos/Raft) |
| Ordering guarantee | Per-key, timestamp/version based | Total order per shard; external order globally |
| Default consistency | Eventual; tunable up to quorum reads | Linearizable / serializable |
| Behavior under partition | Stays available; may return stale/conflicting | Minority side unavailable; majority stays correct |
| Conflict handling | LWW, vector clocks, CRDTs, read-repair | Prevented by single-leader ordering + locks/MVCC |
| Multi-key transactions | Limited / lightweight or none | Full ACID via 2PC over consensus groups |
| Typical latency | Low, tunable; no cross-DC consensus needed | Higher; consensus round trip per write |

The reason this taxonomy is so useful is that once you know which family a system belongs to, you can predict most of its other properties. An AP system will let you write during a partition but hand you conflict resolution and stale reads; a CP system will keep your data pristinely ordered but occasionally tell you "I cannot serve this right now." Neither is universally better. A shopping cart that must never reject an "add to cart" wants AP; a bank ledger that must never double-spend wants CP. Much of §9 is devoted to making this choice deliberately rather than by accident.

It is worth pausing on *why* these two families, and not some third option, dominate. The CAP theorem proves you cannot have consistency and availability simultaneously during a partition, so any design must lean one way — that rules out a magical "both" family. But within each lean, there is a further choice about *how coordination is structured*, and the two families represent the two natural, well-understood structures. The AP family coordinates *symmetrically* through quorums: no node is special, agreement is by counting acknowledgments, and the system degrades gracefully because losing any node just shrinks the pool from which quorums are drawn. The CP family coordinates *asymmetrically* through a leader chosen by consensus: one node orders writes, giving a clean total order, and losing the leader triggers a well-defined election rather than ambiguity. These are the two structures for which we have decades of theory, proofs, and production hardening — symmetric quorums and leader-based consensus — which is why nearly every real system is a variation on one of them rather than some untested third structure. Recognizing a system as "quorum-symmetric AP" or "leader-consensus CP" immediately connects it to that body of theory and lets you reason about its failure behavior with confidence.

### 1.4 Partitioning and sharding

**Partitioning** (sharding) is the act of splitting a dataset so that each partition lives on a subset of nodes. The goal is twofold: to spread *storage* so no single node must hold everything, and to spread *load* so no single node handles all the traffic. The central design question is the **partitioning scheme** — the function that maps a key to a partition — because it determines both how evenly load is spread and which access patterns stay efficient.

There are two dominant schemes, and they trade off in opposite directions. **Range partitioning** assigns a contiguous range of keys to each partition (keys `A–F` on partition 1, `G–M` on partition 2, and so on). Its great virtue is that **range scans are efficient**: keys that are close together live together, so `SELECT ... WHERE key BETWEEN x AND y` touches few partitions. Its great vice is **hotspotting**: if writes cluster in one key range — say, timestamped events all landing at "now" — that partition becomes a hot spot while others idle. Bigtable, HBase, and CockroachDB use range partitioning (and mitigate hotspots by splitting hot ranges).

**Hash partitioning** applies a hash function to the key and assigns the key to a partition based on the hash. This *destroys* locality — adjacent keys scatter uniformly across partitions — but for exactly that reason it spreads load evenly and avoids hotspots even for sequential keys. The cost is that range scans become expensive, because a contiguous key range is smeared across all partitions and must be gathered from every one. Dynamo and Cassandra use hash partitioning (Cassandra's default partitioner hashes the partition key), which is why Cassandra is superb at high-throughput point writes and poor at unbounded range scans.

| Property | Range partitioning | Hash partitioning |
|---|---|---|
| Locality of adjacent keys | Preserved (adjacent keys co-located) | Destroyed (adjacent keys scattered) |
| Range scans (`BETWEEN`) | Efficient — few partitions | Expensive — hits all partitions |
| Load distribution | Can hotspot on skewed/sequential keys | Even, even for sequential keys |
| Rebalancing | Split/merge ranges dynamically | Move hash buckets / vnodes |
| Example systems | Bigtable, HBase, Spanner, CockroachDB | Dynamo, Cassandra, Riak |
| Best for | Time-series with reads, ordered scans | Uniform point access, write-heavy |

A refinement that appears in AP systems is **consistent hashing**, which arranges the hash space in a ring and places each node at one or more points on the ring; a key is owned by the first node clockwise from the key's hash. The reason consistent hashing matters is *rebalancing*: when a node joins or leaves, only the keys in its immediate arc of the ring move, rather than remapping the entire keyspace (as naive `hash(key) mod N` would when `N` changes). To smooth out the uneven arc sizes that result from placing each node at a single point, real systems give each physical node many **virtual nodes** (vnodes) scattered around the ring, so load and the burden of rebalancing are distributed evenly. We will draw this ring in §6.

Whatever scheme is chosen, the deepest practical lesson is that **partition key design is a first-class schema decision**, not an afterthought. The partition key determines which data is co-located (and therefore which multi-row operations stay on one node), how evenly load spreads, and whether the system will suffer hot partitions. A classic anti-pattern is choosing a low-cardinality or monotonically increasing partition key — a boolean flag, a status column, or `now()` — which funnels writes into one partition and defeats the entire point of sharding. Good partition keys are high-cardinality and align with the application's access pattern.

There is a useful distinction, often blurred, between the **partition key** (which determines which node a piece of data lives on) and the **primary key** or full **row key** (which uniquely identifies a row). In many wide-column systems the row key is a composite of a partition key plus one or more clustering/sort keys, and only the partition-key portion determines placement — the clustering portion determines ordering *within* a partition. This distinction is powerful: it lets you co-locate a set of related rows on one node (same partition key) while keeping them individually addressable and ordered (distinct clustering keys), so that operations over the whole set (all events for a user, all line-items for an order) stay single-node and efficient. Misunderstanding this — treating the whole primary key as if it determined placement, or ignoring the clustering key's role in ordering — leads to schemas that either scatter related data across the cluster or create unbounded single partitions. Getting the split between the placement-determining and the ordering-determining parts of the key right is one of the most important and most subtle aspects of schema design in these systems.

### 1.5 Replication

**Replication** keeps multiple copies of each partition on different nodes so that data survives node failures and so that reads can be served from whichever replica is nearest or least loaded. The number of copies is the **replication factor**, usually written `N` (Dynamo/Cassandra) or expressed as a quorum size (3 or 5 for Raft/Paxos groups). Replication is what turns a shared-nothing cluster from "a collection of single points of failure" into a system that tolerates the loss of any node, rack, or data center, depending on how the replicas are placed.

The fundamental tension in replication is between **keeping replicas in sync** and **staying fast and available**. If every write must synchronously reach *all* replicas before acknowledging, the system is as slow as its slowest replica and as unavailable as its least available one — a single dead replica blocks all writes. If, on the other hand, a write acknowledges after reaching only *one* replica and propagates to the rest asynchronously, writes are fast but a crash between acknowledgment and propagation loses data, and reads from other replicas see stale values. Quorum replication threads this needle: acknowledge after `W` of `N` replicas, and read from `R`, choosing `R + W > N` so reads and writes overlap.

There are three canonical replication topologies, and each database picks one (or a hybrid). **Single-leader** replication (used by traditional SQL and, per-shard, by Spanner/CockroachDB) routes all writes through one leader that propagates to followers; it gives a clean total order but the leader is a bottleneck and a failover risk. **Multi-leader** replication (used in multi-datacenter setups) lets several nodes accept writes and reconcile conflicts; it improves write availability across regions but reintroduces write-write conflicts. **Leaderless** replication (Dynamo/Cassandra) lets any replica accept writes and uses quorums plus repair to converge; it maximizes availability but pushes conflict handling to read time.

Multi-leader replication deserves a closer look because it is the natural fit for *geo-distributed writes* and because its conflict-handling story previews the CRDT frontier. When each region has its own leader that accepts local writes and asynchronously replicates to the other regions, writes are fast everywhere (no cross-region round trip on the write path) and each region stays available even if the inter-region link fails. The price is *write-write conflicts*: two regions may modify the same record concurrently, and when their writes meet, the system must reconcile them. The reconciliation strategies are exactly those we have seen — last-write-wins (simple, lossy), application-defined merge (correct, burdensome), or conflict-free data types that merge deterministically. Multi-leader replication is common in collaborative applications (where users in different places edit shared documents) and in multi-region deployments that prioritize local write latency over global consistency. It sits philosophically between single-leader (clean order, poor geo-write latency) and leaderless (maximal availability, read-time reconciliation), and understanding it rounds out the picture of how the same fundamental tension — where writes are accepted and how conflicts are resolved — admits a spectrum of answers rather than a binary.

| Topology | Who accepts writes | Conflict risk | Failover | Example |
|---|---|---|---|---|
| Single-leader | One leader per partition | None (single order) | Needs election; brief unavailability | Postgres primary, Spanner Paxos leader |
| Multi-leader | Several leaders (e.g., per region) | Write-write conflicts | Independent per leader | Multi-DC MySQL, CRDT stores |
| Leaderless | Any replica | Concurrent writes reconciled at read | None — no leader to lose | Dynamo, Cassandra, Riak |

An essential companion to replication is **anti-entropy**: background processes that detect and repair divergence between replicas that quorum reads alone might miss (keys that are read rarely, or writes that never reached a replica that was down). Dynamo-style systems use **Merkle trees** — hash trees over key ranges — so two replicas can compare a few hashes to find exactly which subranges differ, then exchange only the differing keys rather than the whole dataset. Combined with **read-repair** (fixing stale replicas discovered during a read) and **hinted handoff** (temporarily storing writes destined for a down node and delivering them when it recovers), anti-entropy is what makes eventual consistency actually *converge* in bounded time rather than drifting forever.

The placement of replicas — not just their number — is a design dimension that beginners often miss but that dominates real-world fault tolerance. Three replicas on three machines in the same rack survive a machine failure but not a rack failure (a top-of-rack switch or power distribution unit taking the whole rack down). Three replicas spread across three racks survive a rack failure but not a data-center failure. Three replicas across three availability zones survive an AZ outage; across three regions, a whole-region disaster. Each level of independence costs more (cross-rack, cross-AZ, and especially cross-region links add latency to every synchronous write), so replica placement is a deliberate trade between the *scope* of failure you can survive and the latency you are willing to pay. This is why production systems expose placement policies — "put one replica in each of three AZs," "keep a quorum in one region for low-latency writes plus a replica in another region for disaster recovery" — and why the phrase "replication factor 3" is meaningless without knowing *across what failure domains* those three copies are spread. Counting replicas tells you how many copies exist; placing them tells you what disasters you actually survive.

### 1.6 The storage-engine layer

Underneath the distributed machinery, each node runs a **storage engine**: the local component that actually puts bytes on disk, indexes them, and serves reads. The distributed layer decides *which node* holds a key and *how many copies* exist; the storage engine decides *how* that node physically stores and retrieves the key. Two families dominate, and the choice between them is one of the most consequential in database design because it fixes the read/write performance profile at the lowest level.

The first family is the **B-tree** (and its B+ variant), the classic structure behind most relational databases (Postgres, MySQL/InnoDB, SQLite). A B-tree stores keys in sorted order across fixed-size pages arranged in a shallow, high-fan-out tree. Reads are excellent: any key is found in a handful of page reads (the tree is only a few levels deep even for billions of keys). Writes are **in-place updates**: to change a value, you find its page and overwrite it, first recording the change in a **write-ahead log (WAL / redo log)** so a crash mid-write can be recovered. B-trees are *read-optimized* and offer predictable, low read amplification, which is why they dominate OLTP workloads with lots of point lookups and updates.

The second family is the **log-structured merge-tree (LSM-tree)**, the structure behind Bigtable, Cassandra, HBase, RocksDB, LevelDB, and ScyllaDB. Instead of updating in place, an LSM-tree treats writes as an *append-only* stream. New writes go into an in-memory sorted structure (the **memtable**), backed by a WAL for durability. When the memtable fills, it is flushed to disk as an immutable, sorted file (an **SSTable**). Over time, background **compaction** merges SSTables, discarding superseded and deleted entries. LSM-trees are *write-optimized*: writes are sequential appends (fast even on spinning disks), and there is no in-place random I/O. The cost is that a read may have to check the memtable and several SSTables, and that compaction consumes background I/O — the phenomenon of **write amplification**.

| Property | B-tree | LSM-tree |
|---|---|---|
| Write path | In-place update + WAL | Append to memtable + WAL, later flush |
| Write pattern on disk | Random (page updates) | Sequential (append, then merge) |
| Read path | Few page reads (shallow tree) | Check memtable + multiple SSTables |
| Read amplification | Low, predictable | Higher (mitigated by Bloom filters) |
| Write amplification | Lower per write | Higher (compaction rewrites data) |
| Space amplification | Fragmentation from updates | Extra copies until compaction |
| Best workload | Read-heavy, point updates (OLTP) | Write-heavy, high ingest, scans |
| Examples | Postgres, InnoDB, SQLite | RocksDB, Cassandra, HBase, ScyllaDB |

The reason this distinction pervades distributed databases is that the distributed layer often *inherits* the storage engine's strengths and weaknesses. Cassandra is write-optimized in large part because it is LSM-based; CockroachDB uses RocksDB/Pebble (LSM) beneath its SQL layer. To reason about whether a distributed database will handle your workload, you must look *through* the SQL or key-value API down to the engine: an LSM system will happily absorb a firehose of writes but may need Bloom filters and careful compaction tuning to keep reads fast, while a B-tree system will serve reads predictably but may struggle under sustained write bursts. We will trace both write paths in detail in §5.

### 1.7 Transactions and isolation

A **transaction** groups several reads and writes into a unit that is *atomic* (all-or-nothing), *consistent* (preserves invariants), *isolated* (concurrent transactions do not corrupt each other), and *durable* (survives crashes) — the ACID properties. On a single node these are hard but well understood; distributed, they become genuinely difficult, because atomicity now spans machines (requiring a commit protocol like two-phase commit) and isolation now spans replicas and clocks. Understanding *isolation* in particular is essential, because the "I" in ACID is not one thing but a ladder of levels, each permitting certain anomalies in exchange for more concurrency.

The distributed setting stresses each ACID property in a distinct way, and seeing how clarifies why distributed transactions are hard. *Atomicity* across machines requires an agreement protocol (two-phase commit) so that either all participants commit or all abort, despite the possibility that any participant or the coordinator crashes mid-protocol — a problem that does not exist on one node, where a single process either finishes or does not. *Durability* across machines is *strengthened* by replication (a committed write survives on several nodes) but requires care that "committed" means "durably replicated to a quorum," not merely "written on the coordinator." *Consistency* (invariant preservation) now spans data on different nodes, so an invariant like "the sum of these accounts is constant" involves keys that may live on different shards, requiring a cross-shard transaction to enforce. And *isolation* must hold across concurrent transactions that touch data on multiple nodes and read from multiple replicas, which is why distributed isolation leans so heavily on MVCC timestamps and careful clock discipline. Every ACID letter that was straightforward on one node becomes a distributed-coordination problem, which is precisely why full distributed ACID transactions were long considered impractical — until systems like Spanner and CockroachDB showed how to make them fast enough to use.

The isolation levels, from weakest to strongest, are **read uncommitted**, **read committed**, **snapshot isolation** (a.k.a. repeatable read in many systems), and **serializable**. Each level is defined by which *anomalies* it forbids. **Dirty reads** (reading another transaction's uncommitted write) are forbidden at read committed and above. **Non-repeatable reads** (a row's value changing between two reads in the same transaction) are forbidden at snapshot isolation and above. **Phantom reads** (a range query returning different rows because another transaction inserted matching rows) and **write skew** (two transactions each reading an overlapping set and writing based on a now-stale premise) are forbidden only at serializable. Serializable is the gold standard: it guarantees the outcome is *as if* the transactions ran one at a time in some order.

| Isolation level | Dirty read | Non-repeatable read | Phantom | Write skew | Cost |
|---|---|---|---|---|---|
| Read uncommitted | Possible | Possible | Possible | Possible | Cheapest |
| Read committed | Prevented | Possible | Possible | Possible | Cheap |
| Snapshot isolation | Prevented | Prevented | Prevented* | Possible | Moderate (MVCC) |
| Serializable | Prevented | Prevented | Prevented | Prevented | Highest |

*Snapshot isolation prevents the classic phantom in most implementations by reading a consistent snapshot, but permits **write skew**, a subtler anomaly it cannot catch. This gap — SI looks serializable but is not — is one of the most important and most misunderstood facts in database concurrency, and we will hammer it in §8 and §14.

The mechanism that powers modern isolation is **multi-version concurrency control (MVCC)**. Instead of overwriting a value, the database keeps *multiple timestamped versions* of each row. A transaction reads the version that was current as of its start timestamp, giving it a stable **snapshot** even as other transactions commit newer versions. Readers never block writers and writers never block readers, because they touch different versions. MVCC is the backbone of snapshot isolation and of serializable isolation in Postgres, Spanner, and CockroachDB. Its costs are **version storage** (old versions accumulate until garbage-collected) and the subtlety that MVCC alone gives snapshot isolation, not serializability — closing the write-skew gap requires *additional* machinery (serializable snapshot isolation, or locking, or, in Spanner's case, TrueTime-ordered commit timestamps). We trace MVCC version chains in §5 and §6.

### 1.8 Ordering, guarantees, and idempotency

Because a distributed database is built from unreliable messages and independent clocks, every operation it exposes carries an explicit **ordering and consistency guarantee**, and a competent engineer reads those guarantees the way a lawyer reads a contract. Does a write become visible to *my own* subsequent reads (read-your-writes)? Do two clients see writes in the same order (sequential/linearizable) or possibly different orders (eventual)? Is a range scan a consistent snapshot or a smear of independent point reads? The database's documentation states these guarantees, and — per AGENTS.md — any API you build on top of it should state them too. A vague guarantee is a latent bug: it means someone, someday, will assume more than the system promises.

**Idempotency** is the companion property that makes all of this survivable under retries. Networks lose acknowledgments, so clients retry, so the database may receive the same write twice. If a write is idempotent — applying it twice has the same effect as applying it once — then at-least-once delivery is safe. A `put(key, value)` is naturally idempotent (setting `x = 5` twice leaves `x = 5`); an increment (`x += 1`) is *not*, and retrying it double-counts. Distributed databases achieve effectively-once semantics by combining at-least-once delivery with idempotency: either the operation is naturally idempotent, or it carries a unique request ID the server deduplicates. Whenever you design an operation for a distributed store, ask first: "is this safe to retry?" If not, make it so with a version check, a conditional write (compare-and-set), or a dedup key.

The three techniques for making a non-idempotent operation safe are worth distinguishing because they apply in different situations. A **version check** (optimistic concurrency: "update only if the current version is what I last read") makes an update idempotent by rejecting stale retries — the second application of the same update finds the version already advanced and no-ops. A **conditional write** or **compare-and-set** ("insert only if absent," "set to X only if currently Y") makes creation and state transitions idempotent by making the operation conditional on a state that the first successful application changes. A **dedup key** (a unique request ID the server records and checks) makes *any* operation idempotent by remembering which requests it has already processed and ignoring duplicates — the most general technique, at the cost of storing and expiring the dedup records. Reaching for the right one — version checks for updates, conditional writes for creates and transitions, dedup keys for genuinely non-idempotent side effects — is a core skill for building correct clients atop a distributed store, and it is what converts the database's at-least-once delivery into the effectively-once semantics applications actually want.

A final note on guarantees: the strongest guarantee a system *can* provide is often not the one you should *rely on by default*, because relying on a strong guarantee couples your correctness to that guarantee holding under all conditions, including failures and misconfigurations. Defensive application design assumes the weakest plausible guarantee and adds its own safety nets — idempotency, reconciliation, invariant checks — so that even if the database briefly behaves more weakly than documented (a misconfigured consistency level, a replication lag spike, a bug), the application does not silently corrupt data. This belt-and-suspenders posture is not paranoia; it reflects hard-won experience that distributed systems fail in surprising ways, and that the application layer is the last line of defense for data integrity. The database's guarantees are a foundation to build on, not a substitute for defensive design.

### 1.9 Putting the layers together

It helps to see the whole stack at once, because a real distributed database is a layering of the ideas above, each built on the one below. At the bottom is the **local storage engine** (LSM or B-tree) that persists bytes on one node with crash recovery via a WAL. Above it sits **replication**, which keeps several nodes' storage engines in agreement using quorums or consensus. Above that sits **partitioning**, which shards the keyspace across many such replicated groups. Above that sits the **transaction and query layer**, which composes multi-key, multi-shard operations with some isolation level and exposes SQL or a key-value API. And threaded through all of it are **clocks and ordering** (logical, physical, or TrueTime) that give operations a consistent order.

The genius — and the difficulty — of database design is that these layers interact. The storage engine's write pattern affects replication throughput. The partitioning scheme affects which transactions stay single-shard (cheap) and which go cross-shard (expensive 2PC). The clock discipline affects which isolation levels are achievable and how much latency a commit costs. A change at one layer ripples through the others. For instance, switching from an LSM to a B-tree engine changes write throughput, which changes how quickly replicas can keep up, which changes how aggressive your replication and quorum settings can be, which changes your consistency and latency envelope — a single low-level swap felt all the way up at the API. Similarly, choosing serializable isolation at the top forces the transaction layer to detect more conflicts, which forces more coordination across shards, which is felt as latency the storage engine can do nothing about. This vertical coupling is why "just optimize the slow layer" is often the wrong instinct: the constraint frequently lives elsewhere, and diagnosing distributed-database performance means tracing an effect at one layer back to its cause at another. The engineers who are effective with these systems hold the whole stack in mind at once, precisely because a symptom and its root cause so often live on different floors of the building. This is why the rest of this file does not study the layers in isolation but repeatedly shows how a concrete system — Dynamo, Cassandra, Spanner, CockroachDB — chooses a coherent set of decisions across *all* the layers, and how those choices add up to the system's observable personality.

One more framing device deserves emphasis before we leave the definitions: the difference between a system's *stated* guarantee and its *default* guarantee. Many distributed databases are *tunable* — Cassandra can behave almost like a CP system if you write and read at `ALL`, and almost like a pure AP system if you use `ONE`. Spanner can serve stale-but-fast reads if you explicitly request bounded-staleness reads instead of strong reads. This tunability is a double-edged sword. It is powerful, because one deployment can serve many workloads at the right point on the consistency/latency curve. But it is also a trap, because the *default* is what most code will use, and defaults are frequently weaker than developers assume. A recurring source of production incidents is a team that believed their database was "strongly consistent" because it *can* be, while their actual queries ran at the weak default. The discipline this file tries to instill is to always ask, for every individual operation, "what guarantee did *this* call actually request?" — not "what is the strongest guarantee this system is capable of?"

Finally, it is worth naming the intellectual through-line that unifies the entire subject: **coordination is expensive, so the art of distributed databases is minimizing it without sacrificing correctness.** Every technique in this file is either a way to *avoid* coordination (partition so operations stay local; replicate so reads need not travel; use idempotency so retries need no coordination) or a way to *make necessary coordination cheaper* (quorums instead of unanimity; consensus per small shard instead of globally; commit-wait bounded by tiny `ε`). When you evaluate any design decision, ask how much coordination it requires and whether that coordination is truly necessary for the correctness the application needs. That single question, applied relentlessly, is what separates engineers who merely use distributed databases from those who can design and operate them.

### 1.10 A formal vocabulary for guarantees

Before moving on, it helps to pin down the formal vocabulary that the rest of the file uses loosely, because precise terms prevent the fuzzy reasoning that leads to correctness bugs. A **consistency model** is a contract between the database and the application about which values a read may return given the history of writes. The strongest, **linearizability**, says every operation appears to take effect atomically at some single instant between its invocation and its response, and that these instants respect real time — as if there were a single copy of the data and a single global clock. **Sequential consistency** relaxes the real-time requirement: all clients agree on *some* single order of operations, but that order need not match wall-clock order. **Causal consistency** relaxes further: only causally-related operations (a write and a read that observed it, then a subsequent write) must be seen in order; concurrent operations may be seen in different orders by different clients. **Eventual consistency** is the weakest useful model: it promises only that if writes stop, all replicas *eventually* converge to the same value, with no promise about order or timing in the meantime.

Orthogonal to consistency is the **isolation** contract, which governs how *transactions* (groups of operations) interleave. Consistency is about single-object visibility across replicas; isolation is about multi-object atomicity and interference across transactions. It is a common and costly confusion to conflate the two — a system can be linearizable per object yet offer only weak isolation across multi-object transactions, or offer serializable isolation yet expose stale reads if you opt into weaker consistency for performance. Spanner's headline term **external consistency** is precisely the combination of *serializable isolation* (transactions appear to execute in some serial order) *and* linearizable real-time ordering of that serial order (the serial order respects real time). Keeping these two axes — consistency of objects and isolation of transactions — mentally separate is one of the most clarifying habits you can develop, and it is why §1.7 and §4.4 present isolation levels and consistency models in separate tables rather than one muddled ladder.

A last piece of vocabulary is the distinction between **safety** and **liveness** properties, which AGENTS.md asks you to test separately. A *safety* property says "nothing bad ever happens" — no lost writes, no violated invariants, no two committed transactions in conflicting orders. A *liveness* property says "something good eventually happens" — a write eventually completes, a partition eventually heals and replicas converge, a stuck transaction is eventually aborted or committed. The CAP theorem is fundamentally a statement that under partition you cannot have both a certain safety property (linearizability) and a certain liveness property (availability of every request). Much of the design of distributed databases is choosing which safety properties are inviolable (data must never be silently corrupted) and which liveness properties may be temporarily sacrificed (a request may be refused during a partition). When you evaluate a system, ask separately: what does it *never* let happen, and what does it *eventually* guarantee — because the answers to those two questions define its character more precisely than any marketing label.

---

## 2. Why does it matter?

The first and most obvious reason distributed databases matter is **scale beyond a single machine**. Every single node has a ceiling: a maximum number of CPU cores, a maximum amount of RAM, a maximum disk capacity, and a maximum I/O bandwidth. For a long time, the response to growth was *vertical scaling* — buy a bigger machine — but that path hits both physical and economic walls. The biggest machines are exponentially expensive, and eventually no machine is big enough. Horizontal scaling — adding more commodity machines and spreading the data across them — is the only path that keeps going, and a distributed database is precisely the technology that makes horizontal scaling of *stateful* data possible. Stateless application servers are trivial to scale horizontally; the database, which holds the state everyone depends on, is the hard part, and distributed databases exist to solve it.

The second reason is **fault tolerance and availability**. A single-node database is a single point of failure: when that node's disk dies, the whole service is down and, without backups, data is lost. Replication across independent nodes — and across independent racks, availability zones, and regions — means the service survives the loss of any one of them. For systems that must be available around the clock across the globe (payment networks, messaging platforms, e-commerce), the ability to lose a node, a rack, or an entire data center without downtime or data loss is not a luxury; it is a hard business requirement. Distributed databases turn "the database is down" from a catastrophe into a routine event the system rides through.

The third reason is **latency and geography**. Users are spread around the world, and the speed of light imposes a floor on how fast a request can cross an ocean — roughly 100–150 milliseconds round trip between continents. If all your data lives in one region, users on the far side of the planet suffer that latency on every request. A geo-distributed database places replicas near users, so reads (and, in some designs, writes) can be served locally. This is why systems like Spanner and Cassandra invest so heavily in multi-region replication: proximity is performance, and for interactive applications, latency is a feature users feel directly.

The fourth reason, subtler but increasingly central, is that **distributed databases encode hard-won answers to distributed-systems questions that would otherwise be re-derived (badly) by every application**. Consensus, quorum arithmetic, conflict resolution, MVCC, clock discipline — these are deep, error-prone topics. A mature distributed database packages correct implementations of them behind an API. When you use Spanner's serializable transactions or Cassandra's tunable quorums, you are standing on the shoulders of the Dynamo, Bigtable, Paxos, Raft, and Spanner papers, inheriting years of production hardening. The alternative — bolting ad-hoc replication and consistency onto a single-node database inside your application — is a well-trodden road to subtle, catastrophic data-corruption bugs. Matters of correctness this deep belong in the database, not the application.

Finally, distributed databases matter because **they are where the theory of this entire curriculum becomes real**. Everything you have studied — the CAP theorem, linearizability, Lamport clocks, Raft, quorums — lives, abstractly, in papers and proofs. In a distributed database it becomes a running system serving millions of requests per second, and the trade-offs stop being hypothetical. You *feel* the CAP theorem when a partition makes your CP database reject writes; you *see* eventual consistency when a Cassandra read returns a value that is a few hundred milliseconds stale. Studying distributed databases is how you convert theoretical understanding into the engineering judgment that lets you pick, configure, and operate the right system for a real problem.

There is also a career and organizational dimension worth stating plainly. The database is, in almost every system, the *hardest thing to change* after the fact. Application code can be rewritten in an afternoon; a schema and a partition-key choice, once billions of rows have been loaded, can take months of careful migration to alter, and sometimes cannot be altered at all without downtime the business will not accept. This asymmetry means the decisions covered in this file — AP versus CP, partition-key design, isolation level, storage engine — are among the highest-stakes, most durable technical decisions an engineering organization makes. Getting them right early saves years of pain; getting them wrong early creates a gravitational well that the whole system is then bent around. Understanding distributed databases deeply is therefore not just a matter of making individual queries fast; it is a matter of setting the foundation that everything else in the system is built upon, and doing so at the one moment when the choice is still cheap to make.

A final motivation is *economic*. Data infrastructure is frequently the single largest line item in a technology company's cloud bill, because storage and the machines that serve it must be provisioned for peak load, replicated several times over, and kept running continuously. Every design decision in this file has a cost consequence: a replication factor of five costs more than three; serializable isolation with cross-shard 2PC needs more machines to hit a throughput target than a co-located single-shard design; an LSM store run without enough I/O headroom for compaction requires overprovisioning to avoid latency cliffs. Engineers who understand these mechanisms can achieve the same reliability and performance at a fraction of the cost of those who throw hardware at symptoms they do not understand. In that sense, the material here pays for itself many times over, both in avoided incidents and in avoided spend.

---

## 3. What happens without it?

To appreciate what distributed databases buy you, imagine trying to run a large, always-on, global service on a **single-node database** and cataloguing everything that goes wrong. The exercise is clarifying, because each failure mode maps directly onto a feature that distributed databases were invented to provide.

**Single-node capacity limits.** The first wall you hit is simply *size*. Your dataset grows past what one machine's disks can hold, or your write rate exceeds what one machine's I/O can absorb, or your working set no longer fits in RAM and every query starts hitting disk. There is no software fix for a physical ceiling. Without partitioning, you are stuck: you can buy a bigger machine until you can't, and then you are done. Partitioning across many nodes is the only escape, and a single-node database offers none. This is not a gradual degradation; it is a hard stop that ends the growth of the business the database supports.

**No partition tolerance — because there is nothing to partition.** A single node cannot survive its own failure. When the machine crashes, loses a disk, or is cut off from the network, the entire service is unavailable, and any data not yet flushed to durable storage (or not backed up) is gone. There is no replica to take over, no quorum to reach, no failover. The mean time between failures of a single commodity machine is measured in months; for a service that must be available 99.99% of the time (under an hour of downtime per year), a single node simply cannot meet the bar. Replication across independent failure domains is the answer, and it requires more than one node by definition.

**Lost writes and the durability gap.** Even while it is running, a single-node database has a durability window: a write acknowledged from memory but not yet on disk is lost if the machine crashes in that instant. Single-node systems narrow this window with a WAL and `fsync`, but they cannot eliminate the correlated-failure risk: if that one disk is corrupted, *all* copies of the data (there is only one) are corrupted together. Replication to independent nodes converts a single point of durability failure into a quorum that must fail together — vastly less likely. Without replication, every acknowledged write is one disk failure away from oblivion.

**Hotspots with no relief valve.** On a single node, all traffic hits the same CPU, the same memory, the same disk. A viral event, a celebrity's post, a flash sale — any sudden concentration of load — saturates the single node, and there is nowhere for the excess to go. Latency spikes, timeouts cascade, and the service degrades for *everyone*, not just the users touching the hot data. Distributed databases spread load across partitions and replicas, and can split a hot partition to relieve pressure. A single node has no such relief valve; its only response to overload is to fall over.

Now imagine the opposite mistake: you *do* distribute, but you do it *naively* — you shard by hand, replicate with `cron` jobs that copy files at night, and resolve conflicts by "whoever wrote last, I guess." This is the world before principled distributed databases, and it is a horror show of its own. Nightly file copies mean replicas are hours stale and a mid-day crash loses everything since last night. Hand-rolled conflict resolution silently drops writes when two clients edit the same record. Manual resharding requires downtime and is so painful it is deferred until the cluster is on fire. There is no consistent snapshot for backups, no atomic multi-key operation, no defined isolation level — just a pile of machines that mostly agree, most of the time, until they very publicly don't. The entire discipline of distributed databases exists to replace this chaos with protocols that have *proofs*: quorums that guarantee overlap, consensus that guarantees a single order, MVCC that guarantees consistent snapshots. What happens without distributed databases is that you either cannot grow, or you grow into a system whose correctness no one can reason about — and in production, unreasoned correctness is indistinguishable from data corruption waiting to happen.

It is instructive to trace how each of these failure modes was historically discovered and then designed away, because the history *is* the argument for the abstractions. The earliest large web services scaled by *read replicas*: a single primary took all writes and a fleet of replicas served reads. This bought read scale but not write scale (the primary was still a single point for writes) and introduced *replication lag* (replicas served stale data), which spawned an entire subgenre of application bugs where a user wrote data and then immediately failed to read it back from a lagging replica. The next step was *application-level sharding*: developers manually split data across several independent primaries (users A–M on shard 1, N–Z on shard 2). This bought write scale but pushed every hard problem — resharding, cross-shard queries, cross-shard transactions, rebalancing hot shards — into application code that was written once, under deadline, and never revisited until it broke. Distributed databases are, in large part, the automation and *proving* of exactly these hand-rolled patterns: automatic sharding replaces manual sharding, quorum replication replaces cron-job file copies, and consensus replaces "whoever wrote last, I guess." Each generation absorbed a class of bugs that the previous generation had learned about the hard way, in production, at 3 a.m.

There is also a more subtle cost to living without proper distributed data systems: the *loss of a consistent backup and recovery story*. On a single node, a backup is a snapshot of one machine's disk at one instant — coherent by construction. Across a hand-sharded, hand-replicated fleet, there is no single instant: the shards are backed up at slightly different times, so a restore reconstructs a database that never actually existed, with some shards ahead of others and cross-shard invariants violated. Recovering from a disaster becomes a forensic exercise rather than a routine operation. Real distributed databases provide *consistent snapshots* (often via MVCC timestamps) precisely so that backup, restore, and point-in-time recovery produce a coherent database. The absence of this capability is one of the quieter but most dangerous consequences of skipping principled distribution — it is the kind of gap that stays invisible until the day you desperately need to restore, and discover you cannot restore anything trustworthy.

Consider, too, the *anomalies* an application suffers under naive distribution, because they are precisely the anomalies the formal machinery of this file was invented to prevent. Without a total order on writes, two clients updating the same record concurrently produce a **lost update**: both read the old value, both write their change, and one silently overwrites the other. Without consistent snapshots, a report that reads many rows while writes proceed sees a **read skew** — a self-contradictory mixture of old and new data, such as a financial report where a transfer's debit is visible but its matching credit is not, so the books do not balance. Without atomic multi-key operations, a transfer that debits one account and credits another can crash between the two, leaving money that has vanished from one account without appearing in the other — a violated invariant with real financial consequences. Each of these is not a rare edge case but the *default* behavior of a system that distributes data without the coordination machinery to order and isolate operations. The entire apparatus of consensus, quorums, MVCC, and isolation levels exists to convert these silent, data-corrupting anomalies into either prevented impossibilities or explicit, handleable errors.

The cruelest property of all these failure modes is that they are *silent and probabilistic*. A system missing proper distribution does not crash loudly the moment it is wrong; it works correctly the vast majority of the time and corrupts data only under specific, rare interleavings — a concurrent write here, a crash at exactly the wrong instant there, a clock skew during a partition. This means the flaws survive testing (which rarely reproduces the precise timing), survive code review (the code looks reasonable), and survive months of production (until the unlucky interleaving finally occurs, often under peak load when concurrency is highest). By the time the corruption is discovered, it may have propagated through backups, downstream systems, and business decisions. This is why the disciplined guarantees of real distributed databases are not academic luxuries but practical necessities: they replace "correct almost always, silently wrong occasionally" — the worst possible property for a system of record — with guarantees that either hold always or fail loudly and recoverably.

---

## 4. Side-by-side comparison

The best way to internalize the landscape of distributed databases is to lay the major systems next to each other along the dimensions that actually distinguish them. The tables in this section are dense on purpose: each row is a design decision, and reading across a row shows you how different systems resolved the same tension. Do not memorize the tables; instead, use them to train the reflex of asking, for any new system, "where does it sit on each of these axes?"

### 4.1 The four canonical systems

The four systems below span the design space almost perfectly. Dynamo/Cassandra represent the AP, leaderless, quorum family. Spanner represents CP with globally synchronized clocks. CockroachDB represents CP with Raft-per-range and no special hardware. Bigtable/HBase represent the wide-column, single-master-metadata, range-partitioned lineage that predates and inspired much of the rest.

| Dimension | Dynamo / Cassandra | Google Spanner | CockroachDB | Bigtable / HBase |
|---|---|---|---|---|
| CAP posture | AP (tunable toward CP) | CP | CP | CP (for a given tablet) |
| Data model | Wide-column / key-value | Relational (SQL) | Relational (SQL) | Wide-column (sorted map) |
| Partitioning | Consistent hash + vnodes | Range (splits/tablets) | Range | Range (tablets) |
| Replication | Leaderless quorum `N/R/W` | Paxos groups per split | Raft per range | Single-writer per tablet + GFS/HDFS |
| Ordering source | LWW timestamps / vector clocks | TrueTime (atomic clocks + GPS) | HLC (hybrid logical clocks) | Chubby/ZooKeeper + tablet server |
| Consistency | Eventual → quorum | External consistency (linearizable) | Serializable | Strong per row |
| Transactions | Lightweight / none (LWT) | Full ACID, external | Full ACID serializable | Single-row atomic |
| Conflict handling | Read-repair, hinted handoff, Merkle | Prevented by TrueTime + 2PC | Prevented by Raft + MVCC + 2PC | Prevented by single writer |
| Storage engine | LSM (SSTables) | Colossus + SSTable-like | Pebble (LSM) | SSTable on GFS/Colossus |
| Special hardware | None | Atomic clocks + GPS receivers | None | None (relies on GFS/Chubby) |
| Origin | Amazon 2007 / Facebook 2008 | Google 2012 | Cockroach Labs 2015 | Google 2006 |

The most striking contrast in this table is the **ordering source** row. Dynamo/Cassandra order writes by wall-clock timestamps — cheap, but vulnerable to clock skew (a slow clock can make a newer write lose to an older one). Spanner spent real money on atomic clocks and GPS receivers to *bound* clock uncertainty and turn wall time into a trustworthy ordering primitive. CockroachDB, unwilling to require special hardware, uses hybrid logical clocks and accepts occasional restarts when uncertainty windows overlap. Bigtable sidesteps the whole problem by having a single writer per tablet, so no cross-node ordering of concurrent writes is ever needed. Four systems, four fundamentally different answers to "how do we order writes," and each answer cascades into the system's consistency guarantees.

The **special hardware** row is nearly as revealing, because it captures a genuine philosophical fork in the field. Spanner's willingness to require atomic clocks and GPS receivers reflects Google's position as an operator of its own global infrastructure, where deploying specialized hardware in every data center is feasible. CockroachDB's refusal to require any special hardware reflects its target market: teams running on public clouds and commodity machines who cannot deploy atomic clocks. This single decision — buy tight clock bounds with hardware, or work around loose bounds in software — propagates into every corner of the two systems' designs, from how they order transactions (commit-wait versus uncertainty restarts) to their operational requirements (clock-sync monitoring matters far more for CockroachDB). It is a beautiful example of how a constraint at the very bottom of the stack (what clocks you can assume) shapes the entire system above it, and it should make you attentive, whenever you evaluate a distributed database, to the *assumptions it makes about its environment* — because those assumptions determine whether it will work in yours.

Bigtable and HBase deserve their column in this table as the *ancestors* whose design decisions echo through everything to their right. Bigtable pioneered the sorted, range-partitioned, wide-column model with SSTable storage on a distributed file system (GFS), a single master for metadata and tablet assignment, and Chubby (a Paxos-based lock service) for coordination — a template that HBase reimplemented on Hadoop's HDFS. Their key architectural choice, a *single writer per tablet*, sidesteps the concurrent-write ordering problem entirely: because only one server owns a tablet at a time, there is never a need to reconcile concurrent writes to the same data, and strong per-row consistency comes for free. The cost is that the tablet server is a single point of write availability for its tablet (failover requires reassigning the tablet, briefly unavailable) — a CP choice. Studying Bigtable clarifies how much of the modern landscape is variation on its themes: Cassandra borrowed its storage engine and data model while replacing its coordination with Dynamo-style leaderlessness; Spanner kept its range-partitioned SSTable heritage while replacing single-writer tablets with Paxos groups and adding TrueTime. The lineage is unmistakable once you see it.

HBase, as the open-source reimplementation of Bigtable on the Hadoop stack, is worth a separate mention because it made these ideas widely accessible and because its architecture teaches the coordination story cleanly. HBase splits tables into *regions* (range partitions) served by *RegionServers*, uses *ZooKeeper* (a Paxos/Zab-based coordination service) for cluster membership and master election, and stores its data as HFiles (SSTables) on HDFS, which provides the underlying replication. This separation — HBase handles the database logic while HDFS handles block replication and durability — is a clean example of *layering*: the database layer need not implement replication itself because it delegates to a replicated file system, much as Bigtable delegated to GFS. The trade-off is a dependency on a whole Hadoop ecosystem and the latency of going through HDFS, which is part of why cloud-native and standalone systems (Cassandra, ScyllaDB, CockroachDB) that integrate storage and replication more tightly have gained ground. Still, HBase remains a widely-deployed embodiment of the Bigtable design and a valuable study in how coordination (ZooKeeper), the database layer (RegionServers), and replicated storage (HDFS) compose into a working distributed database.

### 4.2 Storage engines: LSM-tree vs. B-tree

| Property | LSM-tree | B-tree |
|---|---|---|
| Update strategy | Append-only; supersede on compaction | In-place page overwrite |
| Disk write pattern | Sequential (fast on HDD & SSD) | Random page writes |
| Durability mechanism | WAL + memtable flush | WAL / redo log + page write |
| Read cost | Memtable + N SSTables (+ Bloom filter) | O(log n) page reads |
| Write amplification | High (compaction rewrites) | Lower per write |
| Read amplification | Higher (mitigated by Bloom filters) | Low, predictable |
| Space amplification | Extra versions until compaction | Fragmentation / half-full pages |
| Compaction/vacuum cost | Ongoing background I/O | Occasional rebalancing |
| Concurrency-friendliness | Immutable SSTables → lock-free reads | Page latches / crabbing |
| Ideal workload | Write-heavy ingest, time-series, logs | Read-heavy OLTP, point updates |
| Examples | RocksDB, LevelDB, Cassandra, ScyllaDB | InnoDB, Postgres, SQLite, LMDB |

The deep reason LSM-trees became dominant in the distributed world is the **write pattern**. Distributed databases must absorb enormous, sustained write throughput — replication multiplies every client write by the replication factor, so a cluster taking a million client writes per second may be doing three million internal writes. Sequential appends are dramatically faster than random in-place updates, especially historically on spinning disks and still meaningfully on SSDs (where random writes cause write amplification at the flash-translation layer). B-trees, by contrast, keep reads predictable and are the right call when the workload is dominated by point lookups and small updates. The immutability of SSTables is also a concurrency gift: because an SSTable never changes after it is written, readers need no locks against writers, which fits the "share memory by communicating" ethos and eliminates a whole class of latch contention.

The historical driver behind LSM's rise is worth naming because it explains a shift that might otherwise seem arbitrary. B-trees were designed in an era of spinning disks where the dominant cost was *seek time* — moving the disk head to a random location — and B-trees minimized reads (few seeks per lookup) at the cost of random-write seeks. As write volumes exploded with the web and as SSDs changed the economics (no seek time, but a *write endurance* and write-amplification penalty at the flash layer), the calculus shifted: sequential writes became dramatically preferable, and the LSM's append-then-merge pattern, which turns random writes into sequential ones, became the winning strategy for write-heavy systems. The lesson is that storage-engine design is not timeless; it tracks the physics and economics of the underlying media. Today's balance favors LSM for high-ingest distributed workloads and B-trees for read-latency-sensitive ones, but the arrival of new media (persistent memory, computational storage, faster NVMe) could shift the balance again, which is why understanding the *reasons* behind each design matters more than memorizing today's verdict.

That said, the pendulum has not swung entirely to LSM, and it is worth resisting the fashion of assuming LSM is always the modern, correct choice. B-trees retain decisive advantages for a large class of workloads: their read amplification is low and *predictable* (exactly one path from root to leaf, no dependence on how many SSTables happen to exist or how recently compaction ran), which matters enormously for latency-sensitive point-read workloads where tail latency is the metric that counts. B-trees also excel at *range scans over the primary key* because the leaves are linked in sorted order, giving a clean sequential scan without merging across files. And for workloads where each key is updated many times, a B-tree's single in-place slot avoids the LSM's accumulation of superseded versions that must be compacted away. The honest summary is that LSM won the *distributed, write-heavy, high-ingest* segment decisively, while B-trees remain the right answer for *read-heavy, latency-sensitive, update-in-place* workloads — which is why the world's most-deployed transactional engines (InnoDB, Postgres's heap-with-B-tree-indexes) remain B-tree based. Choosing between them by workload, not by fashion, is the mark of an engineer who understands the trade rather than following a trend.

Modern engines increasingly blur the line, which is worth knowing so you are not surprised by hybrids. Some B-tree engines adopt LSM-like techniques — for instance, buffering updates and applying them in batches (fractal trees, Bε-trees) to reduce random write I/O — while some LSM engines add B-tree-like structures for their upper levels or use sophisticated Bloom-filter and cache designs to make reads nearly B-tree-fast. The RUM conjecture guarantees these hybrids cannot escape the fundamental trade-off — they still optimize at most two of read, update, and memory amplification — but they can move the balance point to suit a particular workload. When you evaluate a storage engine, then, "LSM or B-tree?" is only the first question; the second is "*where on the RUM triangle* has this engine, with this configuration, been placed?" — and that placement, not the engine family label, is what determines how it will behave on your workload.

### 4.3 Isolation levels and the anomalies they forbid

| Level | Dirty write | Dirty read | Read skew (non-repeatable) | Phantom | Lost update | Write skew |
|---|---|---|---|---|---|---|
| Read uncommitted | ✅ prevented | ❌ allowed | ❌ | ❌ | ❌ | ❌ |
| Read committed | ✅ | ✅ | ❌ | ❌ | ❌ | ❌ |
| Snapshot isolation | ✅ | ✅ | ✅ | ✅* | ✅ (first-committer-wins) | ❌ |
| Serializable | ✅ | ✅ | ✅ | ✅ | ✅ | ✅ |

The single most important cell in this table is the **write skew** column: snapshot isolation permits it, serializable forbids it, and this is the gap that fells so many production systems. Write skew occurs when two transactions each read an overlapping dataset, each check an invariant that currently holds, and each write based on a premise the other is about to invalidate — for example, two on-call doctors each checking "at least one other doctor is on call" and each taking themselves off call, leaving zero. Both transactions read a valid snapshot, both commit, and the invariant is violated. No amount of MVCC snapshot reading catches it, because neither transaction wrote to a row the other read. Only serializable isolation — via serializable snapshot isolation (SSI), locking, or Spanner-style timestamp ordering — closes this gap.

The three mechanisms for achieving serializability are worth distinguishing because they have very different performance and behavioral profiles. **Two-phase locking (2PL)** — the classic approach — takes read and write locks and holds them until commit; it is pessimistic (it prevents conflicts by blocking) and can suffer deadlocks that a detector must resolve, but it never aborts due to false positives. **Serializable snapshot isolation (SSI)** — used by Postgres and CockroachDB — runs transactions optimistically on MVCC snapshots and *tracks read/write dependencies*, aborting a transaction only if it detects a "dangerous structure" (a specific pattern of read-write dependencies that could produce a non-serializable outcome); it never blocks readers but can abort transactions that would have been fine, so it trades occasional false-positive aborts for high concurrency. **Timestamp ordering** — Spanner's approach — assigns each transaction a timestamp and uses TrueTime plus locking to ensure the timestamp order is a valid serial order. Each mechanism reaches the same correctness guarantee — a serializable schedule — by a different route, and the choice affects whether your application sees deadlocks (2PL), serialization-failure aborts (SSI), or commit-wait latency (Spanner). Knowing which mechanism your database uses tells you what failure mode to code your retry logic against.

Isolation anomalies form a partial order that is worth having memorized, because it lets you reason about what a given level does and does not prevent without consulting a table. Reading uncommitted data (dirty read) is the crudest anomaly, prevented by even read committed. A value changing between two reads in one transaction (non-repeatable read) is subtler, prevented by snapshot isolation. A set of rows changing because another transaction inserted matching rows (phantom) is subtler still. And write skew — two transactions writing to disjoint rows based on overlapping reads — is the most subtle, prevented only by full serializability. The progression is one of increasing subtlety, and it is no accident that the anomalies hardest to reason about are also the ones that survive to the highest isolation levels and cause the most insidious production bugs. When you choose an isolation level, you are choosing exactly how far up this ladder of subtlety your application is protected, and every rung you decline to climb is an anomaly your application code must either tolerate or prevent by other means.

### 4.4 Consistency models

| Model | Guarantee | Cost | Who provides it |
|---|---|---|---|
| Eventual | Replicas converge *eventually*; no ordering promise | Cheapest, always available | Dynamo/Cassandra default |
| Read-your-writes | You see your own writes | Sticky routing or quorum | Session-consistent stores |
| Monotonic reads | Never go backward in time | Session tracking | Cassandra with care |
| Causal | Causally related ops seen in order | Vector clocks / dependencies | COPS, MongoDB causal sessions |
| Sequential | All clients see one order (not necessarily real-time) | Consensus | Some Raft configs |
| Linearizable | One order matching real time | Consensus + read coordination | Spanner, CockroachDB, Cassandra `SERIAL` |
| External consistency | Linearizable across the *whole* database, globally | TrueTime + commit-wait | Spanner |

The ladder here climbs from "almost no promise" to "the strongest promise physically achievable." Each rung up costs latency, availability, or hardware. Eventual consistency is free and always available but forces the application to tolerate stale and conflicting reads. Linearizability requires a consensus round trip on writes and careful read coordination. External consistency — Spanner's crown jewel — requires atomic clocks and a deliberate `commit-wait` delay. The engineering art is to demand the *weakest* model that still makes the application correct, because every rung above that is latency and availability you paid for and did not need.

A frequent confusion this ladder resolves is the difference between *consistency* in the CAP/distributed-systems sense and *consistency* in the ACID sense — the same word for two unrelated ideas. CAP-consistency (the "C" in CAP) means linearizability: a single, up-to-date view of each data item across replicas. ACID-consistency (the "C" in ACID) means that a transaction takes the database from one valid state to another, preserving application-defined invariants (foreign keys, check constraints) — it is really a property the *application* upholds, not one the database provides by replication. A system can offer strong ACID-consistency (transactions never violate constraints) while offering weak CAP-consistency (reads may be stale), and vice versa. Because the words collide, discussions about "consistency" are perennially muddled; disciplined engineers say "linearizable" or "up-to-date" for the replication sense and "preserves invariants" for the ACID sense, avoiding the overloaded term entirely. When you read a database's documentation, always determine *which* consistency it is claiming, because the same word promises radically different things in the two contexts.

Two intermediate rungs — read-your-writes and monotonic reads — deserve special attention because they are the *session guarantees* that make eventually-consistent systems usable in practice, and they are often exactly what an application needs even when it thinks it needs full linearizability. **Read-your-writes** guarantees that after you write a value, your own subsequent reads see it (or something newer) — the guarantee whose absence produces the maddening "I saved my profile but it still shows the old name" bug. **Monotonic reads** guarantees that successive reads never go backward in time — you never see a newer value and then, on a later read, an older one, which can happen when successive reads hit different replicas with different lag. **Consistent prefix** guarantees you see writes in an order consistent with their causal order, never an effect before its cause. These session guarantees are cheap relative to linearizability (they can be provided by sticky routing or lightweight version tracking rather than consensus on every operation), yet they eliminate the great majority of user-visible consistency bugs. A large fraction of applications that reach reflexively for a strongly-consistent database actually need only these session guarantees layered over an eventually-consistent store — a far cheaper solution that a nuanced understanding of the consistency ladder reveals.

It is worth working a concrete numerical example to make the latency cost of consistency tangible. Suppose replicas sit in three data centers — one in Virginia, one in Oregon, one in Frankfurt — with round-trip times of roughly 60 ms between the US pair and 90 ms from the US to Europe. An *eventual* write to the nearest replica completes in under 1 ms (local disk) and propagates in the background. A *quorum* write requiring a majority (two of three) must wait for the second-fastest replica: from Virginia, that is the 60 ms round trip to Oregon, so the write takes ~60 ms — sixty times slower than the eventual write, purely to gain the overlap guarantee. A *linearizable* write via consensus adds the leader's round trip plus, in Spanner's case, commit-wait of a few milliseconds; if the leader is in Frankfurt and the client in Virginia, the client also pays the 90 ms to reach the leader. The numbers make the trade-off visceral: stronger consistency is not a little more expensive, it is often one to two *orders of magnitude* more expensive in latency, because it converts a local operation into one or more cross-region round trips governed by the speed of light. This is why the discipline of demanding the weakest sufficient model is not pedantry — it is frequently the difference between a snappy application and a sluggish one.

The same example illuminates why *read* placement matters as much as write placement. A linearizable read must also coordinate — it cannot simply trust the nearest replica, because that replica might be stale — so it either routes to the leader or performs a quorum read, paying cross-region latency. This is why systems that need fast reads offer weaker read modes: Spanner's bounded-staleness reads and CockroachDB's follower reads let a read be served locally from a nearby replica by accepting data that is a few seconds old. For the enormous class of applications where reading data a few seconds stale is harmless (a product catalog, a user's profile, yesterday's analytics), these weaker read modes recover local-latency reads while reserving expensive strong reads for the few operations that truly need them. Matching each read to the weakest staleness it can tolerate is one of the highest-leverage tuning decisions in a geo-distributed deployment.

### 4.5 Partitioning schemes revisited

| Aspect | Hash partitioning | Range partitioning |
|---|---|---|
| Point lookup | Direct (hash the key) | Direct (locate range) |
| Range scan | Fan-out to all partitions | Efficient (few contiguous partitions) |
| Sequential-key writes | Spread evenly (good) | Hotspot on latest range (bad) |
| Rebalancing granularity | Vnodes / hash buckets | Split & merge ranges |
| Skew handling | Naturally uniform | Needs manual/auto split |
| Secondary indexes | Awkward (global vs. local) | Natural ordered indexes |
| Example default | Cassandra `Murmur3Partitioner` | Bigtable/CockroachDB ranges |

The practical guidance distilled from this table: choose **hash** when your access pattern is dominated by point reads/writes on high-cardinality keys and you fear hotspots (user IDs, session tokens, sensor IDs written randomly). Choose **range** when you need ordered scans and can tolerate — or actively split — hotspots (time-series you query by window, ledgers you read by account-then-date). Many modern systems (CockroachDB, YugabyteDB) let you pick per-table, and some offer *hash-sharded indexes* that prepend a hash bucket to an otherwise sequential key, buying the load-spreading of hashing while retaining some locality within a bucket — a pragmatic hybrid worth knowing.

A dimension that both schemes share, and that deserves its own emphasis, is *rebalancing under growth* — the process by which partitions are redistributed as data and load change. In hash-partitioned systems using consistent hashing with vnodes, rebalancing moves whole vnodes between physical nodes, a coarse but simple operation. In range-partitioned systems, rebalancing is more organic: ranges *split* when they grow too large or too hot, and adjacent small ranges may *merge*, with the resulting ranges reassigned to balance the cluster. The subtlety, common to both, is that rebalancing moves data across the network *while the system is live and serving traffic*, so it must be throttled to avoid saturating the network and starving foreground requests, and it must handle requests that arrive mid-move (routing them to the right place as ownership transfers). A poorly-tuned rebalance can itself cause an incident — the "cure" (moving data to relieve a hotspot) can be worse than the "disease" if it consumes all the bandwidth. This is why mature systems make rebalancing gradual, throttled, and observable, and why operators watch rebalancing activity as closely as they watch query load: it is background work that competes with foreground work for the same finite network and I/O.

---

## 5. How it works — step by step

This section walks through the core mechanisms one at a time, each with a concrete trace or pseudocode. Read them in order; later examples assume the vocabulary of earlier ones.

### 5.1 Dynamo-style tunable quorum read/write

In a Dynamo-style system, every key is replicated to `N` nodes (the "preference list," determined by walking the consistent-hashing ring clockwise from the key's hash). A client sends its request to any node, which becomes the **coordinator** for that request. The coordinator forwards the write to the `N` replicas and waits for `W` acknowledgments before telling the client "success." For a read, the coordinator queries the `N` replicas and waits for `R` responses, then returns the value with the highest version (and, if it noticed staleness, triggers read-repair).

```pseudocode
// Coordinator handling a write for key k with value v
function coordinateWrite(k, v):
    version = newVersionTimestamp()          // wall clock or vector clock
    replicas = preferenceList(k, N)          // N nodes on the ring
    acks = 0
    for r in replicas:                       // send in parallel
        sendAsync(r, Put{k, v, version})
    wait until acks >= W or deadline reached
    if acks >= W:
        return SUCCESS(version)
    else:
        return FAILURE   // could not reach write quorum

// Coordinator handling a read for key k
function coordinateRead(k):
    replicas = preferenceList(k, N)
    responses = []
    for r in replicas:
        responses.append(getAsync(r, k))
    wait until len(responses) >= R or deadline
    winner = highestVersion(responses)
    // read-repair: push winner to any replica that was stale
    for resp in responses:
        if resp.version < winner.version:
            sendAsync(resp.node, Put{k, winner.value, winner.version})
    return winner.value
```

The correctness pivot is the inequality **`R + W > N`**. If read and write quorums must overlap in at least one node, then any read quorum is guaranteed to include a node that participated in the most recent successful write, so the read *can* observe the latest value (assuming version comparison is reliable). With `N = 3`, common configurations are `W = 2, R = 2` (balanced, strongly consistent for reads-after-writes), `W = 3, R = 1` (fast reads, slow/less-available writes), or `W = 1, R = 1` (fast and available but *eventually* consistent, since `R + W = 2 ≯ 3`). Tuning `R` and `W` is how Dynamo-style systems slide along the consistency/availability/latency spectrum without changing code.

It is worth dwelling on *why* the coordinator sends to all `N` replicas but only waits for `W`. Sending to all `N` maximizes durability and freshness: even the replicas beyond the quorum eventually receive the write (in the background), so the data is fully replicated shortly after acknowledgment, and future reads are more likely to find a fresh copy on whichever replicas they happen to contact. Waiting for only `W` minimizes latency and preserves availability: the operation does not stall on the slowest or an unreachable replica. This separation of "send to all, wait for a quorum" is the central trick that lets leaderless systems be both durable and fast — the tail latency of the operation is the latency of the `W`-th fastest replica, not the `N`-th, which under real-world latency distributions is a dramatic improvement because it sheds the slow tail. It is the same statistical insight behind hedged requests and speculative execution: in a system of many replicas, waiting for a majority rather than everyone converts a long-tailed latency distribution into a tight one.

### 5.2 Hinted handoff and read-repair

Two anti-entropy mechanisms keep replicas converging. **Hinted handoff** handles the case where a target replica is *down* at write time. Rather than fail the write (if `W` other replicas acknowledged, the write already succeeded), the coordinator stores a "hint" — a note saying "when node X comes back, deliver this write to it" — on a healthy node. When X recovers, the hint is replayed, and X catches up on the writes it missed. This keeps availability high during transient outages without permanently under-replicating data.

```pseudocode
function coordinateWriteWithHints(k, v, version):
    replicas = preferenceList(k, N)
    for r in replicas:
        if isAlive(r):
            sendAsync(r, Put{k, v, version})
        else:
            healthy = nextHealthyNode(replicas)
            storeHint(healthy, targetNode=r, Put{k, v, version})
    // ... wait for W acks (a stored hint can count if configured) ...

// When a node recovers:
function onNodeRecovered(node):
    for hint in hintsFor(node):
        deliver(node, hint.put)
        deleteHint(hint)
```

**Read-repair** handles the case where replicas have *silently drifted* — perhaps a write reached only `W < N` replicas and the others were never hinted, or a hint was lost. During a read, the coordinator compares the versions returned by the `R` (or all `N`) queried replicas; any replica returning a stale version is sent the winning value. This "repairs on read" means frequently-read keys converge quickly. Rarely-read keys, which read-repair never touches, are handled by a periodic background **anti-entropy** process using Merkle trees (§5.10).

The interplay of these three mechanisms — hinted handoff, read-repair, and Merkle anti-entropy — is what earns eventual consistency the right to be called "eventual" rather than "hopefully someday." Each covers a different failure timescale. Hinted handoff covers *transient* failures on the order of seconds to minutes: a node blips out and comes back, and the hints replay to catch it up quickly, before most reads even notice. Read-repair covers *popular* keys on the timescale of the next read: any divergence on a frequently-accessed key is healed the instant someone reads it. Merkle anti-entropy covers *cold* keys and *long* outages on the timescale of the repair schedule (hours): the keys that are rarely read and the writes that both missed a hint and were never read still converge, because the periodic background comparison finds and reconciles them. Together they form a defense in depth — no single mechanism guarantees convergence alone, but layered they ensure that under any realistic failure pattern, all replicas do converge within a bounded time. Understanding which mechanism covers which scenario is essential to operating these systems: if you disable Merkle repair to save I/O, you have quietly removed the safety net for cold keys, and divergence there can persist indefinitely.

### 5.3 Cassandra gossip and consistency levels

Cassandra nodes discover and monitor each other with a **gossip protocol**: periodically (once per second), each node picks a few random peers and exchanges state — which nodes are up, their tokens (ring positions), their schema version, and load. Gossip is epidemic: information spreads exponentially, so within a few rounds the whole cluster converges on a shared view of membership without any central coordinator. This is how a Cassandra cluster tolerates nodes joining, leaving, and failing without a master to ask.

On top of the `N/R/W` machinery, Cassandra exposes **consistency levels** per query, letting each read or write choose its quorum size by name: `ONE` (`W`/`R` = 1), `QUORUM` (a majority of `N`), `LOCAL_QUORUM` (a majority within the local data center, avoiding cross-DC latency), `EACH_QUORUM`, and `ALL` (`N`). To get read-your-writes across a cluster you typically write and read at `QUORUM` (so `R + W > N` holds), or use `LOCAL_QUORUM` on both sides within a region. The flexibility is the point: a logging table might write at `ONE` for speed, while a user-account table writes and reads at `QUORUM` for correctness — same cluster, per-query tuning.

Gossip protocols reward closer study because they embody a design philosophy that recurs throughout robust distributed systems: *decentralized, probabilistic convergence instead of centralized, deterministic control*. A naive alternative to gossip would be a central membership registry that every node queries — simple, but a single point of failure and a scaling bottleneck. Gossip instead makes every node an equal participant that periodically shares what it knows with a few random peers, and the mathematics of epidemic spread guarantee that any piece of information reaches all `n` nodes in `O(log n)` rounds with overwhelming probability. There is no coordinator to fail, no bottleneck to saturate, and the protocol self-heals: a node that missed an update gets it in a subsequent round from some other peer. The cost is that convergence is *probabilistic and eventual* rather than instantaneous — there is a brief window where different nodes have slightly different views of membership — which is exactly the kind of bounded, eventual guarantee that AP systems are built to tolerate. Gossip is thus philosophically of a piece with the rest of Cassandra: prefer availability and eventual convergence over strong, centralized coordination.

Cassandra's evolution also illustrates how the AP family gradually acquired *selective* strong consistency where applications demanded it. Pure Dynamo-style quorums cannot express operations like "insert this row only if it does not already exist" (a compare-and-set), because there is no serialization point to adjudicate the race between two concurrent inserts. Cassandra added **lightweight transactions (LWT)** that run a Paxos round for exactly these linearizable compare-and-set operations, at `SERIAL` consistency, paying the consensus cost only for the specific operations that need it. This is a pattern worth internalizing: mature AP systems do not abandon their availability-first design, but they offer a narrow, expensive escape hatch to linearizability for the rare operations — unique constraints, leader claims, one-time tokens — where eventual consistency genuinely cannot be made correct. Using LWT for *everything* would forfeit Cassandra's entire performance advantage; using it for the handful of operations that need it is exactly right.

### 5.4 Spanner: TrueTime, commit-wait, and 2PC over Paxos

Spanner's defining innovation is **TrueTime**, an API that returns not a single timestamp but an *interval* `[earliest, latest]` guaranteed to contain the true current time. The interval width — the uncertainty `ε` — is kept small (a few milliseconds) by equipping every data center with GPS receivers and atomic clocks and having servers regularly synchronize against them. `TT.now()` returns `[t - ε, t + ε]`; `TT.after(t)` returns true only when `t` is definitely in the past; `TT.before(t)` only when `t` is definitely in the future.

TrueTime lets Spanner assign **globally meaningful commit timestamps** and thereby achieve **external consistency** (linearizability across the whole database): if transaction T1 commits before T2 starts in real time, then T1's timestamp is less than T2's. The mechanism is **commit-wait**: after a transaction picks a commit timestamp `s = TT.now().latest`, the coordinator *waits* until `TT.after(s)` is true — that is, until it is certain that `s` is now in the past everywhere — before releasing locks and acknowledging. This deliberate delay (on the order of `2ε`) guarantees that no later transaction can be assigned a smaller timestamp, preserving the real-time order.

```pseudocode
// Spanner read-write transaction commit (simplified)
function commit(txn):
    // Phase 1: acquire locks, prepare on each Paxos group (participant)
    for group in txn.participantGroups:
        group.prepare(txn)         // Paxos-replicated prepare record

    // Coordinator picks commit timestamp
    s = TT.now().latest

    // Phase 2: log commit at coordinator via Paxos
    coordinatorGroup.logCommit(txn, s)

    // Commit-wait: ensure s is in the past everywhere
    while not TT.after(s):
        sleep(small)

    // Now safe to release locks and apply
    for group in txn.participantGroups:
        group.applyAndRelease(txn, s)
    return COMMITTED(s)
```

Each shard ("split") in Spanner is itself a **Paxos group**: its replicas run Paxos to agree on the shard's write order, with a long-lived Paxos leader. A single-shard transaction is just a Paxos-committed write. A multi-shard transaction layers **two-phase commit across the Paxos groups**: the coordinator group runs 2PC with the participant groups, and each group's prepare and commit records are themselves Paxos-replicated for durability. So Spanner is "2PC over Paxos over TrueTime" — 2PC for atomicity across shards, Paxos for durability and availability within each shard, and TrueTime for global ordering.

The layering deserves a moment of appreciation because it neatly sidesteps 2PC's classic weakness. Textbook two-phase commit has a notorious flaw: if the coordinator crashes after participants have prepared but before it broadcasts the decision, the participants are *blocked*, holding locks indefinitely, unable to safely commit or abort. Spanner defuses this by making the coordinator's decision itself a *Paxos-replicated* record: the commit decision is durable and highly available because it lives in a consensus group, not on a single fragile coordinator. If the coordinator machine dies, a new leader for the coordinator's Paxos group recovers the decision from the replicated log and drives the commit to completion. This is the general lesson of the CP family: wherever a naive design has a single point of failure or a single point of blocking, wrap it in consensus, and the failure mode becomes a recoverable leader election rather than an indefinite stall. It costs latency, but it converts "blocked forever" into "delayed by an election," which is a trade the CP family is happy to make.

There is one more subtlety about Spanner's reads worth naming, because it shows how TrueTime pays dividends beyond writes. Spanner supports *snapshot reads at a timestamp* that require **no locks and no coordination**: because every write has a globally-meaningful commit timestamp, a read at timestamp `t` can be served by any replica that is caught up to `t`, simply by returning the versions with commit timestamp `≤ t`. This means read-only transactions — often the vast majority of workload — can be served locally from a nearby replica without a consensus round trip, at the cost of reading slightly-in-the-past data. TrueTime is what makes these timestamps globally comparable, so a client can ask for a consistent snapshot across the whole database as of a single instant. This is the deep reason Spanner's investment in clocks pays off: it makes not just strong writes possible, but *cheap, consistent, distributed reads* possible.

### 5.5 CockroachDB: Raft-per-range, MVCC, distributed SQL

CockroachDB partitions the keyspace into **ranges** (~512 MiB each by default), and each range is a **Raft group** with (typically) three or five replicas. All writes to a range go through its Raft leader, which appends them to the Raft log; once a majority of replicas have logged an entry, it is committed and applied to each replica's storage engine (Pebble, an LSM). Ranges split automatically when they grow too large or too hot, and the split ranges get their own Raft groups — this is how CockroachDB scales without a central coordinator and relieves hotspots.

Values are stored with **MVCC**: every write creates a new versioned key `(key, timestamp) → value`, and reads at timestamp `t` see the newest version with timestamp `≤ t`. Timestamps come from **hybrid logical clocks (HLC)** — a physical-time component plus a logical counter — which give a total order that tracks real time closely without requiring atomic clocks. Because CockroachDB lacks TrueTime's tight bound, it uses an **uncertainty interval**: a read may encounter a value whose timestamp falls within the reader's clock uncertainty, in which case it *restarts* the transaction at a higher timestamp to guarantee it does not miss a causally-earlier write. This is the price of not buying atomic clocks.

On top of ranges, MVCC, and Raft sits a **distributed SQL** layer. A SQL query is parsed and planned into a distributed execution plan; operators are pushed down to the nodes that hold the relevant ranges (predicate and projection **pushdown**), and partial results are combined (**scatter-gather**). Transactions get **serializable** isolation by default, enforced through a combination of MVCC, write intents (provisional writes that become permanent on commit), and a timestamp-ordering / conflict-detection scheme that catches write skew. Multi-range transactions use a 2PC-like protocol anchored by a **transaction record** on one range.

The write-intent mechanism deserves elaboration because it is how CockroachDB gets serializable transactions without Spanner's clocks. When a transaction writes a key, it does not write the final value directly; it writes a **write intent** — a provisional value tagged with the transaction's ID and a pointer to its transaction record. Other transactions that encounter an intent look up the transaction record to see whether the writer has committed, aborted, or is still pending; if pending, they may wait or, if the intent is old and the writer looks dead, *push* the transaction (force it to commit at a higher timestamp or abort). On commit, the transaction record flips to `COMMITTED` in a single Raft write, atomically making all its intents authoritative; a background process then rewrites the intents into normal MVCC versions. This "commit is one flip of a record" design gives atomicity across many ranges without a blocking coordinator, echoing Spanner's trick of anchoring the decision in consensus. The uncertainty-interval restart, meanwhile, is CockroachDB's substitute for commit-wait: rather than *wait out* clock uncertainty on every write (which would require tight bounds Spanner buys with hardware), it *detects* the rare case where uncertainty could have hidden a causally-earlier write and restarts that one transaction at a higher timestamp. The net effect is the same correctness — serializable, real-time-respecting transactions — reached by trading Spanner's steady small latency for occasional restart latency, and trading atomic clocks for commodity NTP.

### 5.6 The LSM write path: memtable → WAL → SSTable → compaction

An LSM write follows a fixed, fast path. First, the write is appended to the **write-ahead log (WAL)** on disk for durability — a sequential append, cheap. Second, it is inserted into the in-memory **memtable**, a sorted structure (skip list or balanced tree) that holds recent writes. The write is now durable (in the WAL) and readable (in the memtable), so it can be acknowledged. When the memtable reaches a size threshold, it is *frozen* and **flushed** to disk as an immutable, sorted **SSTable** file, and a fresh memtable takes over. The corresponding WAL segment can then be discarded.

```pseudocode
type LSM struct {
    wal      *WAL
    memtable *SortedMap       // in-memory, sorted by key
    sstables []*SSTable       // immutable, on disk, newest first
    mu       sync.Mutex
}

func (l *LSM) Put(ctx context.Context, key, val []byte) error {
    l.mu.Lock()
    defer l.mu.Unlock()
    if err := l.wal.Append(ctx, key, val); err != nil {  // durability first
        return fmt.Errorf("wal append: %w", err)
    }
    l.memtable.Set(key, val)                              // then in-memory
    if l.memtable.SizeBytes() >= memtableThreshold {
        l.flushLocked(ctx)   // freeze memtable → new SSTable, rotate WAL
    }
    return nil
}

func (l *LSM) Get(ctx context.Context, key []byte) ([]byte, bool) {
    if v, ok := l.memtable.Get(key); ok {                // newest first
        return v, ok
    }
    for _, sst := range l.sstables {                     // newest → oldest
        if !sst.bloom.MayContain(key) {                  // skip via Bloom filter
            continue
        }
        if v, ok := sst.Get(key); ok {
            return v, ok
        }
    }
    return nil, false
}
```

Over time, SSTables accumulate, and a read may have to consult many of them, so a background **compaction** process merges SSTables together: it reads several sorted files, merges them, keeps only the newest version of each key, drops entries marked deleted (**tombstones**), and writes out fewer, larger SSTables. Compaction is what bounds read amplification and reclaims space, but it consumes background I/O — the source of **write amplification** (each byte written may be rewritten several times as it moves through compaction levels). **Bloom filters** attached to each SSTable let reads skip SSTables that definitely do not contain a key, dramatically cutting read amplification for point lookups.

The two dominant compaction strategies are worth distinguishing because they sit at opposite ends of the RUM trade-off and their choice profoundly shapes a system's behavior. **Size-tiered compaction (STCS)** waits until several SSTables of similar size accumulate, then merges them into one larger SSTable; it is write-efficient (data is rewritten fewer times) but read- and space-inefficient (many overlapping SSTables coexist, and a key's old and new versions can live in different tiers until they finally merge, so a read may check many files and space is wasted on superseded data). **Leveled compaction (LCS)** organizes SSTables into levels where, within each level below L0, SSTables have non-overlapping key ranges, so a point read checks at most one SSTable per level; it is read- and space-efficient but write-heavy (data is rewritten more often as it cascades down levels, driving up write amplification). The rule of thumb follows directly: choose leveled compaction for read-heavy workloads that can afford the extra write amplification, and size-tiered for write-heavy ingest workloads that must minimize write amplification and can tolerate more read amplification. Cassandra, RocksDB, and their kin let you choose per-table, and choosing wrong is a frequent cause of either write bottlenecks (LCS on a firehose) or slow reads and disk bloat (STCS on a read-heavy table).

A crucial durability subtlety in the LSM write path is the relationship between the WAL fsync and the acknowledgment. A write is only truly durable once its WAL entry is *flushed to stable storage* (fsync), not merely written to the OS page cache — a power loss between the write and the fsync loses the entry. Systems therefore face a choice: fsync on every write (maximally durable, but the fsync latency is on the critical path of every write) or batch-fsync many writes together (**group commit**, amortizing one fsync across many writes for far higher throughput at the cost of a tiny window where a crash loses the last unsynced batch). This is the same durability-versus-latency trade-off that appears everywhere, now at the disk level: group commit is why LSM engines can sustain enormous write rates, and the size of the "may lose the last few milliseconds of writes on power loss" window is a deliberate, tunable choice. When a distributed database is configured for maximum durability, part of what you are paying for is an fsync on the critical path; when it is fast, part of the speed comes from group commit and a small durability window that replication then backstops.

### 5.7 The B-tree write path: in-place update + WAL

A B-tree write is fundamentally different: it *modifies data in place*. To update a key, the engine locates the leaf page containing that key (traversing a few internal pages), and overwrites the value on that page. To survive a crash mid-write (a page half-written is corruption), the change is first recorded in a **write-ahead / redo log**: the WAL entry is flushed to disk *before* the page is modified, so recovery can replay or complete the change. Splits and merges (when a page overflows or underflows) are likewise logged so they are atomic across a crash.

```pseudocode
function btreePut(key, value):
    logRecord = {op: "update", key, oldValue, newValue}
    wal.appendAndFsync(logRecord)        // WAL before page write (WAL rule)
    page = findLeafPage(key)             // O(log n) internal-page reads
    page.set(key, value)                 // in-place overwrite
    if page.isOverfull():
        splitPage(page)                  // logged, then applied
    bufferPool.markDirty(page)           // flushed to disk later, in background
```

The consequences flow directly from "in-place." Reads are cheap and predictable — a key is always in exactly one place, found in `O(log n)` page reads, with no need to consult multiple files or Bloom filters. There is no compaction and no write amplification from rewriting data through levels (though there is *some* from the WAL and from page-level writes). The costs are that writes are random-access page updates (slower than sequential appends), that concurrency requires **page latches** (short-lived locks) and careful "crabbing" down the tree to avoid corruption, and that in-place updates fragment pages over time. This profile — great reads, adequate writes, strong single-node concurrency — is why B-trees dominate traditional OLTP.

The **WAL rule** — write the log record to durable storage *before* modifying the data page — is worth stating as a principle because it is the foundation of crash recovery in both B-tree and LSM engines, and violating it silently corrupts data. The rule (formally, "write-ahead logging") guarantees that at recovery time, the log contains a record of every change that might have partially reached the data files, so recovery can *redo* committed changes that did not make it to their pages and *undo* uncommitted changes that did. If the page were written before the log, a crash in between would leave a change on disk with no record of it — unrecoverable ambiguity about whether it was committed. The WAL is also what enables *group commit* and *asynchronous page writes*: because durability is established by the log alone, the actual data pages can be written lazily in the background (the "checkpoint" process), decoupling the latency of a commit (one log fsync) from the cost of updating potentially many scattered pages. Every crash-safe storage engine, distributed or not, rests on this single ordering discipline, and it is a direct application of the AGENTS.md principle to persist durable state *before* acting on it.

A frequently-overlooked property of B-trees is their behavior with respect to *durability guarantees and torn writes*. Because a B-tree updates pages in place, and because a page is often larger than the atomic write unit the disk guarantees (a disk may atomically write a 4 KiB sector but a database page might be 8 or 16 KiB), a crash mid-page-write can leave a **torn page** — half old, half new — which is corruption. Databases defend against this in different ways: Postgres writes full page images to the WAL the first time a page is modified after a checkpoint (`full_page_writes`), so recovery can reconstruct the page; InnoDB uses a **doublewrite buffer**, writing each page first to a scratch area and then to its home location, so a torn write in one place is recoverable from the other. These mechanisms add write amplification of their own — the very cost LSM engines were designed to avoid — which is part of why the LSM/B-tree trade-off is more nuanced than "sequential versus random." The B-tree's in-place update is elegant for reads but carries a hidden durability tax that the append-only LSM design sidesteps entirely, since an SSTable is written once and never modified.

The concurrency story also differs in ways that matter at scale. B-trees require **latches** (short-duration locks) on pages during traversal and modification, and the protocol for acquiring and releasing them safely as you descend the tree — "latch crabbing" — is intricate: you hold a child's latch before releasing the parent's, and you must handle splits and merges that change the tree's shape while other threads are traversing it. Under high concurrency, latch contention on the root and upper-level pages can become a bottleneck, which is why high-concurrency B-tree engines invest in techniques like optimistic latch coupling and Bw-trees (lock-free B-tree variants). LSM engines largely escape this because SSTables are immutable — a reader of an SSTable never contends with a writer, since writers only ever create *new* files. The only serialized point is the memtable, and even there many engines use lock-free skip lists. This structural difference is one reason LSM engines often show better tail-latency behavior under heavy mixed concurrency, and it is a concrete instance of the AGENTS.md preference for designs where immutability removes the need for locking.

### 5.8 MVCC and snapshot isolation with timestamps

MVCC stores each logical key as a **chain of versions**, each tagged with the timestamp of the transaction that created it. When a transaction begins, it is assigned a **read timestamp** (its snapshot). Every read it performs returns the newest version whose timestamp is `≤` its read timestamp — so it sees a *consistent snapshot* of the database as of its start, regardless of what other transactions commit meanwhile. Writes create new versions tagged with the transaction's **commit timestamp**, which is not visible to transactions that started earlier.

```pseudocode
// Version chain for key k (newest first):
//   (k, ts=105) -> "v3"     committed at 105
//   (k, ts=072) -> "v2"     committed at 72
//   (k, ts=030) -> "v1"     committed at 30

function mvccRead(k, readTs):
    for version in versionChain(k):        // newest → oldest
        if version.commitTs <= readTs and version.committed:
            return version.value
    return NOT_FOUND

function mvccWrite(txn, k, v):
    // create a provisional (uncommitted) version tagged with txn id
    versionChain(k).prepend({value: v, txnId: txn.id, committed: false})
    // on commit, stamp with commit timestamp and mark committed
```

This gives **snapshot isolation** essentially for free: readers never block writers (they read older versions), writers never block readers, and each transaction sees a stable snapshot (no dirty or non-repeatable reads). Write-write conflicts are resolved by **first-committer-wins**: if two transactions modify the same key, the one that commits second is aborted. What snapshot isolation does *not* prevent is **write skew** (§4.3), because two transactions writing to *different* keys based on *overlapping reads* never conflict on a key. Achieving serializability on top of MVCC requires additional conflict detection — **serializable snapshot isolation (SSI)** tracks read/write dependencies and aborts transactions that would form a dangerous cycle. A crucial operational concern is **MVCC garbage collection**: old versions must be reclaimed once no active transaction can see them, or storage grows without bound (§8).

MVCC's interaction with the storage engine is elegant and worth making explicit, because it explains why LSM engines and MVCC are such a natural pairing. In an LSM store, writes are already append-only and versioned by nature — every write produces a new entry, and old entries are only removed during compaction. MVCC's "keep multiple timestamped versions" requirement therefore costs almost nothing extra on an LSM engine: the versions are just entries with different timestamps in the SSTables, and MVCC garbage collection is folded directly into compaction, which already drops superseded entries. This is one reason distributed databases that need MVCC (for snapshot isolation and consistent distributed reads) so often sit on LSM engines: the engine's fundamental structure already *is* a multi-version log. On a B-tree, by contrast, MVCC requires either storing versions in a separate area (Postgres keeps old row versions in the heap and cleans them with `VACUUM`; MySQL keeps them in an undo log) — an additional mechanism grafted on rather than an intrinsic property. The affinity between append-only storage and multi-version concurrency is a deep structural reason the LSM lineage came to dominate the distributed-database world.

The precise definition of the garbage-collection **low-water mark** deserves care because misunderstanding it causes the unbounded-garbage incidents of §8.6. The low-water mark is the timestamp below which no version can ever again be needed — that is, the read timestamp of the *oldest still-active transaction* (or the oldest snapshot a follower read might use, plus any configured retention for time-travel queries or change-data-capture). Any version whose successor has a commit timestamp at or below the low-water mark is invisible to every current and future reader and may be reclaimed. The critical, non-obvious consequence is that a *single* long-lived reader pins the low-water mark at its start time, preventing garbage collection of *every* version created since — across the whole database, not just the keys that reader touched. This is why an idle-in-transaction session, a forgotten analytics query holding a snapshot, or an overlong batch job can cause database-wide bloat: it is not consuming much itself, but it is holding the low-water mark hostage. Bounding transaction and snapshot lifetimes is therefore not a nicety but a core operational safety requirement for any MVCC system.

### 5.9 Distributed query execution: scatter-gather and pushdown

When a query spans multiple partitions, the database must decompose it into sub-queries, dispatch them to the nodes holding the relevant data, and combine the results. The naive approach — pull all raw rows to a coordinator and process centrally — wastes network bandwidth and coordinator CPU. Modern distributed SQL engines instead **push down** as much computation as possible to the data. **Predicate pushdown** ships the `WHERE` filter to each node so only matching rows travel the network. **Projection pushdown** ships the column list so only needed columns travel. **Aggregation pushdown** computes partial aggregates (partial sums, counts) at each node, so the coordinator only combines small partial results.

```pseudocode
// SELECT region, SUM(amount) FROM orders WHERE ts > T GROUP BY region
function distributedAggregate(query):
    plan = { filter: "ts > T", groupBy: "region", agg: "SUM(amount)" }
    partials = []
    for node in nodesHolding("orders"):        // scatter
        // pushdown: node applies filter + partial group-by locally
        partials.append(node.execLocal(plan))  // returns per-region partial sums
    // gather: coordinator merges partial aggregates
    result = mergePartialAggregates(partials)  // sum the per-node sums per region
    return result
```

This **scatter-gather** pattern is the workhorse of distributed analytics. The scatter phase parallelizes work across nodes; the gather phase combines compact partial results. The efficiency win comes from doing work *where the data lives* and moving only summaries across the network — an application of the shared-nothing principle that the network is the scarce resource.

Not all aggregations push down equally cleanly, and knowing which do is part of writing distributed-query-friendly SQL. **Algebraic** and **distributive** aggregates — `SUM`, `COUNT`, `MIN`, `MAX`, and `AVG` (as a sum-and-count pair) — decompose beautifully: each node computes a partial result and the coordinator combines partials with the same or a related operation, so almost no data moves. **Holistic** aggregates — `MEDIAN`, `COUNT(DISTINCT ...)`, exact percentiles — do not decompose, because you cannot compute a global median from per-node medians; in principle they require gathering all the raw values, which defeats pushdown. Distributed databases handle holistic aggregates either by paying the full data-movement cost or, more commonly, by substituting *approximate* algorithms (HyperLogLog for distinct counts, t-digest for percentiles) whose intermediate states *do* decompose and merge. This is why a `COUNT(DISTINCT)` over a huge distributed table can be dramatically more expensive than a `SUM`, and why approximate-distinct functions exist — they trade a small, bounded error for the ability to push down and merge compact sketches instead of shuffling every raw value. Choosing decomposable or approximate aggregates over holistic exact ones is a concrete way application code can keep distributed analytics fast. For transactional point queries, the analogous idea is *routing*: the coordinator consults the partition map to send the query directly to the one node (or replica set) that owns the key, avoiding fan-out entirely. Well-designed schemas maximize how often queries hit a single partition, because single-partition queries need no scatter-gather and no distributed transaction.

Secondary indexes are where distributed query execution becomes genuinely subtle, and they deserve a paragraph of their own because they are a frequent source of surprise. A secondary index maps a non-partition-key column to the rows containing it, and in a distributed database there are two ways to store it, each with a sharp trade-off. A **local (per-partition) secondary index** stores, on each partition, an index only over the rows that live on that partition. Writes are cheap (index and data are co-located, updated together atomically), but a query on the indexed column must **scatter-gather** across all partitions, because matching rows could be anywhere — this is sometimes called a "scatter-gather index" and it does not scale to large clusters for selective queries. A **global secondary index** is itself a separate table, partitioned by the indexed column, so a query on that column routes to just the partition holding the index entries — a cheap read — but every write to the base table now also writes to a *different* partition (the index), turning a single-partition write into a cross-partition, and possibly transactional, operation. The choice between local and global secondary indexes is the same tension as everything else in this file: local indexes make writes cheap and reads expensive; global indexes make reads cheap and writes expensive. There is no free index in a shared-nothing world.

A recurring hazard in distributed query execution is the **distributed join**, which is where the shared-nothing principle exacts its steepest price. Joining two tables that are partitioned by different keys requires shuffling one or both tables across the network so that matching rows meet on the same node — a **shuffle join** — which can move enormous volumes of data and dominate query time. Query planners fight this with several strategies. A **broadcast join** ships the entire smaller table to every node holding the larger one, avoiding a shuffle of the big table when one side is small enough to replicate cheaply. A **co-located join** exploits schemas where both tables are partitioned by the join key (so matching rows already live together), turning a distributed join into many independent local joins with no shuffle at all. The lesson mirrors partition-key design: if you know two tables are frequently joined, partition them by the same key so the join is co-located, and the difference between a query that finishes in milliseconds and one that shuffles gigabytes across the cluster comes down to that single schema decision.

The cost model for distributed query planning is also fundamentally different from single-node planning, and this trips up engineers who bring single-node intuitions. On one machine, the dominant cost is usually disk I/O and CPU; the planner optimizes to minimize page reads. In a distributed database, the dominant cost is frequently **network transfer and coordination round trips**, so the planner optimizes to minimize data movement and the number of nodes involved. A plan that would be optimal on one machine — say, a nested-loop join that repeatedly probes an index — can be catastrophic when distributed, because each probe becomes a network round trip. Conversely, a plan that looks wasteful on one machine — scanning and hashing an entire table — can be optimal distributed, because it moves data in one large sequential shuffle rather than many small random requests. Understanding that the distributed planner is optimizing a different objective function is essential to reading `EXPLAIN` output from a distributed database and to writing queries that the planner can execute efficiently.

### 5.10 Anti-entropy with Merkle trees

To repair replicas that read-repair never touches (cold keys), Dynamo-style systems run periodic **anti-entropy** using **Merkle trees**. Each replica builds a hash tree over its key ranges: leaves hash individual key-value pairs (or small ranges), and each internal node hashes its children. Two replicas compare trees top-down: if the root hashes match, the replicas are identical and no data need move; if they differ, they descend into the differing subtrees, recursing only where hashes disagree, until they identify the exact leaf ranges that differ — then they exchange only those keys.

```pseudocode
function antiEntropy(replicaA, replicaB, node=root):
    if replicaA.hash(node) == replicaB.hash(node):
        return                         // subtree identical, prune
    if node.isLeaf():
        reconcileKeys(replicaA, replicaB, node.range)  // exchange differing keys
        return
    for child in node.children:
        antiEntropy(replicaA, replicaB, child)         // recurse only where differing
```

The power of Merkle trees is that comparing two datasets of `n` keys costs `O(log n)` hash comparisons *when the datasets are mostly identical* (the common case), instead of `O(n)` to compare every key. Only the divergent leaves trigger actual data transfer. This makes background repair cheap enough to run continuously, ensuring that even keys never touched by a read eventually converge across all replicas — the mechanism that turns "eventual" consistency from a hope into a bounded guarantee.

Merkle trees embody a broadly useful idea worth extracting from this specific context: *hierarchical hashing lets you compare, verify, or synchronize large structures by exchanging tiny summaries.* The same technique underpins Git's object model (a commit's hash summarizes its whole tree), blockchain integrity (a block's Merkle root summarizes all its transactions), and content-addressed storage generally. In every case the trick is identical — hash the leaves, hash the hashes, and a single root hash certifies the entire structure, while the tree shape lets you localize any difference in logarithmic steps. For distributed databases specifically, the practical constraint is that both replicas must build their trees over the *same key-range partitioning* so their trees are comparable, and the tree granularity trades precision against overhead: fine leaves localize differences precisely but make big trees; coarse leaves make small trees but force transferring larger ranges when a difference is found. Tuning that granularity is part of tuning anti-entropy, and recognizing the Merkle pattern when it appears elsewhere is a small piece of transferable systems literacy.

---

## 6. Mental models / diagrams

Diagrams turn the prose above into pictures you can hold in your head. Study each one until you can redraw it from memory; the ability to sketch these on a whiteboard is a reliable sign that you have internalized the mechanism rather than merely read about it.

### 6.1 The consistent-hashing ring with virtual nodes

Keys and nodes are hashed onto a circular keyspace. A key is owned by the first node clockwise from its hash; the next `N-1` nodes clockwise are its additional replicas (the preference list). Virtual nodes (vnodes) place each physical node at many ring positions so load and ownership spread evenly.

```
                    hash space: 0 ........................ 2^64-1 (wraps around)

                              key "cart:42"  (hash lands here)
                                     |
                                     v
        0 ─────A1───B3───C2──────A3──●──B1──────C1───A2───B2───C3──────► (wraps to 0)
                                     │
              preference list for key = walk clockwise:
                    B1 (primary), C1 (replica 2), A2 (replica 3)   ← N=3

        Physical nodes A, B, C each own several vnodes (A1,A2,A3, ...).
        When node D joins, it inserts vnodes D1,D2,... and steals ONLY the
        arcs immediately counter-clockwise of each Dk — not the whole ring.
```

The lesson the picture teaches: adding or removing a node touches only the keys in the arcs adjacent to its vnodes, so rebalancing moves a small, bounded fraction of the data (roughly `1/#nodes`), not the whole dataset. Vnodes ensure those arcs are many and small, so the load a departing node sheds — or a joining node absorbs — is spread across *all* remaining nodes rather than dumped on a single neighbor.

A second insight the ring makes visible is *why naive modulo hashing fails and consistent hashing succeeds*. With `hash(key) mod N`, changing `N` (adding or removing a node) changes the modulus, so *almost every* key maps to a different node — a catastrophic reshuffle that would move the entire dataset every time the cluster resized. Consistent hashing fixes `N` out of the equation: keys map to fixed points on the ring, nodes claim arcs of the ring, and resizing only reassigns the arcs adjacent to the changed node. This is the single property that makes elastic scaling practical: you can add capacity to a live cluster and only a small, bounded fraction of data migrates, rather than the whole dataset churning. The ring diagram, once internalized, makes this feel obvious — the key's position never changes; only which node owns that stretch of ring does — and that intuition is the difference between understanding consistent hashing and merely having heard the term.

### 6.2 The LSM lifecycle: memtable → SSTable → compaction

```
   WRITE ──► WAL (sequential append, durable) ──► Memtable (in-RAM, sorted)
                                                        │  (fills up)
                                                        ▼  flush (immutable)
                                             ┌───────────────────────┐
   Level 0:                                  │ SSTable  SSTable  ...  │  (may overlap)
                                             └───────────┬───────────┘
                                                         │ compaction (merge, drop tombstones)
                                                         ▼
   Level 1:                                  ┌───────────────────────┐
                                             │ SSTable  SSTable       │  (non-overlapping)
                                             └───────────┬───────────┘
                                                         │ compaction
                                                         ▼
   Level 2:                                  ┌───────────────────────┐
                                             │ SSTable ... (10x size) │
                                             └───────────────────────┘

   READ path:  Memtable ─miss─► L0 (Bloom filter) ─miss─► L1 ─miss─► L2 ...
               (newest data checked first; Bloom filters skip SSTables lacking the key)
```

This diagram makes write amplification visible: a single key-value pair may be written to the WAL, flushed into an L0 SSTable, then rewritten into L1 during compaction, then again into L2, and so on — each level roughly 10× larger than the one above. Reads walk from freshest (memtable) to oldest (deepest level), and Bloom filters prune SSTables that cannot contain the key, keeping point-read cost near-constant despite many files.

The diagram also clarifies a frequently-confused point: *where a given key's current value actually lives at any moment*. A key written a millisecond ago is in the memtable; the same key written a minute ago may be in an L0 SSTable; written an hour ago, in L1 or L2. There is no single "home" for a key — its authoritative value is simply the newest version found as the read walks from memtable downward, and a key may have *stale, superseded copies* lingering in deeper levels that compaction has not yet removed. This is why an LSM read must, in the worst case, consult multiple levels, and why the search always proceeds newest-first and stops at the first hit: the first (newest) version found is authoritative, and older copies below it are garbage awaiting compaction. Internalizing "the value is wherever the newest version happens to be, found by walking down" dispels the mistaken mental image of a key having one fixed location, and it explains both why reads need Bloom filters (to avoid fruitless searches through levels lacking the key) and why space amplification exists (old copies coexist with new until merged away).

### 6.3 Spanner TrueTime interval and commit-wait timeline

```
   True (unknowable) instant:                              *
                                          |◄── ε ──►|◄── ε ──►|
   TT.now() returns interval:        [ earliest ...... now ...... latest ]
                                          t-ε              t+ε

   Commit protocol for a read-write txn:
     pick s = TT.now().latest  ───────────────────────────┐
                                                           │
     ...do Paxos commit logging...                         │
                                                           │
     COMMIT-WAIT: sleep until TT.after(s) is TRUE          │ (~2ε)
                                                           ▼
     release locks & acknowledge  ─────────────────► s is now DEFINITELY past

   Guarantee: any txn that starts AFTER this ack picks s' > s.
              => real-time order preserved => EXTERNAL CONSISTENCY.
```

The key insight the timeline conveys: by *waiting out* the uncertainty window before making a commit visible, Spanner guarantees that the commit timestamp `s` is in the past everywhere by the time anyone can observe the commit. Any subsequent transaction is therefore forced to pick a larger timestamp, and the timestamps line up with real time — the essence of external consistency. Smaller `ε` means shorter commit-wait, which is exactly why Spanner spends money to keep `ε` in the low single-digit milliseconds.

The timeline also exposes the failure mode Spanner must guard against: what happens when `ε` grows large. TrueTime's uncertainty widens if a data center's time masters (GPS receivers and atomic clocks) become unavailable or if a server's clock drifts faster than expected between synchronizations. When `ε` grows, commit-wait grows proportionally, so transaction latency degrades — but crucially, *correctness is preserved*, because Spanner always waits out whatever the current uncertainty is. If `ε` were ever to exceed a safety threshold, Spanner would rather slow down (longer commit-waits) or, in the extreme, make a server crash and remove itself than risk assigning a timestamp it cannot vouch for. This is the essence of a *fail-safe* design: when the assumption the system depends on (bounded clock uncertainty) degrades, the system degrades in a safe direction (slower) rather than an unsafe one (incorrect). The timeline diagram, read this way, is not just a picture of the happy path but a reminder that the width of that uncertainty band is a live, monitored quantity, and that the entire correctness of external consistency rests on the band being honestly reported and faithfully waited out.

### 6.4 Raft-per-range key layout in CockroachDB

```
   Keyspace (sorted):  [ aaa ........ mmm ........ zzz ]
                         └── Range 1 ──┘└─ Range 2 ─┘└─ Range 3 ─┘

   Range 1  (keys aaa–iii)        Range 2 (keys iij–qqq)      Range 3 (keys qqr–zzz)
   ┌───────────────────┐          ┌───────────────────┐       ┌───────────────────┐
   │ Raft group R1      │          │ Raft group R2      │      │ Raft group R3      │
   │  leader:  node A   │          │  leader:  node C   │      │  leader:  node B   │
   │  follower: node B  │          │  follower: node A  │      │  follower: node A  │
   │  follower: node C  │          │  follower: node D  │      │  follower: node D  │
   └───────────────────┘          └───────────────────┘       └───────────────────┘

   A write to key "food" → Range 1 → Raft leader node A → replicate to majority → apply.
   A range that grows > 512 MiB or gets too hot SPLITS into two new Raft groups.
```

The diagram shows how CockroachDB avoids any single leader for the whole database: each range has its *own* Raft group with its *own* leader, and leadership is spread across nodes so write load balances. A node is simultaneously a leader for some ranges and a follower for others. This is the structural reason CockroachDB scales writes horizontally: more ranges means more independent Raft groups means more parallel write throughput, with automatic splitting to keep any single range from becoming a bottleneck.

The diagram also reveals how CockroachDB balances a subtler resource: *leadership*. Because each range's writes funnel through its Raft leader, a node that leads too many ranges becomes a write hotspot regardless of how evenly the data is distributed. CockroachDB therefore actively rebalances not just replicas (to spread storage and fault tolerance) but *leaseholders* (to spread the read-and-write serving load), migrating leadership away from overloaded nodes. This adds a dimension beyond the ring-based systems: in a leaderless Dynamo-style store, there is no leadership to balance because any replica serves any request, but in a per-range-consensus system, *which replica holds leadership* is itself a load-balancing decision. The picture of "node A leads range 1 but follows ranges 2 and 3" is thus not incidental — it is the outcome of a continuous optimization that tries to make every node lead roughly its fair share of ranges, so that write load, which concentrates on leaders, spreads evenly across the cluster. Understanding this explains why CockroachDB's performance can shift as it rebalances leadership in response to changing load, and why leaseholder distribution is a metric operators watch.

### 6.5 MVCC version chain and snapshot reads

```
   Logical key: account:alice

   Version chain (newest → oldest), each tagged with commit timestamp:

     [ts=120] balance=90   ← committed by Txn C (withdrawal)
        │
     [ts=100] balance=100  ← committed by Txn B (deposit)
        │
     [ts=055] balance=80   ← committed by Txn A (initial)

   Reader with read_ts = 110:
        walks chain, returns first version with commit_ts <= 110
        => sees [ts=100] balance=100   (does NOT see ts=120; it committed later)

   Reader with read_ts = 130:
        => sees [ts=120] balance=90

   Garbage collection: once no active txn has read_ts < 100,
        versions ts=055 and ts=100 (below the low-water mark) can be reclaimed.
```

This picture makes snapshot isolation concrete: two readers with different read timestamps see different, internally-consistent snapshots of the same key, and neither blocks the writer that created `ts=120`. It also shows the garbage-collection obligation: versions below the oldest active read timestamp (the "low-water mark") are invisible to everyone and must be reclaimed, or the chain grows forever — the unbounded-MVCC-garbage pitfall of §8.

The version chain diagram also illuminates *time-travel queries*, a capability that falls out of MVCC almost for free and that several distributed databases expose. Because old versions are retained (until garbage-collected), a query can ask "what did this data look like at timestamp `t`?" simply by reading with `read_ts = t` — the same snapshot-read machinery that gives ordinary transactions their consistent view. This powers features like Spanner's and CockroachDB's `AS OF SYSTEM TIME` queries, which read a consistent snapshot at a past instant without locking or interfering with current writes, ideal for reporting, backups, and debugging ("show me the state before the bad deploy"). The catch, visible in the diagram, is that time-travel is only possible for timestamps *above* the garbage-collection low-water mark — you can travel back only as far as the retention window keeps versions. Extending that window (to allow deeper time-travel or longer-running backups) means retaining more versions, which costs storage and delays garbage collection. Thus the same knob — how long to keep old versions — trades storage and GC pressure against how far back in time you can read, a trade the version chain makes concrete.

---

## 7. Code snippet

Below is a complete, race-free Go implementation of a Dynamo-style **tunable-quorum coordinator**. It writes to `N` replicas, waits for `W` acknowledgments (or a context deadline), and on reads gathers `R` responses, picks the highest version, and performs asynchronous read-repair on stale replicas. It follows AGENTS.md: every RPC carries a `context.Context` deadline, shared state is protected, writes are idempotent (a `Put` with a `(value, version)` is safe to replay), and quorum sizes are explicit with `R + W > N` documented.

```go
// Package quorum implements a Dynamo-style tunable-quorum coordinator.
//
// Guarantees:
//   - Consistency: if configured with R + W > N, a successful read observes
//     the latest successful write (read-your-writes), because read and write
//     quorums overlap in at least one replica.
//   - Ordering: last-write-wins by (Version, then replica ID as tiebreak).
//   - Delivery: at-least-once to replicas; Put is idempotent, so retries and
//     read-repair are safe.
package quorum

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
)

// Versioned is a value plus its logical version (e.g., an HLC timestamp).
type Versioned struct {
	Value   string
	Version uint64
	NodeID  int // tiebreaker for equal versions (deterministic LWW)
}

// Replica is the minimal interface a storage node must satisfy.
type Replica interface {
	ID() int
	Put(ctx context.Context, key string, v Versioned) error
	Get(ctx context.Context, key string) (Versioned, bool, error)
}

// Coordinator fans requests out to N replicas with quorum W (write) / R (read).
type Coordinator struct {
	replicas []Replica // len(replicas) == N
	w        int       // write quorum
	r        int       // read quorum
}

// NewCoordinator validates the quorum configuration up front.
func NewCoordinator(replicas []Replica, w, r int) (*Coordinator, error) {
	n := len(replicas)
	if w <= 0 || r <= 0 || w > n || r > n {
		return nil, fmt.Errorf("invalid quorum: N=%d W=%d R=%d", n, w, r)
	}
	if r+w <= n {
		// Not an error, but the caller loses read-your-writes; make it loud.
		return nil, fmt.Errorf("R+W must exceed N for strong reads: N=%d W=%d R=%d", n, w, r)
	}
	return &Coordinator{replicas: replicas, w: w, r: r}, nil
}

// Write sends v to all N replicas and returns once W acknowledge (or ctx ends).
func (c *Coordinator) Write(ctx context.Context, key string, v Versioned) error {
	type result struct{ err error }
	results := make(chan result, len(c.replicas)) // buffered: no goroutine leak

	for _, rep := range c.replicas {
		rep := rep
		go func() {
			results <- result{err: rep.Put(ctx, key, v)} // idempotent Put
		}()
	}

	acks, errs := 0, 0
	for i := 0; i < len(c.replicas); i++ {
		select {
		case <-ctx.Done():
			return fmt.Errorf("write to %q: %w", key, ctx.Err())
		case res := <-results:
			if res.err != nil {
				errs++
				if len(c.replicas)-errs < c.w {
					return fmt.Errorf("write quorum unreachable for %q", key)
				}
				continue
			}
			acks++
			if acks >= c.w {
				return nil // W acks reached; remaining Puts continue in background
			}
		}
	}
	return errors.New("write: exhausted replicas before reaching W")
}

// Read gathers R responses, returns the highest version, and repairs stale replicas.
func (c *Coordinator) Read(ctx context.Context, key string) (Versioned, error) {
	type reply struct {
		v     Versioned
		found bool
		from  Replica
		err   error
	}
	replies := make(chan reply, len(c.replicas))

	for _, rep := range c.replicas {
		rep := rep
		go func() {
			v, found, err := rep.Get(ctx, key)
			replies <- reply{v: v, found: found, from: rep, err: err}
		}()
	}

	var gathered []reply
	got := 0
	for i := 0; i < len(c.replicas) && got < c.r; i++ {
		select {
		case <-ctx.Done():
			return Versioned{}, fmt.Errorf("read %q: %w", key, ctx.Err())
		case rp := <-replies:
			if rp.err != nil {
				continue
			}
			gathered = append(gathered, rp)
			if rp.found {
				got++
			}
		}
	}
	if got < c.r {
		return Versioned{}, fmt.Errorf("read quorum not reached for %q", key)
	}

	winner := highest(gathered)
	c.readRepair(ctx, key, winner, gathered) // async, best-effort
	return winner, nil
}

// highest picks the winning version: larger Version wins; NodeID breaks ties.
func highest(rs []reply) Versioned {
	found := make([]Versioned, 0, len(rs))
	for _, r := range rs {
		if r.found {
			found = append(found, r.v)
		}
	}
	sort.Slice(found, func(i, j int) bool {
		if found[i].Version != found[j].Version {
			return found[i].Version > found[j].Version
		}
		return found[i].NodeID > found[j].NodeID
	})
	return found[0]
}

// readRepair pushes the winning value to any replica that was stale or missing.
func (c *Coordinator) readRepair(ctx context.Context, key string, w Versioned, rs []reply) {
	var wg sync.WaitGroup
	for _, r := range rs {
		if r.found && r.v.Version >= w.Version {
			continue // already current
		}
		rep := r.from
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = rep.Put(ctx, key, w) // idempotent; ignore best-effort error
		}()
	}
	wg.Wait()
}
```

The design choices worth calling out: channels are **buffered to the replica count** so that late-arriving goroutines never block and leak after the quorum is reached; the winner selection is **deterministic** (version, then node ID) so all coordinators agree on the same winner — critical for convergence; `Put` is treated as **idempotent**, which is what makes both retries and read-repair safe under at-least-once delivery; and every replica call receives the caller's `ctx`, so a client deadline propagates all the way down and no operation blocks forever. Run it under `go test -race` to confirm the concurrent fan-out is free of data races.

A few limitations of this teaching implementation are worth naming so you do not mistake it for production-ready. It compares versions by a single monotonic number, which is fine when versions come from a hybrid logical clock with a deterministic tiebreak but would be unsafe with raw wall-clock timestamps subject to skew (§8.1); a production coordinator would prefer HLC timestamps or vector clocks. It does not implement hinted handoff — a real coordinator would store hints for unreachable replicas rather than merely counting them as failures — nor sloppy quorums, nor a Merkle-based background repair; those are the mechanisms of §5.2 and §5.10 that this snippet leaves as exercises. It also treats read-repair as best-effort and synchronous within the read; a production system would often make repair fully asynchronous to avoid adding its latency to the read path, and would rate-limit repair traffic. Finally, it assumes a static membership; handling nodes joining and leaving (and the quorum-overlap subtleties of §8.2) requires integrating with a membership/gossip layer. These omissions are deliberate — the snippet isolates the *quorum and read-repair core* so it can be understood in one screen — but knowing what a real system adds around that core is part of understanding the whole.

## 7b. Worked example (trace, step by step)

Let us trace a concrete quorum write and read with `N = 3`, `W = 2`, `R = 2` (so `R + W = 4 > 3 = N`, guaranteeing overlap). The three replicas are R1, R2, R3. We follow a write while R3 is down, a hinted handoff, and a later read that triggers read-repair. Timestamps are logical HLC values.

**Initial state (all replicas agree):**

```
   key = "user:7:email"
   R1: value="a@x.com"  version=50
   R2: value="a@x.com"  version=50
   R3: value="a@x.com"  version=50   (about to crash)
```

**Step 1 — Client issues a write `email = "b@y.com"` at version 60.** The coordinator (say R1) fans out `Put(email, "b@y.com", v=60)` to R1, R2, R3 in parallel, with a 200 ms context deadline.

**Step 2 — R3 is down.** R1 and R2 apply the write and acknowledge; R3's RPC times out. The coordinator has 2 acks, which meets `W = 2`, so it returns SUCCESS to the client at wall-clock `t = 12:00:00.180`. Crucially, the write is *durable and acknowledged* even though only 2 of 3 replicas have it.

```
   After Step 2:
   R1: value="b@y.com"  version=60   ✅ current
   R2: value="b@y.com"  version=60   ✅ current
   R3: (down)           version=50   ❌ stale/missing the write
```

**Step 3 — Hinted handoff recorded.** Because R3 was unreachable, the coordinator stored a hint on a healthy node (say R2): "when R3 returns, deliver `Put(email,"b@y.com",v=60)`." This hint is a note, not yet applied to R3.

**Step 4 — R3 recovers at `t = 12:00:05`.** The gossip layer marks R3 up. R2 replays its hint: it sends `Put(email,"b@y.com",v=60)` to R3. R3 applies it (60 > 50, so it wins) and R2 deletes the hint.

```
   After Step 4 (hint delivered):
   R1: v=60   R2: v=60   R3: v=60      all converged via hinted handoff ✅
```

Now suppose instead that the hint was **lost** (the node holding it also crashed before delivery). R3 comes back still holding `version=50`. This is where **read-repair** saves us:

**Step 5 — Client reads `email` with `R = 2`.** The coordinator queries all three; suppose the two fastest responses are from R3 (`v=50`) and R1 (`v=60`). That is `R = 2` responses.

```
   Read responses gathered:
     R3 → value="a@x.com"  version=50   (stale!)
     R1 → value="b@y.com"  version=60   (current)
   Winner = highest version = 60 ("b@y.com")
```

**Step 6 — Coordinator returns `"b@y.com"` to the client** (correct, because the read quorum of 2 overlapped the write quorum of 2 — R1 was in both). This is the `R + W > N` guarantee in action: even with a stale replica in the read set, at least one current replica was guaranteed to be present.

**Step 7 — Read-repair fires.** The coordinator noticed R3 returned `version=50 < 60`, so it asynchronously sends `Put(email,"b@y.com",v=60)` to R3. R3 applies it. Now all three replicas hold `version=60` again — the read healed the divergence.

```
   Final state (converged via read-repair):
   R1: v=60   R2: v=60   R3: v=60      ✅
```

The trace demonstrates three guarantees working together. **`R + W > N`** ensured the read saw the latest write despite a stale replica. **Hinted handoff** would have healed R3 proactively if the hint survived. **Read-repair** healed R3 reactively when the hint was lost. And because `Put(value, version)` is **idempotent**, all these redundant deliveries — the original write, the hint replay, the read-repair — are safe: applying `v=60` any number of times leaves R3 at `v=60`. Notice too the subtle danger avoided: if versions were compared by *wall-clock timestamp* and R3's clock were fast, a stale write could have carried a *higher* timestamp and won — the last-write-wins clock-skew pitfall we examine in §8.

It is illuminating to replay the same trace under a *weaker* configuration to feel the difference the quorum arithmetic makes. Suppose we had chosen `W = 1, R = 1` (so `R + W = 2 ≤ 3 = N`, violating the overlap condition). In Step 1, the write would succeed after just R1 acknowledged, leaving both R2 and R3 potentially stale. In Step 5, a read at `R = 1` might contact only R3 (still holding `version=50`) and return the *stale* `"a@x.com"` with no indication anything is wrong — a read-your-writes violation. The data would still converge eventually (read-repair and anti-entropy would run over time), but at any given instant a read could observe stale data. This is not a bug; it is the *defined behavior* of `R + W ≤ N`, and it is exactly the trade a system makes when it prioritizes latency and availability over immediate consistency. Replaying the trace both ways drives home that the single inequality `R + W > N` is the dial that determines whether the trace above returns fresh or possibly-stale data, and that the choice is the application's to make per its tolerance for staleness.

The trace also quietly demonstrates why *idempotency is not optional* in this design. Count the number of times `version=60` is delivered to some replica across the full scenario: the original fan-out (to R1 and R2), the hinted-handoff replay (to R3), and the read-repair (to R3 again). If applying a write were *not* idempotent — if, say, the operation were "append to a list" rather than "set to a value" — these redundant deliveries would corrupt the data, adding the same entry multiple times. Because `Put(value, version)` is idempotent, every redundant delivery is harmless: R3 ends at `version=60` whether it receives the write once or three times. This is the concrete payoff of the AGENTS.md rule to prefer idempotent operations so retries are safe under at-least-once delivery — the entire convergence machinery of hinted handoff and read-repair *depends* on it, and a non-idempotent operation would make the whole edifice unsafe.

## 7c. Real-world case studies

The case studies below are chosen because together they teach the whole design space through concrete, battle-tested systems rather than abstractions. Read each not as a product description but as a set of *answered questions*: how does this system partition, how does it replicate, how does it order writes, what consistency does it offer by default, and what did it give up to get there? The answers, laid side by side, form the mental map that lets you place any new system you encounter.

### Amazon Dynamo (DeCandia et al., 2007)

Dynamo is the paper that launched the modern AP, leaderless lineage. Amazon needed a storage system for its shopping cart and other services that would remain *available for writes* even during data-center partitions and node failures — because a customer being unable to add an item to their cart is a direct loss of revenue. Dynamo's designers made a deliberate, radical choice: prioritize availability and partition tolerance over strong consistency, and hand conflict resolution to the application when necessary. The result is a key-value store with consistent hashing for partitioning, configurable `N/R/W` quorums for replication, vector clocks for detecting concurrent versions, hinted handoff for transient failures, and Merkle-tree anti-entropy for permanent divergence. Dynamo's most influential idea may be *tunability*: the same system serves eventual-consistency use cases (low `R`, low `W`) and read-your-writes use cases (`R + W > N`) by configuration alone. Its most controversial idea — surfacing conflicting versions to the application for resolution (e.g., merging two shopping carts) — proved too burdensome for many teams, which is why later systems added last-write-wins and CRDTs as easier defaults. Dynamo directly inspired Cassandra, Riak, Voldemort, and Amazon's own managed DynamoDB service.

The relationship between the original Dynamo *paper* and the later Amazon *DynamoDB service* is instructive and often confused. The 2007 paper described an internal, self-hosted system with the eventual-consistency, application-resolves-conflicts model described above. DynamoDB, launched in 2012 as a managed service, kept the spirit — horizontal scale, high availability, key-value and document data model — but made pragmatic changes based on years of operational experience: it offers *both* eventually-consistent and strongly-consistent reads as a per-request option, it handles conflict resolution and replication internally so applications rarely see vector clocks, and it adds features the paper lacked (secondary indexes, transactions, auto-scaling). DynamoDB thus represents the *productization* of Dynamo's ideas, smoothing the rough edges (surfacing conflicts to applications) that made the original hard to use. The lesson is that a research system and its eventual commercial descendant can share a philosophy while differing substantially in interface, and that the sharpest edges of a research design — here, application-level conflict resolution — are often the first things a product smooths away when real customers must use it.

Dynamo's use of **vector clocks** to capture causality is worth understanding as the more principled alternative to LWW that the paper originally favored. A vector clock is a set of `(node, counter)` pairs attached to each version; when a node writes, it increments its own counter. Comparing two versions' vector clocks reveals their relationship: if one dominates the other (every counter greater or equal), it is causally later and supersedes it; if neither dominates, the versions are *concurrent* — genuine conflicts that neither causally precedes. Crucially, vector clocks *detect* concurrency rather than silently resolving it, so Dynamo could hand concurrent versions ("siblings") to the application to merge meaningfully (union two shopping carts rather than pick one). This is strictly more correct than LWW, which would silently drop one concurrent write, but it is also more burdensome, requiring the application to supply merge logic. The industry's subsequent drift toward LWW defaults (and later CRDTs) is a story about that burden: vector clocks are correct but demanding, LWW is easy but lossy, and CRDTs attempt to get vector clocks' correctness with LWW's ease by making merge automatic and deterministic.

### Apache Cassandra (Lakshman & Malik, 2010)

Cassandra, originally built at Facebook for inbox search, married Dynamo's replication and availability model to Bigtable's wide-column data model and storage engine. From Dynamo it took consistent hashing, tunable quorums, gossip-based membership, hinted handoff, and anti-entropy repair; from Bigtable it took the LSM-tree storage engine (memtables, SSTables, compaction) and the column-family data model. The synthesis is a database that ingests writes at tremendous rates (LSM sequential writes plus leaderless replication with no single write bottleneck) while offering per-query tunable consistency. Cassandra's operational model — no single point of failure, linear scalability by adding nodes, and multi-datacenter replication with `LOCAL_QUORUM` to avoid cross-region latency — made it a default choice for write-heavy, always-on workloads at companies like Netflix, Apple, and Instagram. Its weaknesses follow directly from its strengths: range scans over hash-partitioned data are expensive, tombstones from deletes can accumulate and slow reads, and its historically weak transactional story (later addressed with lightweight transactions built on Paxos) meant applications had to design around the lack of multi-partition atomicity. Cassandra remains the canonical production embodiment of the Dynamo philosophy.

A useful way to appreciate Cassandra's design is to see how its data model *forces* good partitioning habits on the developer. In Cassandra you declare a **partition key** and, within a partition, one or more **clustering columns** that order rows. Queries are efficient only when they specify the partition key (to route to the right node) and then optionally filter or range-scan on the clustering columns (which are stored sorted within the partition). This is the opposite of a relational database, where you write whatever query you like and hope the planner finds an index; in Cassandra you *design the table around the query*, often creating multiple denormalized tables — one per access pattern — because there is no cheap way to query by a non-key column. This "query-first" schema design feels alien to relational developers and is the single biggest source of Cassandra misuse: teams treat it like a relational database, run unrestricted queries that trigger cluster-wide scans, and conclude Cassandra is slow, when in fact they were fighting its data model. Used as intended — partition keys aligned to access patterns, denormalized per query — Cassandra delivers predictable, scalable performance; used as a drop-in relational replacement, it disappoints.

### Google Spanner (Corbett et al., 2012)

Spanner is the system that proved you could have a globally-distributed, horizontally-scalable database with *external consistency* — the strongest practical consistency model — by attacking the problem of time head-on. Google's insight was that the reason distributed databases could not offer strong consistency cheaply was the uncertainty of clocks; so Google *reduced that uncertainty* with hardware, deploying GPS receivers and atomic clocks in every data center and exposing the bounded uncertainty through the TrueTime API. With TrueTime, Spanner assigns globally-meaningful commit timestamps and uses commit-wait to guarantee that timestamp order matches real-time order. Underneath, each data shard is a Paxos group (for durability and availability), and multi-shard transactions use two-phase commit across those Paxos groups. Spanner powers Google's most demanding services (including AdWords and Google Play) and is offered externally as Cloud Spanner. Its lesson for the field was philosophical as much as technical: the CAP theorem's "pick two" is real, but by shrinking clock uncertainty you can make the CP choice fast enough for global transactions, changing the practical calculus. Spanner is the archetype of the CP, consensus-per-shard family and the proof that "distributed" and "strongly consistent SQL" are not contradictions.

It is worth being precise about a subtle claim often made about Spanner: that it "beats CAP." It does not — CAP is a theorem, and Spanner obeys it. What Spanner does is make a *deliberate CP choice* and then use TrueTime to make that choice fast enough to be practical globally. Under a genuine partition, a Spanner Paxos group whose majority is unreachable becomes unavailable for writes, exactly as CP requires; Spanner simply engineers its network and replica placement so that such partitions are rare and brief, and it engineers TrueTime so that when the system *is* available, strong consistency costs only a few milliseconds of commit-wait rather than the tens of milliseconds a naive protocol would need. The lesson generalizes: CAP tells you what is impossible, but it says nothing about how *often* you must pay the price or how *expensive* the price is when you are not partitioned — and that is precisely the space (the "else" of PACELC: else, latency versus consistency) where engineering ingenuity like TrueTime lives. Spanner's real achievement is not defeating a theorem but shrinking the practical cost of the CP choice until it became viable for Google's most demanding transactional workloads.

### CockroachDB (Cockroach Labs, 2015)

CockroachDB set out to deliver Spanner's guarantees — horizontal scale plus serializable, geo-distributed transactions — *without* requiring Google's atomic-clock hardware, so that anyone could run it on commodity infrastructure and any cloud. Its architecture partitions the keyspace into ranges, replicates each range with Raft (rather than Paxos), stores data in an LSM engine (RocksDB, later the Go-native Pebble), and layers a PostgreSQL-compatible distributed SQL engine on top. Lacking TrueTime, CockroachDB uses hybrid logical clocks and an *uncertainty interval*: when a read might have missed a causally-earlier write because of clock skew, the transaction restarts at a higher timestamp. This trades occasional transaction restarts for freedom from special hardware — a very different point on the design curve from Spanner. CockroachDB's serializable-by-default isolation, automatic range splitting and rebalancing, and survivability (configurable to survive node, rack, or region failures) made it popular for teams wanting strong consistency and SQL without operating a Paxos-and-atomic-clocks stack. It is the leading example of "Spanner ideas, commodity hardware."

CockroachDB's use of Raft rather than Paxos is a deliberate and instructive choice. Raft was designed explicitly for understandability — it decomposes consensus into leader election, log replication, and safety, with a strong leader that simplifies reasoning — whereas classic Paxos is notoriously subtle to implement correctly. For a system that must run thousands of independent consensus groups (one per range) and be operated by ordinary engineering teams, understandability and correctness of the implementation matter enormously; a subtle Paxos bug replicated across thousands of groups would be catastrophic. Raft's strong-leader model also fits the per-range design cleanly: each range has one Raft leader that orders its writes, and the leader can serve consistent reads without a full round trip by holding a *lease*, further cutting read latency. The trade-off is that Raft's strong-leader design funnels all of a range's writes through one node, which is precisely why automatic range splitting is so important — it multiplies the number of leaders and spreads write load. This reinforces a theme: the consensus algorithm, the partitioning scheme, and the read/write latency profile are not independent choices but a coherent package, and CockroachDB's package (Raft + auto-splitting ranges + leader leases) is internally consistent in a way that makes its behavior predictable.

CockroachDB also illustrates the operational reality of the uncertainty-restart trade-off, which is easy to underappreciate. Because the system restarts transactions that hit an uncertainty window, workloads with high contention on hot keys, or deployments with poorly-synchronized clocks, can see elevated transaction retry rates — and each retry is wasted work plus added latency. The practical consequences are that CockroachDB deployments care a great deal about NTP quality (tighter clock sync means smaller uncertainty windows means fewer restarts), and that application code must be written to *expect and retry* serialization and uncertainty errors, ideally with backoff. This is the flip side of not buying atomic clocks: Spanner pays a small, steady commit-wait tax that is invisible to application logic, while CockroachDB pays an occasional, variable restart tax that application code must be prepared to absorb. Neither is strictly better, but they demand different operational and coding disciplines, and choosing between them means choosing which kind of tax your team would rather pay.

### ScyllaDB

ScyllaDB is a from-scratch reimplementation of Cassandra's data model and wire protocol in C++ using a **shared-nothing, thread-per-core** architecture (the Seastar framework). Where Cassandra runs on the JVM with shared-memory concurrency and garbage-collection pauses, ScyllaDB pins one shard per CPU core, each with its own memory and its own slice of the data, communicating by explicit message passing between cores — the shared-nothing principle applied *inside a single machine*. This eliminates lock contention and GC pauses, yielding dramatically higher per-node throughput and lower tail latency, so a ScyllaDB cluster often needs far fewer nodes than an equivalent Cassandra cluster. ScyllaDB is a compelling case study in how the same distributed design (Dynamo-style replication, LSM storage) can be made an order of magnitude more efficient by rethinking the *local* concurrency model, and it reinforces the AGENTS.md preference for message passing over shared memory.

The deeper lesson of ScyllaDB is that *the distributed design and the local execution model are separable concerns, and both matter for performance.* Cassandra and ScyllaDB make nearly identical distributed decisions — consistent hashing, tunable quorums, gossip, LSM storage, the same wire protocol and data model — yet ScyllaDB routinely delivers several times the throughput per node with lower and more predictable tail latency. All of that difference comes from the *local* layer: eliminating JVM garbage-collection pauses (which cause latency spikes that no amount of good distributed design can hide), pinning shards to cores to eliminate cross-core contention and cache-line bouncing, and using asynchronous, run-to-completion task scheduling instead of blocking threads. This decoupling is a valuable mental model: when a distributed database underperforms, the cause may lie in the *local* execution of each node (GC, lock contention, scheduling, I/O) rather than in the distributed protocol. Diagnosing distributed-systems performance requires looking at both layers, and ScyllaDB is the clearest proof that the local layer can be worth an order of magnitude.

ScyllaDB's thread-per-core, shared-nothing-within-a-node architecture is also a beautiful fractal of the cluster-level design. The whole cluster is shared-nothing across machines communicating by messages; ScyllaDB applies the *identical* principle across cores within a machine — each core owns its data and communicates with other cores by explicit message passing, never by shared mutable memory guarded by locks. This eliminates the lock contention that plagues traditional multithreaded servers as core counts grow, and it means the software scales cleanly from a laptop to a machine with a hundred cores. The pattern — apply the coordination-avoiding, shared-nothing philosophy recursively at every level, from cluster to machine to core — is one of the most elegant ideas in the field, and it is a direct embodiment of "share memory by communicating" taken to its logical conclusion inside a single box.

### RocksDB / LevelDB (the LSM engine lineage)

LevelDB (Google) and its high-performance fork RocksDB (Facebook) are not distributed databases themselves but *embedded LSM storage engines* — and they are the beating hearts of countless distributed systems, including CockroachDB (before Pebble), TiKV, Kafka Streams state stores, and many others. Studying RocksDB is studying the LSM engine in its purest form: memtables, WAL, leveled or tiered compaction, Bloom filters, block cache, and a rich set of tuning knobs for the write-amplification/read-amplification/space-amplification trade-off (the "RUM conjecture" — you can optimize any two of Read, Update, Memory, but not all three). RocksDB's ubiquity means that understanding its behavior — how compaction storms cause latency spikes, how Bloom filters cut read amplification, how the WAL bounds durability — transfers directly to reasoning about the distributed databases built on top of it. When a Cassandra or CockroachDB node has a latency spike during heavy writes, the explanation is very often a compaction event in the LSM engine, and that is RocksDB-family behavior.

The RUM conjecture mentioned above deserves a little elaboration because it is the clearest theoretical frame for why storage-engine tuning is a game of trade-offs rather than a search for a single best setting. RUM stands for **Read amplification, Update amplification, and Memory (space) amplification**, and the conjecture holds that any storage structure can minimize at most two of the three, always at the expense of the third. An LSM engine tuned for low write (update) amplification with large, infrequently-compacted levels pays in read amplification (many SSTables to check) and space amplification (superseded versions linger). Tuning the same engine for low read amplification with aggressive compaction pays in write amplification (data rewritten more often). Adding more memory for bigger Bloom filters and block caches reduces both read and write amplification but costs, well, memory. There is no configuration that wins all three, which is why RocksDB exposes dozens of knobs and why "tune the storage engine" is never a one-time task but an ongoing calibration against the actual workload's read/write ratio and latency requirements. Understanding RUM keeps you from the fool's errand of trying to make an engine fast at everything simultaneously.

RocksDB's role as a shared substrate also carries a practical lesson about *leverage in system design*. By extracting the LSM engine into a well-tested, heavily-optimized embedded library, the industry avoided re-implementing the same intricate, bug-prone machinery — memtables, WAL, compaction, Bloom filters, crash recovery — inside every new distributed database. A team building a new distributed system can adopt RocksDB (or Pebble, or another embedded engine) and inherit years of production hardening at the storage layer, focusing their effort on the distributed layer that differentiates them. This mirrors the AGENTS.md guidance to reuse well-understood components (Raft rather than a bespoke consensus protocol) rather than reinventing correctness-critical machinery. The storage engine and the consensus algorithm are the two places where "build it yourself" is almost always the wrong call, because the cost of a subtle bug — silent data corruption or a consensus safety violation — is catastrophic and the mature off-the-shelf options are excellent. Knowing where to reuse and where to build is itself a core distributed-systems skill.

---

## 8. Common pitfalls & gotchas

### 8.1 Last-write-wins and clock skew

Last-write-wins (LWW) conflict resolution — "the write with the highest timestamp wins" — is seductively simple and quietly dangerous. Its correctness depends entirely on the timestamps reflecting the *real* order of writes, but in a distributed system the timestamps come from different machines' clocks, and those clocks drift. If node A's clock runs 500 ms fast, a write A processes *earlier* in real time can carry a *higher* timestamp than a write B processes *later*, so the earlier write wins and the later, correct write is silently discarded. This is not a hypothetical: clock skew of hundreds of milliseconds is common in the wild, and LWW under skew *loses data without any error*. The mitigations are to use logical or hybrid logical clocks instead of raw wall clocks, to bound clock skew with NTP monitoring and reject writes from badly-skewed nodes, or to avoid LWW entirely in favor of vector clocks or CRDTs when correctness matters. Never use LWW for data where a silently-dropped write is unacceptable.

The insidious quality of the LWW clock-skew problem is that it produces *no error and no log entry* — the losing write is accepted, acknowledged as successful, and then silently discarded when its lower timestamp loses the comparison. The client that made the losing write believes it succeeded, because it did succeed in being written; it simply lost a later reconciliation it never sees. This makes LWW data loss nearly impossible to detect after the fact without external auditing, and it means the bug does not surface as a crash or an exception but as *data that is subtly, inexplicably wrong* — a field that reverted to an old value, an update that "didn't take." When such reports arrive and the code path looks correct, clock skew under LWW should be near the top of the suspect list. The defense-in-depth answer is to prefer conflict-*detecting* mechanisms (vector clocks flag concurrency so the application can merge rather than silently drop) or conflict-*free* mechanisms (CRDTs merge deterministically without losing either write) for any data where a lost write matters, reserving LWW for data that is idempotent-by-nature or where the most-recent-writer-wins semantics are genuinely what the application wants.

A concrete way to bound the LWW risk when you must use it is to *control the timestamp source*. Rather than letting each node stamp writes with its own wall clock — the configuration most exposed to skew — a system can derive timestamps from a hybrid logical clock that never goes backward and closely tracks real time while remaining monotonic per node, or can have the coordinator assign timestamps from a single, better-synchronized source. This does not eliminate the fundamental limitation of LWW (concurrent writes still resolve by picking one and dropping the other) but it removes the *pathological* cases where a badly-skewed node's clock causes an old write to beat a new one across the whole cluster. Pairing controlled timestamps with tight NTP monitoring and alerting on clock drift converts LWW from "silently lossy under any skew" to "lossy only for genuinely concurrent writes, which is the semantics we accepted." That is a defensible position for data where LWW is appropriate; the mistake is using LWW with unmanaged wall-clock timestamps and being surprised when skew corrupts data.

### 8.2 Quorums that do not actually overlap

The `R + W > N` guarantee is only as good as the assumption that reads and writes go to the *same set* of `N` replicas. Several real conditions break this. During a **membership change** (a node joining or leaving, or a range splitting), the set of replicas for a key can shift, and a read quorum computed against the *new* membership may not overlap a write quorum committed against the *old* membership. **Sloppy quorums** (Dynamo's term) let writes go to *any* `W` healthy nodes when the preferred replicas are down — improving availability but breaking the overlap guarantee, since the write may land entirely on nodes outside the read set. And a subtle one: even with `R + W > N`, quorum reads in Dynamo-style systems are *not linearizable* — two concurrent reads can observe writes in different orders because there is no single coordinator serializing them. If you need linearizability, you need consensus, not quorums. Always check whether your "strong" quorum config survives membership changes and whether it truly provides the guarantee you assumed.

The membership-change hazard is worth a concrete illustration because it is the most overlooked way `R + W > N` breaks. Imagine `N = 3` on replicas {A, B, C} with `W = R = 2`. A write commits to {A, B}. Now a rebalancing operation moves the key's ownership to {A, D, E} — perhaps because C left and the ring shifted. A subsequent read at `R = 2` from {D, E} sees *neither* of the replicas that acknowledged the write, because D and E are new and A (which has the write) was not in this read's quorum. The arithmetic `R + W > N` held at every instant, yet the read missed the write, because the *set* of `N` changed underneath the two operations. This is why systems that take consistency seriously either quiesce writes during ownership transfer, ensure new replicas are fully caught up before they count toward quorums, or use consensus (which handles membership changes as part of the protocol via joint consensus) rather than bare quorums. If you rely on quorum overlap, you must also understand your system's rebalancing protocol, because the two are inseparable — quorum guarantees are only as sound as the membership stability they assume.

Sloppy quorums deserve a second look because they represent a *deliberate* weakening that trades the overlap guarantee for availability, and using them without understanding that trade is a common mistake. In a strict quorum, if the `W` designated "home" replicas for a key are not all reachable, the write fails. A sloppy quorum instead accepts the write on *any* `W` reachable nodes, storing hints so the data eventually reaches the home replicas. This keeps writes flowing during failures — excellent for availability — but it means a write can be entirely absent from the home replicas that a strict read would consult, so read-your-writes is *not* guaranteed until the hints drain. Dynamo uses sloppy quorums precisely because Amazon valued write availability above immediate consistency; a system that needs the overlap guarantee must use *strict* quorums and accept that writes fail when the home replicas are unreachable. The words "quorum" in two systems' documentation can therefore mean subtly different things, and the difference — strict versus sloppy — determines whether `R + W > N` actually buys you anything.

### 8.3 Write amplification and compaction storms

LSM engines rewrite data as it flows through compaction levels, so the bytes written to disk exceed the bytes written by clients — often by 10–30×. Usually this is a background hum, but under sustained heavy writes, compaction can fall behind, SSTables pile up in Level 0, read amplification spikes (reads must check many overlapping files), and then a **compaction storm** hits: the engine frantically compacts, consuming most of the disk I/O and starving foreground reads and writes. Latency spikes, timeouts cascade, and the cluster appears to "randomly" stall. The gotcha is that the symptom (latency spike) appears far from the cause (a write burst minutes earlier that overloaded compaction). Mitigations include rate-limiting client writes, tuning compaction concurrency and level sizes, provisioning enough I/O headroom for compaction (never run an LSM store at 90% I/O utilization), and choosing the right compaction strategy (leveled for read-heavy, tiered for write-heavy). Monitor compaction backlog and Level-0 SSTable count as leading indicators.

The feedback-loop nature of compaction storms is what makes them dangerous, and understanding the loop is the key to preventing them. Under normal load, compaction keeps pace with writes: new SSTables are created and merged away at roughly equal rates, and the number of SSTables stays bounded. When write load exceeds compaction throughput — because writes spiked, or because compaction I/O was throttled, or because the disk was already near saturation — SSTables accumulate faster than they are merged. More SSTables mean reads must check more files, so read latency rises *and* read I/O rises, which steals I/O from compaction, which falls further behind, which creates still more SSTables. The system spirals: the very backlog that needs compaction to clear makes compaction slower by consuming its I/O budget. Breaking the loop once it starts is painful (you often must shed load), so the real defense is prevention: never run the disk near its I/O ceiling, reserve headroom explicitly for compaction, rate-limit ingestion so it cannot outrun compaction, and alert on the *rate of change* of SSTable count, not just its absolute value, so you catch the divergence before it becomes a spiral. A compaction storm is a classic instance of a system with insufficient stability margin: it is fine until it isn't, and then it collapses fast.

### 8.4 Hot partitions

A hot partition is the single most common cause of "the database is slow but the cluster is mostly idle." It arises when a poorly-chosen partition key funnels a disproportionate share of traffic onto one partition (and its replicas): a low-cardinality key (partitioning by `country` when 80% of users are in one country), a monotonically-increasing key (partitioning time-series by day, so all of today's writes hit one partition), or a "celebrity" key (one user with millions of followers). The rest of the cluster idles while one partition melts. Detection requires per-partition metrics, not cluster averages — averages hide hotspots. Mitigations include choosing higher-cardinality partition keys, adding a hash prefix or salt to spread a hot key (at the cost of scatter-gather on reads), splitting hot ranges (range-partitioned systems do this automatically), and caching hot reads. Design the partition key against the *access pattern*, not just the data shape.

Hot partitions are especially insidious because their symptoms mimic a general capacity problem, tempting the wrong fix. When one partition is overloaded, latency rises and errors appear, and the instinctive response is to add nodes — but adding nodes does nothing for a hot partition, because the hot key still maps to the same partition and its same replicas regardless of cluster size. The extra nodes sit idle while the hot partition continues to melt, and the team burns money and time on a non-solution. The correct diagnosis requires *per-partition* observability: throughput, latency, and storage broken down by partition, so a single outlier stands out against the fleet. Only once you have confirmed the load is concentrated rather than uniform can you apply the right fix — resharding the hot key with a salt, splitting the hot range, caching the hot reads, or redesigning the partition key. The general lesson, which applies well beyond hot partitions, is that in distributed systems *averages lie*: a cluster can be 10% utilized on average while one node is at 100%, and only per-component metrics reveal it. Monitoring the maximum and the distribution, not just the mean, is a habit that distinguishes engineers who can operate these systems from those who are mystified by them.

### 8.5 Phantom reads and the snapshot-isolation trap

Developers routinely assume that snapshot isolation — which many databases confusingly call "repeatable read" — is serializable. It is not. SI prevents dirty reads, non-repeatable reads, and (usually) phantoms, so it *looks* serializable in casual testing, but it permits **write skew**: two transactions each read an overlapping set, each verify an invariant, and each write based on a premise the other invalidates, with no key-level conflict to catch them. The doctor-on-call example (§4.3), booking the last seat twice, and moving money to violate an aggregate constraint are all write-skew bugs that pass under SI and corrupt data. The gotcha is that these bugs are *timing-dependent* and rare, so they survive testing and strike in production under load. If your invariant spans multiple rows and correctness matters, use *serializable* isolation (SSI or explicit `SELECT ... FOR UPDATE` locking), and never assume "repeatable read" means what its name suggests — read your database's exact isolation semantics.

### 8.6 Unbounded MVCC garbage

MVCC keeps old versions so that in-flight transactions can read consistent snapshots, but those versions must be garbage-collected once no active transaction can see them. The pitfall is a **long-running transaction** (or an idle transaction someone forgot to commit, or a leaked read snapshot) that holds the garbage-collection low-water mark far in the past. Because GC cannot reclaim any version newer than the oldest active snapshot, versions accumulate without bound: the version chains for hot keys grow enormous, reads slow down as they walk long chains, and disk fills. In Postgres this manifests as "table bloat" and "transaction ID wraparound" emergencies; in CockroachDB and Spanner as growing MVCC garbage and slow reads. The fix is operational discipline: bound transaction duration, alert on long-running or idle-in-transaction sessions, and monitor the GC low-water mark and version-chain lengths. A single forgotten `BEGIN` can, over hours, degrade an entire cluster.

The MVCC-garbage problem also interacts badly with *high update rates on hot keys*, producing a failure mode distinct from the long-transaction one. A key that is updated thousands of times per second accumulates thousands of versions per second, and even with prompt garbage collection, at any instant the version chain for that key can be very long, so every read of it must walk a long chain to find the version matching its read timestamp. This turns a hot key into a slow key purely through version accumulation, independent of any long-running transaction. Systems mitigate this with in-place version consolidation, aggressive per-key garbage collection, or by discouraging patterns that hammer a single key (the same anti-pattern as a hot partition, now at the level of a single row). The general takeaway is that MVCC is not free: it buys non-blocking consistent reads at the cost of version management, and both long transactions and hot keys can turn that cost from negligible into crippling. Monitoring version-chain length and garbage-collection progress is as important to an MVCC system's health as monitoring compaction is to an LSM engine's.

### 8.7 Cross-shard 2PC latency and contention

Two-phase commit across shards (or Paxos/Raft groups) is correct but expensive: it requires at least two network round trips (prepare, then commit) plus durable logging at each participant, and it *holds locks* for the duration. Under contention, this becomes a latency and throughput killer: a cross-shard transaction holds locks across multiple round trips, so other transactions touching those keys queue behind it, and the queue grows with load. The classic gotcha is a schema that forces most transactions to span shards — for example, partitioning `orders` and `order_items` by different keys so every order write is a cross-shard transaction. The fix is schema co-location: partition related data by the same key (interleave `order_items` under `orders`) so common transactions stay single-shard and avoid 2PC entirely. Reserve cross-shard transactions for the genuinely rare cases, and keep them short to minimize lock hold time.

A powerful schema technique that many distributed SQL databases offer for exactly this purpose is **interleaving** (Spanner's term) or **table locality** — physically storing child rows adjacent to their parent so that a parent and all its children share a shard. When `order_items` are interleaved under `orders`, an order and its items live together, so the common transaction that reads or updates an order with its items touches a single shard and needs no 2PC. This is the schema-level realization of the co-location principle, and it converts what would be a cross-shard transaction on every order operation into a single-shard one, often the difference between a system that meets its latency target and one that does not. The trade-off is that interleaving commits you to a particular access pattern (parent-with-children); queries that cut across the interleaving grain (all items across all orders, regardless of parent) may become less efficient. As always, the right structure follows the dominant access pattern, and interleaving is the tool for making the parent-child pattern — extremely common in real schemas — cheap.

More broadly, the presence or absence of features like interleaving is one of the ways distributed SQL databases differentiate themselves, and it is worth evaluating explicitly when choosing one. Some systems give you fine control over data locality (interleaving, geo-partitioning to pin data to regions, per-table partitioning schemes); others hide it entirely and rely on automatic heuristics. Fine control is more work but lets you engineer single-shard, single-region transactions for your hot paths; automatic placement is simpler but can surprise you with cross-shard or cross-region costs you did not intend. Neither is universally right, but the choice should be conscious, because in a distributed database, *where data physically lives relative to related data and to its users* is the dominant factor in both latency and transaction cost — and a database that does not let you influence it, or whose defaults fight your access pattern, will resist your attempts to make it fast no matter how you tune everything else. Measure the fraction of your transactions that go cross-shard; if it is high, the partition key is wrong.

A subtle amplifier of 2PC pain is the *interaction between lock hold time and clock/consensus latency*. Because a cross-shard transaction holds locks from the prepare phase until the commit is durably logged across all participants, and because each of those steps may itself require a consensus round trip (the prepare and commit records are Paxos/Raft-replicated), the lock hold window is not one network round trip but several, each potentially crossing regions. In a geo-distributed deployment, a single cross-region 2PC transaction can hold locks for hundreds of milliseconds, and every other transaction contending for those keys stalls for that entire window. The throughput collapse is nonlinear: as contention rises, queued transactions hold their *own* locks while waiting, creating convoys and, in the worst case, distributed deadlocks that a detector must break by aborting victims. This is why the single most effective performance intervention for a struggling distributed-SQL workload is usually not more hardware but *reducing the number and duration of cross-shard transactions* — through co-location, through keeping transactions short, and through avoiding contention on hot keys. The latency of coordination and the duration of lock holding multiply, and that product is what determines cross-shard throughput.

### 8.8 Tombstones and the delete-that-slows-reads

In LSM stores, a delete is not an immediate removal — it writes a **tombstone**, a marker that the key is deleted, which suppresses older versions until compaction physically removes both. If an application deletes many rows in a range and then scans that range, the scan must read *through* all the tombstones to determine that the range is empty, which can be catastrophically slow (Cassandra famously logs warnings and can abort queries that hit too many tombstones). Queue-like workloads (insert, read, delete, repeat over a narrow key range) are the classic trap. Mitigations include avoiding delete-heavy patterns in LSM stores, tuning tombstone garbage-collection grace periods, using TTLs instead of explicit deletes where possible, and choosing partition keys so scans do not traverse graveyards of tombstones. A delete in an LSM store is a *write*, not a removal — treat it accordingly.

Tombstones carry a second, more dangerous hazard in *distributed* LSM systems: the interaction with eventual consistency and the **grace period**. Because a delete is a write that must propagate to all replicas, and because a replica that was down during the delete would otherwise "resurrect" the deleted data when it comes back (its old value would win against the absence of the delete), tombstones must be retained long enough for anti-entropy to deliver them everywhere — a configurable *grace period* (Cassandra's `gc_grace_seconds`, ten days by default). If a downed replica stays offline past the grace period and the tombstone is garbage-collected before that replica receives it, then when the replica returns it will propagate its stale, undeleted value back to the others, and *the deleted data comes back from the dead* — a zombie row. This is one of the subtlest correctness pitfalls in eventually-consistent stores: correct deletion requires that either every replica receives the tombstone within the grace period, or that a repair runs before grace expires. Operators must therefore either bring downed nodes back within the grace window or fully rebuild them from scratch rather than letting them rejoin with stale data — a rule that, when violated, produces the baffling symptom of deleted records reappearing.

### 8.9 Read-your-own-writes surprises across sessions and replicas

Even in a system configured for `R + W > N`, developers are frequently surprised that a value they just wrote is not visible on a subsequent read — because the two operations went through *different coordinators* or *different data centers*. The overlap guarantee is about quorum *sets*, not about routing: if your write went to a `LOCAL_QUORUM` in one region and your read went to a `LOCAL_QUORUM` in another region, the two quorums may not overlap at all, and you can read stale data despite "strong" settings. Similarly, connection pooling can route successive requests from the same logical user to different coordinators with different views. The mitigations are session-level guarantees: sticky routing (pin a session to a region or coordinator), read-your-writes tokens (the write returns a version the read must wait to observe), or simply reading and writing at a quorum level whose overlap spans the regions involved. The general lesson is that consistency guarantees are properties of *specific operations with specific parameters*, not ambient properties of the cluster, and read-your-writes across sessions requires explicit design.

A closely related surprise afflicts *caches placed in front of a distributed database*, and it is worth flagging because caching is nearly universal. A cache introduces yet another replica of the data — one that the database's consistency machinery knows nothing about — so even a perfectly linearizable database serves stale data through a stale cache. The classic bug is: write the new value to the database, but the cache still holds the old value, so reads that hit the cache see the past. Cache invalidation strategies (write-through, write-behind, invalidate-on-write, TTL expiry) each have failure modes, and "there are only two hard things in computer science: cache invalidation and naming things" is a joke precisely because getting invalidation right under concurrency is genuinely hard. The point for this file is that the database's guarantee ends at the database's boundary; every layer you add in front — cache, read replica, materialized view, CDN — is another place staleness can enter, and the end-to-end consistency the user experiences is only as strong as the weakest link in that chain. Reasoning about consistency therefore means reasoning about the *whole read path*, not just the database.

### 8.10 Retry storms and the thundering herd

Distributed databases live behind clients that retry on failure, and naive retry logic can turn a small hiccup into an outage. When a node slows or a partition heals, every client that was blocked retries *at once*, and the synchronized flood — a **thundering herd** — can overwhelm the recovering node and knock it down again, producing a cascading failure that oscillates. The same pattern appears with cache expiry (many clients miss the cache simultaneously and stampede the database) and with leader elections (clients all reconnect to the new leader at once). The defenses are the ones AGENTS.md prescribes: **exponential backoff with jitter** so retries spread out in time rather than synchronizing, **circuit breakers** that stop hammering a failing dependency, request **deduplication** via idempotency keys so retries do not double-apply, and **bounded concurrency** so a client cannot launch unlimited in-flight requests. A distributed database is only as stable as the retry behavior of the clients in front of it; correctness at the database layer does not save you from a retry storm at the application layer.

Related to retry storms is the phenomenon of **metastable failure**, an increasingly-recognized class of outage that is worth naming because it explains why some incidents refuse to self-heal. A metastable failure is one where a triggering event (a brief overload, a slow disk, a partition) pushes the system into a state that *sustains itself even after the trigger is gone*, because the system's own recovery behavior feeds the problem. Retry storms are the canonical example: the original slowdown causes retries, the retries cause more load, the load sustains the slowdown, and removing the original trigger does nothing because the retries are now the cause. Breaking a metastable failure requires actively *shedding load* — dropping requests, opening circuit breakers, disabling retries — to give the system room to drain the backlog, after which it can return to healthy operation. The insight for anyone operating distributed databases is that not every outage ends when its cause is fixed; some outages become self-sustaining and must be actively broken. Designing for this means building load-shedding and circuit-breaking in *before* you need them, because in the middle of a metastable collapse there is no time to add them.

---

## 9. Best practices & when to use vs. not

### 9.1 AP vs. CP: choosing your consistency posture

The first and most consequential decision is whether your workload wants AP or CP behavior under partition, and the right way to decide is to ask: *what is the cost of returning stale or conflicting data versus the cost of returning nothing?* If a brief unavailability is worse than temporary inconsistency — a shopping cart, a social feed, a metrics ingest pipeline, a like counter — choose AP (Dynamo/Cassandra), because staying available and reconciling later maximizes business value, and the data model tolerates convergence. If incorrect data is worse than unavailability — a bank ledger, an inventory count that must not oversell, a uniqueness constraint, anything where two conflicting "truths" cause real harm — choose CP (Spanner/CockroachDB), because a partition-time refusal is safer than a partition-time lie. Do not choose by fashion or by what the team already knows; choose by the semantics of the data.

A more sophisticated view recognizes that a single application usually contains data of *both* kinds, and the mature answer is often to use different systems (or different consistency settings within one system) for different data. The classic example is e-commerce: the shopping cart wants AP (never reject an add-to-cart, reconcile duplicates later), while the order-and-payment flow wants CP (never double-charge, never oversell the last unit). Forcing all of this into one consistency posture is a mistake — a purely AP system makes the payment flow unsafe, while a purely CP system makes the cart needlessly fragile and slow. This is why real architectures are frequently *polyglot*: a Dynamo-style store for carts and sessions, a Spanner-style store for orders and inventory, perhaps a search index and a cache besides. The skill is to segment your data by its consistency needs and place each segment in the system whose guarantees match, rather than seeking one database to rule them all. The cost is operational complexity (more systems to run) and the challenge of keeping the segments coherent, but the alternative — one posture forced on data with conflicting needs — is worse.

Beware also of choosing CP "to be safe" without accounting for its availability cost. Engineers uncomfortable with eventual consistency sometimes reach for a strongly-consistent system reflexively, reasoning that stronger is safer. But CP systems become *unavailable* on the minority side of a partition, and for some applications that unavailability is a worse outcome than brief inconsistency. A social media timeline that goes *down* during a network blip is a worse user experience than one that shows slightly stale posts; an IoT ingestion pipeline that *rejects* sensor data during a partition loses data forever, whereas an AP pipeline buffers and reconciles it. "Safe" is not synonymous with "consistent" — safety depends on what failure mode your application can least afford. For some, a lost write is the catastrophe; for others, a refused request is. Map the consistency choice to *which failure your application cannot tolerate*, not to a vague preference for strength.

| If the data is... | And a partition-time stale/conflict is... | Then choose |
|---|---|---|
| A cart, feed, counter, session | Acceptable (reconcile later) | AP — Cassandra/DynamoDB |
| A ledger, inventory, unique key | Unacceptable (correctness harm) | CP — Spanner/CockroachDB |
| Mostly reads, geo-distributed | Acceptable with bounded staleness | AP with `LOCAL_QUORUM` or CP follower reads |
| Multi-row invariants | Must hold always | CP with serializable isolation |

### 9.2 LSM vs. B-tree by workload

Choose the storage engine by the shape of your I/O. A **write-heavy** workload — high ingest rate, append-mostly, time-series, event logs, metrics — favors an **LSM** engine, because sequential appends absorb writes far faster than random in-place updates, and the read penalty is manageable with Bloom filters. A **read-heavy** workload with lots of point lookups and small updates — classic OLTP, user profiles, session lookups — favors a **B-tree** engine, because its predictable low read amplification and in-place updates fit that pattern, and you avoid compaction overhead. Mixed workloads and large scans lean LSM (SSTables scan efficiently and Bloom filters help points); latency-sensitive point-read workloads with modest write rates lean B-tree. When using an LSM system, always provision I/O headroom for compaction and monitor compaction backlog; when using a B-tree system, watch for page fragmentation and WAL pressure under write bursts.

In practice, you rarely choose the storage engine directly — you choose a *database*, which comes with an engine — so the more actionable form of this decision is "does this database's engine suit my workload?" That reframing matters because it means the storage-engine analysis is really a *filtering criterion* when selecting a database: a write-heavy ingest workload should bias toward LSM-based systems (Cassandra, ScyllaDB, HBase, or a CockroachDB whose Pebble engine handles writes well), while a read-latency-critical transactional workload with moderate writes might favor a B-tree-based system or a managed relational database. It also means that when a database offers a *choice* of engine (as MySQL historically did with MyISAM versus InnoDB, or as some embedded stores do), that choice deserves the same workload-driven analysis. The engine is not a detail hidden beneath the API; it is a determinant of the performance envelope you will live within, and reading a candidate database's engine documentation — its compaction strategy, its durability options, its read-path structure — before adopting it is time well spent, because the engine's characteristics will surface in production whether or not you anticipated them.

### 9.3 Isolation level selection

Default to the *weakest* isolation level that keeps your application correct, then strengthen only where a specific invariant demands it. **Read committed** is enough for many applications that never rely on reading the same row twice within a transaction. **Snapshot isolation** is the right default for read-heavy transactional apps that need consistent snapshots but whose invariants are single-row — but remember it permits write skew. **Serializable** is required whenever an invariant spans multiple rows or a range (uniqueness across rows, aggregate constraints, "at least one of X"): reach for it deliberately, accept its higher abort/retry rate, and make your transactions retry-safe (idempotent, with backoff). A pragmatic pattern is to run most transactions at SI and mark the few correctness-critical ones as serializable or use explicit locking (`SELECT ... FOR UPDATE`) to close the write-skew gap surgically. Above all, know your database's *exact* mapping of level names to semantics, because "repeatable read" means different things in different systems.

A practical technique for identifying where you truly need serializable isolation is to enumerate your application's **invariants** and classify each by scope. A *single-row* invariant (a balance must be non-negative, checked and updated on one row) is safe under snapshot isolation with first-committer-wins, because concurrent writers to the same row conflict and one aborts. A *multi-row* or *aggregate* invariant (the sum of these rows must not exceed a limit; at least one row in this set must satisfy a predicate; this value must be unique across rows) is where write skew lurks, because two transactions can satisfy the invariant independently on disjoint rows and jointly violate it — and only serializable isolation catches that. So the audit is mechanical: list every invariant, ask "does it span more than one row?", and for those that do, either use serializable isolation, add explicit locking to create an artificial conflict point, or restructure the data so the invariant becomes single-row (e.g., maintain a materialized counter that all writers must update, converting a multi-row aggregate check into a single-row conflict). This invariant-scoping habit turns "which isolation level?" from a guess into a derivation.

Retry-safety is the operational corollary of choosing strong isolation, and it must be designed in, not bolted on. Serializable databases *abort* transactions that would violate serializability, returning a retryable error, and under contention these aborts are not rare. Application code must therefore wrap serializable transactions in a retry loop with exponential backoff, and — critically — the transaction body must be *idempotent with respect to its own retries*: it must not have side effects outside the database (sending an email, charging a card) before the transaction commits, because those side effects would fire again on each retry. The correct pattern is to do all database work inside the transaction, retry until commit, and only *then* trigger external side effects, ideally themselves guarded by idempotency keys. Teams that adopt serializable isolation without adopting this retry-and-idempotency discipline discover the hard way that "serializable" comes with a behavioral contract for the application, not just a stronger guarantee from the database.

### 9.4 Partition-key design

Treat the partition key as the most important schema decision, because it is nearly irreversible once data is loaded and it determines load distribution, hotspot risk, and which operations stay single-partition. Follow these rules of thumb: prefer **high-cardinality** keys so load spreads across many partitions; **avoid monotonically-increasing** keys (timestamps, sequential IDs) as the sole partition key, or salt/hash them to spread writes; **co-locate data accessed together** under the same partition key so common transactions and joins stay single-partition; and **align the key with the dominant access pattern** — if you always query by user, partition by user; if you scan by time-window, range-partition by time but split hot ranges. For range-partitioned time-series, a common pattern is a compound key `(entity_id, time)` so writes for different entities spread while each entity's history stays scannable. Model the access pattern first, then choose the key that makes the frequent operations cheap.

The reason partition-key design is so unforgiving is that it is effectively *baked into the physical layout of billions of rows*, and changing it after the fact requires rewriting all of that data into a new layout — a migration that is expensive, slow, and risky, often requiring a period of dual-writing to both old and new schemas and a careful cutover. Contrast this with a missing secondary index in a single-node database, which you can add online in minutes. The partition key is closer to a foundation than to a fixture: you can repaint the walls, but you cannot move the foundation without tearing down the house. This asymmetry is why experienced teams spend disproportionate effort on partition-key design up front, run capacity and skew analyses against realistic data distributions before committing, and treat the decision with the gravity of an architectural choice rather than a schema detail. If you are unsure, it is worth building a small simulation that distributes representative keys across the intended scheme and measures load balance and hot-partition risk — an hour of simulation can prevent months of migration pain.

A further refinement, especially important for time-series and event data, is to design the partition key to bound partition *size* as well as spread load. A partition key of `sensor_id` alone will, for a long-lived sensor, accumulate an unbounded number of rows in a single partition, eventually creating a "wide row" that is slow to read and expensive to compact. The standard remedy is a **compound, time-bucketed partition key** such as `(sensor_id, day)` or `(sensor_id, month)`, which caps each partition at one bucket's worth of data while still co-locating a bucket's readings for efficient range scans. Choosing the bucket granularity is itself a trade-off: coarse buckets (monthly) mean fewer partitions but larger ones; fine buckets (hourly) mean small partitions but many of them and more scatter for queries spanning a long window. The general principle is that a good partition key spreads load, bounds partition size, and aligns with the query's time window all at once — and getting all three requires thinking about the *distribution and growth* of the data, not just its current shape.

### 9.5 When NOT to use a distributed database

Distributed databases carry real operational and cognitive cost — more moving parts, weaker or subtler consistency, harder debugging, and higher latency for coordinated operations. Do not reach for one when a single node suffices. If your dataset fits comfortably on one machine (hundreds of gigabytes to a few terabytes with modern hardware), your write rate is within a single node's capacity, and you can meet availability targets with a primary/replica pair and good backups, a well-tuned single-node database (Postgres, MySQL) is simpler, faster for transactions, and easier to reason about — you get real serializable transactions without 2PC latency, one clock, and no partition-tolerance headaches. Adopt distribution when you have *demonstrated* a scaling or availability need that a single node cannot meet, not preemptively. Premature distribution is a common and expensive mistake: you pay all the costs of a distributed system to solve a problem you do not yet have.

There is a middle path that is often overlooked between "single node" and "full distributed database," and naming it prevents a false binary. Before adopting a Dynamo- or Spanner-class system, consider whether a *single primary with read replicas* meets your need — it scales reads, provides failover, and keeps a single write path with real transactions, at a fraction of the complexity. If reads are your bottleneck and your write volume fits one node, read replicas may be all you need for years. If write volume is the problem but your data partitions cleanly along an obvious boundary (per-tenant, per-region), *application-level sharding* over several independent primaries may suffice without the operational weight of an auto-sharding distributed database — accepting that you take on resharding and cross-shard queries yourself. Only when you need *both* horizontal write scale *and* transparent operations (automatic sharding, rebalancing, cross-shard transactions, survivable multi-region) does a full distributed database earn its complexity.

A useful heuristic for locating yourself on this ladder is to ask three questions in order and stop at the first "yes." First: *do reads dominate and is write volume within one node's capacity?* If yes, single primary plus read replicas suffices. Second: *does the data partition along an obvious, stable boundary (per-tenant, per-region) with few cross-boundary operations?* If yes, application-level sharding over independent primaries may suffice. Third: *do you need write scale AND transparent rebalancing AND cross-shard transactions AND multi-region survivability together?* Only a "yes" here justifies a full distributed database. Most systems that reach for a distributed database would have been better served stopping at the first or second question, because each rung down the ladder adds substantial operational surface area — more failure modes, more monitoring, more expertise required — that must be justified by a need the simpler rung genuinely cannot meet. Answering these questions honestly, with real numbers rather than aspirations, is the antidote to premature distribution. Walking up this ladder deliberately — single node, read replicas, application sharding, distributed database — and stopping at the lowest rung that solves your actual problem is the mark of good engineering judgment, because each rung adds capability and cost together.

Finally, weigh the *operational maturity* required, because a distributed database you cannot operate is a liability rather than an asset. These systems demand competence in capacity planning, monitoring per-node and per-partition metrics, tuning compaction and garbage collection, performing rolling upgrades without downtime, testing failure and recovery paths, and reasoning about consistency during incidents. A small team without this expertise may be better served by a *managed* distributed database (DynamoDB, Cloud Spanner, managed CockroachDB), which trades money for operational burden, than by self-hosting one they will misconfigure. The decision to adopt a distributed database is therefore not only about the data's technical requirements but about whether the organization can run it safely — and honesty about that capability, or willingness to pay for a managed service, is part of using these systems responsibly.

---

## 10. Glossary

- **Shared-nothing** — Architecture where each node has private CPU, memory, and disk, communicating only by messages; the basis for horizontal scale.
- **Partitioning / sharding** — Splitting a dataset so each partition lives on a subset of nodes.
- **Replication factor (N)** — The number of copies kept of each partition.
- **Quorum** — A subset of replicas that must agree; `R` for reads, `W` for writes.
- **R + W > N** — The condition under which read and write quorums overlap, giving read-your-writes in leaderless systems.
- **Consistent hashing** — Mapping keys and nodes onto a ring so node changes remap only adjacent keys.
- **Virtual node (vnode)** — Multiple ring positions per physical node, spreading load and rebalancing evenly.
- **Preference list** — The ordered set of `N` replicas responsible for a key (walk clockwise on the ring).
- **Coordinator** — The node that fans a client request out to replicas and gathers the quorum.
- **Hinted handoff** — Storing a write destined for a down node on a healthy node, delivered on recovery.
- **Read-repair** — Fixing stale replicas discovered during a read by pushing the winning version.
- **Anti-entropy** — Background reconciliation of replica divergence, often via Merkle trees.
- **Merkle tree** — A hash tree over key ranges enabling `O(log n)` comparison of two datasets.
- **Gossip protocol** — Epidemic exchange of membership/state among random peers, converging without a master.
- **Last-write-wins (LWW)** — Conflict resolution picking the highest-timestamp write; unsafe under clock skew.
- **Vector clock** — Per-node counters capturing causality, used to detect concurrent (conflicting) versions.
- **TrueTime** — Spanner's clock API returning a bounded time interval `[earliest, latest]` with uncertainty `ε`.
- **Commit-wait** — Spanner's deliberate delay until a commit timestamp is definitely past, ensuring external consistency.
- **External consistency** — Linearizability across the whole database: real-time order implies timestamp order.
- **Paxos group / Raft group** — A set of replicas running consensus to agree on a shard's write order.
- **Two-phase commit (2PC)** — Atomic commit across multiple participants via prepare then commit phases.
- **LSM-tree** — Log-structured merge-tree: append writes to memtable/WAL, flush to SSTables, compact.
- **Memtable** — In-memory sorted buffer of recent writes in an LSM engine.
- **SSTable** — Sorted String Table: an immutable, sorted on-disk file in an LSM engine.
- **Compaction** — Background merging of SSTables that drops superseded/deleted entries.
- **Write amplification** — Ratio of bytes written to disk to bytes written by clients (high in LSM).
- **Bloom filter** — A probabilistic set membership structure that lets reads skip SSTables lacking a key.
- **Tombstone** — A marker recording a deletion in an LSM engine until compaction removes it.
- **B-tree / B+-tree** — Sorted, high-fan-out page tree with in-place updates; read-optimized.
- **Write-ahead log (WAL)** — A durable log written before applying a change, enabling crash recovery.
- **MVCC** — Multi-version concurrency control: multiple timestamped versions per key for snapshot reads.
- **Snapshot isolation (SI)** — Each transaction reads a consistent snapshot; permits write skew.
- **Write skew** — An anomaly where two transactions read overlapping data and write based on invalidated premises.
- **Hybrid logical clock (HLC)** — A clock combining physical time and a logical counter for a real-time-tracking total order.
- **Scatter-gather** — Dispatching sub-queries to many nodes and combining partial results.
- **Pushdown** — Executing filters/projections/aggregations at the data node to minimize network transfer.

---

## 11. Further reading

- **DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store" (SOSP 2007)** — The founding paper of the AP, leaderless, quorum lineage; consistent hashing, `N/R/W`, vector clocks, hinted handoff, Merkle anti-entropy.
- **Lakshman & Malik, "Cassandra: A Decentralized Structured Storage System" (2010)** — The Dynamo-meets-Bigtable synthesis; gossip, tunable consistency, LSM storage.
- **Corbett et al., "Spanner: Google's Globally-Distributed Database" (OSDI 2012)** — TrueTime, commit-wait, external consistency, Paxos groups with 2PC.
- **Chang et al., "Bigtable: A Distributed Storage System for Structured Data" (OSDI 2006)** — The wide-column, range-partitioned, SSTable/LSM ancestor of Cassandra, HBase, and Spanner's storage.
- **O'Neil et al., "The Log-Structured Merge-Tree (LSM-Tree)" (1996)** — The original LSM paper.
- **Cockroach Labs engineering blog and CockroachDB architecture docs** — Raft-per-range, MVCC, HLC uncertainty intervals, distributed SQL.
- **Kleppmann, *Designing Data-Intensive Applications* — Chapter 3 (Storage & Retrieval: LSM vs. B-tree), Chapter 5–6 (Replication & Partitioning), Chapter 7 (Transactions & isolation), Chapter 9 (Consistency & Consensus).** The best single synthesis of everything in this file.
- **Bailis et al., "Highly Available Transactions" and work on isolation anomalies** — Formal treatment of isolation levels and write skew.
- **RocksDB and LevelDB documentation** — Practical LSM engine internals: compaction strategies, Bloom filters, tuning.
- **Lamport, "Paxos Made Simple"; Ongaro & Ousterhout, "In Search of an Understandable Consensus Algorithm (Raft)"** — The consensus foundations underlying the CP family.

---

## 12. Test your understanding

1. **With `N = 5`, which `(R, W)` pairs guarantee read-your-writes, and what is the trade-off between `(R=1, W=5)` and `(R=3, W=3)`?**

<details><summary>Answer</summary>

Any pair with `R + W > 5` guarantees overlap: e.g., `(1,5)`, `(2,4)`, `(3,3)`, `(4,2)`, `(5,1)`. `(R=1, W=5)` gives extremely fast reads (one replica) but slow, fragile writes (all five must ack — one dead replica blocks writes). `(R=3, W=3)` balances read and write cost and tolerates the loss of up to two replicas on *both* paths (a majority quorum), making it the common, resilient default. `(R=1, W=5)` is right only when reads vastly outnumber writes and write availability is not a concern.
</details>

2. **Why does last-write-wins conflict resolution risk silent data loss, and what should you use instead when correctness matters?**

<details><summary>Answer</summary>

LWW picks the write with the highest timestamp, but timestamps come from different machines' clocks. Under clock skew, an earlier real-time write on a fast-clocked node can carry a higher timestamp than a later write, so the later (correct) write is discarded with no error. When correctness matters, use logical/hybrid logical clocks, vector clocks (to *detect* concurrency rather than blindly pick), or CRDTs (which merge deterministically), and bound/monitor clock skew.
</details>

3. **Explain why snapshot isolation is not serializable, using a concrete example.**

<details><summary>Answer</summary>

SI gives each transaction a consistent snapshot but permits *write skew*: two transactions read overlapping data, each check an invariant that holds, and each write to *different* rows based on a premise the other invalidates — so there is no key-level conflict to abort. Example: two doctors each read "≥1 other doctor is on call" (true), and each removes themselves, leaving zero on call. Both commit under SI; the invariant is violated. Serializable isolation (SSI or locking) would abort one.
</details>

4. **Compare the write path of an LSM-tree and a B-tree. Why is LSM better for write-heavy workloads?**

<details><summary>Answer</summary>

LSM appends to a WAL and inserts into an in-memory memtable (sequential I/O), later flushing to immutable SSTables and compacting in the background. B-tree does an in-place page update (random I/O) after logging to the WAL. Sequential appends are far faster than random page writes, so LSM absorbs high write rates better; the cost is read amplification (check multiple SSTables, mitigated by Bloom filters) and write amplification from compaction. B-trees give predictable, low read amplification, favoring read-heavy workloads.
</details>

5. **What problem does Spanner's TrueTime solve, and how does commit-wait use it to achieve external consistency?**

<details><summary>Answer</summary>

TrueTime bounds clock uncertainty, returning an interval `[t-ε, t+ε]` guaranteed to contain the true time. Spanner assigns a commit timestamp `s = TT.now().latest`, then *commit-waits* until `TT.after(s)` is true — i.e., until `s` is definitely in the past everywhere — before releasing locks and acknowledging. This ensures any later transaction picks a larger timestamp, so timestamp order matches real-time order: external consistency (global linearizability).
</details>

6. **A Cassandra cluster shows high latency but average CPU is low. What is the likely cause and how would you confirm it?**

<details><summary>Answer</summary>

Likely a hot partition (traffic concentrated on one partition and its replicas) or a compaction storm on some nodes. Confirm with *per-node and per-partition* metrics rather than averages: look for one node's CPU/I/O saturated, a skewed partition, a high Level-0 SSTable count, or a compaction backlog. Averages hide both hotspots and per-node compaction events. Fix by improving the partition key (cardinality/salting) or tuning/rate-limiting compaction and writes.
</details>

7. **Why can a leaderless quorum read with `R + W > N` still fail to be linearizable?**

<details><summary>Answer</summary>

`R + W > N` guarantees a read *quorum overlaps* a write quorum, so a read can *see* the latest committed write — but there is no single coordinator imposing a total order on all operations. Two concurrent reads can observe different values (e.g., one catches an in-flight write, one does not), and there is no agreed real-time order. Linearizability requires consensus (a single serialization point), not merely quorum overlap. Dynamo-style quorum reads give strong read-your-writes-ish behavior, not linearizability.
</details>

8. **You are designing a schema where every business transaction updates an `order` and its `order_items`. How do you keep these transactions off the slow cross-shard 2PC path?**

<details><summary>Answer</summary>

Co-locate `order_items` with their parent `order` by partitioning both on the same key (e.g., `order_id`, or interleave `order_items` under `orders`). Then all rows a transaction touches live in the same shard/range, so the write stays single-shard and avoids two-phase commit entirely — no cross-shard round trips, no cross-shard lock holding. Reserve 2PC for genuinely cross-entity transactions and keep those short.
</details>

---

## 13. Hands-on exercises

### Exercise 1 — Implement a tunable-quorum coordinator (starter)

Extend the §7 Go coordinator with an in-memory `Replica` implementation (a map guarded by a mutex) and write a table-driven test, run under `go test -race`, that verifies: (a) a write succeeds when exactly `W` replicas ack and fails when fewer are reachable; (b) a read returns the highest version; (c) read-repair actually updates a stale replica. Inject a "down" replica by having its `Put`/`Get` return a context-deadline error.

*Why this matters:* Building the coordinator yourself turns the abstract `R + W > N` inequality into muscle memory. You will feel why buffered channels prevent goroutine leaks, why the winner selection must be deterministic for convergence, and why running under the race detector is non-negotiable for concurrent fan-out code. This is the smallest possible model of how Dynamo and Cassandra actually serve reads and writes.

### Exercise 2 — Build a minimal LSM engine (core)

Implement an LSM key-value store in Go with: a WAL (append + fsync), an in-memory sorted memtable, flush-to-SSTable on a size threshold, a simple SSTable file format, and a read path that checks memtable then SSTables newest-first. Add a Bloom filter per SSTable and measure the reduction in SSTable reads for point lookups of absent keys. Bonus: implement a size-tiered compaction that merges SSTables and drops tombstones.

*Why this matters:* The LSM engine is the storage substrate under Cassandra, RocksDB, and CockroachDB. Implementing it exposes the write-path/read-path asymmetry, the role of the WAL in durability, the necessity of Bloom filters for read performance, and the mechanics of compaction and tombstones. You will never again be surprised by an LSM latency spike, because you will know exactly where the I/O goes.

### Exercise 3 — Demonstrate write skew and fix it (applied)

Using any MVCC database (Postgres works), reproduce the doctors-on-call write-skew anomaly under snapshot isolation (`REPEATABLE READ` in Postgres): two concurrent transactions each verify "≥1 other on call" and each go off call, both committing and leaving zero on call. Then fix it two ways: (a) raise the isolation level to `SERIALIZABLE` and observe one transaction abort with a serialization error, and (b) keep SI but add `SELECT ... FOR UPDATE` locking to close the gap. Compare the abort/retry behavior of each fix.

*Why this matters:* Write skew is the anomaly that most often escapes testing and corrupts production data, precisely because SI *looks* serializable. Reproducing it with your own hands — and seeing serializable isolation catch it via an abort — converts a subtle theoretical gap into a visceral understanding that shapes how you choose isolation levels for the rest of your career.

### Exercise 4 — Consistent hashing with vnodes (core)

Implement a consistent-hashing ring with configurable virtual nodes per physical node. Add functions to look up the preference list (`N` replicas) for a key, and to add/remove a node. Then simulate: distribute one million keys, measure load balance across physical nodes with 1 vnode vs. 128 vnodes per node, and measure what fraction of keys move when you add a node. Verify that only ~`1/#nodes` of keys relocate and that more vnodes yield more even balance.

*Why this matters:* Consistent hashing is the partitioning backbone of every Dynamo-style system, and vnodes are the trick that makes it balance evenly and rebalance cheaply. Quantifying "only a small fraction of keys move when a node joins" and "more vnodes means smoother load" turns a hand-wavy claim into a measured property, and it teaches you why real clusters use hundreds of vnodes per node.

### Exercise 5 — A mini distributed KV store with hinted handoff and read-repair (project)

Combine Exercises 1 and 4 into a small distributed key-value store: a consistent-hashing ring of in-process "nodes," a coordinator that writes to the preference list with tunable `N/R/W`, hinted handoff when a target node is simulated-down, read-repair on reads, and a periodic Merkle-tree anti-entropy pass. Write a deterministic simulation (seeded, virtual clock) that injects node crashes and recoveries and asserts that all replicas eventually converge. Run everything under `go test -race`.

*Why this matters:* This is a scale model of Dynamo/Cassandra that ties together every mechanism in the file: partitioning, replication, quorums, hinted handoff, read-repair, and anti-entropy, all under fault injection and the race detector. Getting convergence to hold under injected crashes — and proving it with a deterministic simulation, exactly as AGENTS.md prescribes — is the closest you can come to building a real distributed database without operating a cluster.

---

## 14. Common misconceptions

**❌ Misconception 1: "`R + W > N` gives you linearizable (strongly consistent) reads."**
✅ **Reality:** `R + W > N` guarantees the read quorum *overlaps* the write quorum, so a read can *observe* the latest committed write — that is read-your-writes-style overlap, not linearizability. Without a single coordinator imposing a total order, two concurrent reads can still see different values, and there is no agreed real-time order. True linearizability requires consensus (Paxos/Raft), not merely quorum overlap. Quorums buy overlap; consensus buys order.

**❌ Misconception 2: "Snapshot isolation / repeatable read is serializable."**
✅ **Reality:** Snapshot isolation prevents dirty reads, non-repeatable reads, and usually phantoms, so it superficially resembles serializability — but it permits *write skew*, where two transactions read overlapping data and write to different rows based on premises the other invalidates. Only serializable isolation (SSI, locking, or timestamp ordering) forbids all anomalies. The name "repeatable read" is misleading; always verify your database's exact isolation semantics.

**❌ Misconception 3: "LSM-trees are simply faster than B-trees."**
✅ **Reality:** LSM-trees optimize *writes* (sequential appends) at the cost of read amplification and write amplification (compaction). B-trees optimize *reads* (predictable, low amplification) at the cost of random-write I/O. Neither is universally faster; the right choice depends on the read/write ratio, the workload's scan patterns, and how much I/O headroom you can give compaction. For a read-heavy point-lookup OLTP workload, a B-tree can easily win.

**❌ Misconception 4: "Adding more nodes always makes a distributed database faster."**
✅ **Reality:** Adding nodes helps only if load actually spreads across them. A hot partition (bad partition key) funnels traffic onto one partition regardless of cluster size, so the extra nodes idle while one melts. Likewise, cross-shard transactions and scatter-gather queries can get *slower* with more nodes because coordination and fan-out grow. Scale comes from good partition-key design and single-partition access patterns, not merely from node count.

**❌ Misconception 5: "A distributed SQL database gives you the same transactions as Postgres, just bigger."**
✅ **Reality:** Distributed SQL (Spanner, CockroachDB) offers serializable transactions, but multi-shard transactions pay two-phase-commit latency and hold locks across network round trips, so they are meaningfully slower and more contention-prone than single-node transactions. Clock uncertainty adds restarts (CockroachDB) or commit-wait delays (Spanner). The programming model is similar, but the performance model is different: co-locate data to keep transactions single-shard, or the "same transactions" will feel very different under load.

---

## 15. Summary and connections

A distributed database is a replicated, partitioned state machine with a query language on top, and everything about its behavior flows from how it answers three questions: how is data *partitioned* across nodes, how is it *replicated* for durability and availability, and how are writes *coordinated* to give some consistency guarantee. The CAP theorem forces a posture under partition, splitting the field into two great families: the **AP, leaderless, quorum** family (Dynamo, Cassandra), which stays available and reconciles conflicts with tunable `R + W > N` quorums, hinted handoff, read-repair, and Merkle anti-entropy; and the **CP, consensus-per-shard** family (Spanner, CockroachDB), which keeps data strictly ordered by running Paxos or Raft per shard and layering two-phase commit for cross-shard transactions, at the cost of minority-side unavailability.

Beneath the distributed layer, each node runs a storage engine, and the choice between the write-optimized **LSM-tree** (memtable, WAL, SSTables, compaction, Bloom filters) and the read-optimized **B-tree** (in-place updates, WAL/redo) fixes the low-level performance profile that the whole system inherits. Cutting across both layers, **MVCC** provides consistent snapshots for isolation, but only snapshot isolation by default — closing the write-skew gap to reach serializability requires additional machinery. And threading through everything is the discipline of *time*: logical clocks, hybrid logical clocks, and Spanner's TrueTime each represent a different bargain between clock uncertainty, hardware cost, and the strength of the consistency you can offer.

The connections to the rest of the curriculum are pervasive. Distributed databases *use* the consensus algorithms (Paxos, Raft) you studied earlier to order writes; they *use* the logical and hybrid clocks to timestamp versions; they *embody* the CAP and PACELC trade-offs concretely; and they *expose* the consistency models (eventual, causal, linearizable, external) as configurable guarantees. They also demonstrate, at production scale, the AGENTS.md principles: state your consistency and ordering guarantees explicitly, make operations idempotent so retries are safe, respect `R + W > N`, never trust wall-clock time for cross-node ordering, and never introduce data races in the concurrent machinery. Every subsequent applied topic — caching, stream processing, geo-distributed system design — assumes you can reason about the storage layer this file describes. If you can look at a new database and quickly place it on the AP/CP axis, identify its partitioning and replication scheme, name its storage engine, and predict its isolation behavior, you have acquired the single most valuable skill in distributed data engineering.

To distill the file into a small set of transferable principles: *coordination is the scarce resource*, so partition to avoid it, replicate to survive without it, and coordinate only where correctness demands. *State every guarantee explicitly* — consistency, isolation, ordering, delivery — because a vague guarantee is a latent bug and defaults are usually weaker than assumed. *Make operations idempotent* so that the retries which are inevitable under unreliable networks are safe. *Never trust wall-clock time for cross-node ordering* unless, like Spanner, you have bounded its uncertainty and are willing to wait it out. *Match each operation to the weakest guarantee that keeps it correct*, because every step toward stronger guarantees costs latency, availability, or hardware. And *test safety and liveness separately under fault injection*, because a distributed database that has not been tested against partitions, crashes, clock skew, and message loss has not really been tested at all. These principles are not specific to any one system; they are the lens through which every distributed data system should be read, and they are exactly the principles AGENTS.md asks you to uphold in code.

The frontier beyond this file is rich and worth glimpsing. **CRDTs** (conflict-free replicated data types) push the AP philosophy further, providing data structures that merge deterministically without any coordination, so that even concurrent writes converge without conflict resolution logic. **Deterministic databases** (Calvin and its descendants) reorder the problem by agreeing on a transaction *order* first and executing deterministically, avoiding the locking and 2PC overhead of traditional designs. **Disaggregated storage** architectures (Aurora, Neon) separate compute from a shared, replicated storage layer, revisiting the shared-disk idea with modern networks. **HTAP** systems try to serve both transactional and analytical workloads from one store. Each of these builds on the foundations laid here — partitioning, replication, consistency, storage engines, clocks — and each makes a different bet about which coordination cost to eliminate. Having internalized the fundamentals in this file, you are equipped to read those advances critically, asking of each: what coordination does it avoid, what does it still require, and what does it give up to get there?

---

## 16. Notation / quick reference

| Symbol / term | Meaning |
|---|---|
| `N` | Replication factor — number of replicas per partition |
| `R` | Read quorum — replicas that must respond to a read |
| `W` | Write quorum — replicas that must ack a write |
| `R + W > N` | Overlap condition giving read-your-writes in leaderless systems |
| `ε` (epsilon) | TrueTime clock uncertainty (half-width of `[earliest, latest]`) |
| `TT.now()` | Returns interval `[t-ε, t+ε]` containing true time |
| `TT.after(s)` | True when `s` is definitely in the past everywhere |
| commit-wait | Delay `≈ 2ε` before making a commit visible (Spanner) |
| read_ts | A transaction's snapshot timestamp for MVCC reads |
| commit_ts | Timestamp stamped on versions a transaction writes |
| HLC | Hybrid logical clock = physical time + logical counter |
| memtable | In-RAM sorted write buffer (LSM) |
| SSTable | Immutable sorted on-disk file (LSM) |
| L0, L1, L2… | LSM compaction levels; each ~10× the previous |
| WAL | Write-ahead log — durable record written before applying |
| tombstone | Deletion marker in an LSM engine |
| preference list | The `N` replicas responsible for a key (ring walk) |
| vnode | Virtual node — one of many ring positions per physical node |

**Quorum quick math (`N = 3`):** `W=2,R=2` → strong (R+W=4>3); `W=3,R=1` → fast reads, fragile writes; `W=1,R=1` → eventual (R+W=2≤3).
**Quorum quick math (`N = 5`):** majority `W=3,R=3` tolerates 2 replica failures on each path while keeping overlap.
**Isolation ladder:** read uncommitted < read committed < snapshot isolation (permits write skew) < serializable (permits nothing).
**Storage rule of thumb:** write-heavy/ingest → LSM; read-heavy/point-lookup → B-tree; always give LSM compaction I/O headroom.
**Partition-key rule of thumb:** high cardinality, aligned with access pattern, co-locate related data, avoid monotonic keys.

**One-line mental checklist for any distributed database you encounter:** (1) AP or CP — what does it do under partition? (2) How does it partition — hash or range, and how does it rebalance? (3) How does it replicate — quorum or consensus, and across what failure domains? (4) What orders its writes — wall clock, HLC, or TrueTime? (5) What is its default consistency, and what stronger/weaker modes exist? (6) What storage engine — LSM or B-tree — and where on the RUM triangle? (7) What isolation does it offer, and does it prevent write skew? (8) What operations stay single-shard, and which force cross-shard 2PC? Answer these eight and you understand the system's character; the rest is detail. Keeping this checklist in mind — and demanding explicit answers rather than marketing labels — is the single most durable habit this chapter can leave you with, because it turns the evaluation of any new data system from guesswork into a systematic reading of the decisions that determine everything else.
