# 02 — Replication Strategies

> **Mental model:** Think of replication as a newsroom that must keep several printed editions of the same newspaper identical across many cities. **Single-leader** replication is a newsroom with one editor-in-chief: every story is written and approved at headquarters, then wired to regional presses that print exactly what they receive. It is simple and never contradicts itself, but the editor is a bottleneck and, if he collapses mid-shift, the whole operation stalls until someone is promoted — and if two people both think they are now editor-in-chief, you get two contradictory editions (split-brain). **Multi-leader** replication is several regional editors who each approve local stories and then reconcile with one another later; fast for local news, but when two editors independently rewrite the same headline, someone must decide whose version wins. **Leaderless** replication has no editor at all: reporters send each story to several presses directly and, to trust a fact, you check that enough presses agree. The whole subject of replication is the study of how these newsrooms stay in sync, what goes wrong when messages are delayed or an editor dies, and which arrangement fits which kind of news.

> **A second analogy:** Imagine keeping a shared bank ledger backed up in three vaults. **Synchronous** replication is the rule "a deposit is not official until a clerk has personally recorded it in *every* vault" — utterly durable, because a completed deposit provably survives any single vault burning down, but slow, because the customer waits for the slowest clerk in the farthest vault. **Asynchronous** replication is "record it in the main vault, tell the customer it's done, and courier copies to the other vaults whenever convenient" — fast for the customer, but if the main vault burns down before the couriers arrive, the deposit is lost even though the customer was told it succeeded. **Semi-synchronous** replication is the pragmatic middle: "wait until at least one backup vault has it, then confirm" — a bounded wait that still guarantees the deposit survives the main vault's destruction. Replication strategy is, at bottom, a set of decisions about *how many copies must acknowledge before we call a write done*, and every such decision trades latency against durability against the risk of losing acknowledged writes.

### Prerequisites
- Consistency models (file 01): linearizable, sequential, causal, eventual — replication is the mechanism, consistency is the goal
- Logical time and ordering (Phase 1): happens-before, Lamport and vector clocks
- The asynchronous message-passing model: messages may be lost, delayed, duplicated, reordered
- Basic failure model: crash-stop failures, network partitions, and the fact that "crashed" and "slow" are indistinguishable
- Familiarity with a write-ahead log (WAL) and the idea of a state machine applying an ordered log of commands

### Builds toward
- Quorums and consistency tuning (file 03): leaderless replication's R/W/N knobs and R + W > N overlap
- Conflict resolution and CRDTs (file 04): how multi-leader and leaderless divergence is merged correctly
- Consensus (Phase 4): Raft and Paxos are, in essence, single-leader replication done *safely* — with automatic, split-brain-free leader election and a replicated log
- Distributed transactions and two-phase commit, which coordinate writes across replicas atomically
- Fault tolerance (Phase 6): failure detection, failover, and recovery, whose dangers this file introduces
- Chain replication and its use in high-throughput storage systems

Replication is where consistency models stop being abstract contracts and become running machinery. File 01 told you *what* guarantees a client can want; this file tells you *how* copies are actually kept in sync, and — crucially — which strategies can deliver which guarantees. A single-leader system can be made linearizable relatively easily because there is one authoritative order; a leaderless system defaults to eventual consistency and must work to approach linearizability; a multi-leader system cannot be linearizable at all because two leaders accept writes concurrently. Every consistency guarantee you learned to *specify* is, in this file, either *enabled* or *forbidden* by the replication strategy you choose. Understanding replication is therefore the bridge from the theory of consistency to the practice of building a store that honors it, and it is the direct prerequisite for the quorum tuning, conflict resolution, and consensus that follow.

---

## 1. What is it?

### 1.1 Definition and scope

**Replication** is the practice of keeping copies of the same data on multiple independent nodes so that the data survives node failures, stays available when some nodes are unreachable, and can be read from a nearby copy to reduce latency. A **replication strategy** is the specific protocol governing *where writes are accepted, how they propagate to other copies, and when a write is considered complete.* The three canonical strategies — single-leader, multi-leader, and leaderless — differ precisely along those axes, and each induces a distinct set of possible consistency guarantees, failure behaviors, and anomalies.

It is worth separating replication from two neighbors it is often confused with. Replication is not **partitioning** (also called sharding): partitioning splits *different* data across nodes so each node holds a *subset*, whereas replication puts *the same* data on multiple nodes so each holds a *copy*. Real systems usually do both — partition the data into shards, then replicate each shard — but the concerns are orthogonal, and this file is exclusively about replication. Replication is also not **caching**: a cache is a best-effort, evictable, often stale copy with no durability guarantee, whereas a replica is a first-class, durable copy that the system's correctness depends on. Keeping these three concepts distinct — replication, partitioning, caching — prevents a great deal of muddled reasoning about distributed data.

The reason replication is unavoidable in any serious distributed system is that it is the *only* mechanism that simultaneously addresses three otherwise-irreconcilable goals. **Durability**: a single machine's disk can fail, so data that exists on only one node is one hardware fault away from oblivion; replication across independent nodes (ideally in independent failure domains — different racks, data centers, regions) makes data survive faults. **Availability**: if the one node holding your data is down or unreachable, requests fail; with replicas, another copy can serve the request. **Latency**: a user in Tokyo reading from a replica in Virginia pays a 150ms round trip, while a Tokyo replica answers in a millisecond. No single technique other than replication achieves all three, which is why every large-scale store replicates, and why the *choice of strategy* — how the copies coordinate — is one of the foundational architecture decisions.

A theme that recurs throughout this file is that replication's difficulty is entirely a consequence of *failure and delay*. If nodes never crashed and messages were instant, replication would be trivial: broadcast every write to every copy and they would stay identical forever. The entire complexity — leaders and followers, synchronous versus asynchronous, failover, split-brain, conflict resolution — arises because nodes *do* crash, messages *are* delayed and lost, and, most insidiously, a crashed node is *indistinguishable* from a slow one. Almost every hard problem in this file traces back to that last fact: you cannot tell "the leader is dead, promote a new one" apart from "the leader is merely slow," and acting on the wrong guess produces split-brain or unavailability. Keeping this root cause in mind organizes the whole subject.

### 1.2 The three strategies at a glance

**Single-leader replication** (also called primary-backup, master-slave, or active-passive) designates one node as the *leader* (primary). All writes go to the leader, which applies them to its own copy and streams the changes — via a *replication log* — to the other nodes, the *followers* (backups, replicas). Reads may be served by the leader (always fresh) or by followers (possibly stale). This is the strategy used by default in PostgreSQL, MySQL, MongoDB, and most traditional relational databases, and it is the easiest to reason about because there is a single, authoritative order of writes: whatever order the leader applies them in.

**Multi-leader replication** (also called master-master or active-active) allows *more than one* node to accept writes, each acting as a leader that streams its changes to the others. Its signature use case is multi-datacenter deployment: put a leader in each region so local clients get low-latency writes, and let the regional leaders replicate to one another asynchronously. The price is that two leaders can accept *conflicting* writes to the same data concurrently — because neither waits for the other — so multi-leader systems *must* include a conflict-resolution mechanism (file 04). Multi-leader is powerful for geo-distribution and offline-capable clients but fundamentally cannot be linearizable, because concurrent acceptance of writes at two leaders is exactly the divergence linearizability forbids.

**Leaderless replication** (also called Dynamo-style, after Amazon's Dynamo) abolishes the leader entirely. Clients (or a coordinator acting on their behalf) send each write directly to *several* replicas, and read from *several* replicas, using *quorums* to decide what value is current. There is no single authoritative order and no failover, because there is no leader to fail; instead, the system tolerates node failures by simply writing to and reading from whichever replicas are available, and heals divergence in the background via read repair and anti-entropy. Leaderless replication (Cassandra, Riak, DynamoDB's underlying engine) is the most available strategy — it survives node and even datacenter failures with no failover step — and its consistency is *tunable* through the quorum sizes, the subject of file 03.

### 1.3 The replication log — the heart of the mechanism

Underneath single-leader and multi-leader replication sits a **replication log**: an ordered record of the changes the leader made, which followers replay to reach the same state. The log is the linchpin, because it converts "keep these copies identical" into "apply the same ordered sequence of changes to each copy" — a much more tractable problem. If every follower applies exactly the log entries the leader produced, in exactly the leader's order, they arrive at the leader's state. This is the *state-machine replication* principle: identical deterministic state machines fed identical ordered inputs produce identical outputs, so the whole problem reduces to agreeing on and delivering an ordered log.

There are several *formats* a replication log can take, and the choice has real consequences for correctness and flexibility. **Statement-based replication** ships the literal write statements (the SQL) to followers, which re-execute them. It is compact but dangerously fragile: any non-determinism — `NOW()`, `RAND()`, auto-increment races, triggers with side effects — makes followers diverge from the leader, because the same statement produces different results when re-run. **Write-ahead-log (WAL) shipping** streams the low-level, physical log the storage engine already writes for crash recovery — the exact byte-level changes to disk pages. It is faithful and simple but tightly couples followers to the leader's exact storage format and version, making rolling upgrades hard. **Logical (row-based) replication** streams a description of the *logical* row changes (this row was inserted with these values; this row's column changed from X to Y), decoupling the log from the storage engine's internals. Logical replication is the modern default in mature systems precisely because it is deterministic, version-tolerant, and can even feed heterogeneous consumers (change-data-capture pipelines, search indexes, caches).

The distinction between these formats is not academic trivia; it is the source of a whole class of production bugs and a driver of major architectural decisions. A team that uses statement-based replication and then adds a `NOW()` to a query has introduced a silent divergence that will eventually cause a follower to serve wrong data. A team on WAL shipping that tries a rolling upgrade across a storage-format change discovers their followers cannot read the new leader's log. Understanding which log format a system uses — and its determinism and coupling properties — is essential to predicting how it behaves under upgrades, non-deterministic functions, and heterogeneous downstream consumers. The replication log is, quite literally, the thing that makes replication work, so its format is worth understanding deeply.

### 1.4 Synchronous, asynchronous, and semi-synchronous

Orthogonal to *where* writes are accepted is the question of *when a write is acknowledged to the client* relative to its propagation to replicas. This single decision — how many replicas must confirm before the client is told "done" — governs the fundamental trade between latency and durability, and it applies to single-leader and multi-leader systems alike.

In **synchronous replication**, the leader waits for the follower(s) to confirm they have received (and durably stored) a write *before* acknowledging it to the client. The guarantee is strong: once the client hears "success," the write provably exists on multiple nodes, so it survives the leader's failure. The cost is equally clear: the client's write latency is bounded below by the round trip to the slowest synchronous follower, and — worse — if a synchronous follower is down or slow, the leader *cannot acknowledge writes at all*, so a single slow follower can stall the entire system. Fully synchronous replication to *all* followers is therefore rare in practice; the tail latency and availability cost is too high.

In **asynchronous replication**, the leader acknowledges the write to the client *immediately* after applying it locally, and propagates to followers in the background. This is fast — write latency is just the leader's local latency — and resilient to slow followers, since the leader never waits for them. But it opens a dangerous window: if the leader crashes *after* acknowledging a write but *before* the write reached any follower, that write is **lost**, even though the client was told it succeeded. This is the single most important durability hazard in replication, and it is why asynchronous replication, despite being the common default (for its performance), cannot promise that acknowledged writes survive leader failure.

**Semi-synchronous replication** is the pragmatic compromise that most production systems actually use: the leader waits for *at least one* follower (or a specified small number) to confirm before acknowledging, then propagates to the rest asynchronously. This bounds the latency cost (you wait for the fastest of several followers, not the slowest) while guaranteeing that every acknowledged write exists on at least two nodes, so it survives a single leader failure. Semi-synchronous replication is the default posture of well-configured MySQL and PostgreSQL clusters, and understanding *why* — it captures most of synchronous replication's durability at a fraction of its latency and availability cost — is a core piece of replication literacy. The general principle it embodies, "wait for enough but not all," is exactly the quorum idea that file 03 generalizes.

### 1.5 Replication lag and its anomalies

Because asynchronous (and semi-synchronous) replication propagates to some followers in the background, followers are, at any instant, potentially *behind* the leader by some amount — the **replication lag**. Under normal load this lag is milliseconds, but under heavy write load, network congestion, or follower slowness it can grow to seconds or minutes, and this lag is the direct cause of the read anomalies that file 01 named. A read served by a lagging follower returns stale data, and depending on which followers a client's successive requests hit, this manifests as specific, user-visible pathologies.

The three canonical lag anomalies map exactly onto the session guarantees of file 01. A **read-your-writes** violation occurs when a client writes to the leader and then reads from a follower that has not yet received the write — the client's own update appears to vanish. A **monotonic-reads** violation occurs when a client's successive reads hit followers of *different* freshness, so a value that appeared then seems to disappear — time runs backward. And a **causal** (writes-follow-reads) violation occurs when a client reads a value, then makes a dependent write, but a replica applies the dependent write before the value it depended on — producing an effect before its cause across the replication stream. These are not exotic edge cases; they are the everyday consequence of the lag that asynchronous replication necessarily creates, which is why the session-guarantee mechanisms of file 01 exist precisely to paper over them.

The critical mindset here is to treat replication lag as *never zero*. Systems that assume followers are perfectly caught up — that route a read to a random replica right after a write and expect fresh data — are guaranteed to produce these anomalies under real conditions. The professional stance is to assume lag exists, decide per read whether staleness is tolerable, and route accordingly: strongly-consistent reads to the leader (or via a quorum), staleness-tolerant reads to followers. Replication lag is the price of asynchronous propagation, and its anomalies are the price of not thinking about it.

### 1.6 Failover and its dangers

When the leader of a single-leader system fails, the system must **fail over**: detect the failure, choose a new leader from among the followers, and redirect writes to it. Failover is the single most dangerous operation in single-leader replication, because it must be performed *under uncertainty* (you cannot be sure the old leader is truly dead versus merely slow or partitioned) and it interacts with asynchronous replication's lost-write window in subtle, damaging ways. Understanding failover's hazards is essential, because most catastrophic replication incidents happen during failover, not during steady-state operation.

The first hazard is **lost writes on failover**. If replication was asynchronous, the old leader may have acknowledged writes that had not yet reached any follower. When a follower is promoted to leader, those unreplicated writes are gone — and worse, if the old leader later recovers and rejoins as a follower, it may find that the *new* leader has since assigned the same log positions (or primary keys) to *different* writes, forcing the old leader to discard its own acknowledged writes to reconcile. GitHub's 2018 incident (a case study below) is exactly this: a promoted replica lacked writes the old primary had acknowledged. The general lesson is that asynchronous replication and failover together can *lose acknowledged writes*, which is a violation of durability that many teams do not realize their configuration permits.

The second, more dramatic hazard is **split-brain**: two nodes both believing they are the leader simultaneously, each accepting writes, producing two divergent histories that cannot be cleanly merged. Split-brain happens when the failover mechanism promotes a new leader while the old leader is still alive (it was partitioned, not dead), and both continue to accept writes. Preventing split-brain is *the* central challenge of safe failover, and the correct solution is **fencing**: a mechanism (a monotonically increasing epoch or *fencing token*, or a majority-quorum requirement) that ensures the old leader's writes are *rejected* by the storage layer once a new leader is elected. A leader without a fencing mechanism cannot be trusted, because there is no way to guarantee a deposed leader stops writing. This is precisely why *ad hoc* leader election is so dangerous and why consensus algorithms (Raft, Paxos) — which build fencing into the protocol via terms/epochs and majority quorums — are the correct foundation for single-leader replication that must be safe.

### 1.7 State-machine replication and determinism

The theoretical backbone of log-based replication is **state-machine replication (SMR)**: model each replica as a deterministic state machine, feed every replica the *same* sequence of commands in the *same* order, and — because deterministic machines given identical inputs produce identical outputs — every replica ends in the same state. This reduces the whole problem of "keep copies identical" to two sub-problems: *agreeing on the order* of commands (which, done safely with automatic leader election, is consensus) and *delivering* that ordered log reliably to each replica. Almost every strongly-consistent replicated system is, under the hood, state-machine replication over a consensus-ordered log.

The load-bearing word in SMR is **deterministic**. If the state machine is not deterministic — if applying the same command can produce different results on different replicas — then feeding identical logs no longer guarantees identical states, and the whole edifice collapses. This is the deep reason statement-based replication is dangerous (re-executing `NOW()` is non-deterministic) and why logical replication, which records the *resulting* row changes rather than the *statement* that produced them, is safer: it removes the non-determinism by capturing the outcome, not the recipe. Whenever you design a replicated state machine, hunting down and eliminating sources of non-determinism — wall-clock reads, random numbers, iteration order over hash maps, floating-point differences across hardware — is a primary correctness task.

State-machine replication also clarifies exactly what consensus buys you and where it fits. Consensus (Raft, Paxos, Zab) is the machinery that *safely agrees on the order* of the log — including electing a leader without split-brain and guaranteeing that a committed log entry is never lost or reordered even across leader changes. Once you have a consensus-ordered log, replication is "just" replaying it deterministically. This is why Phase 4's consensus material is the natural sequel to this file: single-leader replication with *safe* failover *is* consensus, and understanding replication's failover dangers (§1.6) is exactly the motivation for the consensus algorithms that eliminate them.

### 1.8 Chain replication — a specialized topology

Beyond the three canonical strategies lies a family of specialized topologies, of which **chain replication** (van Renesse & Schneider, 2004) is the most instructive. In chain replication, the replicas are arranged in a linear *chain*: writes enter at the *head*, propagate down the chain node by node, and are acknowledged from the *tail*; reads are served entirely by the *tail*. This arrangement gives strong consistency (the tail has, by construction, the most up-to-date committed state, because a write is not acknowledged until it reaches the tail) with a clean division of labor that can achieve high throughput.

Chain replication's elegance is that it separates the write path from the read path and gives each a single, well-defined responsibility. Because every write must traverse the entire chain before being acknowledged at the tail, and because reads come only from the tail, a read at the tail is guaranteed to reflect every acknowledged write — linearizability falls out of the topology almost for free, without a separate quorum computation. The head handles the write ordering; the tail handles the read serving and the final acknowledgment; the middle nodes just relay and store. This clean pipeline is why chain replication and its variants (CRAQ — Chain Replication with Apportioned Queries, which allows clean reads from any node) underpin several high-performance storage systems.

The trade-offs of chain replication illuminate the design space by contrast with the canonical strategies. Its write latency is the *sum* of the per-hop latencies along the whole chain (higher than single-leader's single hop), but its throughput can be excellent because each node does a small, uniform amount of work and the load is spread. Its failure handling requires carefully removing a failed node from the chain and re-linking its neighbors — simpler than general failover in some ways, but requiring a separate coordination service (often a consensus-backed configuration manager) to manage chain membership. Chain replication is a reminder that "single-leader, multi-leader, leaderless" is a useful first taxonomy, not an exhaustive one, and that clever *topologies* can achieve specific goals (here, strong consistency with high throughput) that the canonical strategies achieve less cleanly.

### 1.9 Read scaling and the read/write split

A major practical motivation for replication — distinct from durability and availability — is **read scaling**: because followers hold full copies, they can serve read traffic, multiplying a system's read capacity by adding replicas. Many real workloads are read-heavy (far more reads than writes), so offloading reads to followers while the leader handles writes is a hugely effective scaling pattern, and it is the default reason many teams first adopt replication. A single-leader system with ten read replicas can serve roughly ten times the read throughput of the leader alone, at the cost of the followers' staleness.

The catch, and the reason this connects back to consistency, is that follower reads are *stale* by the replication lag, so the read/write split forces a per-read consistency decision. Reads that must be fresh (a user viewing data they just wrote; a balance about to be spent) must go to the leader or through a mechanism that guarantees freshness; reads that tolerate staleness (analytics, browsing, recommendations) can go to followers. Systems that blindly route all reads to followers "for scaling" reintroduce exactly the read-your-writes and monotonic-reads anomalies of §1.5. The read/write split is powerful but not free — it trades read capacity for staleness, and managing that trade per read is the discipline that makes it safe.

There is also a subtle capacity trap in the read/write split worth naming: replication itself consumes write capacity on every follower. Each follower must apply the *entire* write stream to stay current, so adding read replicas does *not* scale writes — every replica still does all the write work. This means single-leader replication scales reads beautifully but does nothing for write throughput, which remains capped by the single leader. When write volume becomes the bottleneck, replication alone cannot help; you must *partition* (shard) the data so different leaders own different subsets, combining partitioning with replication. Recognizing that replication scales reads but not writes is a key piece of capacity planning that beginners frequently miss.

### 1.10 Historical context

Replication's intellectual history mirrors the field's shift from single machines to distributed systems. Primary-backup replication is the oldest and most intuitive approach, formalized in the 1980s as databases first needed high availability; it maps directly onto the mental model of "a main copy and its backups." The theoretical foundation, **state-machine replication**, was articulated by Leslie Lamport and later crystallized in his tutorial framing (Schneider's 1990 survey "Implementing Fault-Tolerant Services Using the State Machine Approach" is the canonical reference), establishing that fault-tolerant services reduce to agreeing on and replaying an ordered command log.

The 2000s brought two landmark systems that defined the modern strategy space. Amazon's **Dynamo** (2007) popularized *leaderless* replication with tunable quorums, prioritizing availability under partition for the shopping-cart use case, and seeded an entire generation of AP stores (Cassandra, Riak, Voldemort). Around the same time, the practical difficulty of *safe* single-leader failover drove the maturation of consensus algorithms: Paxos (Lamport, 1998, though understood slowly) and later **Raft** (Ongaro & Ousterhout, 2014, designed explicitly for understandability) provided principled, split-brain-free leader election and log replication, turning "single-leader with dangerous ad hoc failover" into "single-leader with proven-safe automatic failover." Chain replication (van Renesse & Schneider, 2004) added a high-throughput strongly-consistent topology to the toolkit.

The through-line of this history is a steady migration from *ad hoc* to *principled* replication. Early systems replicated with hand-rolled failover scripts and hoped split-brain would not happen; modern systems either accept eventual consistency deliberately (Dynamo-style, with conflict resolution) or use consensus to make single-leader replication provably safe. The lesson embedded in this history — that unprincipled failover is a landmine, and that the field's answer was either "embrace AP and merge conflicts" or "use consensus for CP" — is exactly the fork every replication design still faces today. This file introduces the strategies; Phase 4's consensus and file 04's CRDTs are the two principled resolutions the history produced.

### 1.11 The read path versus the write path

A clarifying lens for every strategy is to analyze the *read path* and the *write path* separately, because a strategy's guarantees and costs differ sharply between them. The write path is where ordering, durability, and conflicts live: single-leader funnels all writes through one node (one order, one bottleneck), multi-leader accepts writes at several nodes (parallel, conflict-prone), leaderless writes to a quorum (available, unordered). The read path is where freshness and scaling live: reads can go to the leader (fresh, limited capacity), to followers (stale, scalable), to a quorum (tunable), or to a chain's tail (fresh by construction).

Separating the two paths explains apparent paradoxes and guides design. A single-leader system can serve *linearizable writes* but *stale reads* simultaneously — the write path has one order, but the read path, if it uses followers, is stale (this is exactly ZooKeeper's design, from file 01's case study). Chain replication deliberately gives the write path a long pipeline (head to tail) to give the read path a clean guarantee (the tail is always current). When you evaluate a system, ask two separate questions — "what does the write path guarantee?" and "what does the read path guarantee?" — because a single "consistency" label often hides different answers for each.

This path-separation lens also clarifies where each optimization applies. Read scaling (adding followers) helps only the read path; it does nothing for the write path, which remains bottlenecked at the leader — the §1.9 insight, restated in path terms. Write scaling requires partitioning the write path across independent leaders. Freshness mechanisms (leader reads, quorum reads, session tokens) operate on the read path. Durability mechanisms (semi-sync, quorum commit) operate on the write path. Keeping the two paths distinct in your mind is one of the most useful habits for reasoning about any replicated system, because almost every mechanism targets one path or the other, rarely both.

### 1.12 Replication topology and failure domains

Where you *place* replicas matters as much as how you coordinate them, because replication's durability and availability benefits depend entirely on replicas failing *independently*. Three replicas on the same server, or the same rack, or drawing the same power circuit, provide far less protection than three replicas in three different data centers, because correlated failures (a power outage, a rack switch failure, a fire) can take out all three at once. The concept of a **failure domain** — a set of components that tend to fail together — is essential: replicas should be spread across failure domains so that no single domain's failure loses a quorum.

The trade is that spreading replicas across failure domains for *independence* increases the *latency* between them, which raises the cost of synchronous replication and of any cross-replica coordination. Three replicas in one data center replicate in microseconds; three across continents replicate in tens or hundreds of milliseconds. So topology choices trade correlated-failure resistance against coordination latency, and the right answer depends on what you are protecting against: a single-datacenter deployment survives server and rack failures cheaply but not a datacenter loss, while a multi-region deployment survives regional disasters but pays cross-region latency on every coordinated operation.

This topology dimension interacts with the strategy choice. Single-leader replication across regions makes every write pay the cross-region round trip to the leader — often unacceptable, which pushes global systems toward multi-leader (a leader per region) or leaderless (quorums that can be region-local). Chain replication's per-hop latency compounds with cross-region placement. Understanding failure domains and their latency cost is what turns "we have three replicas" into "we have three replicas that will actually survive the failures we care about, at a coordination cost we can afford" — a distinction that separates real durability from the illusion of it.

---

## 2. Why does it matter?

If §1 explained what the strategies are, this section explains why the choice among them is one of the highest-stakes decisions in a distributed system. The replication strategy determines your durability, your availability, your latency, your write scalability, and — through all of these — which consistency models you can even offer. Getting it wrong is expensive and hard to reverse.

### 2.1 It determines which consistency models are achievable

The most important reason replication strategy matters is that it *bounds* the consistency models you can provide. A single-leader system can offer linearizability (all writes have one authoritative order) but at the cost of a write bottleneck and failover risk. A multi-leader system *cannot* offer linearizability at all, because two leaders accept writes concurrently — the best it can do is causal or eventual consistency with conflict resolution. A leaderless system defaults to eventual consistency and can *approach* linearizability only through quorum overlap and careful read repair. So the strategy choice is upstream of the consistency choice: you cannot decide "I want linearizability" and then pick multi-leader; the strategy forecloses the model.

This coupling is why the two topics are taught back-to-back. File 01's hierarchy of models is a menu of *goals*; this file's strategies are the *means*, and not every means can reach every goal. An engineer who understands both can reason "I need read-your-writes across regions with low write latency, so multi-leader with per-user session routing" or "I need a linearizable lock, so single-leader backed by consensus" — matching means to goal. An engineer who understands only one side either specifies impossible goals or picks strategies blindly. The value of this file is precisely in making the means-to-goal mapping explicit.

### 2.2 It sets your durability and data-loss risk

The synchronous/asynchronous choice, and the failover design, directly determine whether acknowledged writes can be lost. Asynchronous replication with automated failover — a very common default — *can lose acknowledged writes* if the leader crashes before propagating them. Many teams run this configuration without realizing it violates the durability they assume they have. Understanding replication is what lets you know, before an incident, exactly which failures can lose data and to size the risk against your requirements.

The stakes here are as high as they get in data systems, because lost data is often unrecoverable and always erodes trust. A payment marked complete that vanishes on failover, an order acknowledged then lost, a user's post that disappears — these are the failures that make headlines and lose customers. The replication strategy is the mechanism that either protects against or permits these losses, and the protection (synchronous or semi-synchronous replication, fenced failover, consensus-backed commits) always costs latency or availability. Making that trade consciously, rather than inheriting a default, is a core responsibility of anyone building on replicated storage.

### 2.3 It governs write latency and geographic performance

Where writes are accepted, and how many replicas must confirm, sets the floor on write latency. A single-leader system forces every write to the leader, so a client far from the leader pays a round trip on every write — brutal for a globally distributed user base. Multi-leader replication exists precisely to fix this: a leader in each region gives local clients local-latency writes. Leaderless replication spreads writes across replicas and can tune how many must confirm. The strategy is thus the primary lever on write performance, especially at geographic scale.

For read latency, replication is what makes low-latency global reads *possible* at all: put a replica near each user population and reads become local. But as §1.9 noted, those local reads are stale, so the strategy also determines the *consistency* of low-latency reads. The interplay of strategy, geography, latency, and staleness is one of the richest parts of distributed-systems design, and it is entirely governed by the replication choices this file develops. A system's felt performance — how snappy it is for users around the world — is in large part a consequence of its replication strategy.

### 2.4 It defines your failure and availability behavior

Different strategies fail differently, and the differences are stark. A single-leader system is unavailable for *writes* during the window between the leader failing and a new leader being promoted — the failover gap — which can be seconds to minutes, and which risks split-brain and lost writes. A leaderless system has *no failover at all*: because there is no leader, a node failure just means clients use other replicas, so writes and reads continue seamlessly through node and even datacenter failures. Multi-leader systems continue accepting writes at surviving leaders during a partition, at the cost of divergence to reconcile later.

A crucial subtlety is *how the strategy behaves during a partition* specifically, because partitions (not clean crashes) are the failures that most distinguish the strategies. Under partition, single-leader must decide: does the minority side (lacking the leader, or lacking a majority to elect one) refuse writes (CP, unavailable) or risk a second leader (split-brain)? Leaderless stays available on both sides if quorums can be formed, converging later. Multi-leader keeps both sides writable, diverging and reconciling on heal. This partition behavior *is* the strategy's CAP position, and it is the behavior on the system's worst day — which is exactly when the choice matters most. A strategy that looks fine under clean crashes can behave catastrophically under partition if its partition semantics were not designed deliberately, which is why "what happens under partition?" should be asked of every strategy choice.

This means the strategy is, in effect, your availability architecture. If you need to survive node failures with zero write downtime, leaderless (or multi-leader) is structurally suited, while single-leader requires fast, safe failover to approach it. If you need a single authoritative order more than you need zero-downtime writes, single-leader (with consensus) is the fit. Choosing a strategy is choosing how your system behaves on its worst day — during failures and partitions — which is exactly when the choice matters most and when a mismatch is most catastrophic.

### 2.5 It shapes operational complexity

Strategies differ enormously in how hard they are to operate. Single-leader replication is conceptually simple but operationally fraught around failover — you need failure detection, a safe promotion mechanism, fencing to prevent split-brain, and client redirection, and getting any of these wrong causes incidents. Multi-leader replication adds the ongoing burden of conflict resolution, which is application-visible and never fully "solved." Leaderless replication trades failover complexity for the complexity of quorum tuning, read repair, and anti-entropy — background processes that must be understood and monitored.

The operational profile is a real and often-underweighted factor in the strategy choice. A team without the expertise to operate safe failover should not run single-leader replication with hand-rolled promotion; they should use a system where consensus handles it (or a managed service). A team that cannot reason about conflict resolution should avoid multi-leader. Matching the strategy to the team's operational capacity is as important as matching it to the technical requirements, and it is a dimension that pure "which is fastest/most-consistent" comparisons miss. This file's job is partly to make these operational costs visible so they can be weighed.

### 2.6 It is the substrate for consensus and transactions

Higher-level distributed-systems machinery is built *on top of* replication, so understanding replication is prerequisite to understanding consensus, distributed transactions, and coordination services. Consensus (Phase 4) is, in one framing, single-leader replication with a provably-safe election and commit protocol. Distributed transactions coordinate writes across replicated shards, relying on the replication layer for durability. Coordination services like ZooKeeper and etcd are replicated state machines whose entire value proposition is safe, consistent replication. You cannot understand any of these without first understanding the replication substrate they extend.

This positioning also explains the file's place in the curriculum. Replication sits between the *specification* of consistency (file 01) and the *safety machinery* of consensus (Phase 4). It is where the abstract guarantees become concrete mechanisms, and where the dangers (split-brain, lost writes) that consensus exists to solve first become visible. Mastering replication is thus not an end in itself but the foundation on which the rest of the distributed-systems edifice is built, which is why the effort invested here compounds across every later topic.

Concretely, understanding replication makes the consensus material in Phase 4 far less mysterious, because you will already have felt the *need* for it. Once you have traced how asynchronous replication loses writes on failover (§5.4) and how a deposed leader causes split-brain without fencing (§5.5), the elaborate machinery of Raft — terms, majority-quorum commit, the leader-completeness property — reads not as arbitrary complexity but as the *minimal* set of mechanisms that make single-leader replication safe. Replication is thus the motivating problem for which consensus is the solution, and studying it first means you arrive at consensus asking the right questions. The same is true forward to CRDTs: having felt the pain of multi-leader conflict resolution, you will appreciate why order-independent merge functions are so valuable. This is why replication is taught in the middle of the phase — it is the hinge that connects specification to solution.

### 2.7 It determines change-data-capture and integration options

A frequently overlooked benefit of understanding replication logs is that they are the foundation of **change data capture (CDC)** — the practice of streaming a database's changes to downstream consumers (search indexes, caches, data warehouses, event streams). Logical replication, because it emits a clean, deterministic, storage-independent description of row changes, can feed not just database followers but arbitrary consumers. This turns the replication log into an integration backbone: the same mechanism that keeps followers in sync can keep an Elasticsearch index, a Redis cache, and a Kafka topic in sync with the database.

Understanding this unlocks a powerful architectural pattern — treating the replication log as the *source of truth for change events*, rather than having applications dual-write to the database and to downstream systems (a notoriously bug-prone pattern that can lose or reorder events). CDC via logical replication guarantees the downstream systems see exactly the changes the database committed, in order, with no dual-write inconsistency. Modern data architectures (the "log-centric" or "turning the database inside out" designs popularized by Kafka's creators) rest on exactly this insight, which is why the seemingly low-level detail of replication-log format has outsized architectural consequences.

### 2.8 It affects cost and resource utilization

Finally, the replication strategy has direct cost implications. Every replica consumes storage and, because it must apply the full write stream, write-processing capacity — so a three-way replicated, read-scaled cluster costs roughly three times the storage of an unreplicated one plus the read replicas. Synchronous replication adds latency that can require more instances to meet throughput targets. Cross-region replication incurs inter-region network egress costs, which at scale are substantial. The strategy choice is thus also a cost-structure choice.

An engineer who understands replication can optimize this cost structure — using asynchronous replication where the durability trade permits, sizing the number of read replicas to actual read load, choosing regions to minimize egress, and avoiding over-replication of data that does not need it. An engineer who treats replication as a black box either over-provisions (paying for durability or read capacity they do not need) or under-provisions (discovering the shortfall during an incident). As with consistency models, replication literacy converts a source of hidden cost into a deliberately managed one.

### 2.9 It enables independent evolution and integration

A final, forward-looking reason replication matters is that the replication log, especially in its logical form, is the seam along which a system can *evolve* and *integrate* without fragility. Because logical replication emits a clean, ordered, storage-independent stream of committed changes, it lets you add new consumers — a search index, a cache, a data warehouse, an event stream — without touching the application's write path. The application writes to the database as before; the new consumers subscribe to the log. This decoupling is what allows a data architecture to grow new capabilities incrementally rather than requiring risky changes to the core write path each time.

The same seam enables online schema changes, zero-downtime migrations, and version upgrades, all of which are variations on "run two systems in parallel, keep them in sync via the log, then cut over." Logical replication makes the old and new systems (old schema and new, old version and new, old database and a replacement) stay consistent during the transition, so the cutover is a low-risk switch rather than a big-bang migration. Teams that understand the replication log as an *evolution mechanism*, not just a *sync mechanism*, unlock a whole category of safe operational changes. Teams that do not treat the log this way resort to riskier maintenance windows and dual-write hacks — the fragile pattern of §3.8. Replication literacy thus pays off not only in day-one design but in the years of evolution that follow.

---

## 3. What happens without it?

The value of understanding replication strategies is clearest when you catalog the failures that befall systems built without that understanding — or without replication at all. Most of these failures are severe (data loss, extended outages, split-brain corruption) and many are the stuff of famous postmortems.

### 3.1 Total data loss on single-node failure

Without replication, data exists on exactly one node, so that node's disk failure — an inevitability at scale, where disks fail daily across a large fleet — destroys the data permanently. There is no copy to recover from. This is the most basic reason replication exists, and it is why any system holding data it cannot afford to lose *must* replicate across independent failure domains. A system without replication is not a distributed system's data layer; it is a time bomb whose fuse is the mean-time-to-failure of a single disk.

The insidious part is that this failure is invisible until it happens. A single-node database works perfectly in development, in testing, and in production — right up until the disk fails, at which point the data is simply gone. Teams that skip replication "for now" are making an unhedged bet that no disk will fail before they get around to it, a bet that scale and time guarantee they will eventually lose. Replication is the insurance whose premium (extra nodes, extra complexity) is paid continuously to avoid the catastrophic, unrecoverable loss.

### 3.2 Extended downtime with no failover

A system with one copy of the data is unavailable whenever that copy is down — for maintenance, for a crash, for a network problem. There is nowhere else to serve the request. Even with a backup copy but *without a failover strategy*, the system stays down until a human manually promotes the backup and redirects traffic — minutes to hours of downtime, during a stressful incident, with the ever-present risk of a mistake. Understanding replication *strategy* — not just having copies but having a plan for using them when the primary fails — is what turns a multi-hour outage into a seconds-long blip.

The absence of a considered failover strategy is a common and painful gap. Many teams replicate for durability but never rehearse or automate failover, so when the leader actually fails, they discover their runbook is stale, the promotion is manual and error-prone, and the redirection of clients is ad hoc. The result is a long, chaotic outage that replication was supposed to prevent. Having replicas without a safe, tested failover strategy is a half-solution that provides durability but not availability — and the availability was often the primary reason for replicating in the first place.

### 3.3 Split-brain corruption from naive failover

The mirror-image failure of no failover is *unsafe* failover: promoting a new leader without fencing the old one, producing split-brain — two leaders accepting divergent writes. This is worse than downtime, because it *corrupts* data: two conflicting histories that cannot be cleanly reconciled, requiring painstaking manual repair and often accepting some data loss. Split-brain is the signature disaster of hand-rolled failover, and it happens precisely because the failover mechanism could not distinguish "leader dead" from "leader partitioned but alive" and guessed wrong.

Without an understanding of fencing tokens, epochs, and majority quorums — the mechanisms that make failover safe — teams build promotion logic that "usually works" and occasionally corrupts everything. The correct response, as §1.6 explains, is either to use a consensus-backed system that builds fencing into the protocol, or to implement fencing explicitly. Teams that do not know these mechanisms exist reinvent failover badly, and split-brain is the recurring punishment. This is one of the strongest arguments for not rolling your own replication with failover: the correct solution is subtle, and the cost of getting it wrong is data corruption.

### 3.4 Silent divergence from non-deterministic replication

A team using statement-based replication without understanding its determinism requirements will introduce a non-deterministic function — `NOW()`, `RAND()`, an auto-increment race — and their followers will silently diverge from the leader. No error, no crash; just followers slowly drifting to different data than the leader, so that reads from different replicas return different answers. This divergence can persist undetected for a long time, corrupting the very consistency replication was meant to provide.

The failure is a direct consequence of not understanding the state-machine-replication determinism principle (§1.7). Someone who knows that replicas must be fed *deterministic* inputs will either avoid statement-based replication or scrub non-determinism from their statements; someone who does not will scatter `NOW()` calls through their code and be baffled when replicas disagree. This is a clear case where a piece of theory (determinism in SMR) directly prevents a class of production bugs, and where its absence permits silent, hard-to-diagnose corruption.

### 3.5 Read anomalies degrading user experience

A team that routes reads to followers for scaling without understanding replication lag will ship the read-your-writes, monotonic-reads, and causal anomalies of §1.5 straight to their users: profiles that don't save, feeds that flicker, replies that precede questions. Because these anomalies are invisible in single-node development and appear only under production replication lag, they are reported as random glitches and resisted every attempt to reproduce. Without the concept of replication lag and its anomalies, the team cannot even name the failure, let alone fix it with leader-routing or session guarantees.

This is the practical intersection of this file with file 01: the anomalies are *consistency* failures, but their *cause* is a replication mechanism (lag from asynchronous follower propagation). Understanding the mechanism is what lets you connect the user-visible symptom ("my post disappeared") to the root cause ("the read hit a lagging follower") to the fix ("route this user's reads to the leader or a caught-up replica"). A team that understands replication lag prevents these anomalies by design; a team that does not ships them and chases ghosts.

### 3.6 Write bottlenecks from unpartitioned single-leader

A team that adopts single-leader replication for read scaling and then hits a write-throughput ceiling — because every write must go through the one leader, and adding read replicas does nothing for writes (§1.9) — will be stuck if they do not understand that replication scales reads but not writes. They may keep adding replicas, seeing no write improvement, before realizing they need to *partition* the data across multiple leaders. This is a capacity-planning failure rooted in not understanding what replication does and does not scale.

The fix requires combining replication with partitioning, a more complex architecture that the team must understand to adopt. Without the conceptual clarity that "replication is for reads, durability, and availability; partitioning is for write scale," teams either over-invest in replicas that don't help or panic-migrate to a different database when the real fix was to shard. Knowing the boundaries of what each technique scales is essential capacity-planning literacy, and its absence leads to expensive, ineffective scaling attempts.

### 3.7 Inability to reason about geo-distribution

A team building a global application without understanding the strategies will make poor geographic choices: a single leader forcing every write worldwide through one region (terrible write latency for distant users), or naive multi-region writes without conflict resolution (divergence and data loss). Geo-distribution is where the strategy choice matters most and where mistakes are most visible to users, yet it requires precisely the strategy understanding this file provides — knowing that multi-leader gives local writes at the cost of conflicts, that leaderless can span regions with tunable consistency, and that single-leader linearizability across regions costs a global round trip.

Without this understanding, geo-distribution devolves into guesswork with painful user-facing consequences: laggy writes, lost updates, or inconsistent data across regions. The strategies are the vocabulary for reasoning about the fundamental tension of geo-distribution — you cannot have low-latency local writes *and* a single global order *and* availability under inter-region partition, so you must choose. A team fluent in the strategies chooses deliberately; a team that is not discovers the trade-offs the hard way, in production, region by region.

### 3.8 Fragile, dual-write integrations

Finally, a team that does not understand replication logs and change data capture will integrate their database with downstream systems (search, cache, analytics) via *dual writes*: the application writes to the database and then separately writes to the downstream system. This pattern is notoriously broken — if the second write fails, or the two writes race, or the process crashes between them, the systems diverge, and there is no clean recovery. The downstream index shows data the database doesn't have, or vice versa, and reconciling requires a full re-sync.

The correct pattern — streaming changes from the replication log via CDC (§2.7) — is invisible to a team that does not understand the log as an integration point. They keep building dual-write integrations, keep suffering the divergence, and keep manually re-syncing, never realizing that the replication log already contains exactly the ordered, committed change stream they need. This is a case where understanding a "low-level" replication detail (the log and its logical format) unlocks a fundamentally more robust architecture, and where its absence traps teams in a fragile pattern.

### 3.9 Correlated failures defeating naive replication

A subtle failure of replication done without understanding failure domains (§1.12) is *correlated failure*: replicas that were supposed to fail independently instead fail together, because they shared a hidden dependency. Three replicas on the same rack die together when the rack switch fails; three in the same data center die together in a power outage; three drawing from the same cloud availability zone die together when that zone has an incident. The team believed they had triple redundancy, but the effective redundancy against the failure that actually occurred was one, and the data was lost or unavailable despite "replication."

The insidious part is that correlated-failure risk is invisible in normal operation and in most testing — the replicas *are* independent for the common case of a single-disk failure, and the shared dependency only bites during the rarer correlated event. A team that does not deliberately spread replicas across failure domains is making an unhedged bet that no correlated failure will occur, and at scale, over time, that bet loses. Understanding failure domains is what converts "we have three replicas" into "we have three replicas that survive the failures we care about," and its absence is why some organizations discover, during a regional outage, that their carefully-replicated data was all in one region.

### 3.10 Unbounded replication lag under load

Finally, a team that does not treat replication lag as a first-class, monitored quantity can suffer *unbounded lag* under load: a write spike or a slow follower causes the follower to fall further and further behind, and because nothing bounds or alarms on the lag, it grows to minutes or hours before anyone notices. During this time, follower reads are grossly stale, the lost-write window (for semi-sync that fell back to async) is enormous, and if a failover occurs, the promoted follower is far behind, maximizing lost writes. The lag, left unmonitored, quietly degrades every guarantee the system was supposed to provide.

Without the concept of replication lag as a metric to watch and bound, the team has no early warning: the system appears healthy (it is still serving requests) even as its consistency and durability guarantees silently erode. The fix — monitoring lag, alerting when it exceeds a threshold, and investigating its causes (write spikes, slow disks, network saturation) — requires first understanding that lag exists, varies, and matters. A team fluent in replication treats lag like a vital sign; a team that is not discovers, during an incident, that their followers were an hour behind and their "durable" writes were anything but.

---

## 4. Side-by-side comparison

The tables in this section compress the strategy trade-offs into scannable form. Read them as decision aids: given a requirement (global low-latency writes; zero-downtime failover; a single authoritative order), the tables point to the strategy and configuration that fit, and the surrounding prose explains how to decide.

### 4.1 The three replication strategies

| Property | Single-leader | Multi-leader | Leaderless |
|---|---|---|---|
| Where writes accepted | One leader only | Multiple leaders | Any replica (quorum) |
| Write conflicts possible | No | Yes (must resolve) | Yes (must resolve) |
| Linearizability achievable | Yes (with care) | No | Approaches it via quorum |
| Failover needed | Yes (dangerous) | Per-leader, tolerant | None (no leader) |
| Availability under partition | Minority side unavailable | Both sides writable | Highly available |
| Write latency (geo) | High (round trip to leader) | Low (local leader) | Tunable |
| Operational complexity | Failover, fencing | Conflict resolution | Quorum tuning, repair |
| Typical systems | PostgreSQL, MySQL, MongoDB | CouchDB, multi-region MySQL | Cassandra, Riak, DynamoDB |

The two rows that most often drive the decision are "linearizability achievable" and "write latency (geo)." If you need a single authoritative order (linearizability) — for locks, unique IDs, or strict correctness — single-leader is the only canonical strategy that provides it, so multi-leader is immediately off the table regardless of its latency appeal. If instead you need low-latency writes for a geographically dispersed user base and can tolerate conflict resolution, multi-leader or leaderless is the fit. These two requirements are frequently in tension, which is exactly why the strategy choice is hard: the strategy that gives a single order (single-leader) is the one with the worst geographic write latency, and the strategies with good geographic latency (multi-leader, leaderless) cannot give a single order. Resolving this tension — often by using different strategies for different data — is the essence of replication design.

### 4.2 Synchronous vs asynchronous vs semi-synchronous

| Property | Synchronous | Asynchronous | Semi-synchronous |
|---|---|---|---|
| Acknowledge after | All replicas confirm | Leader applies locally | At least one replica confirms |
| Write latency | Highest (slowest replica) | Lowest (local) | Bounded (fastest follower) |
| Durability of acked write | Survives any single failure | May be lost on leader crash | Survives leader crash |
| Availability if follower slow | Blocks (can't ack) | Unaffected | Mostly unaffected |
| Lost-write window | None | Real and dangerous | Eliminated |
| Typical use | Rare (too costly) | Common default | Recommended default |

This table's key insight is that semi-synchronous replication captures most of synchronous replication's durability at a fraction of its latency and availability cost — which is why it is the recommended default for systems that care about not losing acknowledged writes. Fully synchronous replication to all replicas is rarely used because a single slow or down replica stalls all writes, an unacceptable availability cost. Fully asynchronous replication is common because it is fastest, but its lost-write window (a leader crash losing acknowledged writes) is a durability hazard many teams underestimate. Semi-synchronous — wait for one follower, then propagate to the rest — is the sweet spot: acknowledged writes provably survive a leader crash (they are on at least two nodes), while latency is bounded by the fastest follower rather than the slowest. Understanding this three-way trade, and defaulting to semi-synchronous unless you have a specific reason not to, is core replication competence.

The subtle danger this table hides is the *silent fallback from semi-sync to async*. Many systems configured for semi-synchronous replication will, if the confirming follower is down or times out, quietly fall back to asynchronous behavior (ack anyway) to preserve availability — reopening the lost-write window exactly when you thought you had closed it. This is a policy decision (durability versus availability) that must be made consciously: some systems block writes until a follower is available (preserving durability, sacrificing availability), others ack anyway (preserving availability, risking loss). Neither is universally right, but *not knowing which your system does* is a common and dangerous gap. When configuring semi-synchronous replication, always determine what happens when no follower can confirm, because that is the failure mode that decides whether your durability guarantee is real or aspirational.

### 4.3 Replication log formats

| Format | What it ships | Determinism | Coupling | Best for |
|---|---|---|---|---|
| Statement-based | The SQL statements | Fragile (NOW, RAND) | Low | Simple, deterministic workloads |
| WAL shipping | Physical byte-level changes | Faithful | High (storage format) | Same-version homogeneous replicas |
| Logical / row-based | Logical row changes | Deterministic | Low | Modern default; CDC; upgrades |

The trade-off among log formats is between compactness, determinism, and coupling, and the modern consensus strongly favors logical replication. Statement-based is compact but its non-determinism (re-executing `NOW()` gives different results) makes it unsafe for anything but carefully controlled workloads. WAL shipping is perfectly faithful (it replays the exact physical changes) but couples followers tightly to the leader's storage engine version and format, making rolling upgrades and heterogeneous consumers impossible. Logical replication — shipping the *resulting* row changes rather than the *statement* or the *physical bytes* — is deterministic, decoupled from storage internals, and can feed heterogeneous downstream consumers (the CDC use case of §2.7). The general rule: prefer logical replication unless you have a specific reason not to, because its determinism prevents silent divergence and its decoupling enables upgrades and integration.

The "coupling" column deserves special attention because it drives operational flexibility that beginners rarely anticipate. WAL shipping's high coupling means your followers must run the exact same database version and storage format as the leader, so a version upgrade requires taking the whole cluster down together — no rolling upgrade. Logical replication's low coupling means a follower can run a *different* version, enabling rolling upgrades (upgrade a logical replica, promote it, upgrade the rest) and even replication into an entirely different system. This is why mature databases added logical replication *on top of* their existing WAL shipping: not for the common case (WAL shipping is faster) but specifically to unlock upgrades, migrations, and CDC. When evaluating a system's replication, the coupling of its log format tells you how painful its upgrades and integrations will be — a cost that recurs for the life of the system.

### 4.4 Failover hazards and their mitigations

| Hazard | Cause | Consequence | Mitigation |
|---|---|---|---|
| Lost writes | Async replication + failover | Acknowledged writes vanish | Semi-sync replication; consensus commit |
| Split-brain | Promote new leader, old still alive | Divergent histories, corruption | Fencing tokens / epochs; majority quorum |
| Long unavailability | Slow failure detection/promotion | Extended write outage | Fast, automated, tested failover |
| Stale reads from old leader | Deposed leader still serving | Linearizability violated | Leader leases; fencing |
| Cascading failure | New leader can't handle load | Second failure under stress | Capacity headroom; load shedding |

This table is essentially a checklist for designing safe failover, and every row maps to a mechanism developed elsewhere in the phase. The two most dangerous hazards — lost writes and split-brain — both have principled mitigations (semi-synchronous/consensus commit for the former, fencing/majority quorum for the latter) that ad hoc failover typically omits. The recurring theme is that *safe failover is hard and its correct solution is subtle*, which is the single strongest argument for using consensus-backed replication (Raft/Paxos) rather than rolling your own promotion logic: consensus builds every mitigation in this table into the protocol. When you see a system claim "automatic failover," the right question is "how does it prevent split-brain and lost writes?" — and if the answer is not "fencing/epochs and majority quorum," be skeptical.

Notice that the hazards are not independent — they compound. A false-positive failover (from an aggressive failure detector) combined with asynchronous replication combined with no fencing produces the worst case: a spurious promotion of a lagging follower while the old leader is still alive, yielding both lost writes *and* split-brain from a transient network blip. The GitHub 2018 incident (case study 2) is precisely this compounding. This is why safe failover cannot be achieved by patching one hazard at a time; it requires an integrated design where the failure detector, the replication acknowledgment, and the fencing all cooperate — which is exactly what consensus provides as a package. The table is a checklist, but the deeper lesson is that the items must be satisfied *together*, because the failures interact.

### 4.5 Read scaling vs write scaling

| Concern | Replication | Partitioning (sharding) |
|---|---|---|
| Scales reads | Yes (add read replicas) | Yes (spread across shards) |
| Scales writes | No (every replica does all writes) | Yes (each shard's leader is independent) |
| Provides durability | Yes (multiple copies) | No (a shard is one copy unless also replicated) |
| Provides availability | Yes | Partial (one shard down ≠ all down) |
| Adds staleness | Yes (follower lag) | No | 
| Combined in practice | Replicate each shard | Partition, then replicate |

The critical takeaway from this table is that *replication and partitioning solve different problems and are usually combined*. Replication scales reads and provides durability and availability but does nothing for write throughput, because every replica must apply every write. Partitioning scales writes (each shard has an independent leader) but does not by itself provide durability (a shard is a single copy). Real large-scale systems do both: partition the data into shards for write scale, then replicate each shard for durability and read scale. Understanding this division is essential capacity planning — when writes are the bottleneck, add shards (partition); when reads are the bottleneck or you need durability, add replicas (replicate). Confusing the two leads to the ineffective scaling attempts of §3.6.

The "adds staleness" row highlights a further asymmetry worth internalizing: replication introduces staleness (followers lag), while partitioning does not (each shard is a single authoritative copy of its keys). This means the two techniques have different consistency footprints — routing a read to a follower may return stale data, but routing a read to the correct shard returns fresh data (subject to that shard's own replication). When you combine them (partition, then replicate each shard), you inherit *both* profiles: the shard tells you *which* nodes hold a key, and the shard's replication tells you the *freshness* trade among those nodes. Reasoning about a partitioned-and-replicated system cleanly requires keeping these two axes separate — partitioning answers "where is this key?", replication answers "how fresh and durable is each copy of it?" — and conflating them is a reliable source of confusion in large-scale designs.

### 4.6 Strategy-to-consistency mapping

| Strategy | Default consistency | Strongest achievable | How |
|---|---|---|---|
| Single-leader (sync reads from leader) | Linearizable | Linearizable | One order; read from leader with lease |
| Single-leader (async follower reads) | Eventual/sequential | Linearizable (via leader) | Route strong reads to leader |
| Multi-leader | Eventual/causal | Causal | Cannot be linearizable; track causality |
| Leaderless (R+W>N) | Eventual (default) | Near-linearizable | Quorum overlap + read repair |

This table makes explicit the §2.1 point that strategy bounds consistency. Single-leader can reach linearizability because it has one authoritative order — you just have to read from the leader (with a lease) rather than a lagging follower. Multi-leader hits a hard ceiling at causal consistency, because concurrent acceptance at two leaders is fundamentally incompatible with a single real-time order. Leaderless defaults to eventual but climbs toward (though rarely fully reaches) linearizability through quorum overlap and synchronous read repair, the subject of file 03. Reading this table alongside file 01's hierarchy gives you the complete means-to-goal map: pick your required consistency model, and this table tells you which strategies can deliver it and how.

The most consequential cell in this table is "multi-leader → cannot be linearizable." It is not a limitation of any particular implementation but a fundamental impossibility: linearizability requires a single real-time order of all operations, and two leaders accepting writes concurrently — each without waiting for the other — have already violated that requirement by the time the writes happen. No amount of clever after-the-fact reconciliation can restore a single real-time order that never existed. This is why the strategy choice is *upstream* of the consistency choice, as §2.1 stressed: if your requirement is linearizability, the table eliminates multi-leader before you consider anything else. Reading the table top to bottom, the pattern is clear — the strategies gain availability and geographic write performance exactly as they lose the ability to provide a single authoritative order, which is the same fundamental trade that runs through the entire phase.

---

## 5. How it works — step by step

This section walks through the mechanisms with runnable code and message traces. We build from a single-leader log and follower application, through semi-synchronous acknowledgment and failover, to multi-leader conflict detection and leaderless quorum writes. For each snippet, predict the behavior before reading the explanation — especially the failure cases, where the interesting behavior lives.

A meta-point before diving in: notice that the *interesting* code is almost always about *failure and timing*, not the happy path. Appending to a log and shipping it to followers is trivial; the substance is in what happens when the leader crashes mid-write (§5.4), when a deposed leader keeps writing (§5.5), when two leaders write concurrently (§5.6), or when a follower lags a read (§5.11). This is the practical form of the file's central thesis that replication's difficulty is entirely a consequence of failure and delay. As you read each snippet, ask "what does this do when a node dies at the worst possible moment?" — because that question is where the design decisions live and where the code earns its complexity.

### 5.1 A single-leader replication log

The core of single-leader replication is an append-only log at the leader and followers that replay it in order. Here is a minimal leader that appends writes to a log and tracks how far each follower has replayed, plus a follower that applies entries in order. This is state-machine replication in miniature.

```go
package replication

import "sync"

// Entry is one command in the replication log.
type Entry struct {
	Index int64
	Key   string
	Value string
}

// Leader holds the authoritative log and per-follower progress.
type Leader struct {
	mu       sync.Mutex
	log      []Entry
	state    map[string]string
	acked    map[string]int64 // follower id -> highest index it has applied
	nextIdx  int64
}

func NewLeader() *Leader {
	return &Leader{state: map[string]string{}, acked: map[string]int64{}}
}

// Write appends to the log and applies locally (async: followers catch up later).
func (l *Leader) Write(key, value string) Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.nextIdx++
	e := Entry{Index: l.nextIdx, Key: key, Value: value}
	l.log = append(l.log, e)
	l.state[key] = value // leader applies immediately
	return e
}

// EntriesSince returns log entries a follower still needs.
func (l *Leader) EntriesSince(index int64) []Entry {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []Entry
	for _, e := range l.log {
		if e.Index > index {
			out = append(out, e)
		}
	}
	return out
}
```

The design encodes the state-machine-replication principle directly: the leader's `log` is the single authoritative sequence of commands, and `EntriesSince` lets a follower request exactly the entries it is missing. The leader applies each write to its own `state` immediately (this is the asynchronous default — it does not wait for followers), which is why followers lag. The `acked` map tracks each follower's progress, which becomes essential in §5.3 for semi-synchronous acknowledgment. Note the lock: the log is shared mutable state, so every access is synchronized — the kind of discipline the project's AGENTS.md mandates and that `go test -race` would enforce.

The append-only nature of the log is not an implementation detail but a correctness requirement. Because followers replay the log by index, the leader must never *rewrite* a committed entry — doing so would cause followers that already applied the old entry to diverge from those that applied the new one. This immutability is why the log is the natural unit of replication: it is a growing, never-edited sequence that any number of followers can replay independently and arrive at the same state. It is also why failover is delicate — a new leader must not *reuse* log indices that the old leader already assigned to different entries, because followers that saw the old assignment would then conflict. The whole subtlety of safe failover (and of consensus in Phase 4) can be framed as "how do we extend an append-only log across leader changes without ever rewriting a committed entry?" — which is exactly why the log's append-only discipline is worth taking seriously from the very first snippet.

### 5.2 A follower replaying the log

A follower periodically fetches the entries it is missing and applies them in index order, updating its local state and reporting its progress back. The ordering is the crux: applying entries out of order would violate the state-machine principle and diverge the follower.

```go
package replication

import "sync"

// Follower replays the leader's log to reproduce its state.
type Follower struct {
	mu        sync.Mutex
	id        string
	state     map[string]string
	appliedTo int64 // highest log index applied
}

func NewFollower(id string) *Follower {
	return &Follower{id: id, state: map[string]string{}}
}

// Apply replays new entries strictly in index order.
func (f *Follower) Apply(entries []Entry) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, e := range entries {
		if e.Index != f.appliedTo+1 {
			break // gap: cannot apply out of order; wait for the missing entry
		}
		f.state[e.Key] = e.Value
		f.appliedTo = e.Index
	}
	return f.appliedTo
}

func (f *Follower) Read(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.state[key] // possibly stale by the replication lag
}
```

The `if e.Index != f.appliedTo+1 { break }` guard is the essential correctness check: it enforces *contiguous, in-order* application, refusing to skip ahead if an entry is missing. This is the same "buffer until prerequisites arrive" pattern from file 01's causal-delivery code, applied to a totally-ordered log. The `Read` method's comment states the key caveat: a follower read reflects only entries applied so far, so it is stale by exactly the replication lag — the mechanism behind every anomaly in §1.5. A client that reads here right after writing to the leader may not see its own write, which is the read-your-writes violation.

The in-order requirement is subtle in its consequences: it means a single missing or delayed entry *blocks all subsequent entries* from applying, so one lost log message can stall a follower's progress until the gap is filled. This is why real replication protocols include mechanisms for a follower to detect and request missing entries (and why TCP or an equivalent reliable, ordered transport underlies most replication streams). It also means replication lag is not just "a few milliseconds behind" but can *spike* if an entry is delayed, because everything behind the gap waits. Understanding that log application is strictly sequential — and therefore that any gap stalls the follower — explains why replication lag can grow suddenly under packet loss or a slow entry, and why monitoring lag (rather than assuming it is uniformly small) is essential operational practice.

### 5.3 Semi-synchronous acknowledgment

To make acknowledged writes survive a leader crash, the leader waits for at least one follower to confirm before acking the client. Here the leader's write path blocks (with a timeout) until any follower reports it has applied the entry, then returns — capturing semi-synchronous durability without waiting for *all* followers.

```go
package replication

import (
	"context"
	"errors"
	"time"
)

var errNoFollowerAck = errors.New("no follower acknowledged in time")

// WriteSemiSync waits until at least one follower has applied the entry.
func (l *Leader) WriteSemiSync(
	ctx context.Context, key, value string, ackCh <-chan int64,
) (Entry, error) {
	e := l.Write(key, value) // append + local apply

	// Wait for any follower to report applying at least this index.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	for {
		select {
		case applied := <-ackCh:
			if applied >= e.Index {
				return e, nil // durable on >=2 nodes: safe to ack client
			}
		case <-ctx.Done():
			// Timed out: the write is on the leader only (async fallback).
			return e, errNoFollowerAck
		}
	}
}
```

The pattern here is "wait for *enough*, not *all*" — the leader returns as soon as *one* follower confirms, bounding latency by the fastest follower rather than the slowest. The `context` timeout is essential: without it, a write would block forever if all followers were down, converting a durability feature into a total outage. The returned `errNoFollowerAck` lets the caller decide the policy — some systems fall back to async (ack anyway, accepting the lost-write risk), others reject the write (refuse to ack, preserving the durability guarantee). This single function embodies the semi-synchronous trade of §1.4 and the "wait for enough" principle that quorums generalize in file 03.

The `errNoFollowerAck` branch is the exact place where the §4.2 "silent fallback" danger lives, so it deserves emphasis. The code as written *returns the error* rather than silently acking, which is the safe default — it forces the caller to make the durability-versus-availability decision explicitly rather than defaulting to a lost-write risk. A system that instead swallowed this error and acked anyway would appear to provide semi-synchronous durability while actually degrading to asynchronous behavior whenever followers were unavailable, precisely when durability matters most. The lesson embedded in this small function is that the *timeout policy* — what you do when no follower can confirm — is as important as the acknowledgment logic itself, and that it must be a conscious, documented decision, because it determines whether your durability guarantee holds under the failures that actually threaten it.

### 5.4 A failover message trace (the lost-write hazard)

Failover is best understood through a message trace showing exactly how an acknowledged write is lost. The sequence below is the GitHub-2018 hazard in miniature: asynchronous replication plus promotion of a follower that missed a write.

```
Time  Leader L1            Follower F1          Client
────  ─────────────────    ─────────────────    ──────────────
t=1   W(x=1) applied
t=1   ack "success" ───────────────────────────▶ (client believes x=1 durable)
t=2   (crash before                              
      replicating x=1)     x still = 0 (never got it)
t=3   ✗ DEAD               [failure detected]
t=4                        PROMOTED to leader
                           new leader's x = 0  ← the acked write x=1 is LOST
t=5   (recovers as                              
      follower)            resync from F1: discards its own x=1
```

This trace makes the lost-write hazard concrete and unforgettable. At t=1 the client is told its write succeeded, but the write existed *only* on L1 because replication was asynchronous. L1 crashes at t=2 before F1 ever receives x=1, F1 is promoted at t=4 with x still 0, and the acknowledged write is gone. Worse, when L1 recovers at t=5 and rejoins as a follower, it must resync from the new leader F1 and *discard its own acknowledged write* to reconcile. The fix, per §5.3, is semi-synchronous replication: had L1 waited for F1 to confirm x=1 before acking, the write would have been on F1 too, and promotion would have preserved it. This one trace justifies the entire durability argument for semi-synchronous replication.

### 5.5 Fencing to prevent split-brain

Split-brain is prevented by *fencing*: a monotonically increasing epoch (term) that the storage layer uses to reject writes from a deposed leader. When a new leader is elected it gets a higher epoch, and the storage accepts writes only from the highest epoch it has seen, so an old leader that did not notice its demotion is silently rejected.

```go
package replication

import (
	"errors"
	"sync"
)

var errStaleLeader = errors.New("write rejected: stale leader epoch")

// FencedStore accepts writes only from the highest epoch seen so far.
type FencedStore struct {
	mu        sync.Mutex
	highEpoch int64
	state     map[string]string
}

func NewFencedStore() *FencedStore {
	return &FencedStore{state: map[string]string{}}
}

// Write is accepted only if the leader's epoch is current.
func (s *FencedStore) Write(epoch int64, key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if epoch < s.highEpoch {
		return errStaleLeader // a newer leader exists; reject this stale one
	}
	s.highEpoch = epoch
	s.state[key] = value
	return nil
}
```

The `if epoch < s.highEpoch` check is the entire anti-split-brain mechanism: once the store has seen epoch 5 (from a newly elected leader), it will forever reject writes tagged epoch 4 (from the old, deposed leader), no matter how convinced that old leader is that it is still in charge. This is why a *deposed* leader cannot corrupt data even if it never learns it was deposed — its writes are fenced out at the storage layer. Fencing tokens are the correct, robust solution to split-brain, and they are exactly what consensus algorithms (via their term/epoch numbers) provide automatically. A replication system without fencing cannot safely fail over, which is the core lesson of §1.6.

The subtle requirement that makes fencing work is that the epoch check must live at the *storage layer* (or wherever the write's effect becomes durable), not merely at the leader. If the old leader checks its own epoch and decides it is still leader, that check is worthless — the old leader is exactly the party that does not know it was deposed. Fencing is robust precisely because the *storage* (or the resource being protected) enforces the epoch, so even a confidently-wrong old leader is rejected by the thing it is trying to write to. This is why fencing tokens must be threaded all the way through to the protected resource — a distributed lock's fencing token, for example, must be checked by the *service the lock protects*, not just by the lock service. The general principle, which recurs in Phase 4's coordination material, is that the entity being protected must verify the token, because the entity holding a stale token cannot be trusted to detect its own staleness.

### 5.6 Detecting a multi-leader write conflict

In multi-leader replication two leaders can accept concurrent writes to the same key. Detecting the conflict requires version vectors (from file 01): if neither write's version vector dominates the other, they are concurrent and conflict. Here two leaders each write, and a merge detects the conflict.

```python
from __future__ import annotations


class VersionedValue:
    def __init__(self, value: str, vv: dict[str, int]) -> None:
        self.value = value
        self.vv = dict(vv)  # version vector: leader_id -> counter

    def dominates(self, other: "VersionedValue") -> bool:
        keys = set(self.vv) | set(other.vv)
        return all(self.vv.get(k, 0) >= other.vv.get(k, 0) for k in keys)

    def concurrent_with(self, other: "VersionedValue") -> bool:
        return not self.dominates(other) and not other.dominates(self)


def merge(a: VersionedValue, b: VersionedValue) -> list[VersionedValue]:
    if a.dominates(b):
        return [a]
    if b.dominates(a):
        return [b]
    return [a, b]  # concurrent: CONFLICT — keep both siblings for resolution


# Leader US and leader EU each write "color" concurrently (offline from each other).
us = VersionedValue("red", {"US": 1})
eu = VersionedValue("blue", {"EU": 1})
result = merge(us, eu)
assert len(result) == 2  # conflict detected: two concurrent values ("siblings")
```

The `merge` function embodies multi-leader conflict handling: if one write causally succeeds the other (dominates), keep the newer; if they are *concurrent* (neither dominates), a genuine conflict exists and both "siblings" are retained for resolution. This is exactly how Dynamo-style systems surface conflicts — they do not silently pick a winner (that would be last-write-wins data loss) but return both values to the application (or a CRDT merge) to reconcile. The example shows two regional leaders writing "color" while partitioned from each other; because neither saw the other's write, the version vectors are concurrent and the conflict is correctly detected rather than one write silently clobbering the other. This is the bridge to file 04, which develops the resolution.

The critical design choice this code makes — returning *both* siblings rather than picking one — is the difference between correctness and silent data loss, and it is worth dwelling on. The tempting alternative, last-write-wins (keep whichever has the higher timestamp), *always* returns a single value and so seems simpler, but it *silently discards* one of two concurrent writes, and if it uses wall-clock timestamps, clock skew can discard the write that actually happened *later*. By contrast, detecting the conflict and preserving both siblings loses nothing — it defers the resolution to a layer (the application or a CRDT) that can make an informed, non-lossy decision. The lesson, developed fully in file 04, is that conflict *detection* (via version vectors) is a solved problem, and the real design work is in conflict *resolution* — and that any resolution which throws away a concurrent write without the application's informed consent is a data-loss bug wearing the disguise of simplicity.

### 5.7 A leaderless quorum write

Leaderless replication sends each write to several replicas and waits for W acknowledgments. Here a coordinator writes to N replicas and returns success once W confirm, tolerating up to N−W slow or failed replicas.

```python
from __future__ import annotations

import concurrent.futures


class Replica:
    def __init__(self, name: str) -> None:
        self.name = name
        self.store: dict[str, tuple[str, int]] = {}  # key -> (value, version)

    def put(self, key: str, value: str, version: int) -> bool:
        cur = self.store.get(key)
        if cur is None or version > cur[1]:
            self.store[key] = (value, version)
        return True


def quorum_write(
    replicas: list[Replica], key: str, value: str, version: int, w: int
) -> bool:
    """Return True once at least w replicas acknowledge the write."""
    acks = 0
    with concurrent.futures.ThreadPoolExecutor() as pool:
        futures = [pool.submit(r.put, key, value, version) for r in replicas]
        for fut in concurrent.futures.as_completed(futures):
            if fut.result():
                acks += 1
                if acks >= w:
                    return True  # enough replicas confirmed; done
    return acks >= w


# N=3, W=2: succeed as soon as 2 of 3 replicas ack (tolerates 1 slow/failed).
rs = [Replica("r1"), Replica("r2"), Replica("r3")]
assert quorum_write(rs, "x", "1", version=1, w=2) is True
```

The essence of leaderless writes is "send to all, wait for W" — the coordinator dispatches the write to every replica in parallel and returns as soon as W acknowledge, so a slow or dead replica (up to N−W of them) does not block the write. There is no leader and no failover: a replica being down simply means fewer acks, and as long as W are reachable, writes proceed. This is why leaderless replication is so highly available — there is no single point whose failure requires a promotion step. The version number handles ordering (higher version wins on each replica), and the interplay of W with the read quorum R (via R + W > N) is what gives tunable consistency, developed fully in file 03.

Notice what this code does *not* do: it does not order writes globally, and it does not prevent two clients from writing the same key concurrently. Each replica independently keeps the higher-versioned value, but if two clients pick the same version number (or use wall-clock timestamps that skew), one write silently overwrites the other — the last-write-wins hazard. This is the leaderless analogue of the multi-leader conflict problem: because any replica accepts writes without coordination, concurrent writes to the same key are possible and must be detected (with version vectors, §5.6) and resolved (file 04), not papered over with naive version comparison. The simplicity of "send to all, wait for W" is real, but it buys availability by *deferring* the conflict problem to the read and resolution paths rather than eliminating it — the same relocation-of-difficulty pattern that runs through every strategy.

### 5.8 Read repair — healing divergence during reads

Leaderless reads query R replicas and, if they disagree, return the newest value *and* write it back to the stale replicas — "read repair." This opportunistically heals divergence on the read path, one of the two mechanisms (with anti-entropy) that drive leaderless systems toward convergence.

```python
from __future__ import annotations


def quorum_read_with_repair(
    replicas: list[Replica], key: str, r: int
) -> tuple[str, int] | None:
    """Read from r replicas, return newest, and repair stale replicas."""
    responses: list[tuple[Replica, tuple[str, int] | None]] = []
    for rep in replicas[:r]:
        responses.append((rep, rep.store.get(key)))

    # Find the newest (highest version) response.
    newest: tuple[str, int] | None = None
    for _, val in responses:
        if val is not None and (newest is None or val[1] > newest[1]):
            newest = val
    if newest is None:
        return None

    # Read repair: push the newest value to any replica that is behind.
    value, version = newest
    for rep, val in responses:
        if val is None or val[1] < version:
            rep.put(key, value, version)  # heal the stale replica
    return newest


rs = [Replica("r1"), Replica("r2"), Replica("r3")]
rs[0].put("x", "1", 1)  # only r1 has the write initially
got = quorum_read_with_repair(rs, "x", r=2)  # reads r1, r2
assert got == ("1", 1)
assert rs[1].store["x"] == ("1", 1)  # r2 was repaired during the read
```

Read repair does double duty: it returns the correct (newest) value to the client *and* silently fixes the stale replicas it encountered, so divergence shrinks every time a key is read. The example shows only r1 initially holding the write; a quorum read of r1 and r2 returns the value *and* repairs r2 so it now agrees. Read repair is effective for frequently-read keys but does nothing for keys that are rarely read, which is why leaderless systems also run *anti-entropy* — a background process (using Merkle trees, developed in file 03) that reconciles replicas regardless of read traffic. Together, read repair (foreground, read-driven) and anti-entropy (background, comprehensive) are what make leaderless replication's "eventual" convergence actually happen.

The read/anti-entropy division is a nice illustration of matching the healing mechanism to the access pattern. Frequently-read keys are cheap to heal via read repair — every read is an opportunity to fix stale replicas, so hot keys converge almost immediately at no extra cost. Cold keys, read rarely or never, would drift indefinitely under read repair alone, which is exactly the gap anti-entropy fills by proactively comparing replicas' full state (efficiently, via Merkle trees) regardless of whether anyone is reading. This is why "eventual" consistency is a *mechanism*, not an automatic property: convergence happens *because* these processes run, and a leaderless system that disabled both would never converge for keys that are not being written. When file 03 develops Merkle-tree anti-entropy, keep this division in mind — read repair is the fast path for hot data, anti-entropy is the safety net for everything, and together they make "eventual" actually eventual rather than "never."

### 5.9 A chain-replication write path

Chain replication threads a write through an ordered chain from head to tail; the tail's acknowledgment means the write reached every node. Here a minimal chain propagates a write down its links and serves reads from the tail.

```python
from __future__ import annotations


class ChainNode:
    def __init__(self, name: str) -> None:
        self.name = name
        self.store: dict[str, str] = {}
        self.next: "ChainNode | None" = None

    def write(self, key: str, value: str) -> bool:
        self.store[key] = value
        if self.next is not None:
            return self.next.write(key, value)  # propagate down the chain
        return True  # this is the tail: write reached every node

    def read(self, key: str) -> str | None:
        return self.store.get(key)  # only meaningful at the tail


def build_chain(names: list[str]) -> tuple[ChainNode, ChainNode]:
    nodes = [ChainNode(n) for n in names]
    for i in range(len(nodes) - 1):
        nodes[i].next = nodes[i + 1]
    return nodes[0], nodes[-1]  # (head, tail)


head, tail = build_chain(["a", "b", "c"])
head.write("x", "1")           # enters at head, flows to tail
assert tail.read("x") == "1"   # tail reflects the fully-propagated write
```

Chain replication earns strong consistency from its topology: a write is acknowledged only when it reaches the tail, having passed through every node, so a read at the tail is guaranteed to reflect every acknowledged write — linearizability without a separate quorum calculation. The head orders writes; the tail serves reads and gives the final ack; the middle just relays. The trade is write latency (the sum of per-hop latencies) for a clean strong-consistency guarantee and good throughput (work is spread evenly). Failure handling — removing a failed node and re-linking its neighbors — requires an external configuration manager (typically consensus-backed), which is why chain replication is a *specialized* strategy layered on top of a coordination service rather than a standalone one.

The recursion here is worth noticing: chain replication achieves strong consistency for *data*, but it *depends on* a consensus-backed configuration manager to track the chain's membership (which node is head, which is tail, who failed). This layering — a high-throughput data-replication scheme built on a smaller, slower, strongly-consistent coordination service — is a pervasive pattern in real systems. The coordination service (ZooKeeper, etcd) handles the rare, correctness-critical decisions (chain membership changes) with full consensus, while the chain handles the high-volume data path with a cheaper mechanism. This division — consensus for the metadata, a lighter scheme for the bulk data — recurs throughout distributed storage, and chain replication is a clean example of it. It also reinforces §1.7's point that safe reconfiguration ultimately rests on consensus, even when the data path itself uses something else.

### 5.10 Statement-based replication non-determinism (the trap)

To make the determinism hazard concrete, here is why statement-based replication of a non-deterministic statement diverges replicas: the leader and follower execute `NOW()` at different instants and store different values.

```python
from __future__ import annotations

import datetime


def statement_based_apply(node_clock: datetime.datetime, stmt: str) -> str:
    """Simulate re-executing a statement; NOW() resolves at apply time."""
    if stmt == "INSERT created_at = NOW()":
        return node_clock.isoformat()  # each node's clock differs!
    return stmt


# Leader applies at t1; follower re-executes the SAME statement at t2 != t1.
leader_val = statement_based_apply(datetime.datetime(2024, 1, 1, 12, 0, 0), "INSERT created_at = NOW()")
follower_val = statement_based_apply(datetime.datetime(2024, 1, 1, 12, 0, 3), "INSERT created_at = NOW()")
assert leader_val != follower_val  # DIVERGENCE: replicas now disagree
```

This is the silent-divergence bug of §3.4 in eight lines. The leader and follower run the *identical* statement, but `NOW()` resolves to each node's clock at *apply time*, which differs by the replication lag — so the stored `created_at` values diverge, and the replicas are now inconsistent with no error raised. The general lesson is that statement-based replication requires *deterministic* statements, and any function whose result depends on when or where it runs (`NOW()`, `RAND()`, `UUID()`, auto-increment under concurrency) breaks it. Logical replication avoids this entirely by shipping the *resolved value* (`created_at = '2024-01-01T12:00:00'`) rather than the statement, which is why it is the safer modern default. Seeing the divergence happen makes the abstract "prefer logical replication" advice concrete and memorable.

The insidiousness of this bug is that it produces *no error and no immediate symptom* — the write succeeds on both nodes, each stores a plausible-looking timestamp, and nothing signals that they differ. The divergence only surfaces later, when a query reads the `created_at` from different replicas and gets different answers, by which point the cause (a `NOW()` in a statement-replicated write months ago) is far removed from the symptom. This is the general shape of the most dangerous replication bugs: they corrupt silently, and the corruption is discovered long after and far from its cause. It is a direct argument for choosing mechanisms that make such divergence *impossible by construction* (logical replication shipping resolved values) rather than mechanisms that merely make it *unlikely if you are careful* (statement-based replication with a discipline of avoiding non-deterministic functions). Correctness by construction beats correctness by discipline, because discipline eventually lapses.

### 5.11 Routing reads by freshness requirement

A practical, high-value mechanism is a router that sends each read to the leader or to a follower based on whether the caller needs freshness. Freshness-sensitive reads (a user viewing what they just wrote) go to the leader; staleness-tolerant reads (analytics, browsing) go to a follower, spreading load. This is the operational realization of the read/write split done *safely* per §1.9.

```python
from __future__ import annotations


class ReadRouter:
    """Routes reads to the leader (fresh) or a follower (scalable, stale)."""

    def __init__(self, leader, followers: list) -> None:
        self.leader = leader
        self.followers = followers
        self._rr = 0  # round-robin cursor over followers

    def read(self, key: str, *, require_fresh: bool) -> str | None:
        if require_fresh:
            return self.leader.read(key)  # always current
        # Round-robin across followers to spread staleness-tolerant load.
        f = self.followers[self._rr % len(self.followers)]
        self._rr += 1
        return f.read(key)  # possibly stale by the replication lag
```

The `require_fresh` flag is the entire mechanism: the caller declares its freshness need, and the router honors it, sending strong reads to the leader and cheap reads to followers. This is how real systems get the read-scaling benefit of followers *without* shipping the read-your-writes anomaly to every read — the anomaly is confined to reads that explicitly opted into staleness. The subtlety is that "require fresh" is a per-read decision the application must make correctly; routing a read that *should* be fresh to a follower reintroduces the anomaly. This mechanism, combined with file 01's session tokens for the harder cases, is the practical toolkit for managing follower staleness.

The weakness of this simple router is that `require_fresh` is a *manual* per-call decision, and manual decisions are forgotten. A more robust design ties freshness to the *session* rather than the individual call: after a client writes, its subsequent reads for a window are automatically routed to the leader (or required to meet the write's version), giving read-your-writes without the application having to remember to set a flag on each read. This is exactly the session-token mechanism from file 01 (§5.6 there), and it is the reason session guarantees and read routing are two halves of one solution — the router provides the *mechanism* (leader vs. follower), and the session logic provides the *policy* (when freshness is required). Production systems combine them so that correctness does not depend on a developer remembering to flag every freshness-sensitive read.

### 5.12 A heartbeat failure detector for failover

Failover begins with detecting that the leader has failed, and the standard mechanism is a heartbeat: the leader periodically signals liveness, and if followers miss enough heartbeats they declare it dead and begin election. The timeout is a delicate trade — too short causes spurious failovers of a merely-slow leader, too long delays recovery.

```go
package replication

import (
	"sync"
	"time"
)

// FailureDetector declares the leader dead after missing heartbeats.
type FailureDetector struct {
	mu          sync.Mutex
	lastBeat    time.Time
	timeout     time.Duration
}

func NewFailureDetector(timeout time.Duration) *FailureDetector {
	return &FailureDetector{lastBeat: time.Now(), timeout: timeout}
}

// Heartbeat records a liveness signal from the leader.
func (d *FailureDetector) Heartbeat() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastBeat = time.Now()
}

// LeaderSuspected reports whether the leader has missed its window.
func (d *FailureDetector) LeaderSuspected(now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return now.Sub(d.lastBeat) > d.timeout
}
```

The `LeaderSuspected` check embodies the fundamental limitation that a crashed leader is indistinguishable from a slow one: all the detector can do is *suspect* the leader after a timeout, never *know* it is dead. This is why the timeout choice is a genuine trade with no perfect answer — and why failover must be *safe under a wrong guess* (via fencing, §5.5), because the detector *will* sometimes be wrong, declaring a slow leader dead and triggering a failover while the old leader is still alive. The heartbeat detector is the trigger for failover; fencing is what makes it safe when the trigger fires on a false alarm. Together they are the minimal safe-failover machinery, and both are subsumed by consensus algorithms in Phase 4.

The impossibility of distinguishing "crashed" from "slow" is not a limitation of this particular detector but a fundamental property of asynchronous distributed systems, formalized in the FLP impossibility result and the theory of failure detectors (Chandra and Toueg). No detector, however clever, can be both *complete* (always eventually suspect a truly-dead leader) and *accurate* (never suspect a live one) in a fully asynchronous network. Real detectors accept some inaccuracy — occasional false suspicions — and rely on the surrounding protocol (fencing, majority quorums) to make those false suspicions harmless. This is why the correct engineering posture is not "build a perfect detector" (impossible) but "build a good-enough detector and make the system safe when it errs." The heartbeat detector here is deliberately simple; its lesson is that the *safety* of failover must never depend on the detector being right, because sometimes it will not be.

---

## 6. Mental models / diagrams

The diagrams below turn the strategies and their failure modes into pictures. Internalize them until you can sketch each from memory; most replication questions reduce to drawing the right topology or trace. The topology pictures organize the strategy space; the log picture captures state-machine replication; the lost-write and split-brain pictures fix the two dangerous failure boundaries; and the read-repair and flowchart pictures cover convergence and decision-making. Between them they answer most replication questions you will face — when someone describes a replicated system, sketching the matching diagram is usually the fastest route to understanding its guarantees and hazards.

### 6.1 The three topologies

```
SINGLE-LEADER:
   client ──writes──▶ [ LEADER ] ──log──▶ [Follower] [Follower]
   client ──reads────────┘  └────reads (stale)──────▲
                       one authoritative order

MULTI-LEADER:
   client-US ─writes─▶ [Leader-US] ⇄⇄⇄ [Leader-EU] ◀─writes─ client-EU
                         (bidirectional async replication + conflict resolution)

LEADERLESS:
   client ──writes to W──▶ [R1] [R2] [R3]  ◀──reads from R── client
                        no leader; R + W > N for overlap
```

These three topologies are the mental anchor for the entire file. Single-leader funnels all writes through one node, giving a single order (and thus linearizability) at the cost of a bottleneck and failover risk. Multi-leader lets each region's leader accept local writes and reconcile bidirectionally, giving low-latency geo-writes at the cost of conflicts. Leaderless has no special node — clients write to and read from quorums of equal replicas — giving maximum availability and tunable consistency. Almost every replicated system is one of these three (or a hybrid, like partitioned single-leader), and recognizing which one you are looking at immediately tells you its consistency ceiling, its failure behavior, and its geographic performance.

A useful reflex when reading about any new system is to *reduce it to one of these three shapes*. A database with "a primary and read replicas" is single-leader. A "multi-master" or "active-active" configuration is multi-leader. A "Dynamo-style" or "quorum-based" store is leaderless. Once you have identified the shape, the file's entire analysis applies: you know its consistency ceiling (linearizable / causal / eventual-approaching-linearizable), its failure behavior (failover risk / conflict resolution / no failover), and its geographic story (round-trip-to-leader / local-writes / tunable). This reduction is one of the highest-leverage habits in distributed systems, because the marketing terms are endlessly varied but the underlying topologies are just three, and the three carry all the analysis you need.

### 6.2 The replication log and state-machine replication

```
        Leader                            Follower
   ┌──────────────────┐             ┌──────────────────┐
   │ log: [1:x=a]      │  ──ship──▶  │ replay in order   │
   │      [2:y=b]      │             │  apply 1: x=a     │
   │      [3:x=c]      │             │  apply 2: y=b     │
   └──────────────────┘             │  apply 3: x=c     │
        state: x=c,y=b              └──────────────────┘
                                         state: x=c,y=b  ← identical!

   Same deterministic machine + same ordered log = same state.
```

This diagram captures the single most important principle in strongly-consistent replication: state-machine replication. The leader produces an ordered log; each follower replays that exact log, in that exact order, through the same deterministic state machine, and therefore reaches the identical state. The whole problem of "keep copies in sync" reduces to "agree on the log order and deliver it reliably." The word *deterministic* is load-bearing — if replaying entry 3 could produce a different result on the follower (because of `NOW()` or `RAND()`), the states would diverge despite identical logs. This picture is the foundation on which consensus (which safely agrees on the log order) builds, and it is worth carrying everywhere.

The reduction this picture performs is what makes the entire field tractable: an infinitely complex "keep these copies identical" problem collapses into two finite, well-studied sub-problems — *ordering* (agree on the log's sequence) and *delivery* (get the log to each replica reliably and in order). Consensus solves the first; reliable in-order transport solves the second; determinism ensures that solving both yields identical states. When you later study Raft, notice that its entire complexity is devoted to the *ordering* sub-problem — safely agreeing on the log even across leader changes and failures — because once the log order is agreed, replication is the trivial replay this diagram shows. Seeing replication as "the easy part, given an agreed log" is exactly the framing that makes consensus's difficulty comprehensible: consensus is hard precisely because agreeing on the log order under failures is hard, while replaying an agreed log is not.

### 6.3 The lost-write window in asynchronous replication

```
   Leader:  W(x=1) ──ack to client──▶ [CRASH before replicating]
                │                            
                └── x=1 exists ONLY here ── gone forever
   Follower:  (never received x=1) ── promoted ── new leader has x=0

   The gap between "ack to client" and "replicated to a follower"
   is the LOST-WRITE WINDOW. Semi-sync replication closes it by
   acking only after a follower confirms.
```

This diagram isolates the durability hazard at the heart of asynchronous replication. The dangerous window is between the moment the leader acknowledges the write to the client (telling it "durable!") and the moment the write actually reaches a follower. A crash in that window loses an acknowledged write. Semi-synchronous replication closes the window by moving the acknowledgment *after* a follower confirms — the client is told "success" only once the write is on at least two nodes, so a single crash cannot lose it. Every durability argument in this file comes back to this picture: acknowledge before replicating and you risk loss; acknowledge after and you pay latency. The choice of where to place the acknowledgment relative to replication *is* the synchronous/asynchronous spectrum.

The picture also clarifies why the hazard is a *durability* problem and not a *consistency* problem, a distinction that is easy to blur. The lost write was *acknowledged* — the client was told it succeeded and durably persisted — so losing it violates the promise of durability, independent of any consistency model. Even a perfectly linearizable system that acknowledges before replicating has this hazard: linearizability constrains the *order* of operations, not whether an acknowledged operation *survives* a crash. This is why durability (survive crashes) and consistency (order and freshness) are separate axes that both depend on where you place the acknowledgment. A system can be linearizable yet lose acknowledged writes on failover, or eventually consistent yet never lose an acknowledged write — the two properties are decided by different mechanisms, and conflating them leads to assuming a consistency guarantee implies a durability one, which it does not.

### 6.4 Split-brain and fencing

```
   Before partition:  [L1 leader, epoch 5] ── followers

   Partition!  L1 isolated but ALIVE, thinks it's still leader.
               Majority side elects L2 with epoch 6.

   WITHOUT fencing:                 WITH fencing:
   client-A ─▶ L1(e5) writes x=1     client-A ─▶ L1(e5) writes x=1
   client-B ─▶ L2(e6) writes x=2       storage: reject (e5 < e6) ✗
   → TWO divergent histories          client-B ─▶ L2(e6) writes x=2 ✓
     (split-brain corruption)         → single history, L1 fenced out
```

Split-brain is the most dramatic replication failure, and this diagram shows both the disaster and the cure. When a partition isolates a still-alive leader L1 (epoch 5) and the majority elects L2 (epoch 6), *without fencing* both accept writes and produce two irreconcilable histories — corruption. *With fencing*, the storage layer rejects L1's epoch-5 writes because it has already seen epoch 6, so only L2's writes take effect and there is a single history. The fencing epoch is the mechanism that makes "there is at most one effective leader" true even when there are temporarily two *believed* leaders. This is exactly what consensus algorithms provide via their term numbers, and it is why safe failover is impossible without some form of fencing.

The distinction between "at most one *believed* leader" and "at most one *effective* leader" is the crux. It is impossible to guarantee at most one node *believes* it is leader — a partitioned old leader cannot be forced to realize it was deposed, since it may simply be unable to hear the news. What fencing guarantees instead is that at most one leader is *effective*: even if two nodes believe they lead, only the one with the current epoch can actually make writes take effect, because the storage rejects the stale epoch. This shift — from the impossible goal (one believer) to the achievable one (one effective writer) — is one of the deepest ideas in distributed systems, and it recurs in every safe-leadership mechanism. You cannot prevent stale beliefs; you can only prevent stale beliefs from *doing damage*, and fencing is how.

### 6.5 Read repair converging a leaderless cluster

```
   Initial (diverged after a partition):
      R1: x=v3   R2: x=v1   R3: x=v2

   Client quorum-reads R (=2), say R1 and R2:
      sees v3 (newest) and v1 (stale)
      returns v3 to client
      REPAIRS R2: x ← v3

   After the read:
      R1: x=v3   R2: x=v3   R3: x=v2   ← R2 healed; R3 heals on its next read
```

Read repair is the leaderless system's foreground healing mechanism, and this diagram shows it converging a diverged cluster one read at a time. A quorum read encounters replicas of differing freshness, returns the newest value to the client, and *writes that newest value back* to any stale replica it saw — so R2 is healed as a side effect of the read. Frequently-read keys converge quickly this way. The replica not touched by the read (R3) remains stale until it is read or until anti-entropy (background reconciliation) reaches it. This picture, together with §6.2's log picture, contrasts the two families cleanly: single-leader converges by *replaying an ordered log*; leaderless converges by *repairing on reads and anti-entropy in the background*.

This contrast between the two convergence styles is one of the most illuminating in the file, because it explains the deep character difference between the strategy families. Single-leader (and chain) convergence is *proactive and ordered*: the log dictates exactly what every replica must become, so convergence is guaranteed and immediate as the log flows. Leaderless convergence is *reactive and opportunistic*: replicas heal as reads touch them (read repair) and as background reconciliation reaches them (anti-entropy), so convergence is eventual and its speed depends on read traffic and the anti-entropy schedule. Neither is better in the abstract — the ordered style buys strong consistency at the cost of a coordination point, the opportunistic style buys availability at the cost of eventual (not immediate) convergence. Recognizing which convergence style a system uses tells you whether "consistency" is a property it maintains continuously or one it approaches over time.

### 6.6 The strategy decision as a flowchart

```
   Need a single authoritative order (linearizability)?
        │yes                              │no
        ▼                                 ▼
   SINGLE-LEADER                  Need low-latency writes
   (consensus-backed)            across regions / offline?
   watch failover                     │yes            │no
                                      ▼               ▼
                              MULTI-LEADER or   Need max availability
                              LEADERLESS +      (no failover downtime)?
                              conflict resolve       │yes         │no
                                                     ▼            ▼
                                               LEADERLESS    SINGLE-LEADER
                                               (Dynamo)      (simplest)
```

This flowchart operationalizes the §9.6 decision checklist as a picture. The first and most decisive branch is "do you need a single authoritative order?" — a yes routes you immediately to single-leader (consensus-backed) and forecloses multi-leader entirely, because that requirement is exactly what multi-leader cannot satisfy. A no opens the availability-and-latency branches, where the questions are about geographic write latency and failover tolerance. The flowchart's value is that it forces the questions in the *right order*: consistency requirement first (because it eliminates whole strategies), then latency and availability (which distinguish among the survivors). Most poor strategy choices come from asking these questions in the wrong order — chasing low latency before confirming the consistency requirement, and ending up with a multi-leader system that cannot provide the strong consistency the application actually needed.

The flowchart applies *per data type*, not per system, which is its most important and most overlooked property. Run it once for user accounts (needs strong order → single-leader), once for shopping carts (needs availability → leaderless), once for the product catalog (read-heavy, staleness-tolerant → single-leader with read replicas), and you arrive at the multi-strategy design that real systems use. Running it once for "the system" as a whole forces a single answer onto data with genuinely different needs, which is the root of most one-size-fits-all mistakes. The discipline is to classify your data into groups with homogeneous consistency/availability/latency requirements, then run the flowchart on each group — turning "which database should we use?" into the more precise and more answerable "which strategy fits each class of our data?"

---

## 7. Code snippet

The following is a complete, runnable Go program that ties the file together: a single-leader cluster with a leader, two followers, semi-synchronous acknowledgment, and a simulated failover that demonstrates the lost-write hazard and how semi-sync prevents it. It is self-contained so you can run it and experiment.

Before reading it, predict the two scenarios' outcomes: an asynchronous write followed by a leader crash, versus a semi-synchronous write followed by the same crash. Which acknowledged write survives failover, and why? Committing to a prediction before running the program is the fastest way to verify that your mental model of the durability trade matches the executable truth — and if your prediction is wrong, the disagreement is exactly the lesson worth learning.

```go
package main

import (
	"fmt"
)

type Entry struct {
	Index int64
	Key   string
	Value string
}

type Node struct {
	name      string
	state     map[string]string
	appliedTo int64
}

func newNode(name string) *Node {
	return &Node{name: name, state: map[string]string{}}
}

func (n *Node) apply(e Entry) {
	if e.Index == n.appliedTo+1 {
		n.state[e.Key] = e.Value
		n.appliedTo = e.Index
	}
}

type Cluster struct {
	leader    *Node
	followers []*Node
	log       []Entry
	nextIdx   int64
}

// writeSemiSync replicates to >=1 follower BEFORE acknowledging.
func (c *Cluster) writeSemiSync(key, value string) Entry {
	c.nextIdx++
	e := Entry{Index: c.nextIdx, Key: key, Value: value}
	c.log = append(c.log, e)
	c.leader.apply(e)
	// Semi-sync: replicate to the first follower before returning.
	if len(c.followers) > 0 {
		c.followers[0].apply(e)
	}
	return e
}

// writeAsync applies locally and acks immediately (followers lag).
func (c *Cluster) writeAsync(key, value string) Entry {
	c.nextIdx++
	e := Entry{Index: c.nextIdx, Key: key, Value: value}
	c.log = append(c.log, e)
	c.leader.apply(e) // NOT replicated yet
	return e
}

// failover promotes the most up-to-date follower.
func (c *Cluster) failover() *Node {
	best := c.followers[0]
	for _, f := range c.followers[1:] {
		if f.appliedTo > best.appliedTo {
			best = f
		}
	}
	return best
}

func main() {
	// Scenario A: async write, then leader crashes before replicating.
	c := &Cluster{leader: newNode("L"), followers: []*Node{newNode("F1"), newNode("F2")}}
	c.writeAsync("x", "1") // acked to client, but only on the leader
	fmt.Printf("Leader has x=%q\n", c.leader.state["x"])
	newLeader := c.failover() // leader crashes; promote a follower
	fmt.Printf("After async failover, new leader %s has x=%q (LOST!)\n",
		newLeader.name, newLeader.state["x"])

	// Scenario B: semi-sync write survives the same failover.
	c2 := &Cluster{leader: newNode("L"), followers: []*Node{newNode("F1"), newNode("F2")}}
	c2.writeSemiSync("x", "1") // replicated to F1 before ack
	newLeader2 := c2.failover()
	fmt.Printf("After semi-sync failover, new leader %s has x=%q (SURVIVED)\n",
		newLeader2.name, newLeader2.state["x"])
}
```

Running this program prints, for Scenario A, that after an asynchronous write and a leader crash the promoted follower has *lost* the acknowledged write (x is empty), and for Scenario B, that the same failover *preserves* the write because semi-synchronous replication had placed it on a follower before acknowledging. This is the durability argument of §1.4 and §5.4 made executable: the only difference between the two scenarios is *when the write reached a follower relative to the acknowledgment*, and that single difference determines whether an acknowledged write survives failover. Edit the program — add more followers, make the failover pick a stale one, add fencing — to explore how each mechanism changes the outcome.

The program's `failover` function embodies an important detail: it promotes the *most up-to-date* follower (highest `appliedTo`), not an arbitrary one. This "pick the freshest follower" rule is what minimizes lost writes during failover, and it is exactly what real systems (and consensus algorithms, via the leader-completeness property) do. But notice the rule only helps if the acknowledged write reached *some* follower before the crash — which is precisely what semi-synchronous replication guarantees and asynchronous replication does not. So the two mechanisms work together: semi-sync ensures every acked write is on a follower, and "promote the freshest" ensures the promoted node has it. Removing either — async replication, or promoting an arbitrary follower — reopens the lost-write hazard. Experimenting with these variations in the program is the fastest way to feel how the mechanisms interlock, and why safe failover requires all of them together rather than any one in isolation.

---

## 7b. Worked example (numerical/trace, step by step)

Nothing cements the durability argument like tracing exact log positions through a write sequence and a failover, with every node's progress visible. The exercise below is the numerical heart of the file: follow it with pencil and paper, tracking each node's `appliedTo` index, and you will *feel* why semi-synchronous replication preserves acknowledged writes and asynchronous replication can lose them. The goal is not the final tally but the sense of each write's fate being determined by whether it reached a follower before the acknowledgment.

Let us trace a semi-synchronous single-leader cluster through a write and a failover, with explicit replication lag, to see exactly which writes survive. Cluster: leader L, followers F1 and F2. Semi-sync policy: ack after F1 confirms. F2 lags by 2 ticks.

**Step 1 — Initial state.** All nodes have an empty log; `appliedTo = 0` everywhere. The client will issue three writes.

**Step 2 — Write W1 (x=1) at t=1.** L appends entry 1 and applies it (L.x=1). Under semi-sync, L ships entry 1 to F1, which applies it at t=1 (F1.x=1, F1.appliedTo=1). L now has a follower confirmation, so it acks the client at t=1. F2, lagging by 2, will not receive entry 1 until t=3. State after t=1: L.appliedTo=1, F1.appliedTo=1, F2.appliedTo=0.

**Step 3 — Write W2 (y=2) at t=2.** L appends entry 2 (L.y=2, L.appliedTo=2), ships to F1 which applies at t=2 (F1.appliedTo=2), and acks the client. F2 still lags: at t=3 it will receive entries 1 and 2 together. State after t=2: L.appliedTo=2, F1.appliedTo=2, F2.appliedTo=0.

**Step 4 — Leader crashes at t=2.5, before entry 2 reaches F2.** Now failover runs. The failover picks the *most up-to-date* follower: F1 has appliedTo=2, F2 has appliedTo=0, so F1 is promoted. Critically, F1 has *both* acknowledged writes (x=1 and y=2), because semi-sync ensured every acked write reached F1 before the client was told "success." **No acknowledged write is lost.** This is the semi-sync durability guarantee working exactly as designed.

**Step 5 — Contrast: what if replication had been asynchronous?** Under async, L would have acked W1 and W2 at t=1 and t=2 *without waiting* for F1. Suppose F1 also lagged and had received only entry 1 by the crash at t=2.5. Then failover promotes F1 with appliedTo=1 — and **W2 (y=2) is lost**, despite having been acknowledged to the client at t=2. The only difference from Step 4 is the *timing of the acknowledgment relative to replication*, and that difference is the entire lost-write hazard.

**Step 6 — The fencing check on old-leader recovery.** Suppose the old leader L recovers at t=5. F1 was promoted with a new epoch (say epoch 2; L had epoch 1). When L tries to write as if still leader, the fenced storage rejects it (epoch 1 < epoch 2), and L is forced to rejoin as a follower and resync from F1. Without fencing, L might have continued accepting writes, producing split-brain. This step shows fencing and failover working together: failover chooses a new leader, fencing ensures the old one cannot corrupt data.

**Step 7 — Reconcile against the numbers.** Tally the surviving writes: under semi-sync, both W1 and W2 survive (F1 had appliedTo=2); under async with a lagging F1, only W1 survives (F1 had appliedTo=1). The staleness of F2 (appliedTo=0) never mattered because failover chose the freshest follower — but note that had *both* F1 and F2 lagged, even semi-sync's guarantee weakens to "survives if the confirming follower is available at failover." This is why production systems often require acknowledgment from a *majority* (a quorum) rather than a single follower — a direct motivation for file 03's quorum math.

### 7b.2 A second trace — leaderless quorum write and read

Now trace a leaderless cluster with N=3 replicas (r1, r2, r3), W=2, R=2, to see how quorum overlap guarantees a read sees the latest write. Start with all replicas holding x=v0 (version 0).

**Step 1 — Write W(x=v1) with W=2.** The coordinator sends the write (version 1) to all three replicas in parallel. Suppose r1 and r2 acknowledge first; the coordinator has W=2 acks and returns success to the client. r3 is slow and has not yet applied the write. State: r1=v1, r2=v1, r3=v0. The write succeeded despite r3 lagging, because only 2 of 3 acks were required — this is leaderless availability.

**Step 2 — Read R(x) with R=2.** The coordinator reads from any 2 replicas. The key question is whether the read is guaranteed to see v1. Because R + W = 2 + 2 = 4 > N = 3, the read set (2 replicas) and the write set (2 replicas) must *overlap* by at least 4 − 3 = 1 replica. So whichever 2 replicas the read contacts, at least one of them is in {r1, r2} and holds v1. The read sees v1 (and v0 from any stale replica), returns the newest (v1), and read-repairs the stale one.

**Step 3 — Verify the overlap by cases.** The read could contact {r1,r2} (both v1 → sees v1), {r1,r3} (v1 and v0 → sees v1), or {r2,r3} (v1 and v0 → sees v1). In every case the read sees v1, confirming the R + W > N guarantee. Contrast with W=1, R=1: the write might land only on r1, and the read might contact only r3 (still v0) — no overlap, so the read misses the write. This is why R + W > N is the overlap condition, worked here by exhaustive cases.

**Step 4 — The subtlety R + W > N does *not* fully solve.** Even with overlap, if two *concurrent* writes race, or if read repair is asynchronous, successive reads can still see anomalies (non-monotonic reads, seeing an in-flight write then not). Overlap guarantees a read sees the latest *completed* write, but not full linearizability. This is the gap file 03 examines in detail; the trace here establishes the *basic* overlap guarantee that is the foundation of tunable consistency.

**Step 5 — Contrast the two traces.** Set this leaderless trace beside the single-leader failover trace of §7b: the single-leader trace was about *durability* (does an acknowledged write survive a crash?), decided by whether the write reached a follower before acknowledgment; this leaderless trace is about *consistency* (does a read see the latest write?), decided by whether the read and write quorums overlap. The two traces exercise the two different guarantees the two strategy families emphasize — single-leader's clean ordering-and-durability story versus leaderless's tunable-overlap story — and working both by hand gives you the concrete, numerical intuition for how each family delivers (or fails to deliver) its guarantees. That side-by-side numerical understanding is exactly what lets you reason confidently about which strategy fits a given requirement.

---

## 7c. Real-world case studies

Each case study maps a production system or incident onto the strategies of this file. Try to name the strategy and the failure mode before reading the explanation; that mapping from a real system back to the taxonomy is the mark of genuine understanding. The five span the strategy space — single-leader (PostgreSQL), single-leader failover gone wrong (MySQL/GitHub), leaderless (Dynamo), multi-leader (CouchDB), and a specialized topology (chain replication) — so together they exercise every concept the file develops, in systems teams actually run.

### Case study 1 — PostgreSQL streaming replication and the sync/async choice

PostgreSQL's built-in replication is the canonical modern single-leader system, and it exposes the synchronous/asynchronous choice directly through its `synchronous_commit` and `synchronous_standby_names` settings. By default, PostgreSQL replicates *asynchronously* — the primary acknowledges a commit as soon as it is written to the primary's WAL, streaming to standbys in the background — which is fast but carries the lost-write window of §1.4. Operators who need acknowledged writes to survive primary failure configure *synchronous* replication, requiring one or more standbys to confirm before the commit returns. Critically, PostgreSQL supports the semi-synchronous sweet spot: with a quorum-based `synchronous_standby_names` like `ANY 1 (s1, s2, s3)`, the primary waits for any one of three standbys, bounding latency while guaranteeing the write survives. PostgreSQL is thus a living exhibit of every trade in §4.2, and the fact that its *default* is asynchronous is a standing reminder that the naive path carries a durability risk operators must consciously address.

PostgreSQL also illustrates the log-format evolution of §1.3. Its physical streaming replication is WAL shipping — faithful but coupling standbys to the primary's exact version and storage format, which is why major-version upgrades historically required a full dump-and-reload rather than a rolling upgrade. To address exactly this coupling, PostgreSQL added *logical replication* (publications and subscriptions), which decodes the WAL into logical row changes that can flow to different versions and to non-PostgreSQL consumers — enabling rolling upgrades and CDC. Watching one mature system offer *both* WAL shipping (fast, coupled) and logical replication (flexible, decoupled) is the clearest possible demonstration of §4.3's trade-offs: the same database provides both formats precisely because each suits different needs, and understanding which to use when is core operational knowledge.

### Case study 2 — MySQL, GitHub, and the 2018 failover incident

MySQL's replication and the GitHub 2018 incident together form the definitive cautionary tale of failover hazards. GitHub ran MySQL with semi-synchronous replication and an automated failover system (Orchestrator). In October 2018, a 43-second network partition between US East Coast data centers triggered the automated failover, which promoted a replica in a different data center. But the promoted replica had *not* received all writes the original primary had processed (a consequence of the partition and asynchronous propagation to the promoted node), so the two sides had *divergent* data — precisely the lost-write-plus-divergence hazard of §1.6 and §5.4. Reconciling the divergence safely, rather than losing customer data, required nearly 24 hours of careful manual work. The incident is a public, high-stakes demonstration that automated failover *without ironclad guarantees against divergence* is dangerous, and it drove GitHub (and the industry) toward more conservative failover and toward consensus-backed approaches (the eventual migration of such systems toward Raft-based orchestration). It is §4.4's entire hazard table playing out in a real 24-hour outage.

The incident's most transferable lesson is about the *interaction* of failure detection and topology. The 43-second partition was short — the network healed quickly — but the automated failover had already fired, promoting a node that then diverged from the recovered original. Had the failover been slower or more conservative (requiring stronger evidence the primary was truly gone, or refusing to promote a node known to be behind), the brief partition would have been a non-event. This is the failure-detector timeout trade of §5.12 in the real world: a detector aggressive enough to recover quickly is also aggressive enough to fire on a transient partition, and if the surrounding machinery does not *safely* handle a false-positive failover (via fencing and divergence prevention), the result is a 24-hour incident. The episode is why the industry moved toward consensus-backed failover, where majority-quorum commit and term-based fencing make a false-positive failover safe rather than catastrophic.

### Case study 3 — Amazon Dynamo and leaderless replication

Amazon Dynamo (2007) is the origin of production leaderless replication, and it is the reference implementation of §1.2's leaderless strategy and §5.7–5.8's quorum writes and read repair. Facing the requirement that the shopping cart accept writes even during data-center failures and partitions, Amazon abandoned the leader entirely: clients write to and read from quorums of equal replicas, tuned via N/R/W, with no failover step because there is no leader to fail. Divergence from concurrent writes is surfaced via version vectors (§5.6) and healed via read repair and anti-entropy (Merkle-tree-based, file 03). Dynamo also introduced *sloppy quorums* and *hinted handoff* (file 03) to stay available even when the "home" replicas for a key are unreachable. Dynamo proved that leaderless replication could deliver extreme availability — no failover downtime, survives datacenter loss — for workloads where availability trumps a single authoritative order, and it seeded Cassandra, Riak, and Voldemort. It is the strategy that makes "always writable" possible.

The deepest lesson of Dynamo is that abandoning the leader *eliminates an entire class of failure modes* — the failover hazards of §1.6 — at the cost of introducing a different class: concurrent-write conflicts. There is no split-brain in Dynamo because there is no single leadership to contend for; there is no lost-write-on-failover because there is no failover. But because any replica accepts writes, two clients can write the same key concurrently on different replicas, so conflict detection and resolution become unavoidable. This is a beautiful illustration that replication strategies do not *remove* difficulty but *relocate* it: single-leader concentrates difficulty at the failover boundary, leaderless spreads it across every concurrent write. Choosing a strategy is choosing *which* class of difficulty you would rather manage, and Dynamo's bet — that conflict resolution (especially with CRDTs, file 04) is more tractable than safe failover — has proven durable for availability-critical workloads.

### Case study 4 — Multi-leader replication in CouchDB and offline-first apps

CouchDB and its ecosystem (PouchDB in the browser, Couchbase Mobile) are the clearest example of multi-leader replication serving *offline-first* applications, an under-appreciated use case of §1.2's multi-leader strategy. Here each device — a phone, a laptop — is effectively its own leader: it accepts writes locally while offline (no network needed), and when connectivity returns it bidirectionally replicates with the server and other devices, reconciling conflicts. This is multi-leader replication where the "leaders" are end-user devices that may be disconnected for hours. Conflicts are inevitable (two devices edit the same document offline) and CouchDB surfaces them explicitly, storing all conflicting revisions and letting the application resolve them (or using deterministic automatic resolution). This case study shows multi-leader replication's unique strength — *writes without a network round trip*, even fully offline — and its inescapable cost, conflict resolution, which is exactly why file 04's CRDTs are increasingly used to make such reconciliation automatic and correct.

The offline-first case also stress-tests every assumption about replication lag and conflict frequency. In a conventional multi-region deployment, replicas are usually seconds apart, so conflicts are relatively rare; in offline-first, a device may be disconnected for *days*, accumulating a large batch of local writes that must reconcile against equally large batches from other devices when it finally syncs. This makes conflict resolution not an occasional edge case but a central, high-volume concern — and it makes *deterministic, automatic* resolution (rather than manual, user-prompted resolution) essential for a usable experience. This is precisely the environment where CRDTs shine: because their merge is provably convergent regardless of how long replicas diverged or in what order changes arrive, a device offline for a week merges cleanly on reconnect. Offline-first is thus the workload that most vividly motivates the CRDT machinery of file 04, showing that as replicas diverge more (longer offline), the value of a principled, automatic merge grows correspondingly.

### Case study 5 — Chain replication in high-throughput storage

Chain replication and its CRAQ variant underpin several high-throughput strongly-consistent storage systems, demonstrating §1.8's specialized topology in production. The design's appeal for storage systems is that it delivers linearizability (reads from the tail see all acknowledged writes) with excellent throughput, because work is spread evenly along the chain and reads and writes have clean, separate paths. CRAQ (Chain Replication with Apportioned Queries) extends this by allowing clean reads from *any* node in the chain, not just the tail, by having nodes track whether their version is known-committed — dramatically improving read throughput and read locality while preserving strong consistency. Systems influenced by these ideas appear in object stores and coordination layers where high write throughput and strong consistency are both required. Chain replication's real-world use is a reminder that the canonical three strategies are a starting taxonomy, and that clever topologies can hit design points (strong consistency + high throughput) that the canonical strategies reach less gracefully.

Chain replication also illustrates the §1.11 read-path/write-path lens beautifully. The write path is deliberately long — every write traverses the entire chain before acknowledgment — which trades write latency for a clean guarantee: by the time the tail acks, the write is on every node. The read path is deliberately short and simple — reads come from the tail, which by construction holds every acknowledged write — so linearizability falls out without a quorum computation on reads. CRAQ then optimizes the read path further, letting any node serve reads it knows are committed. This clean separation is why chain replication achieves high throughput: no single node is a bottleneck for both paths, and the work of ordering (head), storing (all), and serving (tail or any committed node) is cleanly divided. It is the design that most rewards thinking in terms of separate read and write paths.

---

## 8. Common pitfalls & gotchas

The pitfalls below are ordered roughly from most common to most subtle. Many produce silent data loss or corruption rather than crashes, which is what makes them dangerous. Notice how many trace back to two roots: misunderstanding the durability of the sync/async choice, and unsafe failover. As with the misconceptions, the through-line is durability under failure — the pitfalls cluster at the acknowledgment boundary (where sync/async decides lost writes) and the failover boundary (where fencing decides split-brain), which is exactly where §15 argues attention should focus.

1. **Assuming asynchronous replication is durable.** An acknowledged write on an async single-leader system can be *lost* if the leader crashes before replicating it. If you need acknowledged writes to survive failover, use semi-synchronous (or consensus-backed) replication. The default is usually async.

2. **Failing over without fencing.** Promoting a new leader while the old one may still be alive causes split-brain and data corruption. Always use fencing tokens / epochs (or a consensus algorithm that builds them in). Never trust a leader without a fencing mechanism.

3. **Routing all reads to followers "for scaling."** Follower reads are stale by the replication lag, reintroducing read-your-writes and monotonic-reads anomalies. Route reads that must be fresh to the leader (or via a quorum); reserve follower reads for staleness-tolerant queries.

4. **Using statement-based replication with non-deterministic functions.** `NOW()`, `RAND()`, `UUID()`, and auto-increment races silently diverge replicas. Prefer logical (row-based) replication, which ships resolved values, not statements.

5. **Expecting replication to scale writes.** Every replica applies every write, so adding read replicas does nothing for write throughput. When writes are the bottleneck, partition (shard); do not add more replicas.

6. **Ignoring replication lag in monitoring.** Lag can silently grow to seconds or minutes under load, degrading follower-read freshness and widening the lost-write window. Monitor and alert on replication lag as a first-class metric.

7. **Assuming multi-leader can be linearizable.** It cannot — two leaders accept concurrent writes, which is fundamentally incompatible with a single real-time order. The best multi-leader offers is causal consistency with conflict resolution.

8. **Building conflict resolution as an afterthought in multi-leader.** Conflicts are *inevitable* in multi-leader replication, not an edge case. If you have not designed the resolution strategy (LWW with its data-loss risk, version vectors, or CRDTs), you have not finished designing the system.

9. **Slow or unmonitored failover.** A leader failure with slow detection or manual promotion causes extended write downtime. Automate and *regularly test* failover; an untested failover runbook is a liability that reveals itself at the worst moment.

10. **The recovered old leader clobbering data.** After failover, if the old leader recovers and rejoins without proper resync/fencing, it can reintroduce stale writes or diverge. Ensure recovered nodes rejoin as followers and resync from the current leader, fenced by epoch.

11. **Dual-writing to database and downstream systems.** Writing to the database and separately to a search index or cache races and diverges. Stream changes from the replication log via CDC instead, so downstream systems see exactly the committed changes in order.

12. **Confusing "has replicas" with "has a failover strategy."** Replicas provide durability but not availability unless there is a tested plan to promote one when the leader fails. Having copies without safe, automated failover is a half-solution.

13. **Under-provisioning the new leader's capacity.** After failover, the surviving nodes absorb the failed node's load. If they lack headroom, failover triggers a cascading failure. Provision capacity so the cluster survives losing a node without overload.

14. **Synchronous replication to all replicas.** Waiting for *every* replica stalls all writes if any single replica is slow or down. Use semi-synchronous (wait for a quorum/one), never fully synchronous to all, unless the availability cost is explicitly acceptable.

15. **Assuming WAL shipping survives version upgrades.** Physical WAL shipping couples followers to the leader's exact storage format; a storage-format change across versions breaks it. For rolling upgrades and heterogeneous consumers, use logical replication.

The unifying lesson: most replication disasters happen at the boundaries — the acknowledgment boundary (sync vs async, determining lost writes) and the failover boundary (fencing, determining split-brain). Design both boundaries deliberately, test failover regularly, and prefer the principled mechanisms (semi-sync, fencing, consensus, logical replication) over the naive defaults, and you avoid the large majority of real-world replication failures.

---

## 9. Best practices & when to use vs. not

Good replication practice is about matching the strategy to your consistency, durability, latency, and availability requirements — and then choosing the safe mechanism (semi-sync, fencing, logical log) within it. The guidance below distills the file into actionable rules.

### 9.1 Use single-leader when…
- You need a single authoritative order / linearizability (locks, unique IDs, strict correctness).
- Your write volume fits through one leader (or you will partition for write scale).
- You can tolerate a brief failover gap, and you will implement *safe* failover (fencing, consensus).
- Reads dominate and you want simple read scaling via followers.

The single-leader strategy is the right default for most applications that need strong consistency and whose write volume fits through one node, because it is the simplest to reason about — there is one order of writes, and no conflicts to resolve. Its risks (failover, split-brain) are real but *solved* by consensus, so the practical recommendation for strong-consistency needs is "single-leader replication backed by a consensus algorithm (Raft), or a managed database that provides it." Do not roll your own failover; use a system where the safe mechanisms are built in.

It is worth emphasizing *how far* single-leader replication scales before its bottleneck bites, because the "single leader is a bottleneck" critique is often overstated. A single modern leader can handle a very large write volume, and the read side scales horizontally with followers, so for the majority of applications single-leader replication is not merely adequate but comfortable — the write ceiling is far above what most systems need. Only when write throughput genuinely exceeds a single node's capacity does the bottleneck become real, and the answer then is partitioning (multiple single-leader shards), not abandoning single-leader for a weaker-consistency strategy. Reaching for multi-leader or leaderless "for scale" before actually hitting the single-leader write ceiling is a common premature optimization that trades away strong consistency for scalability you did not yet need.

### 9.2 Use multi-leader when…
- You need low-latency local writes across multiple regions or offline-capable clients.
- You can express or tolerate conflict resolution for concurrent writes.
- Availability of writes under inter-region partition matters more than a single global order.

Multi-leader is the specialist strategy for geo-distributed writes and offline-first applications — situations where a write must succeed *locally*, without a round trip to a distant leader or even without a network at all. Its inescapable cost is conflict resolution, so only choose it when you have a *sound* conflict strategy: ideally CRDTs (file 04) for automatic, correct merging, or explicit application-level resolution. Choosing multi-leader without a conflict plan is choosing silent data loss (if you fall back to naive last-write-wins) or user-visible inconsistency. When done right, though, it delivers a capability no other strategy can: writes that never wait for the network.

A useful heuristic for when multi-leader is worth its conflict cost is to estimate the *conflict rate* for your data. If different users almost always write different data (each user edits their own profile, their own documents), conflicts are rare and cheap to handle, so multi-leader's local-write benefit comes nearly for free. If many users write the *same* data (a shared counter, a collaboratively-edited field), conflicts are frequent and multi-leader's cost is high — you had better be using a CRDT designed for exactly that access pattern. Estimating the conflict rate before choosing multi-leader is the discipline that separates a successful geo-distributed design from one drowning in reconciliation. Data that partitions cleanly by writer is multi-leader's sweet spot; data with heavy write contention across users is where you either need CRDTs or should reconsider the strategy.

### 9.3 Use leaderless when…
- You need maximum availability — no failover downtime, survives node and datacenter loss.
- You want tunable, per-request consistency via quorum sizes (R, W, N).
- Your data tolerates eventual consistency, or you can approach strong consistency via R + W > N.

Leaderless replication is the choice when availability is paramount and you can work with tunable consistency — the Dynamo lineage (Cassandra, Riak, DynamoDB). Its great advantage is structural: with no leader, there is no failover step and thus no failover-related downtime or split-brain. Its cost is the operational complexity of quorum tuning, read repair, and anti-entropy, plus the need to resolve concurrent-write conflicts (as in multi-leader). Choose it when "always available, even during partitions and datacenter failures" is a hard requirement and you have the expertise to tune and operate quorums — the subject of file 03.

The tunability of leaderless replication is both its greatest strength and its most common footgun. Because R, W, and N are knobs, you can dial from fast-and-weak (W=1, R=1) to slow-and-strong (R + W > N), *per operation* — a flexibility no other strategy offers. But this same flexibility means the *default* is often the weakest setting, and teams that do not understand the R + W > N overlap condition (file 03) accidentally run with no read-your-write guarantee, shipping stale reads they did not intend. The lesson is that leaderless replication demands *active* consistency management — you must consciously choose R and W for each operation's needs — rather than the *passive* strong consistency single-leader provides by default. Leaderless gives you a powerful dial, but a dial you must actually turn correctly, which is why its operational complexity is real and why file 03 devotes itself to the quorum math that makes the dial safe.

### 9.4 Avoid a given strategy when…
- Avoid **single-leader** when you need zero-downtime writes through node failures without a failover gap, or low-latency writes for a globally dispersed user base.
- Avoid **multi-leader** when you need linearizability or cannot design sound conflict resolution.
- Avoid **leaderless** when you need a single authoritative order for correctness, or lack the expertise to tune and operate quorums safely.

A useful framing: there is no universally best strategy, only a best strategy *for a given requirement*, and mature systems often use *different strategies for different data*. The user-account service might be single-leader (needs strong consistency), the shopping cart leaderless (needs availability), and the multi-region session store multi-leader (needs local writes). Matching strategy to data, rather than picking one strategy for the whole system, is the mark of sophisticated replication design.

### 9.5 Tips
- **Default to semi-synchronous replication** for single-leader systems that care about not losing acknowledged writes; it captures most of synchronous's durability at a fraction of the cost.
- **Always use fencing** (tokens/epochs) or a consensus algorithm for failover; never trust a leader without a fencing mechanism.
- **Prefer logical (row-based) replication** for determinism, version-tolerance, and CDC; avoid statement-based unless the workload is provably deterministic.
- **Monitor replication lag** as a first-class metric and alert on it; growing lag widens the lost-write window and staleness.
- **Test failover regularly** — a runbook that has never been exercised will fail when you need it.
- **Route reads by freshness requirement:** strong reads to the leader/quorum, staleness-tolerant reads to followers.
- **Partition for write scale, replicate for read scale and durability;** combine them, and know which problem each solves.
- **Provision capacity headroom** so the cluster survives losing a node without cascading overload.
- **Stream changes via CDC from the replication log** rather than dual-writing to downstream systems.
- **Use consensus-backed single-leader** (Raft) rather than hand-rolled promotion for strong-consistency needs.

### 9.6 A decision checklist
When choosing a strategy, walk this sequence. First, *do I need a single authoritative order (linearizability)?* If yes, single-leader (consensus-backed) — multi-leader is out. Second, *do I need low-latency writes across regions or offline?* If yes, multi-leader or leaderless. Third, *do I need zero-downtime writes through failures?* If yes, leaderless (no failover) or multi-leader. Fourth, *what is my durability requirement — can I lose an acknowledged write?* If no, semi-synchronous or consensus commit. Fifth, *can I resolve conflicts?* If multi-leader/leaderless, you must — plan for CRDTs or explicit resolution. This five-question pass narrows the strategy and its key configuration before you write any code.

### 9.7 Operating replication safely over time
Beyond the initial choice, replication demands ongoing operational discipline. Failover must be tested on a schedule, not assumed to work; replication lag must be monitored and its causes (slow followers, write spikes, network issues) investigated; capacity must be maintained so node loss does not cascade; and log-format decisions must be revisited before version upgrades. The strategy you chose is not a set-and-forget decision but a living system whose safety depends on continued attention to the boundaries — acknowledgment and failover — where the dangerous failures live. Teams that operate replication well treat these as routine, rehearsed activities; teams that treat replication as static discover its failure modes during incidents.

The most valuable operational practice is *chaos testing failover in production-like conditions*: deliberately killing the leader, partitioning the network, and slowing a follower, then verifying that the system fails over safely — no lost acknowledged writes, no split-brain, bounded downtime. A failover path that has only ever run in a real emergency is a failover path you do not actually trust, because emergencies are exactly when latent bugs (a stale runbook, an unfenced old leader, an under-provisioned successor) surface. Organizations that run replicated data at scale treat failover as a *tested capability*, exercised on a schedule, precisely because the alternative — discovering the failover is broken during a real leader failure — is how multi-hour outages happen. The GitHub incident is the cautionary example of failover machinery that fired in anger and behaved worse than anyone had verified in advance.

### 9.8 Matching strategy to team and data, not fashion

A final best practice is to resist choosing a replication strategy (or a database that embodies one) based on fashion or resume-driven development, and instead match it to the *data's* requirements and the *team's* operational capacity. A team without deep distributed-systems expertise should not run hand-rolled single-leader failover or hand-tuned leaderless quorums; they should use a managed service or a consensus-backed system where the safe mechanisms are built in and operated by specialists. A team with strong operational maturity can take on more, but even then the choice should follow the data: strong-consistency data wants single-leader (consensus-backed), availability-critical data wants leaderless, geo/offline data wants multi-leader.

The corollary is that a single system often should use *multiple* strategies for *different* data, as §9.4 noted — and this is a feature, not a failure of decisiveness. The e-commerce example (accounts single-leader, carts leaderless, catalog read-scaled) reflects genuinely different requirements per data type, and forcing one strategy across all of them would be a mistake in some direction for some data. Mature replication design is therefore not "pick the one true strategy" but "classify your data by its consistency, availability, and latency needs, and apply the fitting strategy to each class." This data-driven, capacity-aware approach — rather than adopting whatever database is trending — is what distinguishes durable architecture from the churn of systems chosen for the wrong reasons.

---

## 10. Glossary

The terms below recur throughout distributed-systems literature and code. Attach to each both a picture (a topology or trace) and a failure mode it relates to, per the two-channel habit.

| Term | Definition |
|---|---|
| **Replication** | Keeping copies of the same data on multiple nodes for durability, availability, latency |
| **Partitioning (sharding)** | Splitting different data across nodes so each holds a subset (orthogonal to replication) |
| **Replica** | One durable copy of the data on a distinct node |
| **Leader (primary)** | The node that accepts writes in single-leader replication |
| **Follower (replica, standby)** | A node that replays the leader's log to reproduce its state |
| **Single-leader replication** | One leader accepts writes and streams a log to followers |
| **Multi-leader replication** | Multiple leaders accept writes and reconcile bidirectionally |
| **Leaderless replication** | Clients write/read quorums of equal replicas; no leader (Dynamo-style) |
| **Replication log** | The ordered record of changes followers replay to stay in sync |
| **Statement-based replication** | Shipping the write statements for followers to re-execute (non-deterministic risk) |
| **WAL shipping** | Streaming the physical write-ahead log (faithful but storage-coupled) |
| **Logical replication** | Streaming logical row changes (deterministic, decoupled, CDC-capable) |
| **Synchronous replication** | Acknowledge only after all replicas confirm (durable, slow) |
| **Asynchronous replication** | Acknowledge after local apply; propagate in background (fast, lost-write risk) |
| **Semi-synchronous replication** | Acknowledge after at least one follower confirms (the durability sweet spot) |
| **Replication lag** | How far a follower is behind the leader; the cause of stale-read anomalies |
| **Failover** | Detecting leader failure and promoting a new leader |
| **Split-brain** | Two nodes both acting as leader, producing divergent histories |
| **Fencing token / epoch** | A monotonic number letting storage reject a deposed leader's writes |
| **State-machine replication (SMR)** | Feeding identical ordered logs to deterministic replicas to reach identical state |
| **Determinism** | The property that identical inputs produce identical outputs (required for SMR) |
| **Chain replication** | A linear topology: writes at the head, acks and reads at the tail |
| **Read repair** | Healing stale replicas detected during a leaderless quorum read |
| **Anti-entropy** | Background reconciliation of divergent replicas |
| **Change data capture (CDC)** | Streaming a database's committed changes to downstream consumers via the log |
| **Read/write split** | Serving reads from followers, writes from the leader, to scale reads |

Revisit this glossary after file 03 (quorums) and Phase 4 (consensus); terms like fencing, quorum, and state-machine replication are the connective tissue between replication and the safety machinery that makes it correct. A term you can define but cannot attach to a topology and a failure mode is not yet fully operational knowledge.

Pay particular attention to the trio *asynchronous / synchronous / semi-synchronous* and the trio *statement-based / WAL / logical*, because these two sets of three account for most of the durability and operational-flexibility decisions in single-leader replication. The first trio decides whether acknowledged writes can be lost; the second decides how deterministic and how upgrade-friendly your replication is. If you can, for each of the six terms, state both its benefit and its characteristic failure or cost, you have command of the practical core of replication engineering — the rest is topology and tuning built on top of these fundamentals.

---

## 11. Further reading

- **Schneider (1990), "Implementing Fault-Tolerant Services Using the State Machine Approach"** — The canonical formulation of state-machine replication (§1.7).
- **DeCandia et al. (2007), "Dynamo: Amazon's Highly Available Key-value Store"** — The origin of production leaderless replication (case study 3).
- **van Renesse & Schneider (2004), "Chain Replication for Supporting High Throughput and Availability"** — The chain-replication paper (§1.8, case study 5).
- **Terrace & Freedman (2009), "Object Storage on CRAQ"** — Chain replication with reads from any node.
- **Ongaro & Ousterhout (2014), "In Search of an Understandable Consensus Algorithm (Raft)"** — Safe single-leader replication via consensus (Phase 4 preview).
- **Lamport (1998), "The Part-Time Parliament" (Paxos)** — The foundational consensus paper.
- **GitHub Engineering (2018), "October 21 post-incident analysis"** — The public postmortem of the failover incident (case study 2).
- **Kleppmann (2017), "Designing Data-Intensive Applications", Chapter 5** — The best practitioner treatment of replication strategies, logs, lag, and failover.
- **The PostgreSQL and MySQL replication documentation** — Concrete configuration of synchronous, asynchronous, and semi-synchronous replication (case studies 1 and 2).
- **Kreps (2013), "The Log: What every software engineer should know about real-time data's unifying abstraction"** — The log-centric architecture and CDC (§2.7).

Use this list by goal. For the *foundations*, Schneider's SMR survey and Kleppmann's DDIA Chapter 5 are the two essential reads — the former for theory, the latter for practice. For *leaderless replication*, the Dynamo paper is indispensable and remains the reference. For *safe failover*, the Raft paper is the natural next step and the direct sequel to this file's failover-hazard material. For *the log as an integration backbone*, Kreps's "The Log" reframes replication logs as the foundation of modern data architecture. And for a visceral understanding of *why failover is dangerous*, read the GitHub 2018 postmortem — it is §4.4's hazard table as a 24-hour real-world incident.

A suggested reading order for someone new to the material: start with Kleppmann's DDIA Chapter 5 for the practitioner's map of the whole territory, then read the Dynamo paper to see leaderless replication argued from first principles by the people who built it, then the GitHub postmortem to feel the stakes of failover viscerally, and finally the Raft paper as the bridge into Phase 4. Save Schneider's SMR survey and the chain-replication papers for when you want the theoretical underpinnings and the specialized topologies. Throughout, keep the hands-on exercises of §13 in progress — reimplementing a log-and-follower, reproducing the lost-write hazard, and building fenced failover will teach you more than any amount of reading, because replication's lessons live in what happens under failure, and the only way to truly internalize that is to inject the failures yourself and watch the mechanisms respond.

---

## 12. Test your understanding

Work these without looking back first, then check yourself. The questions escalate from conceptual (do you have the *why*?), through applied (can you *diagnose and fix* realistic failures?), to interview (can you *design* and justify?) and advanced (can you *connect* replication to consensus?). Resist peeking at the answers until you have committed to your own; the struggle to trace a lost write or justify a strategy choice is where the understanding forms.

### Conceptual questions

1. Why can a single-leader system offer linearizability while a multi-leader system cannot?

<details><summary>Answer</summary>
Single-leader has one node accepting all writes, so there is a single authoritative order of writes — the leader's order — which is exactly what linearizability requires (one total order respecting real time). Multi-leader accepts writes at multiple leaders concurrently, so there is no single order: two leaders can each accept a write to the same key without knowing about the other, producing concurrent, conflicting writes. That concurrent acceptance is fundamentally incompatible with a single real-time order, so multi-leader cannot be linearizable — the best it can do is causal consistency.
</details>

2. Explain the lost-write window in asynchronous replication and how semi-synchronous replication closes it.

<details><summary>Answer</summary>
In async replication the leader acknowledges a write to the client immediately after applying it locally, then propagates to followers in the background. The window between "ack to client" and "reached a follower" is the lost-write window: if the leader crashes in it, the acknowledged write exists only on the (now-dead) leader and is lost when a follower is promoted. Semi-synchronous replication closes it by acking only *after* at least one follower confirms the write — so every acknowledged write is on at least two nodes and survives a single leader crash. Latency is bounded by the fastest follower, not the slowest.
</details>

3. What is split-brain, and how do fencing tokens prevent it?

<details><summary>Answer</summary>
Split-brain is two nodes both believing they are leader (typically because a partition isolated a still-alive leader while the majority elected a new one), each accepting writes, producing two divergent histories that cannot be cleanly merged — corruption. Fencing tokens prevent it with a monotonically increasing epoch: each new leader gets a higher epoch, and the storage layer accepts writes only from the highest epoch it has seen. So a deposed leader's lower-epoch writes are rejected, even if it never learns it was deposed — guaranteeing at most one *effective* leader regardless of how many *believe* they are leader.
</details>

4. Why must a replicated state machine be deterministic, and what breaks determinism?

<details><summary>Answer</summary>
State-machine replication works by feeding every replica the same ordered log and relying on deterministic state machines to reach identical states. If the machine is non-deterministic — applying the same command yields different results on different replicas — identical logs no longer produce identical states, so replicas diverge. Determinism is broken by wall-clock reads (`NOW()`), random numbers (`RAND()`, `UUID()`), auto-increment races, hash-map iteration order, and hardware floating-point differences. This is why statement-based replication (which re-executes statements) is risky and logical replication (which ships resolved values) is safer.
</details>

### Applied questions

5. Your single-leader database uses asynchronous replication with automated failover. A payment is acknowledged, then the leader crashes and a follower is promoted. What can happen, and how do you fix it?

<details><summary>Answer</summary>
The acknowledged payment may be *lost*: if it had not yet reached the promoted follower, that follower becomes leader without it, and the payment (which the customer was told succeeded) is gone. If the old leader later recovers, it may have to discard its own acknowledged write to resync. Fix: use semi-synchronous replication (ack only after a follower — ideally a majority — confirms) so every acknowledged payment survives failover, and use fencing so the recovered old leader cannot reintroduce divergence. For the strongest guarantee, back the single-leader replication with a consensus algorithm that commits to a majority.
</details>

6. You add five read replicas to scale, but write throughput does not improve and even degrades slightly. Why?

<details><summary>Answer</summary>
Replication scales *reads*, not *writes*: every replica must apply the *entire* write stream to stay current, so adding replicas adds no write capacity — the single leader still processes all writes. Throughput can even degrade slightly because the leader now spends effort shipping the log to five followers. To scale writes you must *partition* (shard) the data so multiple leaders each own a subset of the writes, then replicate each shard for durability and read scale.
</details>

7. A user reports their profile edit "sometimes doesn't save." The system routes reads to followers. Diagnose and fix.

<details><summary>Answer</summary>
This is a read-your-writes violation caused by replication lag: the edit is written to the leader, but the user's next read hits a follower that has not yet applied it, so the old profile appears and the edit seems lost. Diagnose by checking whether reads are routed to lagging followers right after a write. Fix by routing a user's reads to the leader (or a caught-up replica) for a window after they write, or by having the client carry the version of its last write and requiring reads to meet it (read-your-writes session guarantee from file 01).
</details>

### Interview questions

8. Design the replication for a global e-commerce system: user accounts, shopping carts, and product catalog. Justify a strategy for each.

<details><summary>Answer</summary>
Use *different strategies per data type*. **User accounts** (login, credentials, balance) need strong consistency and a single authoritative order — use single-leader backed by consensus (linearizable), accepting the write-latency cost since account writes are relatively rare and correctness-critical. **Shopping carts** need maximum availability (a customer must always be able to add items, even during partitions) and tolerate eventual consistency with mergeable conflicts — use leaderless (Dynamo-style) or multi-leader with a CRDT cart (union of adds), so writes never fail. **Product catalog** is read-heavy and rarely written and tolerates staleness — use single-leader with many geographically-distributed read replicas for low-latency local reads, routing the rare writes to the leader. This per-data matching (strong for accounts, available for carts, read-scaled for catalog) is the hallmark of good replication design and directly mirrors Amazon's real architecture.
</details>

### Advanced / stretch questions

9. Explain how single-leader replication with safe failover is essentially consensus, and what consensus adds over naive primary-backup.

<details><summary>Answer</summary>
Naive primary-backup has a leader, a log, and followers, but its failover is unsafe: it cannot reliably distinguish a dead leader from a slow/partitioned one, so it risks split-brain and lost writes. Consensus (Raft/Paxos) adds exactly the missing safety: (1) leader election via majority vote with terms/epochs, so at most one leader per term and a deposed leader is fenced by term number; (2) commit only after a majority persists the entry, so committed entries survive any minority failure (no lost acknowledged writes); (3) the Log Matching and Leader Completeness properties, which guarantee a new leader has all committed entries. So single-leader replication *done safely* — with majority-quorum commit and fenced, majority-elected leaders — *is* consensus. Consensus adds provable safety (no split-brain, no lost committed writes) to the primary-backup skeleton.
</details>

10. Why is fully synchronous replication to all replicas rarely used, and what does semi-synchronous replication trade to avoid its problems?

<details><summary>Answer</summary>
Fully synchronous replication waits for *every* replica to confirm before acknowledging, so (a) write latency equals the round trip to the *slowest* replica, and (b) if *any* replica is slow or down, the leader cannot acknowledge writes at all — a single slow node stalls the entire system. This availability and tail-latency cost is usually unacceptable. Semi-synchronous replication trades the guarantee "survives *all-but-one* failures" for "survives a *single* failure": it waits for only *one* (or a quorum) of the followers, so latency is bounded by the *fastest* follower and a single slow/down follower does not stall writes, while still guaranteeing acknowledged writes exist on at least two nodes. It sacrifices maximal durability for vastly better latency and availability — usually the right trade.
</details>

11. Explain why replica placement across failure domains matters, and the trade it introduces.

<details><summary>Answer</summary>
Replication's durability and availability benefits depend on replicas failing *independently*. Replicas sharing a failure domain (same rack, data center, power circuit, availability zone) can fail *together* in a correlated event (switch failure, outage, fire), so the effective redundancy against that event is far less than the replica count suggests — you can lose all copies at once despite "replicating." Spreading replicas across failure domains restores independence, but introduces a trade: greater independence means greater inter-replica latency (microseconds within a rack, tens-to-hundreds of milliseconds across regions), which raises the cost of synchronous replication and any cross-replica coordination. So topology choice trades correlated-failure resistance against coordination latency, and the right point depends on which failures you must survive.
</details>

12. A team streams changes to a search index via dual writes (write DB, then write index) and the index keeps drifting out of sync. Diagnose and propose the correct architecture.

<details><summary>Answer</summary>
Dual writes are the problem: the DB write and the index write are two separate, non-atomic operations, so if the second fails, the process crashes between them, or they race, the two systems diverge with no clean recovery. Diagnose by checking for crashes/errors between the writes and for concurrent updates racing. The correct architecture is change data capture (CDC): stream the changes from the database's *replication log* (ideally logical replication) to the index, so the index sees exactly the committed changes, in order, with no dual-write inconsistency. The single source of truth becomes the log, and the index is a deterministic derived view of it — eliminating the divergence by construction rather than trying to keep two independent writes in sync.
</details>

---

## 13. Hands-on exercises

Reading builds recognition; implementing builds understanding. Do these in Go or Python, run concurrency-sensitive code under the race detector, and use deterministic simulation with injected faults where possible. The exercises are ordered to take you from a basic log-and-follower to a mini replicated store with safe failover — the same path from mechanism to full system that the file traces, and a direct stepping stone to implementing Raft in Phase 4. The single most valuable habit these exercises build is *testing under failure*: inject crashes, partitions, and lag, and assert that no acknowledged write is lost and no split-brain occurs. That failure-injection discipline is exactly how real distributed systems are validated, and it is where the deepest lessons hide.

### Exercise 1 — Starter: a single-leader log and follower
Implement the leader and follower of §5.1–5.2 and demonstrate a follower catching up to the leader by replaying the log. *Why this matters:* this is state-machine replication in its purest form, and building it makes the "same ordered log → same state" principle concrete. Extend it to show a stale follower read right after a leader write (the read-your-writes anomaly), then fix it by reading from the leader.

### Exercise 2 — Intermediate: semi-synchronous acknowledgment and the lost-write hazard
Extend Exercise 1 with async and semi-sync write paths, then simulate a leader crash and failover, showing that the async write is lost and the semi-sync write survives (as in §7's program). *Why this matters:* this is the single most important durability lesson in replication, and reproducing the lost write yourself — then watching semi-sync prevent it — makes the sync/async trade unforgettable. Extend to require a *majority* of followers and observe the stronger guarantee.

### Exercise 3 — Intermediate: fencing to prevent split-brain
Implement the fenced store of §5.5 and a scenario with two leaders (a partitioned old leader and a newly elected one). Show that without fencing both writes take effect (split-brain) and with fencing the old leader is rejected. *Why this matters:* fencing is the correct, subtle solution to the most dramatic replication failure, and building the epoch check yourself demystifies how consensus algorithms prevent split-brain. Extend by adding a fencing token that a downstream resource also checks.

### Exercise 4 — Advanced: leaderless quorum store with read repair
Build a leaderless store with configurable N/R/W (§5.7–5.8), including read repair. Inject a partition that diverges replicas, then show read repair healing them on subsequent reads. *Why this matters:* this is the Dynamo mechanism, and implementing quorum writes and read repair prepares you directly for file 03's quorum math and anti-entropy. Extend by measuring how R and W affect the chance a read sees the latest write, previewing R + W > N.

### Exercise 5 — Project: a mini replicated key-value store with failover
Build a single-leader replicated key-value store with a heartbeat-based failure detector, automated failover with fencing, semi-synchronous replication, and client redirection. Test it under injected leader crashes and partitions, asserting no acknowledged write is lost and no split-brain occurs. *Why this matters:* this capstone integrates the whole file — log, replication, sync/async, failure detection, failover, fencing — and is a direct stepping stone to implementing Raft in Phase 4. Pay special attention to the failure detector's timeout (too short causes spurious failovers, too long causes slow recovery) and to testing that a partitioned old leader is correctly fenced.

### Exercise 6 — Bonus: change data capture from the replication log
Extend any of the above with a CDC consumer that reads the replication log and maintains a derived index (e.g., a secondary lookup), demonstrating that the derived view stays consistent with the primary without dual writes. *Why this matters:* this shows the replication log as an integration backbone (§2.7), the foundation of log-centric architectures. Verify that the derived index reflects exactly the committed changes in order, and contrast with the failure modes of a dual-write approach.

---

## 14. Common misconceptions

Each misconception below trips up even experienced practitioners, usually because a plausible half-truth hides a dangerous gap. Read them slowly; if any "wrong" version sounds reasonable, that belief is worth correcting before it causes an incident. Notice that most of these misconceptions are about *durability under failure* — the gap between "I have replicas" and "my acknowledged writes actually survive the failures that occur." That gap is where replication's real difficulty lives, and closing it in your mental model is the single highest-value outcome of studying this file.

### Misconception 1: Having replicas means your data is safe from loss
- ❌ **Wrong:** As long as I replicate, acknowledged writes can never be lost.
- ✅ **Right:** With *asynchronous* replication, an acknowledged write can be lost if the leader crashes before propagating it. Durability of acknowledged writes requires semi-synchronous (or consensus-backed) replication that confirms the write is on multiple nodes *before* acknowledging. Replicas alone do not guarantee no lost writes — the *acknowledgment timing* does.

### Misconception 2: Failover is a simple "promote a follower" operation
- ❌ **Wrong:** When the leader dies, just promote a follower and continue.
- ✅ **Right:** Failover is the most dangerous operation in single-leader replication. It must handle the lost-write hazard (async replication may have unreplicated acked writes) and, critically, prevent split-brain via fencing (the old leader may be alive, not dead). Naive promotion without fencing causes data corruption. Safe failover requires fencing tokens/epochs and, ideally, a consensus algorithm.

### Misconception 3: Adding read replicas scales your writes
- ❌ **Wrong:** More replicas means more capacity for everything, including writes.
- ✅ **Right:** Replication scales *reads* only. Every replica must apply the *entire* write stream, so adding read replicas adds no write capacity and can slightly reduce it (the leader now ships to more followers). To scale writes you must *partition* (shard). Replication and partitioning solve different problems and are combined in practice.

### Misconception 4: Multi-leader replication can be made strongly consistent
- ❌ **Wrong:** With enough coordination, multi-leader can be linearizable.
- ✅ **Right:** Multi-leader accepts concurrent writes at multiple leaders, which is fundamentally incompatible with a single real-time order. No amount of after-the-fact reconciliation makes it linearizable — the concurrent acceptance already happened. The strongest multi-leader can offer is causal consistency, and it *always* requires conflict resolution for concurrent writes. If you need linearizability, use single-leader (consensus-backed).

### Misconception 5: Replication lag is negligible and can be ignored
- ❌ **Wrong:** Followers are essentially caught up, so reading from them is fine.
- ✅ **Right:** Replication lag is real and, under load, network issues, or follower slowness, can grow to seconds or minutes. Follower reads are stale by exactly this lag, producing read-your-writes and monotonic-reads anomalies. Treat lag as never zero: monitor it, and route freshness-sensitive reads to the leader or through a mechanism that guarantees freshness. Ignoring lag ships user-visible anomalies.

---

## 15. Summary and connections

Replication keeps copies of data across nodes for durability, availability, and latency, and this file developed the three canonical strategies — single-leader (one authoritative order, simple but failover-prone), multi-leader (low-latency geo/offline writes, conflict-prone), and leaderless (maximally available, tunably consistent) — plus the mechanisms that make them work: the replication log and its formats (statement-based, WAL, logical), the synchronous/asynchronous/semi-synchronous acknowledgment spectrum, failover with its hazards (lost writes, split-brain) and its cures (semi-sync, fencing, consensus), and specialized topologies like chain replication. The organizing insight is that replication's entire difficulty stems from *failure and delay* — if nodes never crashed and messages were instant, replication would be trivial — and that the strategy you choose *bounds the consistency model you can offer* (file 01's hierarchy).

The connections run in every direction. **Backward to file 01:** replication is the *mechanism* whose properties determine which consistency *specifications* you can meet — single-leader can reach linearizability, multi-leader tops out at causal, leaderless defaults to eventual and climbs via quorums. The replication lag introduced here is the concrete cause of file 01's stale-read anomalies, and the session guarantees there are the cure. **Forward to file 03:** leaderless replication's quorum writes and read repair, previewed in §5.7–5.8, are developed fully — R + W > N, sloppy quorums, hinted handoff, anti-entropy with Merkle trees, and tunable consistency. **Forward to file 04:** the multi-leader and leaderless conflict detection of §5.6 (version vectors, sibling values) is resolved — last-write-wins and its dangers, and CRDTs for automatic, correct merging. **Forward to Phase 4:** single-leader replication with *safe* failover *is* consensus, and this file's failover hazards (§1.6, §5.4–5.5) are precisely the problems Raft and Paxos exist to solve.

A second habit worth carrying is the *read-path/write-path* separation of §1.11: analyze what a strategy guarantees for reads and for writes *independently*, because the answers usually differ and a single "consistency" label hides them. The write path is where ordering, durability, and conflicts live; the read path is where freshness and scaling live. When you evaluate any replicated system, ask two questions — "what does the write path guarantee?" and "what does the read path guarantee?" — and you will cut through most of the confusion that arises from treating "the system's consistency" as a single property. This lens explains ZooKeeper's linearizable-writes-but-stale-reads design, chain replication's long-write-path-for-a-clean-read-path trade, and the read/write split's read-scaling-without-write-scaling asymmetry, all in one frame.

If you take away one habit, let it be *thinking about the boundaries*: the acknowledgment boundary (where the sync/async choice decides whether acknowledged writes can be lost) and the failover boundary (where fencing decides whether split-brain can occur). Almost every catastrophic replication failure happens at one of these two boundaries, and almost every one is prevented by a principled mechanism — semi-synchronous replication, fencing tokens, consensus, logical logs — rather than a naive default. An engineer who designs both boundaries deliberately, tests failover regularly, and matches strategy to data has internalized the essential lesson of replication: the copies are easy; it is keeping them correct under failure and delay that is hard, and doing that correctly is what separates a durable system from a data-loss incident waiting to happen.

---

## 16. Notation / quick reference

Consistent notation prevents confusion; the conventions used throughout this file are collected here for quick reference. When reading distributed-systems papers, other authors may use different terms (master/slave, primary/secondary, active/passive) for the same roles; the *meaning* is universal.

- **Leader / primary / master** — the node accepting writes in single-leader replication.
- **Follower / replica / standby / secondary** — a node replaying the leader's log.
- **N / R / W** — replica count, read quorum size, write quorum size (leaderless; file 03).
- **Replication lag** — the delay by which a follower trails the leader.
- **Epoch / term / fencing token** — a monotonic number identifying a leadership regime; used to fence deposed leaders.
- **SMR** — state-machine replication: identical ordered logs to deterministic replicas.
- **WAL** — write-ahead log, the physical change log a storage engine writes.
- **CDC** — change data capture: streaming committed changes from the log to consumers.
- **Sync / async / semi-sync** — acknowledge after all / after local / after one-follower confirmation.
- **Split-brain** — two effective leaders producing divergent histories.

A quick strategy summary you can carry everywhere: **single-leader** = "one writer, one order, watch out for failover"; **multi-leader** = "many writers, low-latency geo/offline, must resolve conflicts"; **leaderless** = "quorum writers, always available, tune R/W/N." Attached to each, keep the durability rule: acknowledged writes survive failure only if they reached multiple nodes *before* acknowledgment (semi-sync or quorum commit), and safe failover requires fencing. Those summaries, plus the habit of thinking about the acknowledgment and failover boundaries, are enough to reason through most replication questions you will meet.

A companion one-liner for the log formats: **statement-based** = "ship the recipe (fragile, non-deterministic)"; **WAL shipping** = "ship the exact bytes (faithful but version-coupled)"; **logical** = "ship the resulting changes (deterministic, decoupled, CDC-ready)." And for the acknowledgment spectrum: **async** = "ack then replicate (fast, can lose writes)"; **sync** = "replicate to all then ack (durable, stalls on any slow node)"; **semi-sync** = "replicate to one/quorum then ack (the sweet spot)." Committing these compact summaries to memory, alongside the strategy summaries above, gives you a complete mental index of replication's design space that you can recall instantly when reading a system's documentation or debugging an incident.

Keep this reference and the strategy table (§4.1) handy while working the exercises and while reading files 03 and 04; the same roles, mechanisms, and boundaries recur throughout the phase, and having them at your fingertips lets you focus on the ideas rather than re-deriving the vocabulary each time.

One last mental index to carry: replication provides **durability** (survive node loss), **availability** (serve during failures), and **latency** (read nearby), but the *strategy* you choose *bounds the consistency* you can offer, and the *acknowledgment timing* you choose *decides the durability* of acknowledged writes. Those two sentences — strategy bounds consistency, acknowledgment timing decides durability — are the compressed essence of the whole file. If you remember nothing else, remember that the copies are the easy part, and that the real decisions live at the acknowledgment boundary (durability) and the failover boundary (safety), where a naive default silently trades away the guarantees you assumed you had.

## 17. Quick self-assessment checklist

Before considering this topic mastered, confirm you can do each of the following from memory. If any item is shaky, revisit the corresponding section — the numbers in parentheses point you there.

- Describe the three canonical strategies and which consistency model each can offer (§1.2, §4.6).
- Explain the replication log and why state-machine replication requires determinism (§1.3, §1.7).
- Compare statement-based, WAL, and logical replication and know when each fails (§1.3, §4.3).
- State the sync/async/semi-sync trade and why semi-sync is the durability sweet spot (§1.4, §4.2).
- Explain the lost-write window and trace how failover loses an acknowledged write (§1.6, §5.4).
- Explain split-brain and how fencing tokens/epochs prevent it (§1.6, §5.5).
- Name the replication-lag anomalies and map them to file 01's session guarantees (§1.5).
- Explain why replication scales reads but not writes, and when to partition instead (§1.9, §4.5).
- Describe chain replication and why its topology gives strong consistency (§1.8, §5.9).
- Explain how safe single-leader failover relates to consensus (§1.7, §12 Q9).
- Match a strategy to a data type in a realistic system and justify it (§9, §12 Q8).

If you can do all eleven fluently — especially tracing the lost-write hazard and explaining fencing — you have the working understanding this file aims to build, and you are ready to develop leaderless quorums (file 03), conflict resolution and CRDTs (file 04), and consensus (Phase 4) on this foundation.

If several items are shaky, prioritize the two boundary concepts — the acknowledgment boundary (sync/async and lost writes) and the failover boundary (fencing and split-brain) — because they carry the most weight and recur throughout the rest of the phase. Redo the §7b failover trace and the §5.4–5.5 code until the lost-write hazard and its fencing cure are automatic; that single pair of ideas is the hinge on which safe replication, and later consensus, turns.

