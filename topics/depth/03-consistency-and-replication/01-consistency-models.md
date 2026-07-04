# 01 — Consistency Models

> **Mental model:** Think of a consistency model as the *contract printed on the box* of a distributed data store. When you buy a physical single-machine variable, the box promises "read the last thing written, always." Distributed stores cannot honor that promise for free, so they print *weaker* contracts in fine print: "you will eventually see the last write," or "you will see writes in an order that respects cause and effect, but maybe not real time." A consistency model is exactly that fine print — the precise, mathematical set of behaviors a client is allowed to observe. Programming against a store without knowing its consistency model is like signing a contract without reading it: everything looks fine until the one anomaly the fine print permitted quietly corrupts your application.

> **A second analogy:** Imagine a group of historians in different countries, each keeping a chronicle of world events. **Linearizability** is the fantasy where all historians share one magic pen: the instant any event is written, every chronicle worldwide shows it, and all chronicles are byte-for-byte identical at every moment. **Sequential consistency** relaxes this: all chronicles eventually agree on *one* ordering of events and each historian's own entries appear in the order they wrote them, but that global order need not match the wall-clock time events actually happened. **Causal consistency** relaxes further: if event B was written in response to reading event A, no chronicle ever shows B before A — but two unrelated events (a coronation in one country, a harvest in another) may appear in different orders in different chronicles. **Eventual consistency** is the loosest: given a long enough quiet period with no new events, all chronicles will finally match — but until then, they may wildly disagree. Choosing a consistency model is choosing which of these historian-worlds you want to live in, trading the comfort of the strong ones against the speed and resilience of the weak ones.

### Prerequisites
- The idea of *replication* — that data is copied across multiple nodes (see the Phase 3 overview)
- Logical time and ordering: happens-before, Lamport clocks, and vector clocks (Phase 1)
- Basic message-passing model: messages can be delayed, dropped, duplicated, and reordered
- The notion of a *history* or *trace* of concurrent operations on a shared object
- Comfort reading timelines and message-sequence diagrams

### Builds toward
- Replication strategies (single-leader, multi-leader, leaderless) and *which* models each can offer
- Quorums and consistency tuning: how R + W > N approximates strong reads
- Conflict resolution and CRDTs: how eventual consistency is made *correct* rather than merely convergent
- Consensus (Phase 4): the coordination machinery required to implement linearizability
- Distributed transactions and isolation levels, the transactional cousins of consistency models
- The CAP and PACELC theorems, which frame *why* strong models cost availability and latency

The "builds toward" list is not a detour — consistency models are the vocabulary the rest of this project speaks. When a later file says "leaderless replication offers eventual consistency by default but can approach linearizability with quorum overlap," that sentence is meaningless unless you can already define *eventual* and *linearizable* precisely. This file installs those definitions. Almost every design decision in a replicated system — how many replicas to read, whether to wait for acknowledgments, whether to use a leader, whether to reach for a CRDT — is downstream of the single question "what consistency model do I actually need?" Answer that wrong and you will either pay for coordination you did not need or suffer anomalies you did not expect. Time spent making these models precise pays back across every subsequent topic.

---

## 1. What is it?

### 1.1 Definition and scope

A **consistency model** is a formal contract between a data store and the applications that use it, specifying *which values a read operation is permitted to return* given the history of writes that preceded it. It is not a description of *how* the store is implemented; it is a description of the *observable behaviors* the store guarantees never to violate. Two systems with completely different internals — one using a leader and a replication log, another using quorums over a leaderless ring — can offer the *same* consistency model, and conversely one system can offer different models for different operations. The model is the interface; the mechanism is the implementation.

It helps to situate consistency models against the neighboring concept they are most often confused with: **transaction isolation levels** (serializable, snapshot isolation, read committed, and so on). The two are genuinely different axes. Isolation is about how *multiple-object transactions* interleave — it prevents anomalies like dirty reads, non-repeatable reads, and write skew across several keys. Consistency (in the sense of this file) is about how *a single object's* replicated copies appear to a distributed set of observers — it governs staleness and ordering of reads and writes to one register. The strongest points of each axis (serializability for transactions, linearizability for single objects) combine into *strict serializability*, the gold standard that behaves like a single machine executing transactions one at a time in real-time order. Keeping the two axes separate in your head prevents a great deal of confusion when reading papers and documentation, because different communities overload the word "consistency" for both.

The reason consistency models exist at all is that replication forces an unavoidable trade. The instant you keep more than one copy of a datum for durability, availability, or latency, those copies can *diverge* — one has received a write the other has not yet seen. The store must decide what a reader is allowed to observe during that window of divergence. A store that hides all divergence (a reader never sees a stale value) is offering a strong model and must pay coordination costs to enforce it. A store that exposes divergence (a reader may see an old value) is offering a weak model and buys speed and resilience in exchange. The consistency model is precisely the specification of *how much* divergence is exposed, and the entire subject is the study of the resulting spectrum.

A crucial framing device is the **history** (also called a *trace* or *execution*): the record of all operations that occurred, each with an invocation time (when the client called it) and a response time (when the client got an answer), plus the value read or written. A consistency model is, formally, a *predicate on histories* — a rule that classifies each possible history as "legal" (allowed by the model) or "illegal" (a violation). To prove a system satisfies a model, you must show that *every* history it can produce is legal; to prove it violates a model, you exhibit *one* illegal history it can produce. This history-centric view is the single most powerful tool for reasoning about consistency, and much of §5 and §7b is devoted to reading histories and deciding their legality by hand.

Finally, it is worth stressing what consistency models are *not*. They are not statements about performance, though they have enormous performance implications. They are not statements about durability (whether data survives crashes) or availability (whether the system responds during failures), though they interact tightly with both — indeed the CAP theorem is precisely the statement that under a network partition you cannot have both linearizability and availability. And they are not a single knob you set once for a whole system; mature systems expose *per-operation* consistency, letting a critical write demand linearizability while a background analytics read tolerates eventual consistency. Understanding the models lets you make that per-operation choice deliberately rather than accepting whatever default a library happened to ship with.

One more clarification prevents a persistent confusion: consistency models describe *single logical objects*, even though those objects are physically replicated. When we say "a linearizable register," we mean one logical register whose many physical copies are coordinated to behave as one. Extending guarantees *across* multiple objects — "these two registers always update together atomically" — is the province of *transactions* and *isolation*, a separate axis (§4.3). Beginners often expect a "strongly consistent database" to give them multi-object atomicity for free; it does not. Single-object linearizability and multi-object serializability are different guarantees requiring different mechanisms, and conflating them is a reliable source of invariant-violating bugs, as pitfall §8.14 records.

The practical takeaway from all of §1.1 is a posture, not just a set of facts: treat every replicated store as a black box with a *contract*, read that contract precisely, and program against the contract rather than against the store's typical observed behavior. The contract is the consistency model; the typical behavior is a seductive lie that holds until the first partition or load spike. Engineers who program against the contract ship systems that survive the rare adversarial conditions; engineers who program against typical behavior ship systems that work in the demo and fail in the incident. Everything that follows in this file is in service of making you the first kind of engineer.

### 1.2 The single-copy illusion

The north star of consistency is the **single-copy illusion**: the fantasy that, despite there being many physical replicas, the system behaves *exactly* as if there were one single copy of the data sitting on one machine, and every operation touched that one copy atomically. If a store perfectly maintained this illusion, distributed programming would be no harder than single-threaded programming — you would never reason about replicas, staleness, or ordering at all. The reason we need a *hierarchy* of models rather than just one is that the single-copy illusion is expensive to maintain, and each weaker model corresponds to *giving up some part of the illusion* in exchange for lower cost.

Linearizability is the model that preserves the illusion *fully*: it guarantees the system is indistinguishable from a single copy, right down to real-time ordering. Sequential consistency preserves the illusion of a single copy processing operations in *some* order, but abandons the requirement that this order match wall-clock time. Causal consistency preserves only the illusion that cause precedes effect. Eventual consistency abandons the illusion during any active period, promising only that it is restored during quiescence. Reading the hierarchy as "how much of the single-copy illusion survives" gives a unifying thread through what can otherwise feel like a scattered list of definitions.

A subtle but important consequence: the single-copy illusion is about *observability*, not about physical reality. A linearizable system does not literally have one copy — it has many, coordinated so cleverly that no client can *ever design an experiment* that distinguishes the system from a single copy. This is why linearizability is sometimes called "atomic consistency" and why it is the model consensus algorithms like Raft and Paxos exist to provide: they coordinate the replicas tightly enough that the illusion holds even across crashes and network delays. The weaker models are, in this light, honest admissions that the illusion has holes, together with a precise specification of *where* the holes are.

### 1.3 Worked intuition — a bank balance across two data centers

Consider a bank balance stored with one replica in a US data center and one in an EU data center, and a client who deposits \$100 in the US and then, a moment later, checks the balance from the EU. What each consistency model permits is the cleanest possible illustration of the whole hierarchy, so it is worth walking slowly.

Under **linearizability**, once the deposit's acknowledgment reaches the client, *any* subsequent read from *anywhere* — including the EU replica — must reflect the \$100. The system behaves as if there is one balance and the deposit atomically updated it at a single instant; the EU read, happening in real time after that instant, cannot see the old value. Achieving this requires the US write to coordinate with the EU replica *before* acknowledging, which is why linearizability across data centers is slow: the deposit's latency includes a round trip across the ocean.

Under **sequential consistency**, all clients agree on *some* single order of operations, and each client's own operations appear in program order, but that global order need not respect real time. So it is legal for the EU read to return the *old* balance, as long as *every* observer agrees the read came "before" the deposit in the single global order — even though in wall-clock time the read happened after. This seems paradoxical until you realize sequential consistency only cares about a consistent *story*, not a *truthful* one. The anomaly it permits is exactly the one linearizability forbids: reads that are stale with respect to real time but consistent with respect to some agreed ordering.

Under **causal consistency**, the outcome depends on whether the read is *causally related* to the deposit. If the client who reads in the EU is the same client who just deposited (or has otherwise "seen" the deposit), then causality demands they observe it — you cannot see your own effect's absence. But if an *unrelated* observer in Asia reads, they may still see the old balance, because their read is concurrent with the deposit, not caused by it. Causal consistency draws the line precisely at cause and effect: related operations are ordered, unrelated ones may diverge.

Under **eventual consistency**, the EU read may return the old balance, and so may a read from the very same client who made the deposit, and so may a hundred subsequent reads — the *only* promise is that if all writes stop, then after some unspecified delay every replica will converge to \$100. Eventual consistency makes no promise about *when* convergence happens or about what you see in the meantime, which is why it is both the cheapest model and the most treacherous to program against. The bank example makes vivid why real banks do *not* use eventual consistency for balance-changing operations, even though they may use it for, say, the "recently viewed accounts" list.

The bank example also reveals the per-operation nature of the right answer. A single banking application contains operations at *every* point on the hierarchy: the balance-changing transfer needs linearizability (or strict serializability across accounts); the "your recent transactions" feed tolerates read-your-writes plus a little staleness; the "customers also viewed" recommendation is fine with unbounded eventual consistency. Applying one model to the whole application would be a mistake in either direction — linearizability everywhere would make the recommendation feed needlessly slow and fragile, while eventual consistency everywhere would corrupt the balance. The mature design assigns *each* operation the weakest model that keeps it correct, which is only possible for someone who can see, operation by operation, which anomalies would cause which harms.

### 1.4 Formal definition of linearizability

**Linearizability** (Herlihy & Wing, 1990) is the strongest single-object consistency model. Formally, a history *H* of operations is linearizable if there exists a *linearization* — a total order of the operations — such that two conditions hold. First, the total order is consistent with the *sequential specification* of the object: reads return the value of the most recent write in that order, so the sequence of operations is a legal one for a single copy. Second, the total order respects the *real-time* (happens-before) ordering of non-overlapping operations: if operation A completed (its response was received) before operation B was invoked, then A must appear before B in the linearization. Operations that *overlap* in time may be ordered either way.

The heart of the definition is the notion that each operation appears to take effect **atomically at a single instant** — its *linearization point* — somewhere between its invocation and its response. If you can find, for every operation, a single instant within its own time interval such that ordering the operations by those instants yields a legal single-copy execution, the history is linearizable. This "point in the interval" framing is the most useful mental tool for checking linearizability by hand: try to place a dot inside each operation's bar such that reading the dots left-to-right gives a sensible single-copy story. If no such placement exists, the history is not linearizable.

Two properties make linearizability especially valuable and worth memorizing. It is a **local** (composable) property: if every individual object in a system is linearizable, then the system as a whole is linearizable. This is a rare and precious guarantee — most consistency models are *not* composable, meaning you can combine two individually-correct objects and get an incorrect whole. Locality is why linearizability is the model of choice for building larger systems out of smaller linearizable pieces. Linearizability is also a **non-blocking** property in its formal sense: a pending operation never needs to wait for another pending operation to complete in order to be linearized, which means linearizability does not by itself force any particular blocking behavior (though implementations often block for other reasons).

### 1.5 Sequential consistency, formally

**Sequential consistency** (Lamport, 1979) requires that there exist a single total order of all operations such that (1) the order is consistent with the sequential specification of the object, and (2) the order respects each individual client's *program order* — the order in which that client issued its own operations. The crucial difference from linearizability is what condition (2) drops: sequential consistency does *not* require the total order to respect real time *across* clients. It only respects the order within each client's own thread of execution.

The practical effect is that sequential consistency permits *stale reads* as long as they are stale in a way that is consistent with *some* global ordering. A client may read a value that, in real time, has already been overwritten, provided every observer can agree on a single story in which that read logically preceded the overwrite. Because it abandons real-time ordering across clients, sequential consistency is *not composable* — combining two sequentially consistent objects can yield a system that is not sequentially consistent, a famous subtlety that trips up designers who assume the strong-sounding name implies strong compositional behavior.

A helpful way to remember the linearizability-vs-sequential distinction: **linearizability = sequential consistency + real-time ordering.** Both demand a single agreed total order respecting per-client program order; linearizability adds the extra constraint that this order cannot contradict wall-clock reality. That single added constraint is what makes linearizability composable and intuitive, and also what makes it strictly more expensive, because honoring real time requires coordination that spans clients rather than staying within a single client's thread.

### 1.6 Causal consistency, formally

**Causal consistency** guarantees that operations related by the *happens-before* (causal) relation are seen in the same order by all replicas, while operations that are *concurrent* (causally unrelated) may be seen in different orders by different replicas. The happens-before relation, written A → B, holds when A and B are on the same client and A precedes B, or when A is a write and B is a read that observed A, or transitively through chains of such relationships. Causal consistency is the strongest model that can be provided *without* cross-node coordination on the critical path, which is why it is the sweet spot for many geo-distributed systems: it rules out the anomalies that most confuse users (seeing an effect before its cause) while remaining available and low-latency.

The canonical anomaly causal consistency prevents is the "reply appears before the message" problem. Alice posts "I lost my job" and then, after seeing it appear, posts "never mind, I got a promotion." Bob, reading a different replica, must *never* see the second post without the first, because the second causally depends on the first. But if Alice and Carol post *concurrently* about unrelated topics, different readers may see their posts in different orders, and that is acceptable under causal consistency because there is no causal link to violate. Causal consistency is thus exactly strong enough to make communication coherent while remaining weak enough to stay fast.

Implementing causal consistency requires tracking causal dependencies, typically with *version vectors* or *dependency metadata* attached to each write, and delaying the visibility of a write at a replica until all its causal predecessors have arrived. This is more machinery than eventual consistency but far less than the global agreement linearizability demands — no consensus round, no leader, no cross-node blocking on the write path. The COPS system (Lloyd et al., 2011) is the landmark demonstration that causal consistency can be provided at scale, and its title, "Don't Settle for Eventual," captures the design philosophy: causal is the *most* you can get while staying available under partition.

### 1.7 Eventual consistency and convergence

**Eventual consistency** is the weakest widely-used model, and its formal content is deliberately minimal: *if no new writes are made to an object, then eventually all replicas will converge to the same value.* Every word matters. "If no new writes" makes the guarantee conditional on quiescence — a busy system may never actually reach the promised convergence. "Eventually" places no bound on *when* — convergence could take milliseconds or, under a long partition, hours. And "the same value" is a *liveness* property (something good eventually happens) rather than a *safety* property (nothing bad ever happens), which is why eventual consistency permits arbitrary staleness and reordering in the meantime.

A frequent and dangerous misreading is to hear "eventual" and think "soon." The model promises nothing about latency. Under normal operation, well-engineered eventually-consistent stores converge within milliseconds, which lulls developers into treating them as effectively strong — until a network partition, a GC pause, or a load spike stretches "eventually" into minutes and an anomaly that the model always permitted finally manifests in production. The professional stance is to design for the *worst* the model allows, not the *typical* behavior you observe in testing.

Eventual consistency is often refined into **strong eventual consistency** (SEC), which adds a critical safety guarantee: any two replicas that have received the *same set* of updates are in the *same state*, regardless of the *order* in which they received them. This order-independence is what CRDTs (file 04) provide, and it is a genuine strengthening: plain eventual consistency might converge to a *wrong* or *arbitrary* value (for example, whichever write happened to arrive last), whereas SEC converges to a *well-defined, deterministic* value computed by a merge function that is commutative, associative, and idempotent. When people say "eventual consistency done right," they almost always mean strong eventual consistency via CRDTs.

### 1.8 Session guarantees

Between the extremes of "global strong consistency" and "no guarantees at all" lies a pragmatic middle ground: **session guarantees**, which promise consistency *from the perspective of a single client session* even when the global system is only eventually consistent. Terry et al. (1994) identified four, and together they eliminate the most jarring anomalies a single user experiences while costing far less than global strong consistency because they only need to be enforced per session, not across all clients.

**Read-your-writes** (also called read-after-write) guarantees that after a client writes a value, all *its own* subsequent reads will see that value or a newer one — a client never sees its own write "disappear." This is the guarantee whose absence produces the infuriating experience of updating your profile photo, refreshing, and seeing the old photo again because your read landed on a replica that had not yet received your write. It is typically implemented by routing a client's reads to a replica known to have its writes, or by having the client carry the version of its last write and requiring reads to meet or exceed it.

**Monotonic reads** guarantees that if a client reads a value, any subsequent read by that client returns that value *or a newer one* — the client never sees time appear to "go backward." Without it, a client whose successive reads bounce between a fresh replica and a lagging one might see a comment appear, then vanish, then reappear. Monotonic reads is subtly different from read-your-writes: it constrains successive *reads* relative to each other, not reads relative to the client's own *writes*.

**Monotonic writes** guarantees that a client's writes are applied in the order the client issued them — write W1 is applied before write W2 at every replica if the client issued W1 before W2. Its absence can cause a client's earlier update to overwrite a later one on some replica, producing an incoherent final state. **Writes-follow-reads** (also called session causality) guarantees that if a client reads a value and then performs a write, that write is ordered *after* the write that produced the value it read — this is what preserves causality across the read-then-write boundary, ensuring, for example, that your reply to a comment is never ordered before the comment itself. Together, the four session guarantees approximate causal consistency *within a session*, which is why they are the standard toolkit for making eventually-consistent systems feel coherent to individual users.

### 1.9 Staleness and the cost of consistency

A concept that cuts across all the models is **staleness**: how far behind real time a read is allowed to be. Linearizability permits *zero* staleness — a read always reflects the latest completed write. Eventual consistency permits *unbounded* staleness — a read may reflect an arbitrarily old write. Between them lie *bounded staleness* models that quantify the limit: "a read is never more than 5 seconds or 100 versions behind the latest write." Bounded staleness (offered, for example, by Azure Cosmos DB as one of its five tunable levels) is attractive because it gives a concrete, monitorable staleness budget rather than the all-or-nothing choice between strong and eventual.

Staleness is the currency in which the cost of consistency is most naturally measured. Every reduction in permitted staleness must be paid for with coordination: to guarantee a read is no more than *k* versions behind, replicas must communicate frequently enough to keep within *k*; to guarantee zero staleness, they must coordinate on the critical path of every operation. This is the deep reason the consistency hierarchy is also a *cost* hierarchy. There is no free lunch — the single-copy illusion is purchased with latency, and the price scales with how completely you demand the illusion be maintained.

The CAP theorem is the sharpest statement of this cost. It says that when a network *partition* occurs (some nodes cannot reach others), a system must choose between *consistency* (in the sense of linearizability) and *availability* (every request gets a non-error response). You cannot have both during a partition, because a node isolated from its peers either refuses to answer (sacrificing availability to avoid returning a possibly-stale value) or answers from its local, possibly-diverged state (sacrificing consistency to stay available). PACELC extends this: *else* (when there is no partition), you still trade *latency* against *consistency*. So the choice of consistency model is, at bottom, a choice about how to spend your latency and availability budget — a theme every subsequent file returns to.

### 1.10 A precise consistency hierarchy

The models form a partial order of *strength*, where a stronger model permits a *subset* of the histories a weaker model permits — every linearizable history is sequentially consistent, every sequentially consistent history is causally consistent, and every causally consistent history is eventually consistent, but not vice versa. Strength therefore means "more restrictive," which is why stronger models are easier to *program against* (fewer surprising behaviors) but harder to *implement* (more coordination). Placing a real system on this hierarchy tells you at a glance both what you can rely on and what it costs.

The clean linear chain (linearizable ⊃ sequential ⊃ causal ⊃ eventual) is a simplification; the true picture is a partial order with side branches, because session guarantees and bounded-staleness models do not slot neatly onto a single line. Read-your-writes, for instance, is a guarantee about one session and is incomparable with global causal consistency — neither strictly implies the other. Real systems often provide a *combination*: eventual consistency globally, plus session guarantees per client, plus linearizability for a special class of operations. The hierarchy is best used not as a rigid ladder but as a map that helps you name and compare the guarantees a given system actually offers.

### 1.11 The role of the "sequential specification"

Every consistency model in this file is defined relative to a *sequential specification* — the description of how the object behaves when operations are applied one at a time on a single copy. For a register, the sequential specification is trivial: a read returns the value of the most recent write. For a counter, it is "read returns the number of increments so far." For a set, it is "read returns exactly the elements added and not removed." The sequential specification is the *ground truth* against which any distributed execution is judged: linearizability asks whether some real-time-respecting order of operations produces a run that the sequential specification would accept, and the weaker models ask the same question with fewer ordering constraints. This is why you cannot even *state* a consistency model without first fixing what the object is supposed to do in the simple single-copy case.

The practical importance of the sequential specification is that it determines what "correct" means for *your* data type, and it is easy to get wrong for anything more complex than a register. Consider a set with add and remove: is "add(x) then remove(x) then add(x)" supposed to leave x present or absent? The sequential specification must say, unambiguously, because the distributed models will faithfully reproduce whatever the specification demands — including its ambiguities. When we reach CRDTs in file 04, the entire challenge will be to design data types whose sequential specification can be honored *order-independently*, and the difficulty of doing that for sets (leading to G-sets, 2P-sets, and OR-sets) is precisely the difficulty of pinning down an unambiguous sequential specification that survives concurrent operations.

### 1.12 Safety versus liveness, precisely

Distributed-systems correctness is traditionally split into *safety* properties ("nothing bad ever happens") and *liveness* properties ("something good eventually happens"), and consistency models straddle this divide in an illuminating way. The ordering constraints of linearizability, sequential, and causal consistency are *safety* properties: they forbid specific bad histories (a stale non-overlapping read, an effect before its cause) and they can be *violated at a finite point in time* — the moment the bad read is returned. You can point at the exact operation that broke the guarantee. This is why these models can be *checked*: a checker looks for the finite illegal prefix.

Eventual consistency's convergence promise, by contrast, is a *liveness* property: it says convergence *eventually* happens, and a liveness property can never be violated at any *finite* point, because "eventually" always has more future. You cannot point at a moment and say "convergence failed here" — you can only observe that, so far, it has not happened yet. This asymmetry has deep consequences: safety properties are testable by watching for a bad event; liveness properties are, strictly, only refutable in the limit, which is why testing eventual consistency in practice means checking convergence *after quiescence within a timeout* — a pragmatic stand-in for the untestable "eventually." Grasping the safety/liveness split explains why strong models feel "checkable" and weak ones feel "hopeful," and it recurs throughout the project (Raft's safety vs. liveness, failure detectors, and so on).

### 1.13 Where consistency meets the CAP and PACELC theorems

The consistency hierarchy does not float free of physics; it is anchored to two impossibility-flavored results that this section names precisely so later files can lean on them. The **CAP theorem** (Brewer's conjecture, proved by Gilbert and Lynch in 2002) states that a distributed data store cannot simultaneously provide **C**onsistency (specifically linearizability), **A**vailability (every request to a non-failed node returns a non-error response), and tolerance of network **P**artitions. Since partitions are not optional in a real network — cables get cut, switches fail, packets are lost — the theorem forces a choice *during a partition* between C and A. A **CP** system sacrifices availability: an isolated node refuses to answer rather than risk returning stale data. An **AP** system sacrifices consistency: an isolated node answers from its local, possibly-diverged state.

CAP is often misunderstood as "pick two of three, always," but its real content is narrower and sharper: the trade only forces itself *during a partition*. When the network is healthy, a system can be both consistent and available. This is exactly the gap that **PACELC** (Abadi, 2012) fills: it says that if there is a **P**artition, you trade **A**vailability against **C**onsistency (the CAP part); **E**lse (no partition), you *still* trade **L**atency against **C**onsistency. The "else" clause is the more frequently relevant one in practice, because partitions are rare but latency is paid on every single operation. A system's PACELC classification — for example "PA/EL" (available under partition, low-latency otherwise, both at the cost of consistency, like Dynamo) or "PC/EC" (consistent always, at the cost of availability and latency, like a Paxos store) — captures its entire consistency philosophy in four letters. Every consistency-model choice in the rest of this project is, at bottom, a position on the PACELC map.

### 1.14 Real time versus logical time in consistency definitions

A subtle point that trips up many learners is *which notion of time* each model refers to. Linearizability's "real-time ordering" means *wall-clock* real time as observed by an outside oracle: if operation A's response was received before operation B was invoked, in actual physical time, then A must precede B. This is why linearizability is so intuitive (it matches the way we experience time) and so expensive (honoring physical time across nodes requires either coordination or exotic bounded-uncertainty clocks like Spanner's TrueTime). The other models — sequential, causal — do *not* refer to physical time at all; they refer only to *logical* orderings (program order, happens-before), which can be tracked with counters and vectors rather than clocks.

This distinction has a profound practical implication: because sequential and causal consistency never mention physical time, they can be implemented *without* synchronized clocks and *without* cross-node coordination on the critical path — you just track logical dependencies. Linearizability, by requiring physical-time ordering, cannot escape either synchronized time or coordination. This is the deep reason linearizability sits alone at the top of the cost hierarchy while causal consistency is achievable cheaply: physical time is a global, uncontrollable resource, whereas logical time is a local, cheap bookkeeping construct. Whenever you see a model defined with "real time," expect it to be expensive; whenever it is defined with "happens-before," expect it to be affordable.

### 1.15 The two-channel habit — specification and mechanism together

A recurring practice worth naming explicitly is holding two views of every consistency question simultaneously: the *specification* view (what histories are legal) and the *mechanism* view (what machinery enforces or approximates them). The specification view is what §1 and §5's checkers develop — a model is a predicate on histories, and correctness is "all histories are legal." The mechanism view is what files 02–04 develop — leaders, quorums, version vectors, and CRDTs are the concrete devices that produce only-legal histories. Neither view alone is sufficient: the specification tells you *what* you want but not *how* to get it; the mechanism tells you *how* but not *whether* it is enough.

Cultivating this two-channel habit is the difference between someone who can *use* a distributed store and someone who can *design* one. When you read "leaderless replication with R + W > N," you should simultaneously think "mechanism: overlapping quorums" and "specification: approximates linearizability but admits these anomalies." When you read "CRDT," you should think "mechanism: commutative merge over a lattice" and "specification: strong eventual consistency." Every subsequent file in this phase is, in effect, an exercise in connecting a mechanism to the specification it delivers, and the engineers who debug fastest and design best are those for whom "the quorum overlaps" and "the read sees the latest write" are the same thought.

---

## 2. Why does it matter?

If §1 answered "what is it," this section answers "why should any engineer care about a taxonomy of contracts." The short answer: the consistency model determines which bugs are *possible* in your application, and those bugs are precisely the ones that are hardest to reproduce, hardest to test for, and most damaging when they reach production. The subsections below make this concrete across correctness, cost, user experience, and system design.

### 2.1 It defines which application bugs are possible

Every anomaly a consistency model permits is a latent bug in your application if your code assumes the anomaly cannot happen. If you write `balance = read(); write(balance + 100)` against an eventually-consistent store, you have written a lost-update bug — not because your code is obviously wrong, but because the store's contract permits the read to be stale. The consistency model is the exhaustive list of "surprises" the store may spring on you, and reading it is how you find these bugs *before* they find your users. Programmers who do not know their store's model are debugging blind, unable to distinguish "impossible" from "rare."

The framing "the model defines which bugs are possible" is worth taking literally, because it inverts the usual relationship between code and correctness. In single-threaded programming, a bug is something *your code* does wrong. In a replicated system, a whole class of bugs is something the *store is permitted to do* to correct-looking code — and the consistency model is the precise catalog of those permitted behaviors. This means the model is not documentation you read for interest; it is the *threat model* your code must be robust against. An engineer who internalizes this stops asking "is my code correct?" in isolation and starts asking "is my code correct *given the histories this model permits?*" — a discipline that catches lost updates, stale reads, and causal violations at design time rather than in an incident postmortem.

### 2.2 It is the primary knob on the cost/correctness trade

Because stronger models cost more coordination, the consistency model is the single largest lever you have on the latency, throughput, and availability of a replicated system. Choosing linearizability where causal consistency would suffice can multiply your write latency by the cross-region round-trip time and make your system unavailable during partitions that a weaker model would have survived. Conversely, choosing eventual consistency where you needed read-your-writes produces a system that is fast and available but subtly wrong. Getting this choice right — ideally per operation — is one of the highest-leverage design decisions in the entire system.

The leverage is disproportionate because the consistency model sits *upstream* of almost every other performance decision. You can add caches, tune indexes, and provision faster hardware, but if your model demands a cross-ocean consensus round on every write, no amount of downstream optimization escapes that floor — the round trip is baked into the model. This is why experienced architects treat the consistency-model choice as a *first-order* decision, made early and revisited rarely, rather than a detail to settle later. It also explains why "just make it strongly consistent" is such a costly reflex: it silently commits the entire system to the most expensive point on the seesaw of §6.6, often for data that never needed it.

### 2.3 It shapes the user experience directly

Many consistency anomalies are *invisible in the aggregate but jarring to the individual*. A user who posts a comment and does not see it (read-your-writes violation), or sees a message appear then vanish (monotonic-reads violation), or sees a reply before the message it answers (causal violation) experiences the system as *broken*, even if every replica is functioning correctly per its weak contract. Session guarantees exist precisely because user-facing systems can tolerate global staleness but *cannot* tolerate a single user seeing their own reality flicker. Understanding the models lets you deliver the specific guarantees users notice while skipping the expensive ones they never will.

There is a deep asymmetry here that shapes practical design: users are highly sensitive to *inconsistencies within their own experience* and almost completely insensitive to *global staleness they cannot observe*. A user does not care that a replica in another continent is three seconds behind; they care intensely that *their own* just-posted photo appears when they refresh. Session guarantees exploit this asymmetry brilliantly, spending coordination effort only where a single user could notice — routing that user's reads to a fresh-enough replica — and spending nothing on the global staleness no one perceives. This is the single most cost-effective consistency technique available, and it is available *only* to engineers who understand the models well enough to know which anomalies are user-visible and which are not.

### 2.4 It is the shared vocabulary of distributed systems

Consistency models are the lingua franca in which distributed-systems papers, documentation, and design discussions are written. When a database's docs say "linearizable reads via a leader lease" or "causal+ consistency," those phrases carry precise, load-bearing meaning. Without fluency you cannot evaluate whether a system meets your needs, cannot compare two systems fairly, and cannot read the research that would tell you whether a design is sound. This vocabulary is prerequisite to every subsequent topic in this project — replication, quorums, and CRDTs are all discussed in terms of the models they can and cannot provide.

The vocabulary is also *precise* in a way that ordinary technical English is not, which is both its power and a trap for the careless reader. "Strong consistency" in a vendor's marketing copy might mean linearizability, or majority-quorum reads, or snapshot isolation — three genuinely different guarantees permitting three different sets of anomalies. Only someone fluent in the models can decode the marketing into the actual guarantee, ask the clarifying question ("linearizable, or just quorum-majority?"), and avoid building on a promise weaker than they assumed. Fluency here is not academic polish; it is the practical skill of reading a datasheet and knowing what you are actually being sold.

### 2.5 It determines what you must test for

Testing a distributed system is largely testing that it does *not* exhibit histories its claimed model forbids. Tools like Jepsen work by generating concurrent histories under fault injection and then *checking* whether the observed history is legal for the claimed model — a linearizability checker, a causal-consistency checker, and so on. You cannot write or run such tests without a precise model to check against. The model is thus not merely a design-time concern but the very specification your test suite verifies, which is why "what consistency model does this satisfy, and under which faults?" is the question that reveals whether a system is trustworthy.

The distinction between safety and liveness from §1.12 sharpens what you can even test. Safety violations (a stale non-overlapping read, an effect before its cause) appear at a *finite point* in a history, so a checker can catch them by scanning for the illegal prefix. Liveness properties (eventual convergence) cannot be violated at any finite point, so they can only be tested pragmatically — "did the replicas converge within the timeout after writes stopped?" This is why a serious consistency test suite has two distinct shapes: bounded checkers that hunt for safety violations in recorded histories, and convergence probes that assert liveness within a deadline. Knowing which shape a given guarantee needs is itself a payoff of understanding the models.

### 2.6 It governs composition and layering

Because some models are composable (linearizability) and others are not (sequential, causal in general), the model determines whether you can safely build larger abstractions out of smaller ones. If you assemble a workflow from several sequentially-consistent services and assume the whole is sequentially consistent, you are wrong, and the resulting bug will be maddening. Knowing which models compose tells you where you can reason *locally* about each component and where you must reason *globally* about their interaction — a distinction that becomes critical as systems grow into meshes of dozens of services.

Composability is the property that makes *modular* reasoning possible, and its absence is why some distributed architectures resist decomposition. When you build on linearizable components, you can verify each in isolation and combine them with confidence — the correctness of the parts implies the correctness of the whole. When you build on non-composable models, every new integration potentially invalidates guarantees you thought you had, forcing whole-system reasoning that grows combinatorially with the number of components. This is a strong practical argument, at the architecture level, for using linearizable building blocks (like a consensus-backed coordination service) at the points where composition matters most, even while using weaker, cheaper models within individual components.

### 2.7 It frames the CAP and PACELC decisions

The choice between an available (AP) and a consistent (CP) system, and the latency-versus-consistency trade in the absence of partitions, are both stated in the language of consistency models. "CP" means "linearizable, sacrificing availability under partition"; "AP" means "available, offering only eventual or causal consistency under partition." You cannot make an informed CAP decision — arguably *the* foundational architecture decision for a replicated store — without knowing what each model commits you to. The models are the terms in which the fundamental impossibility results of the field are phrased.

The PACELC refinement makes this even more decision-relevant, because it foregrounds the *else* clause — the latency-versus-consistency trade that applies on every operation, partition or not. Since partitions are rare and latency is constant, the "EL versus EC" half of a system's PACELC classification often affects users more than the "PA versus PC" half. An engineer who thinks only in CAP terms ("we'll be available during partitions") may overlook that their consistency choice also imposes a latency tax on *every normal operation*. Framing the decision in PACELC terms — "we are PA/EL: available under partition and low-latency otherwise, both by accepting eventual consistency" — captures the full cost and makes the trade explicit for the 99.9% of the time when there is no partition at all.

### 2.8 It future-proofs your reasoning

Storage technologies come and go, but the consistency models are stable, decades-old abstractions that outlive any particular database. An engineer who understands the models can pick up an unfamiliar store, read its consistency documentation, and immediately know what to rely on and what to guard against — because the store's behavior is described in the same vocabulary regardless of its implementation. This transferable, durable understanding is why the models are taught first: they are the part of distributed-systems knowledge least likely to be obsoleted by the next fashionable database.

### 2.9 It enables principled cost optimization

Once you can name your consistency requirements precisely, you can *shave* cost without risking correctness — a capability unavailable to those who treat the store as a black box. Concretely, an engineer who knows that a particular read only needs monotonic-reads (not linearizability) can serve it from a nearby follower instead of paying a cross-region round trip to the leader, cutting both latency and load with zero correctness impact. Someone who does not understand the models either over-pays (routes everything to the leader "to be safe") or under-pays (serves everything from the nearest replica and ships anomalies). The models are the map that shows *exactly* where you can safely cut corners.

This principled optimization compounds across a system's lifetime. Each operation correctly downgraded from strong to weak consistency removes coordination from the critical path, and in a high-throughput system those savings dominate the infrastructure bill. Conversely, each operation correctly *upgraded* to strong consistency prevents an anomaly that would have cost an incident. The net effect of consistency literacy is a system that spends its coordination budget exactly where it buys correctness and nowhere else — the definition of an efficient distributed system, and one reachable only through fluency in the models.

---

## 3. What happens without it?

The value of consistency models is starkest when you imagine engineers working *without* the concept — treating a replicated store as if it were a single machine, with no vocabulary for the ways copies can diverge. This section catalogs the concrete failures that follow, most of which manifest as *silent correctness bugs* rather than crashes, which is exactly what makes them so dangerous.

### 3.1 Lost updates

Without a model to warn you that reads can be stale, the read-modify-write pattern silently loses data. Two clients each read a counter as 10, each increment to 11, each write 11 — and the counter ends at 11 instead of 12. One increment vanished. This is not a race in the threading sense; it is a *consistency* failure, permitted by any model weaker than linearizable single-object updates (and by any transaction isolation weaker than serializable for multi-object cases). Engineers unaware of the model attribute the missing increment to a mysterious "glitch" and never fix the root cause.

The cure requires *naming* the failure as a consistency problem, which is exactly what a lack of models prevents. Once you recognize a lost update, the standard remedies are obvious: use an atomic compare-and-swap so the write is rejected if the value changed since you read it; use a linearizable increment operation the store provides natively; or, in the eventual-consistency world, model the counter as a CRDT (file 04) so concurrent increments *merge* instead of clobbering. All three fixes are available to someone who understands the model and invisible to someone who does not. The lost update is the canonical entry point to the whole subject precisely because it is so simple, so common, and so completely explained by the consistency model of the store.

### 3.2 The vanishing write (read-your-writes violation)

A user updates their settings, the write lands on replica A, the user's next read is served by lagging replica B, and the settings appear unchanged. The user, reasonably concluding the save failed, saves again — sometimes creating duplicates, sometimes clobbering a concurrent change. Without the concept of read-your-writes, the engineer cannot even *name* this failure, let alone fix it by routing the user's reads to a replica guaranteed to have their writes. The bug is reported as "settings don't save sometimes," survives every attempt to reproduce it on a single-node dev environment, and lingers for months.

The reason this bug is so pernicious is that it is *invisible in development*. A single-node dev environment has no replication lag, so read-your-writes holds trivially and the bug never appears; it manifests only in production, where multiple replicas and real network delay exist. This development-versus-production gap is characteristic of the entire class of consistency bugs: they are *emergent properties of replication* that simply cannot occur on one machine. An engineer without the models has no framework for anticipating bugs that are structurally impossible to reproduce in their test environment, which is precisely why consistency literacy — reasoning about what the *distributed* system permits — is not optional for anyone building on a replicated store.

### 3.3 Time going backward (monotonic-reads violation)

A user refreshes a feed and sees ten items; refreshes again and sees eight, because the second read hit a laggier replica; refreshes a third time and sees ten again. To the user, reality is flickering. Without monotonic reads as a named guarantee, this is diagnosed as a caching bug or a UI glitch and patched with client-side hacks that mask the symptom while the underlying replica divergence continues to cause other, subtler problems. The model gives the engineer the language to recognize the class of bug and the standard fix.

The client-side hack that usually results — caching the "best" value the client has seen and refusing to display anything older — is itself a *reimplementation of monotonic reads*, done badly and in the wrong layer. Engineers who do not know the guarantee has a name and a standard server-side solution end up reinventing it ad hoc, per feature, with subtle bugs, instead of once, correctly, at the storage layer (by pinning the session to a replica or tracking a last-seen version). This pattern — accidentally reinventing a named guarantee, poorly — recurs throughout distributed systems and is one of the clearest signs that a team lacks the shared vocabulary the models provide.

### 3.4 Effects before causes (causal violation)

In a comment thread, a reply appears before the comment it answers; in a chat, "yes!" appears before the question it responds to; in a workflow, a step's output shows up before the step that produced it. These causal violations make a system feel *incoherent* in a way users find deeply unsettling, and they arise whenever an eventually-consistent store is used for causally-linked data without causal tracking. An engineer without the concept of causal consistency has no framework for understanding why the anomaly happens or how version vectors and dependency tracking would prevent it.

What makes causal violations especially damaging is that they erode user *trust* in a way pure staleness does not. A user who sees slightly old data assumes the system is a moment behind; a user who sees an effect before its cause concludes the system is *broken* or, worse, that they misremember what happened. This is why causal consistency is often described as the *minimum* model for user-facing systems that involve any interaction between users — the anomalies below it (effects before causes) are the ones that make people distrust the product. An engineer who cannot name causal consistency will chase these reports as random glitches indefinitely, because without the concept they cannot see that a single mechanism (dependency tracking) eliminates the entire class at once.

### 3.5 Untestable systems

Perhaps the deepest cost of lacking consistency models is that the system becomes *untestable* in any principled way. If you cannot state which histories are legal, you cannot write a checker to verify that only legal histories occur. Testing degenerates into "run it and see if anything looks wrong," which catches only the crudest failures and misses the rare, load-dependent anomalies that cause the worst production incidents. The precise model is the *specification* against which correctness is defined; without it, "correct" is undefined and testing is theater.

This is not a hypothetical concern; it is the operating principle of the most respected consistency-testing tool in the field. Jepsen generates concurrent operations against a real database under injected partitions, crashes, and clock skew, records the resulting history, and then feeds it to a *model-specific checker* (a linearizability checker, a causal checker) that mechanically decides whether the history is legal for the claimed model. The entire methodology is impossible without a precise model, and it has repeatedly found that databases claiming "strong consistency" in fact produce illegal histories under fault injection. The lesson generalizes: a system whose consistency model you cannot state is a system whose correctness you cannot verify, and in distributed systems — where the anomalies are rare, concurrency-dependent, and catastrophic — unverifiable correctness is indistinguishable from no correctness at all.

### 3.6 Catastrophic over-engineering

The mirror image of silent bugs is silent waste. An engineer who does not understand the models, but has been burned by an anomaly, may respond by demanding linearizability *everywhere* — wrapping every operation in a consensus round, cross-region synchronous replication, and global locks. The result is a system that is correct but crawls, whose write latency is dominated by cross-ocean round trips and which becomes unavailable during any partition. The models let you apply strong consistency *surgically*, only where needed, instead of paying its full cost across operations that would have been fine with a session guarantee.

This over-engineering failure is arguably *more* common than the under-engineering one, because it is a natural overreaction to a painful incident. After a lost-update bug reaches production, the instinct is to make *everything* strongly consistent so it can never happen again — a cure that is often worse than the disease, converting a rare correctness bug into a permanent latency-and-availability tax. The disciplined alternative, available only to those who understand the models, is to identify the *specific* operation that needed strong consistency (the counter increment) and strengthen *only* it — with a compare-and-swap or a native atomic operation — while leaving the rest of the system fast and available. Surgical strengthening requires knowing exactly which anomaly you are preventing and exactly which operation is vulnerable, which is precisely the knowledge the models provide.

### 3.7 Inability to reason about failures

During a network partition, a system's behavior depends entirely on its consistency model — a CP system refuses writes on the minority side, an AP system accepts them and reconciles later. An engineer without the models cannot predict, explain, or design this behavior. When a partition occurs in production, they cannot answer basic questions like "did we lose writes?" or "can these two replicas' divergent states be safely merged?" The models are the framework that makes partition behavior *predictable* rather than a source of panic.

The GitHub incident (case study 5) is the cautionary tale here made concrete: a 43-second partition, automated failover, and divergent state that took a day to reconcile. The engineers involved were skilled, but reconciling divergent replicas *after the fact* is fundamentally hard, and the difficulty is a direct function of the consistency model the system committed to *before* the partition. A CP system would have refused the minority writes and had nothing to reconcile; an AP system with CRDTs would have merged automatically; the actual system, with ad-hoc semi-synchronous replication and no principled merge, fell into the worst case. Knowing the models in advance lets you *choose* your partition behavior deliberately, so that when the inevitable partition comes, the recovery path is one you designed rather than one you improvise at 3 a.m.

### 3.8 Miscommunication and mis-integration

Finally, without a shared vocabulary, teams integrating services talk past each other. Team A assumes the shared store is strongly consistent; Team B built it to be eventually consistent; nobody stated the model explicitly, and the mismatch surfaces as a production incident when Team A's code reads stale data written by Team B's service. The consistency model is the *contract* at the integration boundary, and its absence turns every cross-team dependency into a landmine of unstated assumptions.

The composition problem compounds this at scale. Because most models are not composable (§1.4), even if every team correctly documents its own service's model, a workflow spanning several services may satisfy *none* of them — a chain of causally-consistent services can produce a globally acausal result. Only a team that understands composability knows to ask "what does the *combination* guarantee?" rather than assuming the whole inherits the parts' properties. In large organizations with hundreds of interacting services, this is not a theoretical nicety; it is the difference between a system whose end-to-end guarantees are reasoned about and one whose emergent behavior surprises everyone during the next incident.

### 3.9 Correctness that cannot be argued

A final, subtle cost of lacking consistency models is the inability to *argue* that a system is correct — to construct the reasoning, for a review or a design doc, that a given invariant always holds. Correctness arguments in distributed systems are chains of the form "the store guarantees model M; model M forbids anomaly A; our invariant depends only on the absence of A; therefore the invariant holds." Every link in that chain requires a named model. Without one, the strongest statement anyone can make is "it seems to work," which is not an argument at all and cannot be reviewed, challenged, or trusted.

This matters because distributed-systems correctness is largely *established by argument*, not by exhaustive testing — the state space is too large to test completely, and the dangerous behaviors are too rare to reliably trigger. The consistency model is the load-bearing premise of these arguments, the thing that lets a reviewer check "given this model, does the invariant follow?" A team that cannot state its models cannot write reviewable correctness arguments, cannot catch design flaws before implementation, and is reduced to discovering violations in production. The models are thus not merely descriptive; they are the *inference rules* of distributed-systems reasoning, and without them rigorous argument is impossible.

---

## 4. Side-by-side comparison

The tables in this section compress the distinctions developed above into scannable form. Read them not as trivia but as decision aids: given a concrete requirement (a user must see their own writes; a reply must never precede its comment; convergence is enough), the tables narrow the model you should demand and the cost you should expect to pay.

### 4.1 The four core models

| Property | Linearizable | Sequential | Causal | Eventual |
|---|---|---|---|---|
| Single-copy illusion | Full, incl. real time | Single order, no real time | Cause-before-effect only | Only during quiescence |
| Real-time ordering | Yes | No | No | No |
| Per-client program order | Yes | Yes | Yes | Not guaranteed |
| Concurrent ops ordered consistently | Yes | Yes | No (may differ) | No |
| Stale reads possible | No | Yes | Yes | Yes (unbounded) |
| Requires cross-node coordination on write path | Yes (consensus) | Yes | No | No |
| Available under partition (CAP) | No (CP) | No | Yes (AP) | Yes (AP) |
| Composable (local property) | Yes | No | No | No |

The two rows that drive most decisions are "available under partition" and "requires coordination on the write path." Together they explain the entire cost structure: linearizability's coordination requirement is exactly what makes it unavailable under partition and high-latency always, while causal and eventual consistency's freedom from write-path coordination is exactly what buys their availability and speed. If your requirement tolerates the anomalies in the middle rows, you get the benefits in the bottom rows for free — and if it does not, you must pay.

### 4.2 Session guarantees compared

| Guarantee | Constrains | Prevents | Typical implementation |
|---|---|---|---|
| Read-your-writes | Reads vs. own prior writes | Own write "disappearing" | Route reads to replica with your writes; carry write version |
| Monotonic reads | Successive reads to each other | Time going backward | Pin session to a replica; track last-seen version |
| Monotonic writes | Successive writes to each other | Later write clobbered by earlier | Order writes by session sequence number |
| Writes-follow-reads | Write vs. the read that preceded it | Reply ordered before comment | Attach read's dependency to subsequent write |

Session guarantees are best understood as the four ways a *single user's* experience can flicker, each with a targeted fix. Notice that read-your-writes and monotonic reads both push a client toward a *sufficiently fresh replica*, while monotonic writes and writes-follow-reads both push toward *ordering a client's operations correctly*. Providing all four approximates causal consistency for that one session, which is why they are the pragmatic default for user-facing eventually-consistent systems: they deliver the coherence users notice without the global cost users would never see.

### 4.3 Consistency versus isolation

| Axis | Concerns | Weakest→Strongest | Combined strongest |
|---|---|---|---|
| Consistency (single object, replicated) | Staleness, ordering across replicas | Eventual → Causal → Sequential → Linearizable | — |
| Isolation (multi-object transactions) | Dirty/non-repeatable reads, write skew | Read Uncommitted → Read Committed → Snapshot → Serializable | — |
| Both together | Everything | — | Strict serializability |

This table exists to prevent the single most common confusion in the area: treating "consistency" and "isolation" as synonyms. They are orthogonal axes. A system can be serializable but not linearizable (transactions are isolated but a whole transaction may run against a stale snapshot), or linearizable but not serializable (single-object operations are real-time-ordered but there are no multi-object transactions at all). Strict serializability is the combination of the strongest point on each axis, and it is what a single-threaded machine running transactions one at a time trivially provides — which is exactly why it feels so natural and is so expensive to reproduce in a distributed setting.

### 4.4 Cost and availability profile

| Model | Write latency | Read latency | Availability under partition | Programming difficulty |
|---|---|---|---|---|
| Linearizable | High (consensus/leader coordination) | Higher (must confirm freshness) | Low (CP) | Lowest (behaves like one machine) |
| Sequential | High | Moderate | Low | Low |
| Causal | Low (no coordination on write) | Low | High (AP) | Moderate (must handle concurrent divergence) |
| Eventual | Lowest | Lowest | Highest (AP) | Highest (must handle all anomalies) |

The inverse relationship between the last two columns is the crux of the whole subject: the models that are *easiest to program against* are the *hardest to provide* (highest latency, lowest availability), and vice versa. There is no model that is both cheap and easy — you pay either in coordination cost (strong models) or in application complexity to handle anomalies (weak models). Recognizing this inversion is what separates engineers who choose a model deliberately from those who accept a default and are surprised by the bill.

It is worth reading the "write latency" and "read latency" columns as *floors*, not typical values. A linearizable write's latency floor is set by the coordination it requires — a consensus round or a cross-region leader confirmation — and no caching or tuning can go below that floor, because the coordination is intrinsic to the guarantee. A causal or eventual write's floor is essentially local-disk latency, because the write returns before any cross-node communication completes. This "floor" framing explains why the model choice dominates performance: it does not merely shift the average, it sets the hard lower bound that all other optimizations must respect. When a stakeholder asks "can we make writes faster?", the honest first answer is often "not below the floor our consistency model imposes — so do we actually need that model?"

### 4.5 Real systems and their default models

| System | Default model | Notes |
|---|---|---|
| Single-node PostgreSQL | Strict serializability (effectively) | One copy, so consistency is trivial |
| ZooKeeper | Linearizable writes, sequential reads by default | Reads can be made linearizable with `sync` |
| etcd (Raft) | Linearizable | Serializable (stale) reads available for speed |
| Cassandra | Tunable (eventual → quorum) | Per-query consistency level |
| DynamoDB | Eventual (default) or strong (opt-in) | Strong reads cost more, hit the leader |
| Riak | Eventual, with CRDTs available | AP by design (Dynamo lineage) |
| Azure Cosmos DB | Five levels incl. bounded staleness | Explicitly exposes the spectrum |
| MongoDB | Tunable via read/write concerns | `majority` approximates linearizability |

The most instructive column is "Notes," which reveals that modern systems increasingly refuse to pick *one* model and instead expose the *spectrum* as a per-operation knob. Cassandra's consistency levels, DynamoDB's opt-in strong reads, and Cosmos DB's five named levels all reflect the same insight this file argues for: the right consistency model is a *per-operation* decision, and a good system lets you make it. Reading these defaults also warns you about traps — DynamoDB and Cassandra defaulting to *eventual* means the naive path gives you the weakest model, and you must *opt in* to strength where you need it.

### 4.6 Mapping models to PACELC classifications

| System | PACELC | Reading |
|---|---|---|
| Dynamo / Cassandra (default) | PA/EL | Available under partition, low-latency otherwise; both by accepting eventual consistency |
| Spanner | PC/EC | Consistent under partition and otherwise; pays availability and latency for it |
| etcd / ZooKeeper | PC/EC | Consensus-backed; consistent always, at coordination cost |
| MongoDB (majority) | PC/EC | Strong via majority; can be tuned toward PA/EL with weaker concerns |
| Riak | PA/EL | AP by design; CRDTs make the eventual consistency correct |
| Cosmos DB (bounded staleness) | PC/EL (tunable) | Consistency knob spans the whole range |

The PACELC table is the most decision-oriented in this file because it collapses each system's *entire* consistency philosophy into two letters and forces you to confront the *else* clause — the latency-versus-consistency trade paid on every normal operation. Notice that the "EL versus EC" half often matters more than the "PA versus PC" half: partitions are rare, but the latency tax of an EC choice is paid on every single request. When comparing systems, translate each into its PACELC class first; two systems that look similar on a feature list can sit at opposite ends of this table, and that difference — not the feature list — is what will dominate your users' experience and your on-call life.

---

## 5. How it works — step by step

This section walks through the machinery behind each model with runnable code and, crucially, with *histories* you can check by hand. The theme is that a consistency model is a predicate on histories, so the most illuminating way to "see it work" is to look at concrete traces and decide whether each is legal. We build from history representation, through checkers for each model, up to the session-guarantee mechanisms.

A meta-point before diving in: notice how the code separates cleanly into *checkers* (which decide whether a given history is legal for a model) and *mechanisms* (which produce only-legal histories). The checkers make the specifications concrete and executable; the mechanisms — version vectors, session tokens, leader leases — are the devices real systems use to stay within the specification. Reading the two kinds of code side by side is the practical form of the two-channel habit from §1.15: for every specification you can check, ask "what mechanism enforces it?", and for every mechanism you can build, ask "what specification does it deliver?"

### 5.1 Representing a history

Before we can check any model we need a data structure for a history: a list of operations, each with a client, an operation type (read or write), a value, and an invocation and response time. Everything downstream — the linearizability check, the causal check — consumes this structure. Notice that the *interval* [invocation, response] is what allows overlapping operations, and overlap is exactly where the models differ in what they permit.

```go
package consistency

// Op is a single operation in a history.
type Op struct {
	Client   string
	Kind     string // "write" or "read"
	Value    int    // value written or value read
	Invoke   int64  // logical invocation time
	Response int64  // logical response time
}

// History is an ordered record of operations across all clients.
type History []Op

// overlaps reports whether two operations' time intervals intersect.
func overlaps(a, b Op) bool {
	return a.Invoke <= b.Response && b.Invoke <= a.Response
}

// precedes reports whether a completed strictly before b was invoked
// (real-time / happens-before order for non-overlapping operations).
func precedes(a, b Op) bool {
	return a.Response < b.Invoke
}
```

The `precedes` helper encodes the real-time ordering that linearizability must respect: A precedes B only if A's response arrived strictly before B's invocation, meaning they did not overlap and A came first. The `overlaps` helper identifies the pairs that a linearization is *free* to order either way. These two predicates are the atoms from which every check in this section is built, and getting them right is the whole game — most linearizability bugs in checkers come from mishandling the boundary between "overlapping" and "non-overlapping."

Note that the interval `[Invoke, Response]` is the *only* place real time enters the entire framework. Everything a consistency model can say about a history is expressed in terms of these intervals and the values read and written; the model is a rule over exactly this data. This is why recording an accurate history — capturing invocation and response times precisely, not just the operation order — is the foundation of any consistency test. A history that records only the order operations *appear* to happen, without the real-time intervals, cannot distinguish linearizability from sequential consistency, because that distinction lives entirely in the overlap structure of the intervals. Capturing the intervals faithfully is thus the first requirement of trustworthy consistency testing.

### 5.2 Checking linearizability by brute force

The definition of linearizability is existential — "there exists a total order such that…" — so the most direct (if exponential) check is to try every ordering consistent with real time and see if any yields a legal single-copy execution. For small histories this brute-force approach is both correct and clarifying, because it mirrors the definition exactly. Real checkers (like Knossos, used by Jepsen) use far cleverer algorithms, but the brute-force version makes the *meaning* unmistakable.

```go
package consistency

// isLinearizable checks whether some real-time-respecting permutation of
// ops forms a legal single-register execution. Exponential; for teaching.
func isLinearizable(h History) bool {
	return search(h, nil, 0)
}

// search tries to extend a partial linearization `order` with a remaining op.
func search(remaining History, order []Op, reg int) bool {
	if len(remaining) == 0 {
		return true // all ops placed in a legal order
	}
	for i, op := range remaining {
		// Real-time constraint: op cannot be linearized before any op that
		// strictly precedes it in real time and is still remaining.
		if hasEarlierRemaining(remaining, op) {
			continue
		}
		newReg := reg
		if op.Kind == "write" {
			newReg = op.Value
		} else if op.Value != reg { // read must match current register
			continue
		}
		rest := removeAt(remaining, i)
		if search(rest, append(order, op), newReg) {
			return true
		}
	}
	return false
}

func hasEarlierRemaining(rem History, op Op) bool {
	for _, other := range rem {
		if other != op && precedes(other, op) {
			return true
		}
	}
	return false
}

func removeAt(h History, i int) History {
	out := make(History, 0, len(h)-1)
	out = append(out, h[:i]...)
	return append(out, h[i+1:]...)
}
```

Read the algorithm as a direct transcription of the definition: it greedily tries to place operations into a linearization, refusing to place an operation before another that must (by real time) come first, and refusing to accept a read that does not match the current register value. If it can place all operations, a valid linearization exists and the history is linearizable. The exponential blowup is real — this is why production checkers are sophisticated — but for the four-operation histories in §7b it runs instantly and demonstrates *exactly* what "there exists a linearization" means.

The single toggle that turns this into a *sequential*-consistency checker is dropping the `respectRealTime` guard, as the §7 program shows. That one line is the entire implementation difference between the two strongest models, which is a satisfying confirmation that "linearizability = sequential + real time" is not just a slogan but a precise, executable fact. When two models differ by one conditional in a checker, you can be confident you understand exactly what separates them — and few pairs of concepts in distributed systems can be distinguished so cleanly. This is the payoff of the history-centric view: it makes the models not just definable but *diffable*.

### 5.3 A legal versus an illegal linearizable history

The clearest way to internalize linearizability is to contrast two histories that differ only slightly, one legal and one not. Consider a single register `x`, initially 0. In both histories client A writes `x=1`; the difference is *when* client B's read happens relative to A's write completing.

```
Legal (B's read overlaps A's write, so it may return 0 or 1):
  A: |---- W(x=1) ----|
  B:      |-- R ->1 --|          linearize W then R : legal
                                  (R could also return 0 : also legal)

Illegal (B's read starts AFTER A's write completed, but returns 0):
  A: |-- W(x=1) --|
  B:                 |-- R ->0 --|   R must return 1 (real-time order)
                                     no linearization exists : ILLEGAL
```

In the legal history B's read *overlaps* A's write, so a linearization is free to place the read either before or after the write — returning the old value 0 or the new value 1 are both acceptable. In the illegal history B's read is invoked strictly *after* A's write responded, so real-time ordering forces the write to be linearized before the read; a read that returns 0 then contradicts the single-copy execution, and no valid linearization exists. This single contrast captures the essence of linearizability: overlapping operations are flexible, non-overlapping ones are rigid, and staleness of a *non-overlapping* read is the signature of a violation.

### 5.4 Why the same history can be sequential but not linearizable

Sequential consistency drops the real-time constraint, so a history that is illegal under linearizability can be perfectly legal under sequential consistency. Reusing the "illegal" history above, sequential consistency permits B's read to return 0 as long as *some* total order respecting each client's program order explains it — and the order "B's read, then A's write" does exactly that, since B and A are different clients with no cross-client real-time requirement in the sequential model.

```
History:
  A: |-- W(x=1) --|
  B:                 |-- R ->0 --|

Under linearizability: ILLEGAL (real time forces W before R, so R must be 1)
Under sequential:      LEGAL   (order R, W respects each client's own order;
                                cross-client real time is not required)
```

This example is the single best demonstration of the precise gap between the two strongest models. The *only* thing linearizability adds over sequential consistency is the requirement that the chosen order not contradict real time across clients. Drop that one requirement and stale cross-client reads become legal. Whenever someone asks "what's the difference between sequential and linearizable, really?", this history is the answer: same operations, legal under one model and illegal under the other, differing solely in whether wall-clock order is honored.

### 5.5 Detecting causal relationships with version vectors

Causal consistency requires tracking the happens-before relation, and the standard mechanism is a *version vector*: a per-replica counter map attached to each write that records how many writes from each replica the writer had seen. Comparing two version vectors tells you whether one causally precedes the other or whether they are concurrent — exactly the distinction causal consistency turns on.

```python
from __future__ import annotations


class VersionVector:
    """Maps replica id -> highest sequence number seen from that replica."""

    def __init__(self, clock: dict[str, int] | None = None) -> None:
        self.clock: dict[str, int] = dict(clock or {})

    def increment(self, replica: str) -> None:
        self.clock[replica] = self.clock.get(replica, 0) + 1

    def merge(self, other: "VersionVector") -> None:
        for r, c in other.clock.items():
            self.clock[r] = max(self.clock.get(r, 0), c)

    def dominates(self, other: "VersionVector") -> bool:
        """True if self >= other componentwise (self causally after other)."""
        keys = set(self.clock) | set(other.clock)
        return all(self.clock.get(k, 0) >= other.clock.get(k, 0) for k in keys)

    def concurrent_with(self, other: "VersionVector") -> bool:
        """Neither dominates the other -> the writes are concurrent."""
        return not self.dominates(other) and not other.dominates(self)
```

The two methods that matter for consistency are `dominates` and `concurrent_with`. If write X's version vector dominates write Y's, then X causally happened after Y, and any causally-consistent store must never show X to a client without also showing Y. If neither dominates, the writes are *concurrent* — they were made without knowledge of each other — and the store is free to show them in either order (or must merge them, per file 04). This is the exact machinery COPS-style causal stores use: attach a version vector to every write, and at each replica delay a write's visibility until all writes it dominates have already been applied.

### 5.6 Implementing read-your-writes with a version token

Read-your-writes is the most commonly needed session guarantee, and the cleanest implementation is a *version token* the client carries: after each write the client remembers the version it produced, and each subsequent read demands a replica at least that fresh. If the contacted replica is behind, the read either waits, retries elsewhere, or is redirected — but it never returns a value older than the client's own last write.

```go
package session

import "context"

// Store is a replica that reports its current version and can serve
// a read only if it is at least as fresh as a required version.
type Store interface {
	Version() uint64
	ReadAtLeast(ctx context.Context, key string, minVersion uint64) (string, error)
	Write(ctx context.Context, key, value string) (uint64, error)
}

// Session enforces read-your-writes by tracking the client's last write.
type Session struct {
	store       Store
	lastWritten uint64 // highest version this client has produced
}

func (s *Session) Write(ctx context.Context, key, value string) error {
	v, err := s.store.Write(ctx, key, value)
	if err != nil {
		return err
	}
	if v > s.lastWritten {
		s.lastWritten = v // remember our own write's version
	}
	return nil
}

func (s *Session) Read(ctx context.Context, key string) (string, error) {
	// Demand a replica at least as fresh as our own last write.
	return s.store.ReadAtLeast(ctx, key, s.lastWritten)
}
```

The essence is the `lastWritten` field and the `ReadAtLeast` call: the client refuses to accept a read from a replica that has not yet caught up to the client's own most recent write. This turns a globally eventually-consistent store into one that, *for this session*, honors read-your-writes — the user never sees their own update vanish. The same token, generalized to a version vector, gives monotonic reads (demand at least the last version you *read*) and writes-follow-reads (attach your last-read version to your next write). All four session guarantees are variations on "carry a freshness token and require the store to meet it."

### 5.7 Simulating replication lag and the anomalies it causes

To make the anomalies concrete, it helps to simulate a two-replica store where the follower lags the leader by a tunable delay, then observe which session guarantees break. This is the kind of deterministic simulation the project's AGENTS.md recommends — a virtual clock and controllable delay make the anomaly reproducible instead of a flaky "sometimes."

```python
from __future__ import annotations

from collections import deque


class LaggingReplica:
    """A follower that applies writes only after `lag` ticks elapse."""

    def __init__(self, lag: int) -> None:
        self.lag = lag
        self.value = 0
        self.pending: deque[tuple[int, int]] = deque()  # (apply_at, value)

    def receive(self, value: int, now: int) -> None:
        self.pending.append((now + self.lag, value))

    def tick(self, now: int) -> None:
        while self.pending and self.pending[0][0] <= now:
            _, v = self.pending.popleft()
            self.value = v

    def read(self) -> int:
        return self.value


def demo() -> None:
    leader_value = 0
    follower = LaggingReplica(lag=3)

    # t=0: client writes x=1 to the leader, which forwards to the follower.
    leader_value = 1
    follower.receive(1, now=0)

    # t=1: client reads from the follower BEFORE it has applied the write.
    follower.tick(now=1)
    stale = follower.read()  # still 0 -> read-your-writes VIOLATED if same client

    # t=4: follower has now applied the write (0 + lag=3 < 4).
    follower.tick(now=4)
    fresh = follower.read()  # now 1

    assert stale == 0 and fresh == 1
    print("stale read at t=1:", stale, " fresh read at t=4:", fresh)
```

The simulation shows the anomaly *and* its cure in one place: at t=1 the follower has not applied the write, so a read returns the stale 0 — a read-your-writes violation if it is the same client who wrote. By t=4 the lag has elapsed and the read is fresh. Making the lag a parameter lets you test that your session-guarantee logic (§5.6) correctly *waits or redirects* when the contacted replica is behind, converting a flaky real-world timing bug into a deterministic, repeatable test.

### 5.8 A causal-consistency check on a message-reply history

Causal consistency is easiest to feel on a social-media-style history where a reply causally depends on a post. The check is: for every operation that reads a value produced by an earlier write, that earlier write must be visible before the read at every replica — the "no effect before its cause" rule.

```python
from __future__ import annotations


def violates_causality(events: list[dict]) -> bool:
    """
    events: ordered as observed by ONE replica, each a dict:
      {"op": "write"|"read", "key": str, "value": int, "deps": set[tuple]}
    A read that depends on a write not yet seen is a causal violation.
    """
    seen: set[tuple] = set()
    for e in events:
        if e["op"] == "write":
            seen.add((e["key"], e["value"]))
        else:  # read
            for dep in e["deps"]:
                if dep not in seen:
                    return True  # observed an effect before its cause
    return False


# Reply depends on the original post; if the replica shows the reply
# before the post, causality is violated.
history = [
    {"op": "read", "key": "reply", "value": 1, "deps": {("post", 1)}},
    {"op": "write", "key": "post", "value": 1, "deps": set()},
]
assert violates_causality(history) is True
```

The checker embodies the causal rule directly: it walks the operations as one replica saw them, records which writes are visible, and flags any read whose declared dependencies are not yet present. The example history is a causal violation because the replica surfaced the reply (which depends on the post) *before* the post itself. A causally-consistent store prevents this by *buffering* the reply at the replica until the post it depends on has arrived — precisely the mechanism version vectors from §5.5 enable.

### 5.9 Approximating linearizability with quorum reads (preview)

Leaderless stores approximate linearizability by requiring read and write quorums to overlap (R + W > N), plus a mechanism to *repair* stale replicas so a subsequent read cannot see the old value. The overlap guarantees a read touches at least one replica that saw the latest write; read repair ensures the freshest value is returned and propagated. This is the bridge to file 03, previewed here so the connection between *models* and *mechanisms* is explicit.

```python
def quorum_read_sees_latest(n: int, w: int, r: int) -> bool:
    """R + W > N guarantees the read set intersects the write set."""
    return r + w > n


# With N=3, W=2, R=2 the sets overlap by at least one replica.
assert quorum_read_sees_latest(n=3, w=2, r=2) is True
# With W=1, R=1 they may miss each other entirely -> only eventual.
assert quorum_read_sees_latest(n=3, w=1, r=1) is False
```

The subtlety this preview flags — and file 03 develops fully — is that quorum overlap gives *strong reads* but not, by itself, full linearizability, because concurrent writes and read-repair timing can still admit anomalies without extra care (such as read repair being synchronous and a version being written back). The takeaway for *this* file is conceptual: a consistency model (linearizability) is the *goal*, and quorums are one *mechanism* that approximates it. The model tells you what you want; the mechanism tells you how close you can get and at what cost.

### 5.10 Enforcing monotonic writes with a session sequence number

Monotonic writes — a client's writes applied in the order it issued them — is enforced by tagging each write with a per-session monotonically increasing sequence number and having each replica apply a client's writes in sequence order, buffering any that arrive out of order. Without this, a network that delivers a client's second write before its first can leave a replica in a state where the earlier write clobbers the later one, producing a final value that contradicts the client's intent.

```python
from __future__ import annotations


class MonotonicWriteReplica:
    """Applies a client's writes strictly in issued (sequence) order."""

    def __init__(self) -> None:
        self.value: int | None = None
        self.last_seq: dict[str, int] = {}          # client -> last applied seq
        self.buffer: dict[str, dict[int, int]] = {}  # client -> {seq: value}

    def receive(self, client: str, seq: int, value: int) -> None:
        self.buffer.setdefault(client, {})[seq] = value
        self._drain(client)

    def _drain(self, client: str) -> None:
        buf = self.buffer[client]
        nxt = self.last_seq.get(client, 0) + 1
        while nxt in buf:                 # apply contiguous in-order writes
            self.value = buf.pop(nxt)
            self.last_seq[client] = nxt
            nxt += 1
```

The `_drain` loop is the crux: a write is applied only when it is the *next* one the client issued, so a write that arrives early sits in the buffer until its predecessors have been applied. This turns an out-of-order network into an in-order application at each replica, giving monotonic writes even though messages themselves arrive in arbitrary order. The same buffering pattern — hold an operation until its prerequisites are satisfied — is the shared skeleton of causal delivery (§5.8), monotonic writes here, and the dependency-tracking of full causal consistency; recognizing it once lets you reuse it everywhere.

### 5.11 Bounded staleness as a monitorable budget

Rather than the all-or-nothing choice between strong and eventual, bounded staleness caps how far behind a read may be — say, at most *k* versions or *t* seconds. This is attractive because staleness becomes a *number you can monitor and alarm on*, rather than an unbounded unknown. The mechanism is simple: replicas track how far they lag the latest write, and a read is refused (or redirected) if the contacted replica exceeds the staleness budget.

```python
from __future__ import annotations


class BoundedStalenessReplica:
    """Serves a read only if its lag is within the allowed budget."""

    def __init__(self, max_lag_versions: int) -> None:
        self.max_lag = max_lag_versions
        self.local_version = 0
        self.latest_known = 0  # highest version the replica has heard exists

    def observe_latest(self, version: int) -> None:
        self.latest_known = max(self.latest_known, version)

    def apply(self, version: int) -> None:
        self.local_version = max(self.local_version, version)
        self.observe_latest(version)

    def can_serve_read(self) -> bool:
        return (self.latest_known - self.local_version) <= self.max_lag
```

The `can_serve_read` check converts staleness from an invisible risk into an explicit guard: a replica that has fallen more than `max_lag` versions behind simply declines, forcing the client to a fresher replica. Bounded staleness is the model behind one of Azure Cosmos DB's five levels, and it embodies a mature engineering philosophy — instead of pretending staleness is zero (expensive) or ignoring it entirely (dangerous), *quantify* it and hold the system to a stated budget. This makes staleness a first-class, observable service-level objective rather than a lurking source of surprise.

### 5.12 A linearizable register via a leader lease (sketch)

The canonical way to serve *linearizable reads* efficiently is a *leader lease*: the leader holds a time-bounded, majority-granted lease during which it is guaranteed to be the sole leader, so it may answer reads from local state without contacting a quorum on every read. The safety of the scheme rests entirely on the lease being *time-bounded* and on clock drift being *bounded*: the leader must stop serving reads before the lease could possibly have expired, accounting for the maximum clock skew.

```go
package linearizable

import "time"

// Leader serves linearizable local reads only while its lease is valid.
type Leader struct {
	leaseExpiry time.Time     // when the granted lease ends
	maxSkew     time.Duration // conservative bound on clock drift
}

// leaseValid returns true only if we are safely inside the lease,
// leaving a maxSkew margin so a deposed leader never over-serves.
func (l *Leader) leaseValid(now time.Time) bool {
	return now.Add(l.maxSkew).Before(l.leaseExpiry)
}

func (l *Leader) LinearizableRead(now time.Time, local string) (string, bool) {
	if !l.leaseValid(now) {
		return "", false // must renew lease (contact majority) before serving
	}
	return local, true // safe: we are provably still the only leader
}
```

The critical detail is the `maxSkew` margin in `leaseValid`: the leader refuses to serve once it is within `maxSkew` of expiry, so that even if its clock is running slow relative to the majority that granted the lease, it will never serve a read after the lease has actually expired elsewhere. This is the same "wait out the uncertainty" idea as Spanner's commit wait, applied to reads. Without the margin, a leader whose clock lagged could serve a stale linearizable-looking read after a new leader had taken over — exactly the anomaly of §12 Q11. The lease turns linearizable reads from "contact a quorum every time" (slow) into "serve locally while provably still leader" (fast), and it is why production consensus systems (etcd, Consul) offer cheap linearizable reads.

### 5.13 Detecting a non-monotonic-reads violation in a log

Given a recorded log of one session's reads, detecting a monotonic-reads violation is a simple scan: track the highest version the session has seen, and flag any read returning a lower version. This is the kind of check a client library can run in assertions during testing, or that a Jepsen-style checker runs over a recorded history.

```python
from __future__ import annotations


def monotonic_reads_violated(reads: list[int]) -> bool:
    """reads: the version numbers a single session observed, in order.
    A violation is any read whose version is lower than one seen earlier."""
    high = -1
    for v in reads:
        if v < high:
            return True   # time went backward for this session
        high = max(high, v)
    return False


assert monotonic_reads_violated([1, 3, 3, 5]) is False  # never decreases
assert monotonic_reads_violated([1, 3, 2]) is True       # 2 < 3: backward
```

The checker embodies the monotonic-reads definition directly — "later reads never return an older version" — and its simplicity is instructive: a session guarantee is often far cheaper to *check* than a global model, because it concerns only one client's sequence rather than a global ordering across all clients. This asymmetry is the same one that makes session guarantees cheap to *provide*: everything they constrain is local to a single session. When you can write the checker in five lines, you have strong evidence the guarantee itself is cheap to enforce — a useful heuristic when triaging which guarantees to offer.

---

## 6. Mental models / diagrams

Diagrams turn the abstract predicates of §1 into pictures you can reason with. The six below are worth internalizing until you can sketch them from memory, because reading a consistency question usually reduces to drawing the right one of these. The nested-sets picture organizes the whole hierarchy; the timeline pictures make linearizability's "single instant" concrete; the DAG picture makes causality visual; the anomaly picture shows a session guarantee at work; and the CAP and seesaw pictures fix the cost structure in your mind. Between them, they cover almost every consistency question you will be asked to reason about.

### 6.1 The consistency hierarchy as nested sets

```
        ┌───────────────────────────────────────────────┐
        │              EVENTUAL CONSISTENCY              │
        │   (converges if writes stop; anything goes     │
        │    in the meantime)                            │
        │   ┌───────────────────────────────────────┐   │
        │   │           CAUSAL CONSISTENCY          │   │
        │   │   (cause before effect everywhere;    │   │
        │   │    concurrent ops may differ)         │   │
        │   │   ┌───────────────────────────────┐   │   │
        │   │   │     SEQUENTIAL CONSISTENCY    │   │   │
        │   │   │  (one total order, per-client │   │   │
        │   │   │   order kept, no real time)   │   │   │
        │   │   │   ┌───────────────────────┐   │   │   │
        │   │   │   │    LINEARIZABILITY    │   │   │   │
        │   │   │   │  (one order + real    │   │   │   │
        │   │   │   │   time; single copy)  │   │   │   │
        │   │   │   └───────────────────────┘   │   │   │
        │   │   └───────────────────────────────┘   │   │
        │   └───────────────────────────────────────┘   │
        └───────────────────────────────────────────────┘
     stronger (fewer legal histories) ── weaker (more legal histories)
```

The nesting encodes the key fact that *stronger means a subset*: every linearizable history is also sequential, causal, and eventual, but not the reverse. The innermost box is the most restrictive — the fewest histories are legal — which is why it is the easiest to program against and the hardest to implement. Moving outward, each ring admits more behaviors (more anomalies) in exchange for less coordination. Placing a real system on this picture is the fastest way to communicate both its guarantees and its costs.

### 6.2 Linearization points on a timeline

```
Time ─────────────────────────────────────────────────────▶

A:  W(x=1)  |=========|
                 •  ← linearization point of the write
B:                    R(x)|====|
                            •  ← must return 1 (its point is after W's)
C:       R(x)|====|
               •  ← overlaps W; may return 0 OR 1 (point placeable either side)
```

This diagram makes the "single instant" intuition of linearizability tangible: each operation is a bar spanning its invocation-to-response interval, and linearizability asks whether you can drop a single dot (the linearization point) inside each bar such that reading the dots left-to-right tells a legal single-copy story. Operation C overlaps the write, so its dot can go before or after the write's dot — hence it may legally read either value. Operation B is entirely after the write, so its dot must follow the write's dot and it must read 1. The whole check reduces to "can I place the dots consistently?"

### 6.3 Causal order as a DAG, concurrency as unordered

```
   post: "I lost my job"  (write A)
             │  (happens-before: B read A, then wrote)
             ▼
   reply: "never mind, promoted!"  (write B)

   Meanwhile, unrelated and CONCURRENT:

   Carol: "nice weather" (write C)   ──  no edge to A or B

Causal store guarantees:  A before B  at every replica.
Causal store allows:      C in any position relative to A, B.
```

Causal consistency is best pictured as a *directed acyclic graph* of happens-before edges: A → B means B causally depends on A and must never appear without it. Operations with no path between them (like Carol's post relative to Alice's thread) are *concurrent*, and the store is free to order them differently at different replicas. This DAG view explains both what causal consistency guarantees (respect all the edges) and what it permits (any ordering of the un-connected nodes), and it is exactly the structure version vectors encode.

### 6.4 The read-your-writes anomaly and its fix

```
WITHOUT read-your-writes:                WITH read-your-writes:

client ── W(v2) ──▶ [Leader v2]          client ── W(v2) ──▶ [Leader v2]
                                                  carries token: v2
client ── R ──────▶ [Follower v1]        client ── R(min=v2) ─▶ [Follower]
              returns v1  ✗                        follower is behind,
        (own write vanished!)                      redirect to Leader ─▶ v2 ✓
```

The left side shows the anomaly: the client's read is served by a follower that has not yet received the client's own write, so the write appears to vanish. The right side shows the standard fix from §5.6: the client carries a freshness token (the version of its last write) and demands any read meet or exceed it, forcing a redirect or wait when the contacted replica is behind. This picture is the canonical illustration of why session guarantees exist and how cheaply they are implemented compared to global strong consistency.

### 6.5 CAP as a forced choice under partition

```
        Normal operation (no partition):
        client ─▶ [R1]═══[R2]═══[R3]   all in sync, any model achievable

        Partition strikes:  [R1]═══[R2] ┊ [R3]   (R3 isolated)
                                         ┊
   CP choice: R3 refuses requests ─▶ CONSISTENT but UNAVAILABLE on R3's side
   AP choice: R3 answers locally   ─▶ AVAILABLE but possibly STALE (not linearizable)
```

CAP is not an abstract slogan but a concrete fork in the road that a system designer must pre-decide, and this diagram shows the fork. When the partition isolates R3, R3 must either refuse to answer (choosing consistency — it will not risk returning stale data) or answer from its local state (choosing availability — accepting that its answer may be stale and thus non-linearizable). There is no third option that preserves both. The consistency model you chose *is* your pre-commitment to which branch this diagram takes — CP systems go left, AP systems go right.

### 6.6 The strength/cost seesaw

```
   PROGRAMMING EASE                          IMPLEMENTATION COST
   (fewer anomalies)                         (more coordination)
        ▲                                              ▲
        │  Linearizable  ●───────────────────────────●│  slow, CP, needs consensus
        │  Sequential    ●─────────────────────────● │
        │  Causal        ●───────────────●           │  fast-ish, AP, version vectors
        │  Eventual      ●───●                       │  fastest, AP, just converge
        │                                             │
        └─────────────────────────────────────────────▶
             As one goes UP, the other goes UP too:
             you never get "easy to program" AND "cheap to run."
```

This seesaw captures the single most important economic fact about consistency: the models that spare *you* effort (few anomalies to handle) demand the most from the *system* (heavy coordination), and vice versa. There is no corner of the design space that is simultaneously easy to program against and cheap to run — you pay for the single-copy illusion either in machine coordination (strong models) or in application complexity to handle anomalies (weak models). Every architecture decision in a replicated system is, ultimately, a choice of where to sit on this seesaw, and the right seat is usually *per operation*: strong for the rare critical writes, weak for the high-volume rest.

---

## 7. Code snippet

The following is a complete, runnable Go program that ties the file together: it defines a history, checks it against linearizability and sequential consistency using the ideas from §5, and prints a verdict. It is deliberately self-contained so you can run it and experiment by editing the histories.

Before reading it, predict the verdicts yourself from the times: a write that ends at t=10 and a read invoked at t=20 that returns the *old* value. Because the read is entirely after the write in real time, linearizability must reject it (the read should have seen the new value), while sequential consistency accepts it (ordering the read before the write respects each client's own order and ignores real time). Making this prediction *before* running the program, then confirming it, is the fastest way to verify that your mental model of the two strongest models matches the executable truth.

```go
package main

import (
	"fmt"
)

// Op is one operation on a single register.
type Op struct {
	Client   string
	Kind     string // "write" or "read"
	Value    int
	Invoke   int64
	Response int64
}

type History []Op

func precedes(a, b Op) bool { return a.Response < b.Invoke }

// hasEarlierRemaining: is there a still-unplaced op that must come before `op`?
func hasEarlierRemaining(rem History, op Op) bool {
	for _, other := range rem {
		if !(other == op) && precedes(other, op) {
			return true
		}
	}
	return false
}

func removeAt(h History, i int) History {
	out := make(History, 0, len(h)-1)
	out = append(out, h[:i]...)
	return append(out, h[i+1:]...)
}

// linearizable respects real-time order; sequential ignores it.
func check(remaining History, reg int, respectRealTime bool) bool {
	if len(remaining) == 0 {
		return true
	}
	for i, op := range remaining {
		if respectRealTime && hasEarlierRemaining(remaining, op) {
			continue
		}
		newReg := reg
		if op.Kind == "write" {
			newReg = op.Value
		} else if op.Value != reg {
			continue
		}
		if check(removeAt(remaining, i), newReg, respectRealTime) {
			return true
		}
	}
	return false
}

func main() {
	// History: A writes x=1 (ends at t=10); B reads at t=20 and gets 0.
	h := History{
		{Client: "A", Kind: "write", Value: 1, Invoke: 0, Response: 10},
		{Client: "B", Kind: "read", Value: 0, Invoke: 20, Response: 30},
	}

	lin := check(h, 0, true)   // respect real time
	seq := check(h, 0, false)  // ignore real time

	fmt.Printf("Linearizable? %v\n", lin) // false: R after W must see 1
	fmt.Printf("Sequential?   %v\n", seq) // true:  order R then W is legal

	// Now make B's read overlap A's write; it becomes linearizable.
	h2 := History{
		{Client: "A", Kind: "write", Value: 1, Invoke: 0, Response: 30},
		{Client: "B", Kind: "read", Value: 0, Invoke: 10, Response: 20},
	}
	fmt.Printf("Overlapping read linearizable? %v\n", check(h2, 0, true)) // true
}
```

Running this program prints that the first history is *not* linearizable (a read invoked after a write completed cannot return the old value) but *is* sequentially consistent (the order "read, then write" is legal when real time is ignored), and that the second history — where the read overlaps the write — *is* linearizable. Editing the histories and re-running is the fastest possible way to build intuition: change the times, flip the read values, add a third client, and watch the verdicts change. The whole abstract theory of §1 is executable in these forty lines.

Notice the economy of the result: the single boolean `respectRealTime` parameter is the *entire* difference between checking linearizability and checking sequential consistency. This is the executable form of the file's central identity, and it is worth pausing on how much conceptual weight rests on that one flag. Everything else — the search over orderings, the register-matching, the real-time precedence — is shared between the two models; only the decision to honor real time differs. When you can express the difference between two important concepts as one line of code, you have achieved the kind of precise understanding that makes the rest of distributed systems tractable, because you can compose that understanding into larger arguments with confidence.

---

## 7b. Worked example (numerical/trace, step by step)

Nothing cements understanding like tracing a single history by hand and deciding its legality under each model. We use one register `x`, initially 0, and three clients. All times are logical ticks. Follow along with a piece of paper, drawing each operation as a bar on a timeline and trying to place linearization points inside the bars; the goal is not the answer but the *feeling* of each verdict being forced by the constraints. This is the single most valuable exercise in the file, because deciding legality by hand is exactly what a linearizability checker does mechanically, and doing it yourself once makes the checker's output — and the models themselves — intuitive rather than mysterious.

```
Client A:  W(x=1)   invoke t=1,  response t=5
Client B:  W(x=2)   invoke t=3,  response t=8
Client C:  R(x)=1   invoke t=10, response t=12
Client C:  R(x)=2   invoke t=13, response t=15
```

**Step 1 — Identify the real-time constraints.** A's write (ends t=5) and B's write (starts t=3) *overlap*, so real time does not order them — a linearization may put either first. Both writes end (t=5, t=8) before C's first read begins (t=10), so both writes must precede both of C's reads. C's two reads are on the same client in program order, so the first (t=10) precedes the second (t=13).

**Step 2 — Check linearizability.** We must place linearization points so the dots read as a legal single-register story respecting the constraints above. Try the order: A's W(x=1), then B's W(x=2)… but then C's first read returns 1, which would be stale — after B's write the register is 2. That fails. Try: B's W(x=2), then A's W(x=1). Now the register is 1. C's first read returns 1 ✓. Then C's second read returns 2 — but nothing wrote 2 after A's write, so the register is still 1. That fails. **No ordering works**, so this history is **not linearizable**. The culprit: C reads 1 then 2, implying the register went 1→2 *after* both writes completed, but there is no write available to produce that transition.

**Step 3 — Check sequential consistency.** Sequential consistency also requires a single legal order respecting each client's program order, but *not* real time across clients. However, the failure above was *not* about real time — it was that C reads 1 then 2 with no write to explain the 1→2 transition after the writes. Since sequential consistency still requires reads to reflect *some* legal single-register sequence, and C's own program order forces read-1 before read-2, we again need the register to be 1 when C first reads and 2 when C reads again. The only writes are 1 and 2; to have C see 1 then 2, the order must be W(x=1) … C reads 1 … W(x=2) … C reads 2. Is that consistent with each client's program order? A: single write ✓. B: single write ✓. C: read-1 before read-2 ✓. **Yes** — the total order [A:W(x=1), C:R=1, B:W(x=2), C:R=2] is legal and respects every client's own order. So this history **is sequentially consistent** even though it is not linearizable.

**Step 4 — Why the difference?** Under sequential consistency we were allowed to slot B's write *between* C's two reads, even though in real time B's write (ended t=8) completed *before* C's first read (started t=10). Linearizability forbids that slotting because it contradicts real time: B's write really did finish before C's first read, so it cannot be linearized after it. This is the precise, hand-traced manifestation of "linearizability = sequential + real time." The same operations are legal under the weaker model and illegal under the stronger one, and the difference is one real-time constraint.

**Step 5 — Check causal consistency.** C's reads are not causally dependent on any *specific* write (C did not write, and reads carry only whatever dependencies the store attached). If the store tracked causality such that C's read of 1 established a dependency on A's write, then C reading 2 next is fine — 2 was written concurrently or later. Causal consistency, being weaker than sequential, admits every sequentially-consistent history, so this history is **causally consistent** as well. And being weaker still, it is trivially **eventually consistent**: if the writes stop, all replicas converge to whatever the final agreed value is.

**Step 6 — A sanity check via the nested-sets picture.** Our verdicts — not linearizable, but sequential, causal, and eventual — place this history in the "sequential" ring but outside the "linearizable" core of the §6.1 diagram. That is a perfectly consistent position in the hierarchy: any history legal under a strong model is legal under all weaker ones, and this history is legal under everything except the strongest. Tracing one history and watching it land in exactly one ring of the hierarchy is the single most valuable exercise for making the models concrete.

---

## 7c. Real-world case studies

Theory becomes convincing when you see it drive systems people rely on daily. Each case study below maps a production system onto the models developed in this file; try to name the model before reading the explanation.

### Case study 1 — ZooKeeper's deliberately mixed model

Apache ZooKeeper, the coordination service behind countless Hadoop, Kafka, and HBase deployments, makes a fascinating and deliberate consistency choice: **writes are linearizable** (totally ordered through the leader via the Zab atomic broadcast protocol) but **reads are only sequentially consistent by default** — a read may be served from a follower that lags the leader, returning slightly stale data. This is a conscious trade: linearizable writes give the strong ordering coordination requires, while cheap follower reads give the throughput coordination workloads demand. When an application *needs* a linearizable read, it issues a `sync` command first, which forces the follower to catch up to the leader before serving. ZooKeeper is thus a living example of *per-operation* consistency and of the exact sequential-vs-linearizable gap traced in §7b: its reads permit precisely the stale-read anomaly that distinguishes the two models.

The lesson practitioners draw from ZooKeeper is that even a system built expressly for *strong* coordination deliberately weakens *reads* to survive real workloads — and it exposes the `sync` escape hatch so applications can pay for strength only when they need it. This is the per-operation philosophy in a system whose entire reason for existing is consistency. It also warns of a classic trap: engineers who assume ZooKeeper reads are linearizable "because it's a coordination service" can build subtle split-brain bugs by acting on stale follower reads. The `sync`-then-read idiom is the fix, and knowing *why* it is necessary is exactly the sequential-vs-linearizable understanding this file builds.

### Case study 2 — Amazon Dynamo and the birth of eventual consistency

Amazon's Dynamo (DeCandia et al., 2007) is the system that made eventual consistency mainstream. Facing the requirement that the shopping cart remain writable *even during network partitions and data-center failures* — because a customer unable to add an item is lost revenue — Amazon chose availability over consistency (an AP system in CAP terms). Dynamo replicas accept writes without coordination and reconcile divergence later, offering only eventual consistency, with concurrent updates surfaced to the application (via version vectors) for merging. The famous consequence is the "resurrecting deleted item" anomaly: under concurrent writes, a removed cart item could reappear, because the merge policy erred on the side of *never losing an add*. Dynamo is the canonical demonstration that for some business requirements, eventual consistency plus careful conflict handling is not a compromise but the *correct* choice — and it seeded an entire generation of AP stores (Cassandra, Riak, Voldemort).

The resurrecting-item anomaly is worth dwelling on because it shows that eventual consistency does not free you from *thinking* about conflicts — it moves that thinking from the storage layer to the application's merge policy. Amazon's choice to bias the merge toward keeping adds was a *business* decision (a re-appearing item is a minor annoyance; a lost item is lost revenue), not a technical inevitability. This is the deep lesson of Dynamo: eventual consistency hands you the conflict-resolution decision, and you must make it deliberately, encoding your domain's values into a merge function. File 04's CRDTs are the principled way to make those merge functions provably convergent, but the *policy* embedded in them — whether adds or removes win — remains yours to choose.

### Case study 3 — Google Spanner and linearizability at global scale

Google Spanner is the counterexample that proves strong consistency *is* achievable globally — at a price. Spanner offers **external consistency** (equivalent to linearizability, even strict serializability for transactions) across data centers on different continents, something long thought impractical. Its secret is *TrueTime*: a time API backed by GPS receivers and atomic clocks that returns not a single timestamp but an *interval* with a bounded uncertainty (typically a few milliseconds). To guarantee real-time ordering, Spanner *waits out* the uncertainty interval before committing — a technique called "commit wait" — so that when a transaction commits, its timestamp is guaranteed to be in the past everywhere. This deliberately *adds latency* (a few milliseconds per transaction) to *buy* linearizability, a stark, quantified illustration of the §1.9 principle that the single-copy illusion is purchased with time. Spanner shows the strong end of the hierarchy is reachable but that CAP and PACELC are not repealed — you pay in latency and in dependence on exotic hardware.

Spanner is also the definitive illustration of §1.14's real-time-versus-logical-time point. The reason Spanner needs GPS receivers and atomic clocks is precisely that linearizability (and strict serializability) are defined in terms of *physical* real time, and honoring physical time globally requires physically synchronized, bounded-uncertainty clocks. No amount of logical-clock bookkeeping can substitute, because logical clocks track *causality*, not *wall-clock order*, and external consistency demands the latter. Spanner's engineering — spending millions on atomic clocks and paying commit-wait latency on every transaction — is the price of insisting on physical-time ordering at global scale, and it makes concrete why the models below linearizability (which need only logical time) are so much cheaper.

### Case study 4 — Facebook/Meta's causal consistency for social feeds

Social networks are the natural home of causal consistency, and Meta's infrastructure reflects this. The COPS research (Lloyd et al., 2011), influential on production designs, targets exactly the social-feed use case: a comment must never appear before the post it replies to, a friend request acceptance must never appear before the request — causal relationships that users notice instantly when violated, yet with no need for the expensive global ordering of linearizability. By tracking causal dependencies (via version-vector-like metadata) and delaying a write's visibility at a replica until its dependencies arrive, such systems deliver the coherence users demand while staying available and low-latency across data centers. This case study is the clearest real-world argument for the *existence* of the middle of the hierarchy: causal consistency is neither the strongest nor the weakest model, and social feeds are precisely the workload for which it is the *right* model.

The COPS title — "Don't Settle for Eventual" — is itself a design manifesto worth internalizing. Its argument is that many teams reach for eventual consistency (for its availability and speed) and simply *tolerate* the causal anomalies as the price, when in fact causal consistency offers *nearly* the same availability and speed while *eliminating* the anomalies users actually notice. The metadata cost (version vectors on writes) is real but modest, and the payoff — coherent feeds without global coordination — is large. The broader lesson is that the hierarchy has a *sweet spot*, and settling for the weakest model out of habit leaves value on the table; the disciplined choice is the weakest model that prevents the anomalies that matter, which for interactive social data is causal, not eventual.

### Case study 5 — The GitHub 2018 incident: consistency under partition

This incident is the capstone of the file's argument that consistency models are not academic. In October 2018, GitHub suffered a 24-hour degradation triggered by a 43-second network partition between its US East Coast data centers. The partition caused its MySQL clusters (using semi-synchronous replication with automated failover) to diverge, and the automated failover promoted a replica that had not received all writes from the original primary — a classic consistency-under-partition failure. Reconciling the divergent writes safely, rather than losing customer data, took the better part of a day of careful manual work. The incident is a vivid, public illustration of §3.7 (inability to reason about failures without a model) and of the CAP trade: the system had, in effect, chosen availability (automated failover) and paid in consistency (divergent, hard-to-reconcile state). It underscores that consistency models are not academic — a 43-second partition, an unavoidable event in any real network, turns the abstract choice of model into a day-long, data-integrity-threatening incident.

### Case study 6 — Collaborative editors and per-keystroke causal/eventual consistency

Google Docs, Notion, Figma, and every other real-time collaborative editor face a brutal consistency requirement: dozens of users editing the *same* document, from *different* continents, with *sub-100ms* responsiveness, and yet everyone must end up with the *same* document. Linearizability is impossible here — waiting for a global round trip on every keystroke would make typing feel like using a terminal over a satellite link. So these systems live at the *eventual* end of the hierarchy, strengthened to *strong* eventual consistency: every edit is applied locally *immediately* (zero latency for the typist) and propagated asynchronously, with a merge function (Operational Transformation in Google Docs, CRDTs in Figma and modern editors) guaranteeing that all replicas converge to the identical document regardless of the order edits arrive. Causal consistency also matters — your deletion of a character must be ordered after the insertion that created it — so these systems track causal dependencies too. Collaborative editors are the most demanding, most visible consumers of the weak end of the hierarchy done *correctly*, and they are the direct motivation for the CRDT machinery of file 04. Every time you watch a collaborator's cursor move and their text appear without a hint of lag, you are watching strong eventual consistency deliver exactly the guarantee it promises: immediate local availability plus deterministic eventual convergence.

Collaborative editing also refutes the naive intuition that "weak consistency means low quality." These systems deliver a *better* user experience than a strongly-consistent design ever could, because immediate local application is exactly what makes typing feel instant. The strength of the guarantee is not in real-time global ordering (which would ruin responsiveness) but in *deterministic convergence* — the mathematical promise that no matter how edits interleave across the network, every replica computes the identical final document. This reframes the whole hierarchy: the "weak" end is not a place of lower quality but a place of *different* guarantees, and for interactive multi-user data those guarantees (local availability plus convergence) are precisely the right ones. Understanding this is what lets an engineer confidently choose the weak end where it is superior, rather than reflexively equating strong with good.

---

## 7d. Additional worked traces — each model on the same operations

To feel the *differences* between models rather than each in isolation, it is invaluable to run one fixed set of operations and ask, model by model, "is this legal?" We reuse a single register `x = 0` and a small operation set, varying only the model, so every verdict isolates exactly what that model adds or removes.

**Trace T1 — the stale non-overlapping read.**

```
A: W(x=1)  [t=1, t=3]
B: R(x)=0  [t=5, t=6]
```

Here B's read begins at t=5, strictly after A's write completed at t=3, yet returns the old value 0. Under **linearizability** this is illegal: real time forces W before R, so R must return 1. Under **sequential consistency** it is legal: the order [B:R=0, A:W(x=1)] respects each client's own program order (each has one operation) and real time across clients is not required. Under **causal consistency** it is legal if B's read has no causal dependency on A's write — and it does not, since B never observed A. Under **eventual consistency** it is trivially legal. So T1 sits in the "sequential" ring of the hierarchy: legal under everything except the linearizable core. This is the *purest* illustration of what real-time ordering costs, because the only thing wrong with T1 is that it contradicts wall-clock time.

**Trace T2 — the causal violation.**

```
A: W(post=1)          [t=1, t=2]
A: W(reply=1)         [t=3, t=4]   (reply causally depends on post: A wrote post first)
B: R(reply)=1         [t=6, t=7]
B: R(post)=0          [t=8, t=9]   B sees the reply but NOT the post!
```

B observes the reply (value 1) but then reads the post as still absent (0), i.e., B saw an effect without its cause. Under **causal consistency** this is illegal: since reply causally depends on post, any replica that shows reply must already show post. It is also illegal under sequential and linearizable (both stronger). Under **eventual consistency**, however, T2 is *legal* — eventual consistency makes no ordering promise, so a replica may surface the reply before the post has propagated. T2 therefore sits *outside* the causal ring but *inside* the eventual ring: it is exactly the anomaly that distinguishes causal from eventual consistency, and exactly the one social feeds cannot tolerate (case study 4).

**Trace T3 — the read-your-writes violation within a session.**

```
Session S: W(x=1)     [t=1, t=2]
Session S: R(x)=0     [t=4, t=5]   same session reads its own write as absent
```

The *same session* writes x=1 and then reads x=0. Under **read-your-writes** this is illegal by definition — a session must see its own writes. Note that read-your-writes is a *session* guarantee, orthogonal to the global models: T3 could occur in an eventually-consistent store that does *not* provide read-your-writes, and would be prevented by adding the session guarantee *without* upgrading the global model to causal or sequential. T3 is the trace that shows why session guarantees are a genuinely separate, cheaper axis: fixing it costs only routing this one session's read to a fresh-enough replica, not global coordination.

**Trace T4 — the monotonic-reads violation.**

```
Session S: R(x)=1     [t=1, t=2]   sees the new value
Session S: R(x)=0     [t=4, t=5]   then sees the OLD value — time went backward
```

A session reads 1, then reads 0 — its view of the world moved *backward*. Under **monotonic reads** this is illegal: once a session sees a value, later reads must return that value or newer. Like T3, this is a session-level anomaly independent of the global model; it typically arises when a session's successive reads land on replicas of *different* freshness. The fix — pin the session to one replica, or track and require the last-seen version — is again cheap and local. Comparing T3 and T4 side by side drives home that read-your-writes (reads vs. own writes) and monotonic reads (reads vs. earlier reads) are *distinct* guarantees preventing *distinct* anomalies, a point beginners routinely conflate.

**What the four traces teach together.** Lay T1–T4 against the nested-sets diagram (§6.1) and each lands in a specific ring: T1 in "sequential," T2 in "eventual," and T3/T4 on the session-guarantee side branch. The exercise of taking *one* operation set and asking "legal under which models?" is the single most effective way to convert the abstract hierarchy into working intuition, because it forces you to articulate the *precise* constraint each model adds. When you can do this fluently for an arbitrary trace, you have genuinely internalized the models rather than memorized their names.

A final observation about these traces: each anomaly maps to a *specific, buildable fix*, which is what connects this specification-heavy section to the mechanism-heavy files that follow. T1's stale read is prevented by a leader lease or read quorum (§5.9, §5.12); T2's causal violation is prevented by version-vector dependency tracking (§5.5, §5.8); T3's vanishing write is prevented by a read-your-writes session token (§5.6); T4's backward read is prevented by monotonic-reads pinning (§5.13). The traces are not just diagnostic exercises — they are a menu that pairs each anomaly with the mechanism that eliminates it, which is exactly the specification-to-mechanism mapping that defines competence in this subject.

---

## 8. Common pitfalls & gotchas

The mistakes below are ordered roughly from most common to most subtle. Nearly all produce *silent wrong behavior* rather than crashes, which is exactly what makes consistency bugs so costly. As you read, notice how many trace back to two root causes: assuming stronger guarantees than the model provides, and confusing one model or axis for another. Guarding against those two categories prevents the majority of real-world consistency bugs.

1. **Assuming "eventual" means "soon."** Eventual consistency places *no bound* on convergence time. Under partition or load, "eventually" can be minutes or hours. Design for the worst the model permits, not the millisecond convergence you observe in testing.

2. **Confusing consistency with isolation.** "Consistency" in the CAP/replication sense (single-object, cross-replica) is a different axis from transaction isolation (multi-object interleaving). Serializable is not linearizable; linearizable is not serializable. Know which one you need.

3. **Believing strong models are always safer.** Demanding linearizability everywhere makes the system slow and unavailable under partition. Over-strong consistency is a real failure mode — it can take your system *down* during a partition that a weaker model would have survived.

4. **Assuming session guarantees compose into global consistency.** Providing read-your-writes to each session does *not* make the system causally or sequentially consistent globally. Session guarantees are per-session; two different sessions can still observe mutually inconsistent orders.

5. **Trusting wall-clock timestamps for ordering.** Using physical clocks to order writes across nodes is unsafe — clock skew reorders events. Real-time ordering (as in Spanner) requires *bounded-uncertainty* clocks and commit-wait, not naive `time.Now()`.

6. **Forgetting that linearizability is composable but sequential/causal are not.** You can build a linearizable system from linearizable parts; you *cannot* assume a system built from sequentially-consistent parts is sequentially consistent. This surprises many designers.

7. **Testing only the happy path.** Consistency anomalies appear under concurrency and faults. A test that runs operations serially on one node will never exhibit them. You must inject concurrency and partitions (Jepsen-style) to see the histories your model permits.

8. **Ignoring read repair / anti-entropy in eventual stores.** Without background reconciliation, replicas drift indefinitely, and "eventual" convergence never actually happens for keys that are read rarely. Convergence is a *mechanism*, not automatic.

9. **Confusing "strong consistency" marketing with linearizability.** Vendors use "strongly consistent" loosely. Read the fine print: does it mean linearizable single-object reads, or majority-quorum reads, or snapshot isolation? These differ in exactly the anomalies they permit.

10. **Assuming a leader gives you linearizability for free.** A single leader gives a total order for *writes*, but if reads are served from followers (or even from the leader without a lease/quorum check during a partition), you can still return stale values. Linearizable reads require extra care (leader leases, read quorums, or `sync`).

11. **Overlooking that a "linearizable" read can still be stale mid-partition without fencing.** A former leader that has not yet noticed it was deposed can serve stale linearizable-looking reads. Fencing tokens / leader leases (Phase 4) are required to prevent this.

12. **Treating monotonic reads and read-your-writes as the same guarantee.** They constrain different things — reads-vs-reads versus reads-vs-own-writes. A system can provide one without the other, and the anomalies they prevent are distinct.

13. **Assuming causal consistency handles concurrent writes for you.** Causal consistency orders *causally related* operations but says nothing about *concurrent* ones — those still diverge and must be merged (LWW, version vectors, or CRDTs). Causal consistency is not a substitute for conflict resolution; it only reduces how often conflicts occur.

14. **Conflating "the database is consistent" with "my invariant holds."** Even linearizability guarantees only single-object real-time ordering; a multi-object invariant (e.g., "the sum of two balances is constant") requires *transactional* isolation, not just single-object consistency. Picking the right axis (consistency vs. isolation) for your invariant is essential.

15. **Benchmarking under no faults and calling it done.** A system's *typical* behavior tells you almost nothing about the anomalies its model permits, which surface only under concurrency, partitions, and skew. A clean benchmark on a healthy network is not evidence of correctness; it is evidence you have not yet triggered the permitted anomalies.

A closing observation ties the list together: almost every pitfall above is a case of *assuming a stronger guarantee than you were given*. The store did exactly what its contract said; the bug was in the engineer's mental model of that contract. This is why reading the consistency model precisely — and writing down, per operation, what you are relying on — is not bureaucratic ceremony but the single most effective defense against the entire category of consistency bugs.

---

## 9. Best practices & when to use vs. not

Good practice with consistency models is mostly about *choosing the weakest model that still prevents the anomalies your application actually cares about* — and then implementing it deliberately rather than accepting a default. The guidance below distills the file into actionable rules.

The governing principle deserves emphasis because it inverts a common instinct: the goal is the *weakest* adequate model, not the strongest available one. Stronger models are more expensive and less available, so every unit of strength you demand beyond your actual requirements is pure cost with no benefit. The skilled move is to start from "eventual consistency plus session guarantees" — cheap, available, fast — and *add* strength only where a specific, named anomaly would cause a specific, named harm. This is the opposite of the "make it all strongly consistent to be safe" reflex, and it produces systems that are both correct and fast, spending coordination exactly where it buys correctness and nowhere else.

### 9.1 Use a strong model (linearizable) when…
- Correctness depends on always reading the latest value: distributed locks, leader election, unique-ID allocation, configuration that gates behavior.
- You are coordinating other systems (ZooKeeper/etcd use cases) where a stale read causes a split-brain.
- The operation is rare and correctness-critical, so the coordination cost is affordable.
- You need a linearizable *compare-and-swap* to build higher-level primitives safely.

The common thread among these cases is that a stale read causes *irreversible* harm — a double-acquired lock, two nodes both believing they are leader, a duplicate unique ID. When the cost of an anomaly is catastrophic and unrecoverable, the coordination cost of linearizability is cheap by comparison, and the fact that these operations are typically *low-volume* (you elect a leader rarely, not on every request) makes the cost affordable. This is the profile that justifies strong consistency: rare, correctness-critical, and catastrophic-if-wrong.

### 9.2 Use causal consistency when…
- Users notice cause-before-effect violations (comments, replies, chat, collaborative editing) but you cannot afford linearizability's latency and unavailability.
- You are geo-distributed and want to stay available under partition (AP) while still feeling coherent.
- You can afford to attach dependency metadata (version vectors) to writes.

### 9.3 Use eventual consistency (with session guarantees) when…
- Availability and low latency dominate, and the data tolerates temporary divergence: shopping carts, view counts, "last seen," caches, analytics.
- You can express updates as CRDTs or provide an application-level merge for concurrent writes.
- You layer session guarantees on top so individual users still see coherent behavior.

The decisive question for eventual consistency is whether concurrent updates can be *merged* rather than *chosen between*. A view counter merges perfectly (sum the increments); a shopping cart merges reasonably (union the items, biasing toward keeping adds); a bank balance does *not* merge (you cannot union two divergent balances without losing money). When updates merge cleanly — ideally via a CRDT with a provably convergent merge (file 04) — eventual consistency is not a compromise but the *optimal* choice, delivering maximum availability and minimum latency with no correctness loss. When they do not merge, eventual consistency forces you into last-write-wins (silent data loss) or manual conflict resolution, and you should think hard before choosing it.

### 9.4 Avoid strong consistency when…
- The operation is high-volume and latency-sensitive and the data tolerates staleness.
- You need to remain available during partitions (an AP requirement).
- Cross-region round trips would dominate latency and a weaker model plus conflict resolution would suffice.

The strongest signal that you are over-using strong consistency is a latency profile dominated by cross-region coordination on operations that could tolerate staleness. If your p99 write latency is a cross-ocean round trip and the data is a view count or a cache entry, you are paying for a guarantee no one needs. The remedy is not to weaken *everything* — that reintroduces the anomalies strong consistency was preventing somewhere else — but to *audit per operation*, downgrading only those whose anomalies are harmless. This audit is a routine, high-return maintenance activity for mature distributed systems, and it is only possible for a team that can reason about which anomalies each operation can tolerate.

### 9.5 Tips
The tips below are the accumulated common sense of practitioners who have been burned by the pitfalls in §8. None of it is exotic; it is the set of habits that keep a replicated system both correct and fast, applied consistently.

- **Choose consistency per operation, not per system.** Demand linearizability for the few critical writes; use eventual/causal for the bulk.
- **Layer session guarantees** onto eventual stores to eliminate the anomalies users actually notice, cheaply.
- **State the model explicitly** at every API boundary and in every design doc — the model is a contract, and unstated contracts cause integration incidents.
- **Test with a checker** (Jepsen/Knossos-style) under fault injection; a model you cannot verify is a model you cannot trust.
- **Prefer bounded staleness over unbounded** where the system offers it, so staleness is monitorable and capped.
- **Never order cross-node writes by wall clock**; use logical clocks or bounded-uncertainty time.
- **Document the partition behavior** (CP or AP) so on-call engineers can reason during an incident.

### 9.6 A decision checklist
When choosing a model, walk this sequence. First, *does any client action depend on reading the absolute latest value?* If yes for a specific operation, that operation needs linearizability. Second, *would users notice cause-before-effect violations?* If yes, you need at least causal consistency. Third, *does the same user need to see their own writes and non-flickering reads?* If yes, add session guarantees. Fourth, *for everything else, is eventual consistency plus a merge function acceptable?* Usually yes — and that is where you get your availability and latency back. This four-question pass lets you apply strong consistency surgically instead of paying its cost everywhere.

### 9.7 Reading a system's guarantees before you build on it

Before committing to a database or service, spend real effort *decoding* its stated consistency guarantee, because the words are precise and the defaults are often the weakest option. Start by asking which model applies to *reads* versus *writes* separately — many systems (ZooKeeper, MongoDB) give different guarantees to each. Then ask what the *default* is, since defaults frequently favor performance (eventual) and you must opt in to strength. Then ask what happens *under partition* — CP or AP — because that determines your behavior during the one event you cannot prevent. Finally, ask whether the vendor's claims have been *independently verified* (a Jepsen analysis is gold); marketing "strong consistency" that has never been tested under fault injection deserves skepticism.

The discipline of decoding guarantees pays off most when integrating multiple systems. If service A is linearizable and service B is eventually consistent, a workflow spanning both is only as strong as its weakest link — and worse, the *composition* may violate guarantees each service individually honors, because most models are not composable. Writing down each dependency's model at the integration boundary turns a mesh of unstated assumptions into an explicit contract you can reason about, and it is the cheapest possible insurance against the cross-team integration incidents described in §3.8.

### 9.8 When to reach for a stronger primitive instead of a stronger model

Sometimes the right answer is not to strengthen the *global* consistency model but to reach for a *targeted* primitive that provides exactly the guarantee you need for one operation. A single linearizable compare-and-swap — offered by etcd, ZooKeeper, or a database's atomic operations — can enforce a critical invariant (unique username, leader election, one-time initialization) without making the *whole* store linearizable. Similarly, an idempotency key plus a deduplication table gives effectively-once semantics for a specific write without global coordination. These surgical primitives are almost always cheaper than upgrading the entire system's model, and recognizing when a problem needs *one strong operation* rather than *a strong system* is a hallmark of experienced design. The models tell you what you need; the primitives let you buy it in the smallest affordable unit.

---

## 10. Glossary

The terms below recur constantly in distributed-systems papers, documentation, and code. Aim not merely to recognize each definition but to attach both a picture and a mechanism to it, per the two-channel principle of §1.15. A term you can recite but cannot connect to a specification (what it guarantees) and a mechanism (how it is enforced) is not yet fully yours — and in this subject, half-understood vocabulary is exactly what leads to the mismatched-assumption bugs of §3.8.

| Term | Definition |
|---|---|
| **Consistency model** | A contract specifying which values reads may return given the history of writes |
| **History (trace)** | The record of all operations with invocation/response times and values |
| **Linearizability** | Strongest single-object model: operations appear atomic and respect real-time order |
| **Linearization point** | The single instant within an operation's interval at which it appears to take effect |
| **Sequential consistency** | A single total order respecting per-client program order, but not real time |
| **Causal consistency** | Causally related operations ordered everywhere; concurrent ones may differ |
| **Eventual consistency** | Replicas converge if writes stop; unbounded staleness meanwhile |
| **Strong eventual consistency (SEC)** | Replicas with the same update set are in the same state, order-independently |
| **Session guarantee** | A consistency promise scoped to a single client session |
| **Read-your-writes** | A client always sees its own prior writes |
| **Monotonic reads** | Successive reads by a client never go backward in time |
| **Monotonic writes** | A client's writes are applied in the order issued |
| **Writes-follow-reads** | A write is ordered after the write whose value the client just read |
| **Staleness** | How far behind real time a read is permitted to be |
| **Bounded staleness** | A model capping staleness to k versions or t seconds |
| **Single-copy illusion** | The appearance that many replicas behave as one atomic copy |
| **Happens-before (→)** | The causal ordering relation between operations |
| **Concurrent operations** | Operations with no happens-before relation in either direction |
| **Version vector** | Per-replica counters used to detect causal vs. concurrent writes |
| **Composability (locality)** | A property of a system holds if it holds for each object individually |
| **CAP theorem** | Under partition, choose consistency (linearizable) or availability, not both |
| **PACELC** | Extends CAP: else (no partition), trade latency vs. consistency |
| **Strict serializability** | Linearizability + serializability: the single-machine gold standard |
| **External consistency** | Spanner's term for (essentially) strict serializability across the globe |
| **Quiescence** | A period with no new writes, during which eventual consistency promises convergence |
| **Sequential specification** | The single-copy definition of how an object behaves, one operation at a time |
| **Safety property** | "Nothing bad ever happens"; violated at a finite point; checkable |
| **Liveness property** | "Something good eventually happens"; only refutable in the limit |
| **Linearization** | A total order of operations witnessing that a history is linearizable |
| **TrueTime** | Spanner's bounded-uncertainty clock enabling global external consistency |
| **Commit wait** | Spanner's technique of waiting out clock uncertainty before committing |
| **Read repair** | Fixing a stale replica detected during a quorum read |
| **Anti-entropy** | Background reconciliation of divergent replicas |
| **Fencing token** | A monotonic token that lets a resource reject a stale leader's requests |
| **Stale read** | A read returning a value older than the latest completed write |
| **Session** | A sequence of operations by one client to which per-session guarantees apply |
| **Sticky routing** | Pinning a client's requests to a fixed replica to preserve session guarantees |
| **Convergence** | The property that replicas reach the same state given the same updates |

The glossary is worth revisiting after each of the later files, because many of these terms — read repair, anti-entropy, fencing tokens, convergence — are *mechanisms* whose full treatment lives in files 02–04. Encountering them here, attached to the *specification* they serve, gives you a place to hang the detail when you meet it. A term you can define but not connect to both a specification and a mechanism is not yet fully yours; the two-channel habit of §1.15 applies to vocabulary as much as to concepts.

---

## 11. Further reading

- **Herlihy & Wing (1990), "Linearizability: A Correctness Condition for Concurrent Objects"** — The paper that defined linearizability; the source of the formal framing in §1.4.
- **Lamport (1979), "How to Make a Multiprocessor Computer That Correctly Executes Multiprocess Programs"** — Defines sequential consistency.
- **DeCandia et al. (2007), "Dynamo: Amazon's Highly Available Key-value Store"** — The AP/eventual-consistency landmark (case study 2).
- **Lloyd et al. (2011), "Don't Settle for Eventual: Scalable Causal Consistency for Wide-Area Storage with COPS"** — The causal-consistency-at-scale paper (case study 4).
- **Corbett et al. (2012), "Spanner: Google's Globally-Distributed Database"** — TrueTime and external consistency (case study 3).
- **Terry et al. (1994), "Session Guarantees for Weakly Consistent Replicated Data"** — The origin of the four session guarantees.
- **Gilbert & Lynch (2002), "Brewer's Conjecture and the Feasibility of Consistent, Available, Partition-Tolerant Web Services"** — The formal proof of CAP.
- **Abadi (2012), "Consistency Tradeoffs in Modern Distributed Database System Design"** — Introduces PACELC.
- **Bailis et al. (2013), "Highly Available Transactions: Virtues and Limitations"** — Maps which models are achievable while staying available.
- **Kleppmann (2017), "Designing Data-Intensive Applications", Chapter 5 & 9** — The best practitioner-oriented treatment of replication and consistency.
- **Viotti & Vukolić (2016), "Consistency in Non-Transactional Distributed Storage Systems"** — An encyclopedic survey mapping over 50 consistency models.
- **The Jepsen analyses (jepsen.io)** — Empirical consistency testing of real databases; invaluable for seeing which systems actually deliver their claimed models.

Use this list by goal. For the *definitions*, go to the original Herlihy–Wing and Lamport papers — they are short and foundational. For *practitioner intuition*, Kleppmann's DDIA Chapter 5 is unmatched and should be read first if you want one source. For *why strong consistency is expensive*, the CAP proof (Gilbert & Lynch) and PACELC (Abadi) are essential. For *what real systems actually do*, the Dynamo and Spanner papers are the two poles of the design space, and the Jepsen analyses show whether systems live up to their claims under fault injection. The Viotti–Vukolić survey is the reference to reach for when you encounter an unfamiliar model name and need to place it precisely in the hierarchy.

---

## 12. Test your understanding

Work these without looking back first, then check yourself. The questions escalate from conceptual (do you have the *why*?), through applied (can you *use* the ideas on a realistic setup?), to interview-grade (can you give the crisp, out-loud explanation a technical discussion demands?) and advanced (can you *prove* and *connect*?). Expandable answers are provided — resist peeking until you have committed to an answer, because the struggle to decide a history's legality or justify a model choice is where the learning actually happens.

### Conceptual questions

1. State the two conditions a history must satisfy to be linearizable, and explain which one sequential consistency drops.

<details><summary>Answer</summary>
A history is linearizable if there is a total order of operations that (1) is consistent with the single-copy sequential specification (reads return the latest write in that order) and (2) respects real-time ordering (if A completes before B is invoked, A precedes B). Sequential consistency drops condition (2), the real-time constraint, keeping only that the order respects each client's own program order. Hence "linearizability = sequential consistency + real-time ordering."
</details>

2. Why is eventual consistency a *liveness* property rather than a *safety* property, and why does that distinction matter?

<details><summary>Answer</summary>
Safety says "nothing bad ever happens"; liveness says "something good eventually happens." Eventual consistency promises replicas will *eventually* converge (a good thing happening eventually) but forbids nothing in the meantime — arbitrary staleness and reordering are allowed. It matters because you cannot rely on eventual consistency to *prevent* any specific anomaly at any specific time; you can only rely on convergence given quiescence, which may never arrive under continuous writes.
</details>

3. Explain the difference between read-your-writes and monotonic reads with a concrete example of a system that provides one but not the other.

<details><summary>Answer</summary>
Read-your-writes constrains a client's reads relative to its own *writes* (you always see your own update). Monotonic reads constrains a client's successive *reads* relative to each other (reads never go backward). A system could pin each write's author to a fresh replica for their next read (read-your-writes) yet let a read-only client bounce between replicas of different freshness (violating monotonic reads). They are independent guarantees preventing distinct anomalies.
</details>

4. Why is linearizability composable while sequential and causal consistency are not, and why is composability valuable?

<details><summary>Answer</summary>
Linearizability is a *local* property: because each operation has a real-time linearization point, combining objects each of which respects real time yields a system that respects real time overall. Sequential/causal consistency lack real-time anchoring, so two individually-consistent objects can be combined into a system with no single consistent order across them. Composability is valuable because it lets you build large systems from small verified pieces and reason locally rather than globally.
</details>

### Applied questions

5. A user reports that after saving their profile, a refresh sometimes shows the old profile. Name the violated guarantee and describe two ways to fix it.

<details><summary>Answer</summary>
Read-your-writes is violated — the refresh read hit a replica lacking the user's write. Fixes: (1) route the user's reads to a replica known to hold their writes (e.g., sticky routing to the leader or to the replica that accepted the write); (2) have the client carry the version of its last write and require reads to meet or exceed it (`ReadAtLeast`), redirecting or waiting if the contacted replica is behind.
</details>

6. Given N=5 replicas, what R and W give read-your-write overlap, and does that overlap alone guarantee linearizability?

<details><summary>Answer</summary>
Any R, W with R + W > 5 gives overlap — e.g., W=3, R=3, or W=4, R=2. The overlap guarantees a read touches at least one replica that saw the latest write. But overlap alone does *not* guarantee full linearizability: concurrent writes and read-repair timing can still admit anomalies (e.g., reads during an in-flight write, non-monotonic reads across successive quorum reads). Extra mechanisms (synchronous read repair, versioning) are needed to close the gap.
</details>

7. Trace whether this single-register history (initial x=0) is linearizable: A writes x=1 [t=1,t=4]; B reads x=0 [t=2,t=3].

<details><summary>Answer</summary>
Yes, it is linearizable. B's read [t=2,t=3] *overlaps* A's write [t=1,t=4], so a linearization may place the read *before* the write, in which case the read legally returns the old value 0. Linearization: B:R=0, then A:W(x=1). Overlapping operations are free to be ordered either way, so a stale-looking read during an overlapping write is legal.
</details>

### Interview questions

8. Your team is choosing a consistency model for a globally-distributed comment system. Walk through the decision and justify your recommendation.

<details><summary>Answer</summary>
Comments have strong causal relationships (a reply must never precede its parent), which users notice instantly, so *causal consistency* is the floor. Linearizability would prevent the anomaly too but at the cost of cross-region latency and unavailability under partition — unjustified for a comment system where availability matters more than real-time global ordering. So recommend *causal consistency* (track dependencies with version vectors, buffer writes until dependencies arrive), layered with *session guarantees* (read-your-writes so a user sees their own comment immediately, monotonic reads so the thread never flickers). Reserve any linearizable operations for rare correctness-critical actions (e.g., unique-slug allocation). This gives coherent UX, availability under partition, and low latency — the weakest model that prevents the anomalies that matter.
</details>

### Advanced / stretch questions

9. Prove that linearizability is composable (a local property) while sequential consistency is not, and explain why this matters for building large systems.

<details><summary>Answer</summary>
Composability of linearizability follows from real-time anchoring: if each object is linearizable, each operation has a linearization point in real time within its interval; ordering all operations across all objects by those real-time points yields a global order that respects real time and each object's sequential specification, so the whole is linearizable. Sequential consistency lacks real-time anchoring — each object may pick a *different* logical ordering, and there is no shared clock to reconcile them, so two sequentially-consistent objects can combine into a system with no single order respecting both. It matters because composability lets you verify components in isolation and get whole-system correctness for free; without it, you must reason about global interactions, which does not scale.
</details>

10. Explain why bounded staleness is sometimes preferable to *both* strong and eventual consistency, and what it costs to implement.

<details><summary>Answer</summary>
Bounded staleness caps how far a read may lag (k versions or t seconds), turning staleness from an unbounded unknown (eventual) into a monitorable service-level objective, without paying linearizability's cross-region coordination on every operation (strong). It is preferable when the application can tolerate *some* staleness but needs a *guaranteed ceiling* — e.g., a dashboard that may be a few seconds behind but never minutes. Implementation cost: replicas must track their lag against the latest write and refuse or redirect reads that exceed the budget, which requires propagating "latest version exists" information promptly and adds a freshness check to the read path — cheaper than consensus, more than pure eventual.
</details>

11. A system claims "linearizable reads" but serves them from a leader without a lease. Construct a history where this produces a stale read, and name the fix.

<details><summary>Answer</summary>
Suppose leader L1 is partitioned from the majority at t=0 but does not yet know it. The majority elects L2 at t=5, and a client writes x=1 to L2 (committed) at t=6. At t=7 a client reads from L1, which still believes it is leader and returns the old x=0 — a stale read, violating linearizability, because a completed write (x=1 at t=6) precedes this read (t=7) in real time yet is not reflected. The fix is a *leader lease* (or a read quorum): L1 must confirm it is still leader — either by holding a time-bounded lease it renews via the majority, or by contacting a read quorum — before serving a linearizable read, so a deposed leader cannot answer from stale local state.
</details>

---

## 13. Hands-on exercises

Reading builds recognition; implementing builds understanding. Do these in Go or Python, and verify with fault injection where possible. The exercises are ordered to take you from a single checker (encoding one definition precisely) to a full tunable-consistency store and finally to empirically classifying a real database — the same path from specification to mechanism to measurement that the whole file traces. When your implementation disagrees with your hand-traced expectation, treat that disagreement as a puzzle to solve rather than a nuisance to ignore; those disagreements are almost always where the deepest lessons about the models hide.

### Exercise 1 — Starter: a linearizability checker for one register
Implement the brute-force checker from §5.2 and feed it the histories from §5.3 and §7b. Verify it labels each correctly. *Why this matters:* implementing the checker forces you to encode the definition precisely, and running it on hand-traced histories confirms your understanding matches the math. Extend it to print the *witnessing* linearization when one exists.

### Exercise 2 — Intermediate: implement all four session guarantees
Build a client-side session wrapper (over a simple two-replica store with tunable lag, §5.7) that provides read-your-writes, monotonic reads, monotonic writes, and writes-follow-reads via version tokens. *Why this matters:* session guarantees are the pragmatic workhorse of real systems, and building them reveals that all four reduce to "carry a freshness token and require the store to meet it." Test each guarantee by injecting lag and asserting the anomaly does *not* occur.

### Exercise 3 — Intermediate: version vectors and causal delivery
Implement version vectors (§5.5) and a replica that *buffers* incoming writes until their causal dependencies have been applied, then releases them. Feed it a reordered stream (reply arriving before post) and verify the replica reorders correctly. *Why this matters:* this is the core mechanism of causal consistency, and seeing a buffered reply "wait" for its post makes the DAG picture of §6.3 concrete.

### Exercise 4 — Advanced: a mini Jepsen-style consistency test
Build a harness that runs concurrent random operations against your two-replica store under injected partitions, records the history, and checks it against sequential and causal consistency. *Why this matters:* this is how real systems are validated. You will discover anomalies you did not anticipate, and you will learn that "does it work?" is the wrong question — "which histories can it produce, and are they all legal?" is the right one.

### Exercise 5 — Project: a tunable-consistency key-value store
Build a leaderless key-value store with configurable N/R/W and pluggable consistency (eventual, quorum-strong, causal). Expose a per-operation consistency level like Cassandra. Measure the latency of each level under normal operation and under partition. *Why this matters:* this capstone integrates the whole file — you implement the mechanisms (quorums, version vectors, read repair) and *measure* the cost/consistency trade the theory predicts, turning the abstract hierarchy into a latency graph you produced yourself.

### Exercise 6 — Bonus: classify a real database with a Jepsen-style probe
Pick a real database you can run locally (etcd, MongoDB, Cassandra), configure it at two different consistency settings, and write a small harness that issues concurrent operations under an injected partition (using `iptables`/`tc` or a proxy), records the history, and checks it for stale reads and causal violations. *Why this matters:* this is the ultimate test of understanding — taking a real, production-grade system and empirically determining *which model it actually delivers* under faults, rather than which model its docs claim. You will likely find that the default setting is weaker than you assumed, and that changing the setting changes both the observed anomalies and the latency, making the entire theory of this file tangible on a system real teams depend on.

---

## 14. Common misconceptions

Each misconception below is one that trips up even experienced practitioners, usually because a half-truth is more dangerous than an obvious falsehood. The ❌/✅ format contrasts the tempting wrong belief with the correct nuance. Read them slowly; if any "wrong" version sounds reasonable to you, that is precisely the belief most worth correcting — and quite possibly the source of a latent bug in something you have already shipped.

### Misconception 1: Eventual consistency means data converges quickly
- ❌ **Wrong:** "Eventual" means replicas sync within a second or two.
- ✅ **Right:** Eventual consistency places *no bound* on convergence time. Under partition or heavy load it can take minutes or hours, and if writes never stop, the promised convergence may never be observed for a given key. Design for unbounded staleness; the fast convergence you see in testing is typical behavior, not a guarantee.

### Misconception 2: Linearizability and serializability are the same thing
- ❌ **Wrong:** Both are "the strongest consistency," so they mean the same.
- ✅ **Right:** They are different axes. Linearizability is about *single-object* real-time ordering across replicas; serializability is about *multi-object transactions* interleaving as if serial. A system can be one without the other. Their combination is *strict serializability*, which is strictly stronger than either alone.

### Misconception 3: A single leader automatically gives linearizable reads
- ❌ **Wrong:** Route all writes through one leader and reads are linearizable.
- ✅ **Right:** A leader gives a total *write* order, but reads from followers can be stale, and even reads from a *former* leader (deposed during a partition but not yet aware) can be stale. Linearizable reads require a leader lease, a read quorum, or a `sync` — extra mechanism beyond simply having a leader.

### Misconception 4: Stronger consistency is always the safer choice
- ❌ **Wrong:** When in doubt, pick the strongest model; it can only help.
- ✅ **Right:** Over-strong consistency has real costs: higher latency always, and *unavailability* during partitions (CP). Demanding linearizability where causal or eventual would suffice can take your system down during a partition it would otherwise have survived. The safe choice is the *weakest* model that prevents the anomalies you actually care about.

### Misconception 5: Providing read-your-writes makes the system causally consistent
- ❌ **Wrong:** Once each session sees its own writes, causality is preserved globally.
- ✅ **Right:** Session guarantees are *per session*. Two different clients can still observe operations in mutually inconsistent orders, and cause-before-effect can be violated *across* sessions. Read-your-writes eliminates one specific single-session anomaly; global causal consistency requires tracking the happens-before relation across *all* clients, typically with version vectors.

---

## 15. Summary and connections

This file set out to install the vocabulary and the reasoning habits that the rest of the phase depends on, and it is worth restating the destination now that the journey is complete. You should be able to take any small history, decide its legality under each model by hand, place it in the correct ring of the hierarchy, name the anomaly that separates adjacent rings, and identify the mechanism that would prevent it. That end-to-end capability — from a raw trace to a specification verdict to a mechanism — is the working fluency the file aims for, and everything below is a compression of the path to it.

A consistency model is the contract that says which values a read may return, and this file has developed the four core models — linearizable, sequential, causal, eventual — plus the session guarantees that pragmatically bridge them. The single organizing idea is the *single-copy illusion*: linearizability preserves it fully (including real time), sequential consistency preserves a single agreed order without real time, causal consistency preserves only cause-before-effect, and eventual consistency preserves the illusion only during quiescence. Strength means "fewer legal histories," which is why stronger models are easier to program against and harder — costlier in latency and availability — to implement. That inversion, and the CAP/PACELC trades that formalize it, is the beating heart of the whole subject.

The connections forward are direct and constant. **Replication strategies** (file 02) are the *mechanisms* that deliver copies, and each — single-leader, multi-leader, leaderless — can offer some models and not others; you will now be able to ask "what consistency can this strategy provide?" and answer precisely. **Quorums** (file 03) are the tuning layer that lets leaderless stores approximate linearizability via R + W > N, a mechanism previewed in §5.9 whose limits you now understand. **Conflict resolution and CRDTs** (file 04) are how eventual consistency is made *correct* — strong eventual consistency via order-independent merges — turning the weakest model from a liability into a well-defined, convergent guarantee. And **consensus** (Phase 4) is the coordination machinery that *implements* linearizability, the strong end of the hierarchy this file mapped.

A second organizing idea worth carrying forward is the *two-channel habit* of §1.15: for every consistency question, hold both the specification (what histories are legal) and the mechanism (what machinery enforces it) in mind at once. The specification tells you what you want; the mechanism tells you how to get it and at what cost. Files 02, 03, and 04 are, in effect, extended studies of specific mechanisms — leaders and logs, quorums and repair, merges and lattices — each connected back to the specifications this file defined. When you can name, for any mechanism, the exact model it delivers and the exact anomalies it still permits, you have the fluency that lets you design rather than merely use.

If you take away one habit, let it be *thinking in histories*. A consistency model is a predicate on histories; a violation is a single illegal history; a proof of correctness is showing all histories are legal. Every time you meet a new system, ask "what histories can it produce, and which model classifies them all as legal?" That question — not "is it consistent?" but "*which* consistency, verified against which histories, under which faults?" — is the mark of someone who reads distributed systems rather than merely uses them. The models are the durable, decades-stable vocabulary that will outlive every particular database you touch, which is exactly why they come first.

---

## 16. Notation / quick reference

Consistent notation prevents confusion; the conventions used throughout this file are collected here for quick reference. When reading distributed-systems papers, be alert that other authors may use different symbols or reverse conventions, but the *meaning* of these operations and orderings is universal; translating an unfamiliar paper's notation into the conventions below is a good first step toward understanding it.

Keep this reference handy while working the exercises and while reading the next three files; the same symbols recur throughout the phase, and having them at your fingertips lets you focus on the ideas rather than the notation.

- **W(x=v)** — a write of value v to object x.
- **R(x)=v** — a read of object x returning value v.
- **A → B** — A happens-before B (A causally precedes B).
- **A ‖ B** — A and B are concurrent (no happens-before either way).
- **[t_inv, t_resp]** — an operation's interval from invocation to response.
- **Linearization point** — the single instant in [t_inv, t_resp] at which an op appears to take effect.
- **N / R / W** — replica count, read quorum size, write quorum size.
- **R + W > N** — the quorum-overlap condition (previewed here, developed in file 03).
- **VV** — a version vector, a map replica-id → counter.
- **CP / AP** — the CAP choice: consistent-under-partition vs. available-under-partition.
- **SEC** — strong eventual consistency (order-independent convergence).

The operation-interval notation deserves one more note, because it is the crux of every check: an operation is a *bar* on a timeline from invocation to response, not a point. Two bars that overlap may be linearized in either order; a bar entirely after another is forced to come later. Almost every linearizability question reduces to reading the overlap structure of these bars, so training yourself to sketch operations as intervals — never as instants — is the single most useful notational habit for this subject.

A quick strength ladder, strongest to weakest: **strict serializability → linearizable → sequential → causal → eventual**, with **session guarantees** (read-your-writes, monotonic reads, monotonic writes, writes-follow-reads) forming a per-session side branch that approximates causal consistency within one client. When reading a paper or a database's docs, translate its claims into this ladder first; that single act tells you what to rely on and what to guard against, regardless of the system's implementation.

Finally, remember the one-line summaries you can carry everywhere: linearizable = "one copy, real time"; sequential = "one order, no real time"; causal = "cause before effect"; eventual = "converges if writes stop." Attached to each, keep the cost: linearizable is CP and slow, causal and eventual are AP and fast, and session guarantees are the cheap way to make the fast models feel coherent to each individual user. Those summaries, plus the habit of thinking in histories, are enough to reason your way through almost any consistency question you will meet.

---

## 17. Quick self-assessment checklist

Before considering this topic mastered, confirm you can do each of the following from memory, without looking anything up. If any item is shaky, revisit the corresponding section — the numbers in parentheses point you there.

- State the two conditions for linearizability and identify which one sequential consistency drops (§1.4, §1.5).
- Given a small single-register history with times, decide by hand whether it is linearizable, and if not, why (§5.2, §7b).
- Explain why eventual consistency is a liveness property and what that implies for testing (§1.7, §1.12).
- Name all four session guarantees and the specific anomaly each prevents (§1.8, §4.2).
- Distinguish consistency (single-object, replicated) from isolation (multi-object, transactional) (§1.1, §4.3).
- Explain why linearizability is composable but sequential/causal are not, and why it matters (§1.4, §12 Q9).
- Describe how version vectors detect concurrent versus causally-ordered writes (§5.5).
- State the CAP trade precisely (it applies *during a partition*) and extend it to PACELC (§1.13).
- Explain why linearizability needs real (physical) time while causal consistency needs only logical time (§1.14).
- Decode a vendor's "strong consistency" claim into a precise model and know which question to ask to disambiguate it (§9.7).
- Sketch the nested-sets hierarchy and place an arbitrary trace in the correct ring (§6.1, §7d).
- Give the mechanism that approximates linearizability in a leaderless store and name its limits (§5.9).

If you can do all twelve fluently — especially deciding legality of a history by hand and placing traces in the hierarchy — you have the working, two-channel fluency this file aims to build, and you are ready to connect these specifications to the mechanisms of replication, quorums, and CRDTs in the files that follow.

If several items are shaky, resist the temptation to move on; the later files assume this vocabulary as bedrock, and a weak foundation here will make replication, quorums, and CRDTs feel like a disconnected list of tricks rather than a coherent set of mechanisms each targeting a specific point on the hierarchy you now understand. The highest-return use of your time, if the checklist reveals gaps, is to redo the hand-tracing exercises of §7b and §7d until deciding a history's legality is automatic — that single skill unlocks everything else, because every mechanism in the phase is ultimately judged by the histories it produces and the model those histories satisfy.

