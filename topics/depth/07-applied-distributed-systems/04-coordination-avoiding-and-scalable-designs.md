# 04 — Coordination-Avoiding and Scalable Designs

> **Mental model:** Think of coordination as a *conference call that everyone must join before anyone is allowed to speak*. Every time a node wants to make a decision that could conflict with another node's decision, it has to dial into the call, wait for the others to pick up, agree on whose turn it is, and only then act. The call is expensive: it costs a network round trip, it stalls if even one participant is unreachable, and it means the whole system can only move as fast as its slowest, most distant member. Coordination-avoiding design is the discipline of asking, for each operation, *"does this really need the conference call, or can this node just act locally and reconcile later?"* The astonishing result at the heart of this chapter — the CALM theorem — is that there is a precise mathematical answer to that question: an operation can safely skip the call if and only if it is *monotonic*, meaning that learning more facts never forces you to retract a conclusion. Everything else — sharding, escrow, cell-based architecture, CRDTs — is engineering machinery for reshaping your workload so that as much of it as possible falls on the "no call needed" side of that line.

> **A second analogy:** Imagine a chain of neighborhood lemonade stands run by cousins who can only mail each other letters, and the letters sometimes arrive late, out of order, or in duplicate. If the rule is "each stand keeps its own running tally of cups sold, and once a month we add all the tallies together," the cousins never need to phone one another before making a sale — each tally only ever *grows*, and adding grow-only tallies in any order gives the same grand total. That is a monotonic, coordination-free design. But if the rule is instead "there is exactly one commemorative golden cup in the whole franchise, and whoever sells it gets a bonus," then two cousins who both believe they still have the golden cup can each sell it, and no amount of clever letter-merging can undo the fact that two customers now hold the same unique prize. That operation is *non-monotonic*: a local "yes" can be invalidated by a fact arriving from elsewhere, so the cousins genuinely must coordinate — phone first, sell second — on that one operation, even while everything else stays coordination-free. This chapter is about telling those two situations apart with rigor and building systems that coordinate *only* where the golden cup lives.

### Prerequisites
- Consistency and replication models (linearizable, sequential, causal, eventual)
- The CAP theorem and PACELC (consistency vs. availability vs. latency tradeoffs)
- Conflict-free Replicated Data Types (CRDTs) and their merge semantics
- Quorum replication and the `R + W > N` overlap rule
- Basic Go concurrency: goroutines, channels, `context.Context`, `sync` primitives
- Logical clocks (Lamport, vector) and happens-before causality

### Builds toward
- Designing distributed data stores that scale horizontally without global locks
- Multi-region and geo-distributed systems that stay available under partition
- Transaction protocols that minimize or eliminate two-phase commit
- CRDT-based collaborative applications and offline-first mobile sync
- Cell-based and shard-per-tenant architectures for blast-radius containment
- Reasoning tools (CALM, I-confluence) for auditing which parts of a design must coordinate

The "builds toward" list is not exhaustive. The single idea in this chapter — that coordination is a *cost you pay only when the logic is non-monotonic* — recurs in almost every large-scale system design decision you will ever make. Once you internalize the CALM theorem and invariant confluence, you will find yourself instinctively auditing every new feature request with the question "is this monotonic?" and, if not, "can I make it monotonic, or must I pay for coordination here?" That instinct is worth more than any single algorithm, because it tells you *where* to spend your coordination budget rather than spreading it thinly and slowly across the whole system.

---

## 1. What is it?

### 1.1 Definition and scope

**Coordination-avoiding design** is the practice of building distributed systems in which nodes make progress *without* first synchronizing with one another, wherever it is safe to do so, and in which the necessary synchronization is confined to the smallest possible set of operations. "Coordination" here has a precise operational meaning: it is any mechanism that forces one node to *wait* for information from another node before it may commit an action. Distributed locks, consensus rounds, two-phase commit, leader-based serialization, and quorum reads that must observe the latest write are all forms of coordination. Each of them inserts a blocking dependency between an action and a remote fact, and that dependency is the source of latency, of unavailability under partition, and of throughput ceilings.

The reason this is a distinct and important discipline — rather than just "use fewer locks" — is that there turns out to be a *theorem* that tells you exactly which operations can be made coordination-free and which cannot. That theorem is the **CALM theorem** (Consistency As Logical Monotonicity), articulated by Joseph Hellerstein and Peter Alvaro. It states, roughly, that a program has a consistent, coordination-free distributed implementation *if and only if* it is monotonic. This is a remarkable result because it converts a fuzzy engineering judgment ("do I need a lock here?") into a checkable mathematical property ("is this logic monotonic?"). Much of this chapter is devoted to understanding what monotonicity means, how to recognize it, and how to reshape non-monotonic workloads into monotonic ones where possible.

It is worth situating coordination avoidance against the two adjacent bodies of theory you have already met. The **CAP theorem** tells you that under a network partition you must choose between consistency and availability; **PACELC** extends this to say that even in the *absence* of a partition you trade latency against consistency. Both are statements about the *cost* of coordination. CALM and invariant confluence are the complementary, constructive statements about *when you can avoid paying that cost at all*. CAP says "if you insist on strong consistency, here is what it costs you"; CALM says "here is precisely which programs let you have consistency *and* availability *and* low latency simultaneously, because they never needed coordination in the first place." The two viewpoints are not in tension — they are the pessimistic and optimistic halves of the same coin.

There is a subtle but crucial distinction to draw at the outset between *avoiding coordination* and *weakening consistency*. A naive reading of "coordination-free" is "eventually consistent, so occasionally wrong." That reading is wrong and dangerous. The entire point of the CALM theorem is that for monotonic programs, coordination-free execution is not a weaker approximation of the correct answer — it *is* the correct answer, guaranteed to converge to exactly the outcome a coordinated execution would have produced, regardless of message order, duplication, or delay. Coordination avoidance done properly gives you full correctness with no compromise. It is only when you try to apply it to *non-monotonic* logic that "coordination-free" degrades into "sometimes wrong," and the discipline of this chapter is precisely about not making that mistake.

Finally, note that coordination avoidance is a *spectrum*, not a binary. Real systems are almost never entirely coordination-free, because almost every real application has at least one non-monotonic invariant somewhere — a uniqueness constraint, a non-negative balance, a referential integrity rule. The engineering goal is not zero coordination but *minimal* coordination: identify the genuinely non-monotonic islands, coordinate only there, and let the vast monotonic majority of the workload run fast, available, and local. A well-designed system looks like a large coordination-free ocean dotted with a few small, carefully-fenced coordinated islands.

It helps to distinguish coordination avoidance from several adjacent ideas it is often confused with, because the confusion leads to muddy thinking. It is *not* the same as "lock-free programming," which is about avoiding blocking synchronization *within* a single machine's memory using atomic instructions — a related spirit at a different scale. It is *not* the same as "asynchronous programming," which is about not *blocking a thread* while waiting, but says nothing about whether a cross-node dependency exists (an async call that awaits a remote quorum still coordinates; it just does not tie up a thread while doing so). It is *not* the same as "eventual consistency," which is a *consistency model* (a statement about what reads may observe), whereas coordination avoidance is a *design discipline* (a statement about which operations block on remote nodes). And it is *not* the same as "sharding" or "horizontal scaling," which distribute *data* across machines but do nothing by themselves to remove the cross-machine *dependencies* that coordination introduces — a sharded system can still coordinate heavily. Coordination avoidance is a distinct concept: the deliberate elimination of *blocking cross-node dependencies* from operations wherever the logic's monotonicity permits. Keeping it distinct from these neighbors prevents the common error of believing you have "avoided coordination" merely because you went async, or sharded, or accepted eventual consistency, when in fact a blocking cross-node dependency still lurks on your critical path.

The scope of this chapter is deliberately the *design-level* concern: how to decide where coordination is needed and how to structure a system to minimize it. It is not a catalog of coordination *mechanisms* (consensus algorithms, lock services, transaction protocols) — those are covered elsewhere in this curriculum — but rather the meta-discipline of deciding *when* to reach for them. Think of the coordination mechanisms as expensive, powerful tools, and this chapter as the guide to using them sparingly and precisely. A carpenter who understands joinery well enough to use fewer nails builds stronger furniture; an engineer who understands monotonicity well enough to use less coordination builds faster, more available, more scalable systems. The mechanisms are necessary and this chapter does not disparage them; it teaches the judgment of *where* they are truly required, which is the judgment that separates systems that scale from systems that stall.

### 1.2 The cost of coordination: latency

Before enumerating the three costs individually, it is worth stating why coordination has a cost *at all*, at the most fundamental level. Coordination is, in essence, the act of *establishing a shared fact* between physically separate machines that can only communicate by sending messages over an unreliable, finite-speed medium. Establishing a shared fact requires at minimum a message to travel from one machine to another and — for the sender to *know* the fact is shared — an acknowledgment to travel back. That round trip is irreducible: it is bounded below by the speed of light over the physical distance, and it can fail entirely if the medium is disrupted. Every cost of coordination flows from this single physical reality. Latency is the *time* the round trip takes. Availability loss is what happens when the round trip *cannot complete* because the medium is disrupted. The throughput ceiling is what happens when *many* operations must all wait their turn to establish shared facts through the same channel. Coordination avoidance, at bottom, is the art of *not needing to establish shared facts* — of arranging your computation so that each machine can reach the correct conclusion from what it already knows locally, without waiting to learn what other machines know.

The most immediate cost of coordination is **latency**. Any operation that must consult a remote node before committing pays at least one network round trip — and often several. Within a single datacenter a round trip is on the order of half a millisecond; across a continent it is tens of milliseconds; between continents it is well over a hundred milliseconds. These numbers are floors set by physics: the speed of light in fiber is roughly two-thirds of the speed of light in vacuum, so a round trip from New York to Sydney can never be faster than about 160 milliseconds no matter how much money you spend on hardware. Coordination that spans regions therefore imposes a latency floor that no amount of engineering can lower, because you cannot outrun light.

Consider what this means for a user-facing operation with a strict latency budget. If a checkout must complete in 200 milliseconds and you have chosen a design that requires two coordinated cross-region round trips (say, a two-phase commit across three regions), you have already spent most or all of your budget on coordination alone, before doing any actual work. This is why latency-sensitive systems relentlessly push coordination *off the critical path*: they arrange for the hot-path operation to be answerable locally, and they push any necessary global reconciliation into the background where its latency does not block the user. Escrow and reservation techniques, covered in §5.5, are precisely this move applied to inventory and rate-limiting.

The multi-region case sharpens the latency argument to the point of being decisive rather than merely important. Within a single datacenter, coordination costs sub-millisecond round trips, which many operations can absorb without a user noticing — over-coordination there is wasteful but survivable. Across regions, the physics changes the calculus entirely: a single cross-region coordination costs tens to over a hundred milliseconds, and human users perceive delays above roughly 100 milliseconds as sluggishness. A design that coordinates across regions on the hot path is therefore not merely suboptimal; it is often *unshippable*, because it cannot meet the latency expectations users have for interactive software. This is why the move to multi-region deployment — increasingly mandatory for latency (serving users near them) and disaster recovery (surviving a region loss) — acts as a forcing function for coordination avoidance: the wide-area latencies are so punishing that any coordination on the hot path becomes immediately visible as a product defect. Teams that were able to get away with lazy over-coordination in a single region find that the same design is untenable the moment they go multi-region, and are forced to confront which operations truly need cross-region coordination (very few, the genuinely global non-monotone ones) versus which can be served region-locally (nearly all of them, the monotone majority). Multi-region deployment, in this sense, is coordination avoidance's most effective teacher.

The latency cost compounds when coordination is *chained*. A single lock acquisition is one round trip; a distributed transaction that acquires several locks in sequence, then runs a two-phase commit, can be five or more round trips deep. Because these round trips are serialized — each depends on the previous one completing — their latencies add rather than overlap. A design that appears to have "just a bit of coordination" per step can accumulate a startling total latency once you count the full dependency chain. This is one reason experienced designers are suspicious of transactions that touch many shards: the coordination cost grows with the number of participants and the depth of the dependency graph.

> **Rule of thumb:** Every synchronous cross-node dependency on the critical path costs you at least one round-trip time (RTT). Within a datacenter that is sub-millisecond; cross-region it is tens to hundreds of milliseconds. Count the round trips in your hot path the way you would count allocations in a tight loop — because under load, they dominate.

There is a further, more insidious dimension to the latency cost: *tail latency*. The average round trip may be modest, but distributed coordination waits on the *slowest* participant, not the average one, and in any large system some fraction of requests are always slow — a garbage-collection pause, a momentarily overloaded disk, a transient network hiccup. When an operation must coordinate with several nodes, its latency is governed by the *maximum* of the participants' latencies, and the maximum of several draws from a long-tailed distribution is far worse than any single draw. This is the phenomenon Dean and Barroso called "the tail at scale": as you fan coordination out to more participants, your p99 and p999 latencies degrade dramatically even if the median stays flat. Coordination-free operations sidestep this entirely, because they wait on exactly one node — the local one — and are therefore immune to the tail-amplification that plagues fan-out coordination. When you hear that a system has "great average latency but terrible tail latency under load," coordination fan-out is very often the culprit.

It is worth internalizing that latency and the *number* of coordinating participants interact multiplicatively with the *depth* of the dependency chain. A single operation that coordinates with five participants across two sequential rounds does not cost you `5 + 2` round trips; it costs you two sequential waits, each governed by the slowest of five tail-prone participants. This is why the most effective latency optimization is almost never "make each round trip faster" (you are fighting physics) and almost always "remove round trips from the critical path" (you are changing the algorithm). Coordination avoidance is, in this framing, the most powerful latency optimization available, because it removes round trips wholesale rather than shaving milliseconds off each one.

### 1.3 The cost of coordination: availability

The second cost of coordination is **availability**, and it is the cost the CAP theorem is most directly about. When an operation must wait for a remote node, it cannot complete if that node is unreachable — whether because the node has crashed, or, more insidiously, because the network between you and the node has partitioned. Coordination therefore couples the availability of an operation to the availability of *every node it must coordinate with*. If an operation must contact a majority quorum, it survives a minority of failures but stalls if it cannot reach a majority. If it must contact *all* participants (as classic two-phase commit does), it stalls if *any single one* is unreachable — the blocking problem that makes 2PC notorious.

To make the availability point concrete with a worked scenario, imagine a checkout operation that, in a coordinated design, must synchronously contact an inventory service, a pricing service, a fraud service, and a payment service, all of which must respond for the checkout to succeed. Each is individually very reliable — say 99.9% available. But the checkout's availability is the *product*, `0.999⁴ ≈ 0.996`, or about 99.6% — roughly four times the downtime of any single dependency, because the checkout fails if *any one* of the four is down. Now imagine adding a fifth and sixth synchronous dependency; the availability erodes further with each. This multiplicative erosion is the hidden tax of synchronous coordination fan-out: your operation is only as available as the product of everything it must synchronously wait on, and products of numbers below one shrink fast. Coordination avoidance attacks this directly by making dependencies *asynchronous* (fire-and-reconcile) or *local* (escrow, cache) wherever the logic permits, so the checkout's availability decouples from the availability of services it no longer synchronously waits on.

The mathematics of this is unforgiving. Suppose each of `N` nodes is independently available with probability `p`. An operation that requires *all* `N` to respond is available only with probability `pⁿ`, which decays rapidly as `N` grows: even at a generous `p = 0.99`, requiring ten nodes drops availability to about 90%, and requiring a hundred drops it to about 37%. Coordination that fans out to many participants is thus fundamentally fragile, because it multiplies independent failure probabilities together. Coordination-free operations, by contrast, depend only on the local node: they remain available exactly as long as the node serving the request is up, entirely independent of the health of the rest of the cluster or the state of the network.

This is why coordination-free designs are the natural choice for systems that must stay available under partition — the "AP" corner of CAP. A shopping cart that a user must be able to add to even when a datacenter link is down cannot afford to coordinate on every add; it must accept the add locally and reconcile later. Amazon's original Dynamo made exactly this choice, prioritizing write availability so aggressively that it accepted the possibility of divergent replicas and pushed conflict resolution to read time. The business logic behind that choice is revealing: a cart that occasionally resurrects a removed item is a minor annoyance, but a cart that rejects an add because a server across the country is unreachable is lost revenue. The right consistency choice is a business decision informed by which failures the application can tolerate.

There is a subtle asymmetry between the availability of *reads* and *writes* under coordination that is worth drawing out, because it shapes many real designs. Coordinated reads and coordinated writes fail differently: a linearizable read must contact a quorum to be sure it sees the latest write, and a linearizable write must contact a quorum to be sure its effect is durable and visible; but the *consequences* of losing availability differ. A user who cannot read stale-but-available data is often more forgiving than a user whose write is rejected — losing your work is worse than seeing a slightly old value. This is why many systems that cannot fully avoid coordination will still *bias* toward accepting writes locally (coordination-free) and reconciling, while permitting reads to be served from any replica with a documented staleness bound. The design instinct is to protect write availability most fiercely, because a rejected write frequently means lost user intent that cannot be reconstructed, whereas a stale read is usually self-correcting on the next fetch.

The availability argument also explains why coordination *quorum size* is a first-class design knob. Requiring a bare majority (`⌊N/2⌋ + 1`) tolerates a minority of failures — the standard consensus choice — while requiring all `N` participants (as classic 2PC does) tolerates none. The gap between these is enormous in practice: a majority quorum over five nodes survives two simultaneous failures, whereas an all-participants protocol over the same five nodes is downed by any one of them. This is the core reason quorum-based replication is preferred over all-or-nothing protocols wherever coordination is unavoidable, and it is the reason the `R + W > N` overlap rule matters: it lets you tune read and write quorums to trade availability for consistency deliberately, rather than accepting the brittle all-participants default. Coordination avoidance takes this one step further — it removes the quorum from the hot path entirely for the monotone majority of operations, so that quorum sizing only matters for the small coordinated remainder.

### 1.4 The cost of coordination: throughput and the scalability ceiling

The third cost of coordination is a **throughput ceiling**, and it is the most insidious because it does not show up until you try to scale. Coordination serializes: when two operations must coordinate, one of them waits for the other, and while it waits it holds resources and makes no progress. The classic formalization of this effect is **Amdahl's Law** and its distributed cousin, the **Universal Scalability Law (USL)**. Amdahl's Law says that if a fraction `s` of your work is inherently serial, then no matter how many machines you add, your speedup is capped at `1/s`. If even 5% of your work requires global coordination, you can never go more than 20× faster than a single machine, however large your cluster.

The Universal Scalability Law is worse still, because it adds a second penalty term for *coherency* — the cost of the coordinating nodes having to keep each other consistent. Where Amdahl's Law merely plateaus, the USL curve actually *turns downward*: past a certain point, adding more nodes to a coordinated system makes it *slower*, because the coordination overhead grows faster than the useful work. This is the phenomenon behind the counter-intuitive but frequently-observed result that a distributed database can have *lower* peak throughput on a large cluster than on a small one, if its coordination is not carefully bounded. The lesson is that coordination is not merely a fixed tax; it is a tax whose rate increases with scale, and a system that coordinates too much has a hard ceiling that more hardware cannot break through.

Coordination-free operations escape this entirely. Because a monotonic, coordination-free operation depends on no remote node, adding more nodes adds proportionally more capacity — the system scales *linearly*, the holy grail of distributed design. This is the deep reason CALM matters commercially: it tells you exactly which parts of your workload can scale linearly (the monotonic parts) and which parts carry an inherent scaling ceiling (the non-monotonic parts). A system architect armed with CALM can predict, before writing a line of code, where the throughput walls will be, and can invest engineering effort in moving work across the monotonicity line to knock those walls down.

It is worth connecting this to the earlier availability argument, because scale and availability turn out to be two views of the same coordination-freedom property. An operation that depends on no remote node is *both* linearly scalable (adding nodes adds capacity without adding coordination) *and* maximally available (it survives any failure of remote nodes because it does not need them). These are not two separate benefits you trade off against each other; they are two consequences of the single structural fact that the operation has no cross-node dependency. This is why monotone, coordination-free operations are so valuable: they give you scalability and availability *simultaneously and for free*, without the usual tradeoff, exactly as the CALM theorem promises for the monotone class. The tradeoffs — CAP's consistency-versus-availability, USL's coordination-versus-scale — only bite on the *non-monotone* operations, which is precisely why isolating and minimizing those operations is the whole game.

> **The scalability ceiling in one sentence:** Serial coordination caps speedup at `1/s` (Amdahl); coordination *coherency* overhead can make the curve bend downward (USL). Coordination-free monotonic work scales linearly. Where your work sits relative to the monotonicity line determines your ceiling.

### 1.5 The CALM theorem — Consistency As Logical Monotonicity

We now come to the theoretical heart of the chapter. The **CALM theorem** — Consistency As Logical Monotonicity — was proposed by Hellerstein and formalized with Alvaro and later given a rigorous proof by Ameloot, Neven, and Van den Bussche. Its statement, in the form most useful for practitioners, is a biconditional (an "if and only if"), and the precision of that biconditional is what makes it powerful:

> **CALM theorem (informal but precise):** A program can be computed by a *consistent, coordination-free* distributed implementation **if and only if** it is *monotonic*.

Let us unpack every word, because each carries weight. "Consistent" here means *confluent*: all nodes, regardless of the order, timing, or duplication of the messages they receive, eventually compute the same final result — the result is a deterministic function of the *set* of inputs, not of the *sequence* in which they arrived. "Coordination-free" means no node ever has to block waiting for a message from another node in order to decide its output; each node can produce output purely from the inputs it has seen so far. "Monotonic" means that the program's output only ever *grows* as its input grows: once the program has concluded that some fact is in the output, receiving *more* input can only add to the output, never retract anything already produced.

One subtlety in reading the theorem deserves care: the biconditional is about the *existence* of a consistent coordination-free implementation, not about any particular implementation you might write. A monotone program *can* be implemented coordination-free (the theorem guarantees such an implementation exists), but you can still botch it — for example, by writing a merge that is not actually ACI, or by smuggling in a coordination point that was not logically required. Conversely, a non-monotone program has *no* correct coordination-free implementation, so no cleverness will save you; you must coordinate. The theorem is a statement about what is *possible*, and it is your job to realize the possibility correctly for monotone programs and to accept the necessity for non-monotone ones. This is why the chapter spends so much effort on both the *classification* (which side of the line are you on?) and the *techniques* (how to correctly realize the coordination-free implementation the theorem promises exists).

The "if" direction is the constructive good news: *if* your program is monotonic, then a coordination-free implementation exists and is guaranteed correct. You can let every node act on whatever inputs it has, in any order, and simply merge results; monotonicity guarantees they all converge to the same answer. The "only if" direction is the hard limit: *if* your program is non-monotonic — if there is any input that could force it to retract a previously-produced output — then *no* coordination-free implementation can be consistent. You are mathematically obligated to coordinate. This is not a limitation of current techniques that a cleverer algorithm might overcome; it is a proven impossibility, in the same league as CAP and FLP.

The intellectual force of CALM is that it *unifies* a large collection of previously-separate distributed-systems folk wisdom under a single principle. "Grow-only sets are easy to replicate," "counters that only increment are easy," "append-only logs are easy," "why is `DELETE` so much harder than `INSERT`," "why does uniqueness require a lock" — all of these are corollaries of monotonicity. Deletion is hard because it is non-monotonic (it retracts a fact). Uniqueness is hard because it is non-monotonic (the arrival of a second claimant retracts the first's validity). Incrementing is easy because it is monotonic. Once you see the pattern, the whole landscape of "which operations are hard to distribute" snaps into focus as a single question: is it monotonic?

It is illuminating to contrast CALM with the two other great impossibility-flavored results of distributed computing, because doing so clarifies exactly what kind of statement CALM is. The **FLP impossibility** (Fischer, Lynch, Paterson) says that in a fully asynchronous system with even one crash failure, no deterministic consensus protocol can guarantee termination — it is a statement about the impossibility of *agreement* under asynchrony. The **CAP theorem** says that under a partition you cannot have both consistency and availability — it is a statement about the *tradeoff* forced by network failures. CALM is different in flavor: it is a *characterization* rather than an impossibility or a tradeoff. It does not say "you can't do X"; it says "here is exactly the class of programs (the monotone ones) for which you *can* have everything — consistency, availability, coordination-freedom — and everything outside that class requires coordination." Where FLP and CAP tell you what you must give up, CALM tells you precisely *when you need give up nothing*. This constructive, dividing-line character is what makes CALM so useful in design: it does not merely warn you of costs, it hands you a litmus test for avoiding them.

A common source of confusion deserves preemptive correction: CALM's "monotonic" is *logical* monotonicity — monotonicity of the computed relation as more facts are learned — not the "monotonically increasing function" of calculus, and not merely "the state grows in size." A program can grow its state in bytes while being logically non-monotone (e.g., it appends a tombstone that *retracts* a previously-visible fact), and conversely a program can be logically monotone while its externally-visible output stays small. The precise notion is: does learning an additional input fact ever *invalidate* an output the program already committed to? If never, it is monotone. Holding this precise definition — retraction of committed outputs, not physical growth — is what keeps you from misclassifying operations. Tombstone-based deletion is the classic trap: the *state* grows (you added a tombstone), but the *logical content* was retracted (the element is now absent), so whether it is monotone depends entirely on how you frame the observable output.

### 1.6 Monotonicity and join-semilattices

To make monotonicity concrete, we need the algebraic structure that formalizes "grows over time": the **join-semilattice**. A join-semilattice is a set `S` together with a binary operation `⊔` (the *join*, or *least upper bound*) that is:

- **Commutative:** `a ⊔ b = b ⊔ a` — order of merging does not matter.
- **Associative:** `(a ⊔ b) ⊔ c = a ⊔ (b ⊔ c)` — grouping of merges does not matter.
- **Idempotent:** `a ⊔ a = a` — merging a value with itself changes nothing.

These three properties — commutativity, associativity, and idempotence, sometimes abbreviated **ACI** — are exactly the properties you need to tolerate the three pathologies of an asynchronous network: reordering (handled by commutativity), regrouping/batching (handled by associativity), and duplication (handled by idempotence). A data type whose merge is ACI can absorb messages in any order, any grouping, and any number of times, and still arrive at the same state. This is not a coincidence; it is the whole reason CRDTs (which are precisely join-semilattices) work, and it is the algebraic shadow of the CALM theorem.

The join operation induces a **partial order** `⊑`, defined by `a ⊑ b` exactly when `a ⊔ b = b` — that is, `a` is "below" `b` in the lattice if merging `a` into `b` adds nothing new, meaning `b` already contains everything `a` knows. State evolves *upward* through this partial order: every update moves the state to a value that is `⊒` (at or above) the previous value. This is the formal meaning of "grows only." A grow-only set (G-Set) is the canonical example: its join is set union, its partial order is the subset relation `⊆`, and adding elements only ever moves you up the lattice. You can never move down; there is no operation that removes an element, precisely because removal would move you *down* the order and break monotonicity.

A **monotone function** between two lattices is one that respects the order: if `a ⊑ b` then `f(a) ⊑ f(b)`. Feeding a monotone function more input (a higher lattice element) yields more output (a higher lattice element). This is the precise, checkable definition of "monotonic" that the CALM theorem uses. A program is monotonic exactly when the function it computes from inputs to outputs is monotone with respect to the natural lattices on inputs and outputs. Set union, maximum, logical OR, addition of non-negative numbers, and "does there exist a record satisfying P" are all monotone. Set difference, minimum-that-can-increase, logical negation, "does there *not* exist a record satisfying P," and "is this the *only* record satisfying P" are all *non-monotone*, because supplying more input can flip their output from true to false or shrink it.

> **Worked lattice example.** Consider the lattice of subsets of `{a, b, c}` ordered by `⊆`, with join `= ∪`. The bottom element is `∅`; the top is `{a, b, c}`. Two replicas that have independently learned `{a}` and `{b}` merge to `{a} ⊔ {b} = {a, b}` — strictly above both, and independent of merge order. Now contrast with a hypothetical "remove b" operation: if replica 1 does `add(b)` reaching `{b}` while replica 2 does `remove(b)` from a state that had `b`, the merge is ambiguous — union says `b` is present, but the remove wanted it gone. There is no order-independent join that resolves this, which is the lattice-level reason plain removal is not monotonic and why OR-Sets need extra machinery (unique tags) to make removal well-defined.

Why do the three ACI properties correspond so exactly to the three network pathologies? The correspondence is not a happy accident; it is structural, and understanding it is the key to reasoning about *any* merge function, not just the standard CRDTs. Consider what an asynchronous network can do to a stream of updates flowing between replicas. It can *reorder* them: replica B might receive update `u₂` before `u₁` even though A sent `u₁` first. For the final state to be independent of this reordering, the merge must not care about order — that is exactly *commutativity*. The network can *batch or split* messages differently on different paths: A's updates might reach B as one combined message but reach C as three separate ones. For the final state to be independent of how updates are grouped, the merge must not care about grouping — that is exactly *associativity*. And the network can *duplicate* messages, redelivering the same update after a retry: at-least-once delivery means B might apply the same update twice. For the final state to be unaffected by duplicate delivery, applying an update you have already absorbed must be a no-op — that is exactly *idempotence*. So ACI is not an arbitrary algebraic wishlist; it is the precise minimal set of properties a merge needs to be *totally robust against everything an asynchronous, unreliable network can do to your messages*. This is why designing a coordination-free data type is, in practice, the discipline of finding a state representation whose merge is provably ACI.

A useful mental exercise is to take any proposed piece of replicated state and stress-test its merge against these three pathologies explicitly. Ask: if I merge A's state into B and then B's into A, do both end up identical (commutativity)? If I merge in a different grouping, same result (associativity)? If I merge the same state in twice, does the second merge change anything (idempotence)? If any answer is "no," the state is not a semilattice, its convergence is order-dependent, and you have a latent bug that will surface under exactly the network conditions that are hardest to reproduce in testing — reordering and duplication under partition. Many "eventually consistent" systems that mysteriously fail to converge under chaos testing turn out to have a merge that violates one of these three properties, usually idempotence (double-counting a duplicated update) or commutativity (a "last writer wins" scheme that has no principled tiebreaker for truly-concurrent writes).

### 1.7 Invariant confluence (I-confluence)

The CALM theorem tells you when a whole *program* can be coordination-free. But often the practical question is narrower and more actionable: given an application invariant I want to preserve — a database constraint, a business rule — *can I maintain this specific invariant without coordination?* This is the question answered by **invariant confluence**, or **I-confluence**, introduced by Peter Bailis, Alan Fekete, Michael Franklin, Ali Ghodsi, Joseph Hellerstein, and Ion Stoica in their 2014 paper "Coordination Avoidance in Database Systems."

I-confluence reframes the problem around three ingredients: a set of possible database states, a set of **transactions** that transform states, and an **invariant** `I` (a predicate that is either satisfied or violated by a given state). An invariant is **I-confluent** with respect to a set of transactions if, whenever you start from an I-valid state and let replicas independently apply transactions to produce their own I-valid states, then *merging* those divergent states always yields a state that also satisfies `I`. Formally:

> **I-confluence (Bailis et al., 2014):** An invariant `I` is I-confluent with respect to a set of transactions `T` if, for all I-valid states reachable by applying transactions in `T`, the merge of any two such states is also I-valid. Equivalently: **an invariant can be maintained without coordination if and only if it is preserved under the merge of independently-derived I-valid states.**

The punchline mirrors CALM: **an invariant is maintainable without coordination if and only if it is I-confluent.** If merging two locally-valid states can ever produce a globally-invalid state, then no coordination-free implementation can guarantee the invariant, and you must coordinate. If merging always preserves validity, you are free to run coordination-free and the invariant will hold globally as a consequence of holding locally.

This gives a wonderfully concrete auditing procedure for real database constraints. Consider a few worked cases. **"A counter is non-negative and transactions only ever add to it"** is I-confluent: two states each `≥ 0` merge (by taking the effect of both additions) to a state that is still `≥ 0`. **"A counter is non-negative and transactions may subtract"** is *not* I-confluent: two replicas each seeing balance 10 might each independently approve a withdrawal of 8 (locally valid, leaving 2), but the merged effect is a withdrawal of 16 from 10, yielding `−6`, which violates the invariant. **"Each username is unique"** is *not* I-confluent: two replicas can each locally register the name "alice" (each seeing no prior "alice"), and the merge contains two "alice"s. **"A foreign key must reference an existing row"** is I-confluent for inserts (adding referencing and referenced rows can only add valid references) but *not* for deletes (deleting a referenced row on one replica while another inserts a reference to it merges to a dangling reference). Notice the recurring pattern: additive, existence-asserting invariants tend to be I-confluent; subtractive, uniqueness-asserting, and non-existence-asserting invariants tend not to be.

The power of the I-confluence framing over the raw CALM theorem, for a working database engineer, is that it operates at exactly the granularity real systems reason about: *individual constraints* under *specific transaction sets*. CALM asks "is this whole program monotone?" — a question that is often hard to answer for a large application. I-confluence asks the far more tractable "is *this constraint* preserved when I merge two states each produced by *these transactions*?" — a question you can often answer with a few minutes of thought or a small falsification test (as in §5.4). This decomposition matters because I-confluence is not a property of an invariant *in isolation* but of an invariant *relative to a transaction set*. The very same invariant can be I-confluent under one set of transactions and not another. "Foreign key valid" is I-confluent if the only transactions are inserts, but loses I-confluence the moment you add deletes. "Balance `≥ 0`" is I-confluent under deposits and loses it under withdrawals. This relativity is the practical crux: you do not classify invariants once and for all; you classify each invariant *against the actual set of operations your application performs on it*, and the answer can change as you add features. A feature that introduces a delete to a previously insert-only table has silently changed a coordination-free constraint into one requiring coordination — a subtle way that adding a feature can degrade a system's scalability and availability, invisible unless you re-run the I-confluence audit.

Bailis and colleagues went further and showed that a large fraction of the standard SQL isolation anomalies and integrity constraints can be classified this way, and that — perhaps surprisingly — *many* real-world constraints turn out to be I-confluent and thus coordination-free-maintainable, contradicting the common assumption that ACID databases must serialize everything. Uniqueness and certain foreign-key patterns require coordination, but a great many constraints (per-row check constraints, foreign keys under insertion, monotone accumulations) do not. The practical upshot from their measurements on realistic workloads was that a coordination-avoiding database could achieve dramatically higher throughput than a serializing one on the same workload precisely because most of the workload's constraints were I-confluent and the system coordinated only on the genuine minority that were not. This is empirical vindication of the whole chapter's thesis: the coordination you can safely avoid is not a marginal optimization but frequently the *majority* of the coordination a naive design would impose.

### 1.8 The relationship between CALM, I-confluence, and CRDTs

It is worth pausing to see how the three big ideas of this chapter fit together, because students often meet them separately and never connect them. **CALM** is the statement about *programs*: a computation is coordination-free-implementable iff it is monotonic. **I-confluence** is the statement about *invariants*: a constraint is coordination-free-maintainable iff merging valid states preserves it. **CRDTs** are the *engineering artifact*: concrete data types whose merge is a join in a semilattice, giving you monotonic, coordination-free convergence for free. They are three views — logical, database-theoretic, and constructive — of the same underlying truth.

The connection is tight. A CRDT's state forms a join-semilattice, so its evolution is monotone (CALM's condition is satisfied), which is precisely why CRDTs converge without coordination. And a CRDT-maintained invariant is I-confluent exactly when the invariant is preserved by the CRDT's join. When you choose a CRDT to represent some piece of application state, you are implicitly asserting that the relevant invariants are I-confluent under that CRDT's merge; when that assertion is false (e.g., "at most one" for an OR-Set), the CRDT converges but the invariant is *not* maintained, and you have quietly reintroduced a correctness bug. Keeping these three ideas aligned in your head — monotone program, I-confluent invariant, semilattice merge — is the mental discipline that prevents the most common coordination-avoidance mistakes.

A helpful way to remember the division of labor: CALM is the *theorem* (tells you the line exists and where it is), I-confluence is the *test* (tells you which side a specific invariant falls on), and CRDTs are the *tool* (a ready-made construction for the monotone side). You reach for them in that order when designing: first invoke CALM to remind yourself that the monotone/non-monotone line is the thing that matters; then apply the I-confluence test to each invariant to locate it relative to the line; then, for the invariants that land on the monotone side, reach for a CRDT (or a hand-rolled semilattice) to implement them coordination-free, and for the ones on the non-monotone side, design the minimal coordination. Theorem, test, tool — that is the workflow, and it maps onto the three ideas exactly.

There is one more relationship worth stating: coordination-avoidance does not replace consistency models, it *explains which ones you can afford*. A monotonic workload gives you the strongest available guarantee (convergent, confluent results) at the availability and latency of eventual consistency — you get to have your cake and eat it. A non-monotonic workload forces you up the consistency hierarchy toward linearizability, and CAP/PACELC then bill you for the coordination. So the monotonicity of your logic is *upstream* of the consistency model you are able to select: figure out what is monotonic first, and the achievable consistency guarantees follow.

It is worth dwelling on how this inverts the usual order in which engineers think about consistency. The common (and mistaken) approach is to *first* pick a consistency model — "we want strong consistency" or "we'll use eventual consistency" — and *then* try to build the application on top of it. The CALM/I-confluence approach inverts this: you *first* determine the monotonicity of each operation and the I-confluence of each invariant, and the achievable consistency model *falls out* of that analysis. This is the correct order because monotonicity is a property of your *logic*, which you can inspect directly, whereas the consistency model is a *consequence* of what coordination your logic requires. Picking a consistency model first is putting the cart before the horse: if you pick "strong consistency" you may be paying coordination for monotone operations that never needed it (over-coordination), and if you pick "eventual consistency" you may be running non-monotone operations coordination-free (under-coordination, with silent bugs). Let the logic's monotonicity drive the consistency choice, not the reverse, and both failure modes disappear.

This inversion also clarifies a persistent point of confusion: the question "is this system strongly consistent or eventually consistent?" is usually the *wrong* question, because a well-designed system is *both*, at different points. It is strongly consistent (linearizable, coordinated) at its few non-monotone islands — the uniqueness checks, the exact caps — and eventually consistent (convergent, coordination-free) everywhere else. Asking for a single consistency label for the whole system is like asking for a single speed for a car that accelerates and brakes: the answer depends on which operation you mean. The mature framing is *per-operation*: each operation has its own consistency guarantee, determined by its own monotonicity, and the system as a whole is a deliberate mixture. Systems that try to be uniformly strong are slow; systems that try to be uniformly eventual are buggy; systems that are *strong where they must be and eventual where they may be* are the ones that are both fast and correct.

### 1.9 The coordination-avoidance design goal

We can now state the design goal of this chapter crisply. The goal is **not** to eliminate all coordination — that is usually impossible, because real applications have at least one non-monotonic invariant. The goal is to **minimize coordination by confining it to exactly the non-monotonic, non-I-confluent parts of the workload**, and to run everything else coordination-free. Concretely, a coordination-avoiding design proceeds in these steps:

First, **classify** every operation and invariant as monotonic/I-confluent or not, using the CALM and I-confluence criteria. Second, **reshape** where possible: many operations that look non-monotonic can be transformed into monotonic ones (replace deletion with tombstones, replace "the latest value" with a merge over timestamped values, replace decrement-with-floor with escrow reservations). Third, **isolate** the irreducibly non-monotonic core — the uniqueness constraints, the negative-balance guards — and coordinate *only* there, using the cheapest coordination that suffices (a single-shard transaction rather than a cross-shard one, a scoped lock rather than a global one). Fourth, **shard for locality** so that even the coordinated operations stay local to a single node or a small group, avoiding cross-shard round trips. Fifth, **isolate faults** with cell-based architecture so that a coordination failure in one cell cannot cascade to others.

The remainder of this chapter develops each of these steps in detail, with worked Go examples. But the organizing idea never changes: *coordinate only where the golden cup lives, and let everything else run free.* If you take one thing from this chapter, let it be the habit of asking, for every operation, "is this monotonic / I-confluent?" — because that single question, answered honestly, tells you exactly where you may run fast and where you must pay the coordination tax.

It is worth naming the failure mode of ignoring this discipline, because it is so common that it has an informal name: *coordination creep*. A system starts life with a clean, mostly-monotone design. Then a feature is added that needs a uniqueness check, so a lock is introduced. Then another feature reads "the latest" value, so a linearizable read is added. Then a report needs a consistent cross-shard view, so a distributed transaction appears. Each addition is individually reasonable and locally justified, but collectively they accrete into a system where coordination is everywhere, latency has crept up, availability has crept down, and the scaling ceiling has descended — and no single change is to blame. Coordination creep is the entropy of distributed systems: without active resistance, coordination tends to accumulate, because it is always the *easy, safe-looking* answer to any consistency question. The discipline of this chapter is the counterforce: every time you are tempted to add coordination, first ask whether the operation is truly non-monotone, and if it is, whether it can be reshaped, and only if not, add the *minimum* coordination that suffices. Teams that do not actively resist coordination creep find, years later, that their "scalable" system has quietly become a coordinated one.

The flip side of coordination creep is equally important to name: *unprincipled coordination avoidance*, where a team, having heard that coordination is bad, applies coordination-free patterns indiscriminately — including to non-monotone operations — and ships silent correctness bugs. This is arguably worse than coordination creep, because coordination creep degrades performance (visible, measurable, fixable) while unprincipled avoidance corrupts data (often invisible until much later, sometimes irreversible). The two failure modes bracket the correct path: too much coordination (creep) is slow but safe; too little on non-monotone logic (unprincipled avoidance) is fast but wrong. The narrow, correct path between them is walkable only with the CALM/I-confluence compass — coordinate exactly where the theory demands, and nowhere else. This is why the chapter spends so much effort on the *classification* question: getting the classification right is the whole game, because both failure modes are ultimately misclassifications — treating monotone work as if it needed coordination (creep) or treating non-monotone work as if it did not (unprincipled avoidance).

---

## 2. Why does it matter?

Coordination avoidance matters because coordination is, in practice, the dominant limiting factor on the three properties users care about most: **speed, availability, and scale**. Every user-facing latency budget is, at bottom, a coordination budget; every "the site is down" incident that traces to a partition is a coordination-availability failure; every "we can't scale past N machines" wall is a coordination-throughput ceiling. Understanding which parts of a workload *must* coordinate and which *need not* is therefore not an academic nicety but the single most leverage-heavy design decision available to a distributed-systems engineer. A team that coordinates by default will build a system that is slow, fragile, and un-scalable; a team that coordinates only where the theory says they must will build one that is fast, resilient, and scales linearly across the monotonic majority of its work.

It matters, second, because the alternative failure mode — coordinating *too little*, on logic that is genuinely non-monotonic — produces *silent correctness bugs* that are far more damaging than latency. A system that over-coordinates is merely slow; a system that under-coordinates on a uniqueness constraint sells the same seat twice, lets a bank balance go negative, or creates two users with the same email. These are not rare edge cases in a coordination-avoiding system; they are the *expected* behavior whenever two replicas make conflicting local decisions during a partition. The CALM theorem and I-confluence matter because they tell you *precisely* which operations are in this danger zone, so you can defend exactly those and no others. Without the theory, teams tend to either coordinate everything (safe but slow) or coordinate by intuition (fast but occasionally, catastrophically wrong).

It matters, third, because the economics of modern systems reward it enormously. Cloud infrastructure is billed roughly in proportion to machines and cross-region traffic. A coordination-heavy design that hits a USL throughput ceiling forces you to over-provision — adding machines that yield diminishing or even negative returns — while a coordination-avoiding design scales linearly and cheaply. Multi-region deployments, increasingly the default for latency and disaster-recovery reasons, make coordination *especially* expensive because every coordinated operation crosses the high-latency, partition-prone wide-area network. The financial difference between a design that coordinates on the hot path and one that pushes coordination to the background can be the difference between a viable product and one that is too slow or too expensive to operate.

There is a further reason it matters that connects directly to the project's engineering values: message passing, idempotency, and freedom from data races are all *easier to achieve* in a coordination-avoiding design than in a coordinated one. A coordination-free operation is, almost by definition, one that a node can perform from its local state and then *communicate* to others asynchronously — which is precisely the "share memory by communicating" philosophy the project favors. A monotone, ACI-merge-based design is *naturally* idempotent (idempotence is one of the ACI properties) and *naturally* free of the cross-node lock ordering that causes distributed deadlock. Coordination, by contrast, tends to pull you toward shared mutable state, lock hierarchies, and the delicate exactly-once reasoning that is the source of so many concurrency bugs. So coordination avoidance is not merely a performance discipline; it is aligned with the concurrency-safety disciplines the project mandates, because the same structural properties that make an operation coordination-free (local state, monotone merge, tolerance of duplication) also make it message-passing-friendly, idempotent, and race-free. Choosing coordination-free designs where the logic permits therefore pays a double dividend: better scalability *and* easier-to-verify concurrency correctness.

Finally, it matters because it changes how you *reason* about a system. Once you have the monotonicity lens, you can look at a proposed architecture and predict its behavior under partition, its latency floor, and its scaling ceiling *before building it*, simply by locating the non-monotonic operations. This predictive power is what distinguishes senior distributed-systems engineers: they do not discover the coordination bottleneck in production; they identify it in the design review by asking which invariants are I-confluent. The concepts in this chapter are, in a real sense, the *diagnostic vocabulary* of scalable system design.

It matters, additionally, for a reason that is easy to overlook: coordination avoidance is what makes *offline-first* and *edge* computing possible at all. A mobile application that must function on an airplane, a point-of-sale terminal in a shop with flaky connectivity, a car's navigation system in a tunnel, an IoT sensor at the edge of the network — all of these must accept user actions *locally*, with no possibility of coordinating with a central server, and reconcile when connectivity returns. This is coordination avoidance taken to its logical extreme: the "partition" is not an exceptional failure but the *normal operating condition*, and the device may be disconnected for hours. For such systems, the question "which operations are monotone?" is not an optimization but an existential design constraint: monotone operations (add a note, increment a step count, append to a journal) can be performed offline and merged trivially on reconnect, while non-monotone ones (claim a unique resource, spend from a shared exact budget) either cannot be offered offline at all or must be offered *provisionally* with the understanding that they may be rejected on sync. The entire category of collaborative and offline-capable software — from note-taking apps to collaborative document editors to field-service tools — is built on the monotone/non-monotone distinction, whether its authors know the CALM theorem by name or not.

And it matters for organizational and evolutionary reasons. A system whose coordination is concentrated in a few well-identified places is far easier to reason about, test, and evolve than one where coordination is diffused everywhere through implicit locks and transactions. When the coordinated islands are explicit — "these three constraints require the owning shard's transaction, everything else is coordination-free" — a team can focus its most careful testing (fault injection, partition simulation, linearizability checking) on exactly those islands, and can add coordination-free features freely with confidence that they cannot break the invariants. Conversely, a system that coordinates implicitly and pervasively becomes a minefield: any change might contend on some lock or serialize on some transaction in a way that only manifests under production load. The discipline of coordination avoidance thus pays an ongoing dividend in *maintainability and safe evolution*, not just in one-time performance.

---

## 3. What happens without it?

This section has two halves, because "without coordination avoidance" can mean two opposite mistakes, and both are instructive. The first half examines what happens when you **over-coordinate** — the default failure mode of teams who reach for a lock or a transaction whenever they are unsure. The second half examines what happens when you **under-coordinate** — the failure mode of teams who apply coordination-free patterns to non-monotonic logic because "eventual consistency" sounded good.

The reason to study both failure modes together, rather than treating over-coordination as the only enemy, is that they define the two guardrails of the narrow correct path. If this chapter only warned against coordination, it would push you toward the under-coordination cliff, where silent correctness bugs live. If it only warned against avoiding coordination, it would push you back toward the over-coordination cliff, where slowness and unavailability live. The whole point of the CALM/I-confluence theory is that it places the guardrail *exactly* — coordinate at the non-monotone islands, run free everywhere else — so you can walk the path confidently instead of veering into one ditch or the other. As you read the two halves, keep in mind that a real system will exhibit *both* pathologies in different places: over-coordinated on some monotone operation that never needed a lock, and under-coordinated on some non-monotone operation that silently corrupts data. A thorough audit looks for both.

There is also an asymmetry in *how the two failure modes are discovered* that shapes how dangerous each is. Over-coordination announces itself: latency graphs climb, throughput plateaus or declines, availability dips during partitions, and pages fire. It hurts visibly, and the pain drives investigation. Under-coordination hides: the system runs fast and appears healthy, and the corruption accumulates silently in the data until a customer complaint, an audit, or a reconciliation report surfaces it — often long after the root cause has scrolled off the logs. This asymmetry is why under-coordination on non-monotone logic is the more insidious of the two: over-coordination is a performance problem you will be forced to notice, while under-coordination is a correctness problem you can ship and not discover for months. The practical implication is to be *especially* rigorous about the I-confluence classification of anything you intend to run coordination-free, because the cost of being wrong is invisible until it is expensive.

### 3.1 Over-coordination: the serialization penalty

When you coordinate operations that did not need it, the first thing you lose is *concurrency*. Coordination serializes: two operations that must acquire the same lock, or must be ordered by the same leader, or must appear in the same consensus log, cannot proceed in parallel — one waits for the other. If those operations were in fact independent (they touched disjoint data, or they commuted), the serialization was pure waste: you paid the full cost of ordering two things that never needed ordering. At low load this waste is invisible; at high load it is the difference between a system that saturates its hardware and one that spends most of its time with threads blocked on a lock, CPUs idle, throughput flatlined well below capacity.

The serialization penalty is especially cruel because it *interacts with load in a nonlinear way*. A lightly-loaded lock is nearly free; a heavily-contended lock is a catastrophe, because as arrival rate rises, the queue behind the lock grows, wait times balloon, and the system enters a regime where adding more requests makes *every* request slower — the hallmark of a system past its USL inflection point. Many production outages have this shape: a system that ran fine for years suddenly collapses under a traffic spike, not because any single component failed, but because a coordination bottleneck that was harmless at low load became a serialization black hole at high load. The fix is almost always to identify the operations that did not actually need to be serialized and let them run concurrently.

Queueing theory makes this precise and worth stating, because the numbers are more alarming than intuition suggests. If a coordinated resource (a lock, a leader, a single-threaded transaction manager) has service utilization `ρ` — the fraction of time it is busy — then the average waiting time to acquire it grows in proportion to `1 / (1 − ρ)`. At 50% utilization, waits are modest; at 90% utilization, waits are ten times the service time; at 99% utilization, they are a hundred times. This hyperbolic blow-up means a coordinated resource does not degrade gracefully as load increases — it is fine, fine, fine, and then suddenly it is a wall. Systems that coordinate on a hot resource therefore exhibit a characteristic "hockey stick" latency curve: flat and healthy right up until the coordinated resource approaches saturation, then a near-vertical climb into timeout territory. Coordination-free operations have no such shared resource to saturate; each node's local work scales with that node's own capacity, so the aggregate has no single point that can hit `ρ → 1` and drag the whole system over the cliff.

This is also why "just add a cache" or "just add a read replica" often fails to rescue a coordination-bound system: those techniques relieve *read* load, but if the bottleneck is a *coordinated write path* (a global sequence, a uniqueness check, an exact counter), the writes still funnel through the single serialization point and the wall is still there. The only durable fix is architectural — to reshape the write path so that most writes no longer coordinate — which is precisely the discipline of this chapter. Recognizing that a scaling problem is a *coordination* problem rather than a *capacity* problem is often the single most valuable diagnosis an engineer can make, because it points to the right class of solution (remove coordination) rather than the tempting-but-futile one (add hardware).

### 3.2 Over-coordination: round-trip latency on the hot path

The second consequence of over-coordination is *latency on the critical path*. Every coordinated operation that a user is waiting on adds at least one round trip to the user's perceived response time, as detailed in §1.2. When coordination is on the hot path, the user pays for it on every single request. This is why, for example, a design that checks a global rate limiter via a synchronous call to a central service on every API request will have a latency floor equal to the RTT to that service — and will be completely unavailable if that service is down. The coordination-avoiding alternative (token-bucket escrow distributed to each node, §5.5) removes the round trip from the hot path entirely, accepting a small amount of imprecision at the limit boundary in exchange for local, fast, always-available decisions.

The critical-path framing is worth making precise because "put coordination in the background" is easier said than done and often misunderstood. An operation is *on the critical path* if the user's response cannot be produced until it completes; it is *off the critical path* if it can happen after the response is sent, or before the user's request arrives, or in parallel with other necessary work. Coordination avoidance on the hot path is fundamentally about *moving coordination off the critical path* — not necessarily eliminating it, but *deferring* it to a moment when the user is not waiting. Escrow does this by pre-fetching budget (coordination happens *before* the request arrives, during a refill) so the request itself finds budget already local. Asynchronous index maintenance does this by updating the index *after* the write is acknowledged. Background reconciliation does this by merging replicas *after* each has already served its local writes. In every case the coordination still happens, but it happens where the user cannot feel it. The skill is to identify which coordination can be shifted off the critical path (much of it, with cleverness) and which is irreducibly synchronous (the non-monotone commit decisions that must be made before the side effect), and to relentlessly move the former while minimizing the latter.

### 3.3 Over-coordination: reduced availability under partition

The third consequence follows directly from CAP: a coordinated operation cannot complete during a partition that separates it from the nodes it must coordinate with. If you have made *every* write coordinate — say, by requiring a linearizable quorum on every write — then during any partition, the minority side becomes entirely unavailable for writes, and possibly for reads too. Users on the wrong side of the partition see errors or timeouts. For a system whose value proposition includes "always available" — a shopping cart, a collaborative editor, an offline-first mobile app — this is an unacceptable failure. The whole reason such systems adopt coordination-free designs is to remain available on *both* sides of a partition, accepting divergence and reconciling on heal.

The availability cost of over-coordination is worse than a naive CAP reading suggests, because partitions in practice are rarely clean, symmetric splits. Real networks produce *gray failures*: a link that drops 30% of packets, a node that responds slowly but not never, a partition that is one-directional (A can reach B but B cannot reach A). Under these conditions a coordination protocol does not fail fast and cleanly; it *hangs*, retries, times out, and consumes resources while making no progress, and it can drag down even the healthy side of the system through resource exhaustion (threads blocked on doomed RPCs, connection pools drained, memory held by pending transactions). A single-participant-blocks protocol like 2PC is especially prone to this: a coordinator that has sent "prepare" and is waiting for a slow or partitioned participant holds locks the whole time, and those held locks block *other, unrelated* transactions, so the impact of one bad participant metastasizes across the workload. Coordination-free operations cannot exhibit this failure mode because they never wait on a remote party, and therefore never hold resources pending a remote response that may never come.

There is a further, organizational cost to partition-time unavailability that pure availability numbers hide: *incident load*. An over-coordinated system that becomes unavailable during every partition generates a page, an incident, and human toil every time the network hiccups — and networks hiccup constantly at scale. A coordination-free system rides through the same hiccups silently, reconciling in the background, and never wakes anyone up. Over a fleet's lifetime this difference in operational burden is enormous, and it is one reason mature organizations invest heavily in coordination avoidance: not merely for user-facing availability, but to stop the network's ordinary misbehavior from generating a constant stream of human-attention-demanding incidents.

### 3.4 Over-coordination: the scalability ceiling

The fourth consequence is the throughput ceiling of §1.4. Over-coordination bakes a serial fraction into your workload, and Amdahl's Law then caps your speedup regardless of cluster size, while the USL's coherency term can bend the curve downward so that large clusters are *slower* than small ones. A team that has over-coordinated will discover this ceiling the hard way: they add machines expecting proportional throughput gains and instead see the gains taper off and then reverse. The only cure is to reduce the serial (coordinated) fraction, which means moving work across the monotonicity line — exactly the discipline of this chapter. No amount of hardware or tuning can break a ceiling that is set by the coordinated fraction of the workload.

The economic trap this creates is worth spelling out because it ensnares even well-funded teams. When throughput plateaus, the instinctive response is to *provision more capacity* — add nodes, upgrade instances, scale the cluster. If the bottleneck were capacity, this would work. But if the bottleneck is coordination, adding nodes past the USL inflection point makes things *worse*, so the team sees degrading performance and, misreading it as insufficient capacity, adds *even more* nodes, accelerating the decline. This is a genuinely counter-intuitive failure: the standard playbook (scale out) actively harms a coordination-bound system. The team burns money on hardware that reduces throughput, and the situation deteriorates until someone recognizes that the problem is coordination, not capacity. The tell is the *shape* of the scaling curve: a capacity-bound system's throughput rises and then flattens (Amdahl), while a coordination-coherency-bound system's throughput rises, peaks, and then *declines* (USL). If adding nodes ever makes your system slower, you are past the USL peak and the diagnosis is definitively coordination — no amount of additional hardware will help, and further additions will hurt.

The corollary is a diagnostic discipline: whenever you evaluate a scaling problem, plot throughput against node count and look at the *shape*, not just the current value. A flattening curve says "reduce the serial fraction to raise the Amdahl ceiling." A declining curve says "you are past the coherency peak — you have too much coordination and must remove it, and meanwhile you should *reduce* node count back toward the peak." Neither diagnosis is "add capacity." This shape-reading skill is what lets an experienced engineer look at a scaling graph and immediately say "that is a coordination problem" while a less experienced one keeps requesting bigger clusters. The coordination-avoidance lens turns an expensive, confusing, money-burning mystery into a legible diagnosis with a clear (if sometimes difficult) remedy: find the coordination and remove it.

### 3.5 Under-coordination: violated invariants on non-monotonic logic

Now the opposite mistake. Suppose, seduced by the benefits above, you make a *non-monotonic* operation coordination-free. What breaks? The invariant breaks — silently, and specifically during concurrency or partition. Consider the unique-username example. Two replicas, partitioned from each other, each receive a request to register "alice." Each checks its local state, sees no "alice," and accepts. Both replicas are now locally valid: each contains exactly one "alice." But the invariant is *global* — at most one "alice" across the whole system — and when the partition heals and the states merge, the system contains two "alice"s. The merge cannot fix this, because the damage (two accepted registrations, two confirmation emails, two accounts) already happened. This is the concrete face of non-I-confluence: locally-valid states that merge to a globally-invalid one.

The same failure shape recurs across every non-monotonic invariant. Two nodes each approve a withdrawal that individually keeps the balance non-negative, but the sum drives it negative (the classic *lost update* / *write skew* family). Two nodes each sell the last concert seat. Two nodes each assign the same auto-increment ID. Two nodes each delete a row the other is inserting a reference to, producing a dangling foreign key. In every case, the operation is non-monotonic — a local "yes" can be invalidated by a fact from elsewhere — and coordination-free execution therefore *cannot* preserve the invariant. The failures are not bugs in the merge logic; they are the predicted, inescapable consequence of applying a coordination-free pattern to logic the CALM theorem says requires coordination.

The insidious quality of these failures is that they are *invisible in ordinary testing and only appear under concurrency or partition*. A developer writes the unique-username check, tests it by registering a few names one at a time, sees it correctly reject duplicates, and concludes it works. It *does* work — single-threaded, on one node, with no partition. The bug lives exclusively in the interleaving of two concurrent registrations on two replicas that cannot see each other, a condition that arises rarely and non-deterministically in production and almost never in a unit test. This is why coordination-avoidance correctness bugs are so dangerous: they pass code review, pass tests, run cleanly for months, and then, during a network event or a traffic spike that increases concurrency, silently produce duplicate accounts or a negative balance. By the time the corrupted data is noticed — often through a customer complaint or a reconciliation report — the damage is spread across many records and the root cause is far in the past. The only reliable defense is to catch these at *design* time with the I-confluence audit, not at test time, because the tests that would catch them (concurrent, partitioned, fault-injected) are exactly the tests teams most often omit.

It is worth naming the specific anomaly families precisely, because they recur under standard names in the database literature and recognizing them speeds diagnosis. *Lost update* is two transactions reading the same value and both writing back a modification, so one overwrites the other's change. *Write skew* is two transactions each reading an overlapping set, each making a decision that is valid given what it read, but whose combined effect violates a constraint that neither individually broke (the two-withdrawals-from-one-balance case is a write skew). *Phantom* is a transaction whose decision depends on the *absence* of rows matching a predicate, invalidated by another transaction inserting a matching row (the unique-username case is a phantom). All three are, at bottom, the same thing viewed through the CALM lens: a decision conditioned on a non-monotone query, made without coordination, invalidated by a concurrent fact. The database community developed isolation levels (serializable, snapshot isolation) precisely to prevent these anomalies via coordination; the coordination-avoidance community's contribution is to identify *which* operations actually need that coordination (the non-I-confluent ones) so the rest can run free.

> **The two-sided lesson.** Over-coordination costs you latency, availability, and scale — but it is *safe*: the answer is merely slow. Under-coordination on non-monotonic logic costs you *correctness* — the answer is fast but sometimes silently wrong. Because silent wrongness is far more dangerous than slowness, the discipline is to coordinate *exactly* where the theory demands (the non-I-confluent invariants) and nowhere else. The theory's precision is what lets you be aggressive about avoidance without being reckless about correctness.

### 3.6 The subtle case: hidden non-monotonicity

The most dangerous version of under-coordination is *hidden* non-monotonicity — logic that looks monotonic but is not, usually because a *read* smuggles in a non-monotone dependency. The canonical example is "insert if not exists": the `INSERT` is monotone (adding a row grows the database), but the `if not exists` is a *negation* over the current state, and negation is non-monotone — its truth can be flipped by the arrival of a row from elsewhere. So a `SELECT ... WHERE name='alice'; if empty then INSERT` sequence is non-monotonic *even though it contains an insert*, because its decision depends on the *absence* of a fact, and absence is not stable under receiving more messages. Hidden non-monotonicity is why experienced engineers are trained to be suspicious of any logic that branches on "does not exist," "is the only," "is the latest," or "is the maximum so far" — all of these are negations or extremal queries that can be invalidated by later input, and all of them therefore require coordination even when surrounded by otherwise-monotone operations.

---

## 4. Side-by-side comparison

The following tables crystallize the distinctions developed above. Refer back to them as a checklist when auditing a design. The single most important column across all of them is the "monotonic / I-confluent?" classification, because — as the entire chapter argues — that one property determines everything downstream: whether the operation can be coordination-free, whether it stays available under partition, whether it scales linearly, and whether running it without coordination is correct or catastrophic. Read the tables not as isolated fact-sheets but as different projections of the same underlying dividing line.

### 4.1 Coordinated vs. coordination-free execution

| Dimension | Coordinated | Coordination-free |
|---|---|---|
| Latency (hot path) | ≥ 1 RTT per coordinated op (often several) | Local; no remote round trip |
| Availability under partition | Blocks if quorum/participants unreachable | Fully available on every reachable node |
| Throughput scaling | Capped by Amdahl's `1/s`; USL may bend down | Linear in node count |
| Consistency achievable | Up to linearizable/serializable | Convergent/confluent (eventual, but *correct* if monotonic) |
| Correctness on non-monotonic logic | Correct | **Incorrect** (invariant violated on merge) |
| Correctness on monotonic logic | Correct (but overpaid) | Correct |
| Failure blast radius | Coupled to all coordinated participants | Isolated to the local node |
| Implementation complexity | Locks, 2PC, consensus | Merge functions (semilattices) |
| When required | Non-I-confluent invariants only | Everywhere else |

### 4.2 Monotonic vs. non-monotonic operations

| Operation | Monotonic? | Why | Coordination needed? |
|---|---|---|---|
| Add element to set (G-Set) | ✅ Yes | Output only grows (union) | No |
| Increment counter (G-Counter) | ✅ Yes | Value only grows | No |
| Logical OR / "exists a record with P" | ✅ Yes | More input can only make it true | No |
| Take maximum of observed values | ✅ Yes | Max only rises with more input | No |
| Append to log | ✅ Yes | Log only grows | No |
| Remove element (naive) | ❌ No | Retracts a fact; can't order add vs. remove | Yes (or tombstones/OR-Set) |
| Decrement with `≥ 0` floor | ❌ No | Concurrent decrements can underflow | Yes (or escrow) |
| Logical NOT / "no record with P" | ❌ No | More input can flip true→false | Yes |
| "Is the only record with P" (uniqueness) | ❌ No | Second claimant invalidates the first | Yes |
| "Is the latest / maximum-and-nothing-newer" | ❌ No | A newer arrival invalidates it | Yes |
| Insert-if-not-exists | ❌ No | Contains a negation (absence check) | Yes |

### 4.3 I-confluent vs. non-I-confluent invariants

| Invariant | I-confluent? | Reason |
|---|---|---|
| `counter ≥ 0`, additions only | ✅ Yes | Merge of two non-negatives is non-negative |
| `counter ≥ 0`, subtractions allowed | ❌ No | Concurrent subtractions merge below zero |
| Set membership (grow-only) | ✅ Yes | Union of valid sets is valid |
| Foreign key valid (inserts only) | ✅ Yes | Adding rows only adds valid references |
| Foreign key valid (with deletes) | ❌ No | Delete + concurrent insert → dangling ref |
| Unique username / primary key | ❌ No | Two replicas can each claim the same key |
| "At most N seats sold" | ❌ No | Concurrent sales exceed N (needs escrow) |
| Monotonic timestamp / version max | ✅ Yes | Max of two valid versions is valid |
| Immutable audit log append | ✅ Yes | Union of appends is a valid log |

### 4.4 Sharding strategies for locality

| Strategy | Keeps transactions single-shard? | Cross-shard cost | Best for |
|---|---|---|---|
| Hash sharding by primary key | Only if txn touches one key | High for multi-key txns | Uniform key-value access |
| Range sharding | Ranges can co-locate related keys | Medium; hotspots possible | Range scans, ordered data |
| Entity-group / co-location (e.g., by `user_id`) | ✅ Yes, if txns stay within a group | Low (rare cross-group) | User-scoped transactions |
| Geographic / region sharding | ✅ For region-local data | High cross-region | Data-residency, latency locality |
| Directory / lookup-based | Flexible co-location | Depends on placement | Heterogeneous access patterns |

### 4.5 CRDT families (recap)

| CRDT | Type | Merge (join) | Invariant maintained | Non-monotonic gap |
|---|---|---|---|---|
| G-Counter | State (grow-only counter) | Per-node max, then sum | Value only grows | Cannot decrement |
| PN-Counter | State (two G-Counters: P, N) | Merge P and N separately | Supports inc/dec | Cannot enforce `≥ 0` |
| G-Set | State (grow-only set) | Union | Membership grows | Cannot remove |
| 2P-Set | State (add-set + tombstone-set) | Union both | Add then remove | Re-add impossible |
| OR-Set | State (elements tagged with unique IDs) | Union of tagged pairs | Add/remove/re-add | "At most one" not enforced |
| LWW-Register | State (value + timestamp) | Higher timestamp wins | Last write wins | Loses concurrent writes |
| MV-Register | State (set of concurrent values) | Keep causally-concurrent values | Preserves conflicts | Caller must resolve |

### 4.6 Escrow / reservation vs. pessimistic locking

| Aspect | Pessimistic locking / global counter | Escrow / reservation |
|---|---|---|
| Hot-path coordination | Yes — lock per decrement | No — decrement local reservation |
| Availability under partition | Blocks | Serves until local budget exhausted |
| Precision at the limit | Exact | Exact *aggregate*, may reject early when a node is out |
| Throughput | Serialized on the counter | Parallel across nodes |
| Rebalancing | Not needed | Background transfer of unused budget |
| Failure mode | Unavailable | Degrades to "temporarily out" locally |
| Best for | Rare, exact decrements | Hot, high-volume limited resources (seats, inventory, rate limits) |

---

## 5. How it works — step by step

This section works through ten concrete examples, each illustrating one facet of coordination-avoiding design. The examples build on one another: we start with the easy monotonic cases, contrast them with the hard non-monotonic ones, develop a decision procedure, and then cover the engineering techniques (sharding, escrow, cells, CRDTs) that let you push as much work as possible onto the easy side. The Go code is deliberately kept moderate — the prose is where the reasoning lives — but every snippet is written to be idiomatic, race-free, and honest about its consistency guarantees.

### 5.1 Example 1 — A grow-only counter as a monotonic, coordination-free structure

Before diving into the individual examples, it helps to hold in mind the arc they trace. The first two examples (grow-only counter and set) establish what a *monotone, coordination-free* operation looks like and why its merge is trivial. The third and fourth confront the *non-monotone* cases (uniqueness, non-negative balance) and prove — in code and by falsification — that they cannot be coordination-free. The fifth through eighth develop the *engineering techniques* (escrow, sharding for locality, cells, CRDT recap) that either reshape non-monotone work into monotone work or make the irreducible coordination cheap and contained. The ninth distills a *decision procedure* you can apply to any operation, and the tenth shows the *fast/slow-path split* that is the signature of a mature design. Read them in order; each builds on the intuition of the previous, and together they form a complete method for taking an arbitrary workload and deciding, operation by operation, where coordination is needed and how to minimize it.

The simplest possible coordination-free structure is a **grow-only counter** (G-Counter). Each of `N` replicas keeps its *own* slot in a vector of per-replica counts; a replica increments only its own slot; the logical value is the sum of all slots; and the merge takes, slot by slot, the *maximum* of the two vectors. Taking a per-slot maximum is the join of the lattice, and it is ACI: commutative and associative (max is), and idempotent (`max(x, x) = x`). Because each replica only ever *raises* its own slot, the vector only ever moves up the lattice, so the structure is monotonic and, by CALM, coordination-free.

```go
// GCounter is a state-based grow-only counter CRDT.
// Consistency: strong eventual consistency — all replicas that have
// observed the same set of increments converge to the same value,
// regardless of message order/duplication. No coordination on increment.
type GCounter struct {
    id     string           // this replica's identity
    counts map[string]uint64 // per-replica slot; only this replica writes counts[id]
}

func NewGCounter(id string) *GCounter {
    return &GCounter{id: id, counts: map[string]uint64{}}
}

// Inc raises this replica's own slot. Purely local — no coordination.
func (g *GCounter) Inc(by uint64) { g.counts[g.id] += by }

// Value is the sum across all known slots (monotone in the input set).
func (g *GCounter) Value() (total uint64) {
    for _, c := range g.counts {
        total += c
    }
    return total
}

// Merge is the semilattice join: per-slot maximum. Commutative,
// associative, idempotent — safe under reorder/duplication/delay.
func (g *GCounter) Merge(other *GCounter) {
    for id, c := range other.counts {
        if c > g.counts[id] {
            g.counts[id] = c
        }
    }
}
```

The critical design move is that a replica *never* writes another replica's slot. That single rule guarantees there is never a conflicting concurrent write to the same slot, so the per-slot maximum is always the correct reconciliation: whichever replica has seen more of a given slot's increments simply has the larger value, and max picks it. This is the essence of coordination avoidance — we have arranged the data layout so that concurrent updates *cannot conflict*, which makes merge trivial and coordination unnecessary. Note also that increment is `O(1)` and local: no lock, no round trip, always available.

This "single-writer-per-slot" pattern is worth extracting as a general design principle, because it recurs far beyond counters: *if you can partition the mutable state so that each piece has exactly one writer, then concurrent writes to different pieces never conflict, and merging pieces is trivial*. The G-Counter partitions the counter's value into per-replica slots; a vector clock partitions causality tracking into per-replica sequence numbers; an operation-log CRDT partitions the log into per-replica sub-logs. In every case the trick is the same — eliminate write-write conflicts by construction, so that merge is a conflict-free combination (max, union, concatenation) rather than a conflict *resolution* that would need a tiebreaker or a coordinator. When you face a new replicated-state problem, the first question to ask is "can I give each piece a single writer?" — because if you can, coordination-free convergence usually follows almost for free, and if you cannot, you are likely looking at a genuinely non-monotone problem that will need coordination.

One honest caveat about the G-Counter, which foreshadows the pitfalls section: its metadata grows with the number of *distinct replicas that have ever incremented it*, because each needs a slot. In a system with a stable, small set of replicas this is negligible, but in a system with churning, ephemeral clients (say, one slot per mobile device that ever touched the counter) the slot map can grow without bound, and pruning it is a coordination problem (you can only safely drop a slot once its contribution is accounted for everywhere). This is a first glimpse of the recurring tension in coordination-free design: the very grow-only property that makes merge trivial also makes cleanup hard, a theme we return to with tombstones in §8.7.

> **Takeaway (Example 1).** A grow-only counter is coordination-free because it satisfies three conditions simultaneously: each replica writes only its own slot (no write-write conflict), the value is a monotone function of the slots (only grows), and the merge is per-slot maximum (an ACI join). Break any one of these — let two replicas write the same slot, or make the value depend non-monotonically on the slots, or use a non-idempotent merge — and coordination-freedom is lost. Hold these three conditions as a checklist for any coordination-free structure you design.

### 5.2 Example 2 — A grow-only set, and why removal breaks monotonicity

The set analogue is the **grow-only set** (G-Set): merge is union, order is `⊆`, and adding elements moves up the lattice. Union is ACI, so a G-Set converges coordination-free.

```go
// GSet is a grow-only set CRDT. Add-only; merge is union.
// Consistency: strong eventual consistency; coordination-free adds.
type GSet[T comparable] struct{ elems map[T]struct{} }

func NewGSet[T comparable]() *GSet[T] { return &GSet[T]{elems: map[T]struct{}{}} }

func (s *GSet[T]) Add(x T)           { s.elems[x] = struct{}{} }
func (s *GSet[T]) Contains(x T) bool { _, ok := s.elems[x]; return ok }

// Merge = union (the join). ACI, coordination-free.
func (s *GSet[T]) Merge(other *GSet[T]) {
    for x := range other.elems {
        s.elems[x] = struct{}{}
    }
}
```

Notice a subtle but important property of the G-Set that the G-Counter shares: the merge (union) is *idempotent and commutative at the element level*, which means a replica can receive the *entire* state of another replica repeatedly and harmlessly. This is what makes state-based (also called *convergent*, or CvRDT) replication so robust: you can literally ship a replica's whole state to another replica, merge it, and be correct regardless of how many times you do it or in what order relative to other merges. This is different from operation-based (*commutative*, or CmRDT) replication, which ships individual operations and requires exactly-once, causally-ordered delivery to be correct. State-based replication trades bandwidth (you ship whole states) for delivery-robustness (you tolerate any message loss, duplication, and reordering), which is often the right trade in a hostile network because it removes the need for the reliable, ordered delivery layer that operation-based CRDTs assume. The choice between state-based and operation-based CRDTs is itself a coordination-avoidance decision: state-based needs *no* coordination in the delivery layer, while operation-based pushes some coordination (ordered exactly-once delivery) down into the transport.

Now ask: why can't we just add a `Remove` method that deletes from the map? Because removal is *not monotonic*. Suppose replica A adds `x`, and concurrently replica B (which had already learned `x`) removes it. When their states merge, what should happen? Union says `x` is present (A added it); the intent of B's remove says `x` should be gone. There is no order-independent join that satisfies both — the outcome depends on whether you "see" the add or the remove as later, and in an asynchronous network there is no canonical "later." This is the lattice-level reason plain removal cannot be coordination-free: it tries to move the state *down* the partial order, which monotonicity forbids. The fixes (2P-Set tombstones, OR-Set unique tags) all work by *re-encoding removal as a monotone addition* — you add a tombstone or a removed-tag rather than actually shrinking the set, keeping the underlying state grow-only.

### 5.3 Example 3 — A non-monotonic operation that genuinely needs coordination

Contrast the above with **unique username registration** and **non-negative balance**, the two canonical non-monotonic operations. Neither can be made coordination-free, and it is instructive to see *why* in code, so that the necessity of coordination is felt rather than merely asserted. These two examples are chosen deliberately because they represent the two most common shapes of non-monotonicity you will meet in practice: *uniqueness* (a phantom-style dependency on the absence of a conflicting record) and *bounded resource* (a write-skew-style dependency on a global aggregate staying within a limit). Almost every non-monotone invariant you encounter in a real system is a variant of one of these two, so understanding precisely why each resists coordination-free implementation equips you to recognize the pattern in its many disguises — the unique email, the unique order number, the last seat, the non-overdrawn account, the rate limit, the quota. Learn these two archetypes thoroughly and you will spot their relatives everywhere.

```go
// registerUsernameCoordinationFree is BROKEN under concurrency/partition.
// It illustrates the failure, not a recommended pattern.
func (r *Replica) registerUsernameBROKEN(name string) bool {
    if r.local.Contains(name) { // absence check = NEGATION = non-monotone
        return false // already taken (locally!)
    }
    r.local.Add(name) // local accept
    return true       // two partitioned replicas both reach here → duplicate
}
```

The bug is the `if r.local.Contains(name)` guard: it branches on the *absence* of a fact, and absence is not stable — a "not present" answer can be invalidated by a registration arriving from another replica. Two replicas separated by a partition each see "alice" absent, each accept, and the merge contains two "alice"s. No merge function can repair this, because the harm (two accepted accounts) is already done. The reason absence specifically is the culprit deserves emphasis: *presence* of a fact is monotone and stable — once you know "alice is registered," no future message can make that false, so a decision based on presence is safe. *Absence* is the opposite — "alice is not registered" is a claim about the *entire global state*, and you can only be certain of it if you have seen *all* messages from everywhere, which in an asynchronous system you never have. Deciding based on absence is therefore deciding on incomplete information that a later message can overturn. This is the deep reason negation is non-monotone and presence is monotone, and it is the single most useful heuristic in the whole chapter: *acting on the presence of a fact is safe; acting on the absence of a fact requires coordination to establish that absence globally.* The only correct implementation must *coordinate* — force a single global decision about who gets "alice" before accepting:

```go
// registerUsernameCoordinated uses a single serialization point
// (e.g., the shard that owns the "alice" key, running a transaction
// or holding a fencing-tokened lock) so that at most one accept wins.
// Consistency: linearizable with respect to the username key.
func (s *UsernameShard) Register(ctx context.Context, name, owner string) (bool, error) {
    s.mu.Lock() // small critical section on the owning shard only
    defer s.mu.Unlock()
    if _, taken := s.owners[name]; taken {
        return false, nil // authoritative, globally-ordered decision
    }
    s.owners[name] = owner
    return true, nil
}
```

Two things make this correct where the previous version was broken. First, all registrations for a given name are routed to the *same* shard (the one that owns that key by hash), so there is a single serialization point that sees every claim — there is no partition across which two replicas independently decide. Second, the decision is made under a lock (or, equivalently, within a single-shard transaction), so the check-and-set is atomic. This *is* coordination — a registration on the minority side of a partition from the owning shard will block or fail — and that unavailability is the unavoidable price CAP charges for maintaining a non-I-confluent invariant. The art is to make this coordination as *cheap* as possible (single-shard, small critical section) and to keep it *off* the vastly more common monotonic operations.

> **Takeaway (Example 3).** The uniqueness and non-negative-balance operations are non-monotone for the same underlying reason: each conditions a commit on a *global* property (no other "alice" exists; total withdrawals stay within the balance) that a concurrent operation elsewhere can invalidate. The only correct implementation routes conflicting operations to a single serialization point that sees them all and orders them, which is coordination — and which is therefore unavailable under a partition that separates a caller from that point. This unavailability is not a flaw in the implementation; it is CAP's unavoidable charge for maintaining a non-I-confluent invariant.

### 5.4 Example 4 — Testing invariant confluence on a concrete invariant

Before committing to a coordination-free design for some invariant, you should *test* its I-confluence: check whether merging two independently-valid states can produce an invalid one. This is a mechanical procedure you can even encode as a property-based test. Here is a Go sketch of the check for the invariant "balance `≥ 0`" under a transaction set that includes withdrawals.

```go
// isIConfluent probes whether merging two I-valid states stays I-valid.
// It's a falsification harness: it tries to find a counterexample.
type State struct{ balance int64 }

func valid(s State) bool { return s.balance >= 0 }

// merge here models "apply the net effect of both branches" (the
// realistic reconciliation for a balance that started from a common base).
func merge(base, a, b State) State {
    // net change on each branch, applied to the common base:
    return State{balance: base.balance + (a.balance - base.balance) + (b.balance - base.balance)}
}

func findViolation() (State, State, State, bool) {
    base := State{balance: 10}
    // Branch A withdraws 8 (valid: leaves 2). Branch B withdraws 8 (valid: leaves 2).
    a := State{balance: 2}
    b := State{balance: 2}
    m := merge(base, a, b) // 10 + (-8) + (-8) = -6  → INVALID
    if valid(base) && valid(a) && valid(b) && !valid(m) {
        return base, a, b, true // counterexample found: NOT I-confluent
    }
    return State{}, State{}, State{}, false
}
```

Running this finds the counterexample immediately: from a base balance of 10, two branches each withdraw 8 (each locally valid, leaving 2), but the merged net effect is `−6`, which violates the invariant. The existence of even one such counterexample proves the invariant is **not I-confluent** under withdrawals, and therefore — by the I-confluence theorem — cannot be maintained coordination-free. Contrast with a deposit-only transaction set: no combination of deposits from a non-negative base can ever produce a negative balance, the harness finds no counterexample, and the invariant *is* I-confluent, licensing a coordination-free implementation. This falsification-style test is exactly how you should audit each invariant in a real design: try hard to break it by merging, and if you can, you know you must coordinate.

The falsification framing is important epistemologically: I-confluence is a *universally quantified* property ("*for all* pairs of I-valid states, the merge is I-valid"), so a single counterexample *disproves* it, but no finite number of passing cases *proves* it. This asymmetry means the harness is fundamentally a *falsifier* — it can definitively tell you "you must coordinate" (by exhibiting a violation) but it cannot definitively tell you "you may run coordination-free" (absence of a found counterexample is not a proof). For the positive direction you need an *argument*, not a test: a proof that the merge of any two I-valid states preserves `I`. For simple invariants these proofs are short (deposits from a non-negative base stay non-negative because addition of non-negatives is non-negative), but the harness is best used to *find bugs fast* and the proof reserved for *confirming safety* on the invariants that survive the harness. Property-based testing tools like Go's `testing/quick` or Python's `hypothesis` are ideal for the falsification role because they generate many random state-and-transaction combinations and shrink any counterexample to a minimal, readable form — turning "I suspect this needs coordination" into "here is the exact two-transaction interleaving that breaks it."

A practical refinement: the merge function you test *must match the merge your system actually performs*, or the audit is worthless. The harness above modeled merge as "apply the net effect of both branches to the common base," which is the right model for a numeric balance replicated by tracking deltas. But if your system instead merges by "last writer wins on the absolute value," the counterexample is different (one withdrawal is simply lost, hiding the underflow but *also* losing money — arguably worse). The I-confluence question is always relative to a *specific* merge semantics, so the first step of any audit is to write down, precisely, how your system reconciles divergent states — and then test *that* merge. Auditing against an idealized merge you do not actually implement gives false confidence; auditing against the real merge is what catches the bugs that will actually occur.

### 5.5 Example 5 — Escrow / reservation to avoid coordination on a limited resource

The negative-balance and limited-inventory invariants are non-I-confluent, so a naive coordination-free implementation is wrong. But there is a classic technique — **escrow**, or **reservation** — that lets you serve the *hot path* coordination-free while still enforcing the global limit exactly *in aggregate*. The idea: partition the global budget (total seats, total inventory, total rate-limit tokens) into per-node *reservations*. Each node may spend down its own reservation with purely local, coordination-free decisions; only when a node exhausts its reservation must it coordinate — to request more budget from a central authority or to rebalance from peers.

```go
// Escrow holds a local reservation of a globally-limited resource.
// Hot-path Claim is coordination-free until the local budget runs out.
// Consistency: never over-sells in aggregate (the sum of reservations
// never exceeds the global limit); may reject locally while budget
// exists elsewhere (the price of avoiding coordination).
type Escrow struct {
    mu        sync.Mutex
    remaining int64 // this node's reserved budget
}

func NewEscrow(reserved int64) *Escrow { return &Escrow{remaining: reserved} }

// Claim spends from the local reservation. No remote round trip on the
// common path. Returns false when this node's budget is exhausted.
func (e *Escrow) Claim(n int64) bool {
    e.mu.Lock()
    defer e.mu.Unlock()
    if e.remaining < n {
        return false // locally out; caller may trigger a (rare) refill
    }
    e.remaining -= n
    return true
}

// Refill is the rare, coordinated slow path: a node whose budget ran low
// requests more from the central allocator (which enforces the global cap).
func (e *Escrow) Refill(granted int64) {
    e.mu.Lock()
    defer e.mu.Unlock()
    e.remaining += granted
}
```

The genius of escrow is that it converts a non-monotonic global decision ("is there any seat left, across the whole system?") into a monotonic local one ("does *my* reservation have budget?"). The global invariant "seats sold `≤` total seats" is preserved *by construction*, because the sum of all reservations never exceeds the total — the central allocator only ever hands out budget it actually has. The cost is a loss of *precision at the boundary*: a node may reject a claim ("sold out") while another node still holds unused reservation, so you can be locally sold-out while globally there is stock. In exchange you get coordination-free, always-available, linearly-scalable claims on the hot path, coordinating only on the rare refill/rebalance. This is the workhorse pattern behind seat-reservation systems, inventory decrement at scale, and distributed rate limiters.

A subtle point about escrow's correctness is worth stating explicitly, because it is the crux of why the technique is *safe* despite being coordination-free on the hot path. The global invariant "total claimed `≤` total limit" is maintained not by checking it on every claim (which would require coordination) but by maintaining a *stronger, local* invariant that *implies* it: "the sum of all outstanding reservations `≤` total limit, and each node claims only within its own reservation." Because the sum of reservations never exceeds the limit and each claim stays within a reservation, the total claimed can never exceed the limit — proven without any node ever observing the global claimed count. This is the general pattern for coordination-free invariant maintenance: find a *local* invariant, checkable without coordination, that *implies* the *global* invariant you actually care about. Escrow's local invariant (claim `≤` my reservation) implies the global one (total `≤` limit) by construction. Whenever you want to maintain a global invariant coordination-free, ask: is there a local invariant that implies it? If so, you can check the local one freely and inherit the global one for free.

Escrow deserves recognition as one of the oldest and deepest ideas in this space: it was formalized in the database literature by Patrick O'Neil in his 1986 "escrow transactional method," predating CRDTs and CALM by decades, precisely to allow high-concurrency updates to aggregate fields (like an account balance or an inventory count) without the transactions serializing on the hot row. O'Neil's insight was that if you know an update *stays within a proven range* (a withdrawal that keeps the balance above the floor), you can commit it against a *reserved portion* of the aggregate without needing to see the exact current global value — you only need to know your reservation covers your withdrawal. This decouples the transaction from the global state, which is exactly the coordination-avoidance move, arrived at from the transaction-processing tradition rather than the replicated-data tradition. The convergence of these two lineages — O'Neil's escrow and Shapiro's CRDTs, unified by Bailis's I-confluence — is a beautiful example of the same fundamental idea being discovered independently in different subfields and only later recognized as one thing.

The sizing of escrow reservations is itself a design problem with real tradeoffs, worth thinking through. Large reservations mean rare refills (less coordination) but coarser precision at the boundary (a node holding a big reservation that goes idle strands a lot of budget) and worse behavior under skew (one hot node exhausts its share while others sit on unused budget). Small reservations mean fine precision and good budget utilization but frequent refills (more coordination). The sweet spot depends on the resource: for a huge inventory with uniform load, large reservations amortize coordination beautifully; for a scarce resource near exhaustion, you must shrink reservations (and refill more often) as the pool depletes, so that the last few units are not stranded on an idle node. Adaptive schemes shrink the reservation size as the global pool approaches empty — a graceful transition from "coordination-free while plentiful" to "increasingly coordinated as scarce," which is exactly right, because coordination only truly matters at the boundary where the invariant is at risk.

> **Takeaway (Example 5).** Escrow is the canonical technique for the *bounded-resource* archetype of non-monotonicity. It maintains a global cap coordination-free on the hot path by enforcing a *local* invariant (claim `≤` my reservation) that *implies* the global one (total `≤` cap), coordinating only on the rare refill/rebalance. The cost is boundary imprecision (locally sold-out while stock exists elsewhere), which is acceptable for fungible aggregates and unacceptable for exact-uniqueness — know which archetype you face before reaching for escrow.

### 5.6 Example 6 — Sharding for locality to keep transactions single-shard

Even when an operation *must* coordinate, you can make the coordination dramatically cheaper by ensuring it stays *within a single shard*, avoiding the multi-participant, multi-round-trip cost of cross-shard two-phase commit. The technique is **co-location by entity group**: partition data so that everything a single transaction touches lives on the same shard. If all of a user's data (their profile, orders, cart, balance) is sharded by `user_id`, then any transaction scoped to one user is single-shard and can use a cheap local transaction — no 2PC, no cross-node coordination.

```go
// shardFor routes a key to its owning shard by a co-location key.
// Co-locating by user_id keeps per-user transactions single-shard.
func shardFor(coLocationKey string, numShards int) int {
    h := fnv.New32a()
    _, _ = h.Write([]byte(coLocationKey))
    return int(h.Sum32()) % numShards
}

// A per-user transfer stays on one shard if both accounts belong to the
// same user's entity group. Single-shard → local transaction, no 2PC.
func (c *Cluster) TransferWithinUser(ctx context.Context, userID string, from, to string, amt int64) error {
    shard := c.shards[shardFor(userID, len(c.shards))]
    return shard.LocalTxn(ctx, func(tx *Txn) error { // single-shard ACID
        if tx.Balance(from) < amt {
            return errInsufficientFunds
        }
        tx.Debit(from, amt)
        tx.Credit(to, amt)
        return nil
    })
}
```

The design principle is *put things that change together on the same shard*. When you can do this, the non-monotonic invariants (balance `≥ 0`, uniqueness within the user's namespace) are enforced by a cheap single-shard transaction, and coordination never leaves one node. When you *cannot* — a transfer between two *different* users on two different shards — you are forced into cross-shard coordination (2PC or a distributed transaction), which is why systems like Google Spanner and CockroachDB work so hard to encourage entity-group co-location and to make cross-shard transactions the exception rather than the rule. The escalating cost ladder is: local (no coordination) → single-shard txn (cheap coordination) → cross-shard txn (expensive coordination). Sharding for locality is the discipline of keeping as much work as possible on the cheap rungs.

The idea of an *entity group* as the unit of single-shard transactionality was pioneered explicitly by Google's Megastore, which offered ACID transactions *within* an entity group (cheap, single-shard) and only weaker, coordination-heavy guarantees *across* groups. This was a deliberate schema-design contract with the application developer: *choose your entity-group boundaries to match your transaction boundaries, and you get cheap ACID; cross those boundaries and you pay*. The developer's job becomes a data-modeling exercise in coordination avoidance — deciding what to co-locate so that the common transactions stay local. This is a profound shift in where the coordination-avoidance decision lives: it moves from the infrastructure into the *schema*, making it the application designer's responsibility to shape the data so that the CALM-favorable, single-shard case is the common one. Systems that get this right (co-locating a user's data, an order's line items, a document's sections) run the overwhelming majority of transactions single-shard; systems that get it wrong (sharding naively by a key unrelated to transaction boundaries) find that nearly every transaction spans shards and drowns in cross-shard coordination.

A caution about the limits of sharding-for-locality: not every workload *has* a locality structure to exploit. Some transactions are inherently global — a bank transfer between arbitrary accounts, a social-graph operation touching two arbitrary users, an analytics query spanning all shards. For these, no sharding scheme makes them single-shard, and you must either accept cross-shard coordination or redesign the operation itself (for example, modeling a transfer as two independent, idempotent, eventually-reconciled half-operations plus a monotone settlement log, rather than one atomic cross-shard transaction). Recognizing when a workload has exploitable locality (mostly per-entity operations) versus when it is intrinsically global (mostly cross-entity operations) is a key early design judgment, because it determines whether sharding-for-locality will solve your coordination problem or merely relocate it.

### 5.7 Example 7 — Cell-based architecture for fault and coordination isolation

**Cell-based architecture** partitions the *entire system* — not just the data, but the servers, load balancers, and dependencies — into independent, self-contained **cells**, each serving a subset of users or tenants. A request is routed to exactly one cell and served entirely within it; cells share nothing on the request path. This isolates both *faults* (a cell failure affects only its users) and *coordination* (any coordination a request needs happens inside its cell, never across cells). The defining constraint is that a request never needs data or a decision from another cell — which requires that the *partitioning key* (how requests map to cells) aligns with the *coordination boundaries* of the workload, exactly as entity-group co-location aligns sharding with transaction boundaries. Choose the cell key so that everything a request touches lives in one cell, and you get true isolation; choose it poorly so that requests routinely need cross-cell data, and you have merely added a routing layer on top of a still-coordinated system.

Where the earlier examples avoided coordination at the level of a *data structure* (CRDT) or a *transaction* (sharding, escrow), cells avoid it at the level of the *entire system topology*. This is the most macroscopic application of the chapter's central move, and it is complementary to the others rather than a replacement: within a cell you still use CRDTs for monotone state, single-shard transactions for the non-monotone islands, and escrow for limited resources — cells simply guarantee that none of that coordination ever needs to reach across cell boundaries. Think of cells as the outermost layer of a defense-in-depth against coordination: the inner layers (CRDTs, sharding, escrow) minimize coordination within a cell, and the cell boundary caps whatever coordination remains so it can never become global. A mature large-scale system applies all these techniques at once, at their respective scales.

```go
// Router maps a partition key to a cell. Each cell is a full, isolated
// stack (LB + services + storage). No cross-cell coordination on the
// request path → blast radius and coordination are both cell-scoped.
type Router struct{ cells []*Cell }

func (r *Router) Route(partitionKey string) *Cell {
    idx := int(fnv32(partitionKey)) % len(r.cells)
    return r.cells[idx] // sticky: this key always lands in this cell
}

// Within a cell, coordination (locks, single-shard txns) is local and
// bounded. A partition or overload in one cell cannot stall others.
func (c *Cell) Handle(ctx context.Context, req Request) (Response, error) {
    return c.stack.Serve(ctx, req) // fully self-contained
}
```

The coordination-avoidance payoff of cells is twofold. First, coordination is *bounded in scope*: whatever locking or consensus a cell needs involves only that cell's nodes, so its cost and its failure domain are both capped by the cell size, not the whole fleet — this directly limits the USL coherency term. Second, cells provide *blast-radius containment*: a coordination pathology (a hot lock, a wedged consensus group) that would take down a monolithic system takes down only one cell, leaving the rest of the fleet healthy. AWS uses cell-based architecture extensively for exactly these reasons. Cells are, in effect, sharding applied to the *whole system* rather than just the data, and they turn coordination from a global risk into a locally-contained one.

One more strategic note on cells before the quantitative argument: cells give you a *unit of everything*. They become the unit of capacity planning (add a cell to add capacity), the unit of deployment (roll out to one cell first), the unit of tenancy (assign a big customer their own cell), the unit of failure (a cell is the blast radius), and the unit of coordination (coordination never exceeds a cell). This uniformity is a large part of their operational appeal: instead of reasoning about the whole fleet as one entangled system, you reason about one cell and then multiply. The coordination-avoidance benefit — bounding coordination to a cell — is thus one facet of a broader simplification, in which the cell becomes the fundamental building block whose behavior you understand in isolation and then replicate. Systems that adopt cells often find that the discipline improves not just scalability but every aspect of operability, precisely because it forces the shared, entangled, globally-coordinated parts to be identified and eliminated.

The connection between cells and the USL is worth making quantitative. Recall that the Universal Scalability Law penalizes throughput by a coherency term proportional to `N × (N − 1)` — the number of *pairs* of nodes that must be kept coherent — which grows quadratically and is what bends the scalability curve downward. Cells break this quadratic growth by capping the number of nodes that ever coordinate at the cell size `C`, independent of the total fleet size `N`. Instead of one system of `N` nodes with `O(N²)` coherency cost, you have `N/C` independent cells each with `O(C²)` cost, for a total of `(N/C) × C² = N × C` — *linear* in `N` for a fixed cell size. This is the mathematical reason cell-based architecture restores linear scalability to workloads that would otherwise hit the USL wall: it converts a single quadratic coordination cost into many small, bounded ones. Choosing the cell size `C` is thus a direct tradeoff between coordination overhead (smaller cells coordinate less) and operational overhead (more cells to manage, and each cell must be large enough to hold a complete, fault-tolerant stack).

There is a critical design constraint that makes or breaks cell-based architecture: the *routing layer* must not become a global coordination point, or you have simply moved the bottleneck rather than eliminated it. If every request must consult a single, coordinated router to learn its cell, that router is a shared, coordinated resource with all the availability and scaling problems cells were meant to avoid. Mature cell architectures therefore keep routing *coordination-free*: the cell assignment is a deterministic, cacheable function of the partition key (so any node can compute it without asking anyone), or it is a slowly-changing mapping that clients cache and only refresh occasionally. The routing layer, if it holds state at all, is made either stateless-and-computed or itself highly-available-and-cellular. This detail is the difference between a cell architecture that genuinely eliminates global coordination and one that merely hides a global coordinator behind a routing tier — a distinction that only becomes apparent under the load or partition conditions where the hidden coordinator finally bites.

> **Takeaway (Examples 6 & 7).** Sharding for locality and cell-based architecture do not *remove* coordination for non-monotone operations; they *bound* it. Sharding bounds it to a single shard (a cheap local transaction instead of cross-shard 2PC); cells bound it to a single cell (a contained failure and coordination domain instead of a global one). Both work by aligning the partitioning boundary with the coordination boundary, so that operations rarely need to cross it. When they must cross — a cross-shard transfer, a cross-cell query — the full coordination cost returns, which is why the partitioning key must be chosen to make crossings rare.

### 5.8 Example 8 — State-based CRDT merge recap (PN-Counter, OR-Set)

We recap the two most useful CRDTs beyond G-Counter/G-Set, because they show how to *extend* the monotone core to support seemingly non-monotone operations (decrement, remove) by re-encoding them as monotone additions. A **PN-Counter** supports both increment and decrement by keeping *two* G-Counters — `P` for increments and `N` for decrements — and reporting `sum(P) − sum(N)`. Both `P` and `N` only ever grow, so the whole structure is monotone; decrement is just an increment of `N`.

```go
// PNCounter supports inc and dec via two grow-only counters.
// Both P and N are monotone; value = sum(P) - sum(N).
// NOTE: cannot enforce value >= 0 (that invariant is NOT I-confluent).
type PNCounter struct{ p, n *GCounter }

func NewPNCounter(id string) *PNCounter { return &PNCounter{p: NewGCounter(id), n: NewGCounter(id)} }
func (c *PNCounter) Inc(by uint64)      { c.p.Inc(by) }
func (c *PNCounter) Dec(by uint64)      { c.n.Inc(by) } // dec = monotone add to N
func (c *PNCounter) Value() int64       { return int64(c.p.Value()) - int64(c.n.Value()) }
func (c *PNCounter) Merge(o *PNCounter) { c.p.Merge(o.p); c.n.Merge(o.n) }
```

The crucial caveat, worth repeating: a PN-Counter converges but *cannot enforce a floor*. It will happily merge to a negative value if concurrent decrements exceed the balance, because `value ≥ 0` is not I-confluent. If you need a floor, you need escrow (§5.5) or coordination — the CRDT alone is not enough. This is the single most common CRDT mistake: assuming convergence implies invariant maintenance. An **OR-Set** (Observed-Remove Set) similarly re-encodes removal as monotone: each add attaches a *unique tag*, remove records the *set of tags observed at removal time*, and an element is present iff it has at least one add-tag not cancelled by a remove. Because you only ever *add* tags (to the add-set or the remove-set), the structure is monotone, and re-adding after removing works (it creates a fresh, uncancelled tag). But note that an OR-Set converges without enforcing "at most one of X" — that uniqueness invariant remains non-I-confluent and needs coordination.

The recurring design move across all of these CRDTs is worth stating as a principle, because it is the general recipe for making a non-monotone operation monotone: *re-encode the operation so that it only ever adds facts, and compute the observable result as a function of the accumulated facts*. Decrement becomes "add to the N-counter" (PN-Counter). Removal becomes "add a tombstone" (2P-Set) or "add the observed add-tags to the remove-set" (OR-Set). "The current value" becomes "add a timestamped value, and report the one with the highest timestamp" (LWW-Register). In each case, the underlying state is grow-only and its merge is a trivial join, while the *interpretation* of that state reconstructs the desired semantics — including semantics that look destructive. This "grow the log, interpret at read time" pattern is enormously general: it is the same idea behind event sourcing, append-only databases, and immutable data structures. Whenever you face an operation that seems inherently non-monotone, the first thing to try is to re-express it as an addition to an append-only structure with a read-time interpretation, because if you can, you inherit coordination-free convergence for free.

But — and this is the caveat the CRDT literature sometimes underemphasizes — re-encoding an operation as monotone makes the *data structure* converge; it does *not* automatically make your *application invariant* I-confluent. An LWW-Register converges, but "last writer wins" silently *discards* concurrent writes, which is a correctness disaster if those writes were both meant to be kept (imagine two users editing different fields of a profile, and one edit vanishing). An MV-Register (multi-value) instead *keeps* all concurrent writes and hands the conflict to the application to resolve — more honest, but it pushes the non-monotone resolution decision up to the caller, who must then either merge them monotonically (great) or make a non-monotone choice that needs coordination (back to square one). The lesson: re-encoding buys you convergence, and convergence buys you a *place to stand*, but whether the converged state satisfies your invariant is still a separate I-confluence question you must answer for your specific application semantics. CRDTs are a powerful toolkit, not a correctness oracle.

### 5.9 Example 9 — A decision procedure: "is this monotonic / I-confluent?"

Pulling the theory together, here is the decision procedure to run on *every* operation and invariant in a design. It is the practical distillation of CALM and I-confluence:

```
DECISION PROCEDURE — "Do I need coordination for this?"

1. Does the operation only ADD facts (grow a set, raise a counter,
   append a log, assert existence)?
        YES → likely MONOTONIC → candidate for coordination-free.
        NO  → go to 2.

2. Does the logic branch on ABSENCE, NEGATION, UNIQUENESS, "the latest",
   "the maximum-and-nothing-after", or a FLOOR/CAP that concurrent ops
   could jointly violate?
        YES → NON-MONOTONIC → coordination REQUIRED (or reshape, step 4).

3. INVARIANT CHECK (I-confluence): take two I-valid states derivable by
   your transactions; MERGE them. Can the merge ever violate the invariant?
        YES → NOT I-confluent → coordination REQUIRED.
        NO  → I-confluent → coordination-free is SAFE.

4. RESHAPE options before accepting coordination:
     - Replace delete with tombstone / OR-Set (monotone removal).
     - Replace "latest value" with merge over timestamped values.
     - Replace decrement-with-floor with ESCROW reservations.
     - CO-LOCATE (shard) so required coordination stays single-shard.
     - Split the op: monotone FAST PATH + rare coordinated SLOW PATH.

5. If coordination is truly required, make it the CHEAPEST that suffices:
   single-shard txn > cross-shard txn; scoped lock+fencing > global lock;
   confine it to a CELL to bound blast radius.
```

Applied honestly, this procedure prevents both failure modes: it stops you from coordinating monotonic work (step 1/3 clear it as safe) and stops you from running non-monotonic work coordination-free (steps 2/3 flag it). The reshape step (4) is where the real engineering creativity lives — most non-monotonic operations can be *partially* reshaped so that the coordinated part shrinks to a rare slow path, which is the subject of the final example.

The word "honestly" in the previous paragraph is doing real work and deserves emphasis. The most common way this procedure fails is not that engineers cannot follow it but that they *rationalize* their way to the answer they want. Faced with a uniqueness constraint they wish were coordination-free, they convince themselves that "duplicates are rare and we can clean them up later" — which is sometimes a legitimate business decision but is often wishful thinking that ignores the cost and difficulty of the cleanup. Or they declare an invariant "eventually consistent" without checking I-confluence, conflating convergence with correctness (§8.1). The procedure only protects you if you run it *adversarially against your own preferences*: actively try to construct the merge counterexample (step 3) rather than assuming none exists, and be honest when you find one. The falsification harness of §5.4 is valuable precisely because it externalizes this honesty — a test that finds a counterexample is harder to rationalize away than a mental argument you conducted while hoping to reach a particular conclusion. Treat the decision procedure as a check on your own biases, not merely as a checklist, and it will catch the mistakes that a checklist run in good faith toward a desired answer would miss.

There is also a temporal dimension to running this procedure that teams neglect: the classification is not permanent. An operation that is monotone today can become non-monotone tomorrow when a feature adds a delete, a uniqueness requirement, or an exact cap. Because I-confluence is relative to the transaction set (§1.7), *every change to what operations act on a piece of state is a trigger to re-run the audit for that state's invariants*. The discipline is to treat the coordination classification as a living property of the system, re-examined whenever the operation set changes, rather than a one-time design-phase exercise. A lightweight way to institutionalize this is to annotate each piece of replicated state and each invariant with its current classification and the transaction set it was audited against, so that a code review touching that state can immediately see "this invariant was proven I-confluent *under inserts only* — you are adding a delete, so re-audit." Without this discipline, a system's careful coordination-avoidance design silently rots as features accumulate, and the audit that was correct at launch becomes stale and wrong.

> **Takeaway (Examples 8 & 9).** CRDTs re-encode destructive operations (decrement, remove, overwrite) as monotone accumulation, buying convergence for free — but convergence is not invariant maintenance, so you must still run the I-confluence test on your specific invariant under the CRDT's merge. The decision procedure of Example 9 is the routine that ties everything together: classify by write-shape and read-predicate, falsify I-confluence, reshape where possible, and coordinate minimally where not. Run it on every operation and every invariant, and re-run it whenever the operation set changes.

### 5.10 Example 10 — Combining a monotonic fast path with a rare coordinated slow path

The highest form of coordination-avoiding design is the **fast-path / slow-path split**: serve the overwhelming majority of operations coordination-free on a monotonic fast path, and fall back to coordination only for the rare cases that genuinely need it. Escrow is one instance (local claim fast path, refill slow path); here is the pattern in general form for a limited resource.

```go
// AllocateSeat: monotone fast path (spend local escrow, coordination-free)
// with a rare coordinated slow path (refill from the central allocator).
// Consistency: never over-allocates globally; fast path is always-available
// while local budget lasts; only the slow path can block/fail under partition.
func (n *Node) AllocateSeat(ctx context.Context) (ok bool, err error) {
    if n.escrow.Claim(1) { // FAST PATH: local, no round trip, always available
        return true, nil
    }
    // SLOW PATH (rare): coordinate to fetch more budget. This is the only
    // place we pay RTT / risk unavailability under partition.
    granted, err := n.allocator.Request(ctx, refillBatch) // coordinated
    if err != nil {
        return false, err // could not coordinate → honestly report unavailable
    }
    if granted == 0 {
        return false, nil // globally sold out
    }
    n.escrow.Refill(granted)
    return n.escrow.Claim(1), nil
}
```

The economics are compelling: if the refill batch is, say, 100 seats, then only 1 in 100 allocations touches the slow path, so 99% of operations are coordination-free, always-available, and locally fast, while the global invariant "seats `≤` total" is still enforced exactly. You have paid the coordination tax on 1% of operations instead of 100%. This ratio — monotone fast path dominating, coordinated slow path rare — is the signature of a well-designed scalable system. Generalize it: a linearizable read cache with a rare consistency check, a lock-free append with a rare compaction, a local sequence-number allocator with a rare block-request from a central minter. In every case the discipline is the same: *find the monotone 99% and run it free; fence the non-monotone 1% and coordinate only there.*

Reconnect this to Amdahl's Law to see the payoff precisely. If the coordinated slow path is a fraction `s` of operations, then by Amdahl the maximum speedup is `1/s`. A design that coordinates every operation has `s = 1` and a speedup ceiling of `1×` — no scaling at all past the coordinated resource. A fast/slow split with a refill batch of 100 has `s = 0.01`, a ceiling of `100×`; a batch of 10,000 has `s = 0.0001`, a ceiling of `10,000×`. The batch size directly buys you scaling headroom by shrinking the serial fraction. This is why the single most impactful lever in a fast/slow design is *increasing the batch size of the slow path* — every tenfold increase in batch size buys a tenfold increase in the Amdahl ceiling, at the cost of coarser precision at the boundary. Seeing the batch size as "the knob that sets your scaling ceiling" rather than "an implementation detail of refills" is the mark of understanding *why* the fast/slow pattern works, not just *that* it works.

The fast/slow split also has a graceful-degradation property that pure coordination lacks: when coordination becomes *impossible* (a partition cuts the node off from the central allocator), the fast path keeps working until the local budget is exhausted, and only then does the node degrade — and it degrades to an honest "temporarily unavailable for this resource," not to a silent correctness violation. Contrast a purely-coordinated design, which becomes unavailable the *instant* the partition begins. The fast/slow design thus converts a hard availability cliff into a gentle slope: full service while budget lasts, then a clean, bounded degradation, then recovery when coordination is restored. This is exactly the behavior you want from a resilient system, and it falls out naturally from confining coordination to a rare, deferrable slow path rather than putting it on the hot path where every operation depends on it.

---

> **Takeaway (Example 10).** The fast/slow-path split is the signature of a mature scalable design: a monotone, coordination-free common path serving the overwhelming majority of operations, and a rare, deferrable coordinated slow path handling only what genuinely requires it. Its batch size directly sets the Amdahl scaling ceiling (`1/s`), and its structure converts a hard availability cliff into a graceful degradation. When you see this shape — optimistic common path plus rare coordinated repair/refill — you are looking at coordination avoidance done right.

## 6. Mental models / diagrams

Diagrams make the abstract algebra of monotonicity tangible. Study each one until you can redraw it from memory; the ability to sketch these on a whiteboard is what lets you reason about coordination in a design review. The five diagrams below are chosen to cover the full arc: one for the *theory* (the lattice), one for the *cost you are avoiding* (the round-trip timeline), and three for the *techniques* (sharding, escrow, cells). Together they give you a visual vocabulary that maps directly onto the prose, so that when you later think "how do I avoid coordination here?" you can reach for the picture — decompose the shared resource — rather than starting from equations.

### 6.1 The join-semilattice of monotone growth

State only ever moves *upward* through the partial order `⊑`. Two replicas that diverge always have a *least upper bound* (their join `⊔`) that both can reach, guaranteeing convergence without coordination.

```
                    {a, b, c}          ← top: everything known
                   /    |    \
              {a,b}   {a,c}   {b,c}
               / \    /  \    / \
            {a}   {b}      {c}          ← replicas start here, diverge
               \   |   ___/
                \  |  /
                 (∅)                    ← bottom: nothing known

  Replica A: ∅ → {a} → {a,b}
  Replica B: ∅ → {b} → {b,c}
  Merge (join):  {a,b} ⊔ {b,c} = {a,b,c}   ← both converge UP, order-free

  Monotonicity = you may only ever climb this lattice, never descend.
  Removal would require descending → not coordination-free.
```

### 6.2 Coordination round-trip cost vs. coordination-free

The timeline contrast between an operation that must coordinate (paying RTT and risking unavailability) and one that acts locally.

```
COORDINATED write (linearizable quorum):
  client ──req──▶ node ──prepare──▶ peers        t0
                       ◀──ack──────                t0 + ½RTT
                 ──commit──▶ peers                 (may need 2nd round)
                       ◀──ack──────                t0 + 1RTT+
  client ◀─resp── node                            latency ≥ 1 RTT
                                                   BLOCKS if peers unreachable

COORDINATION-FREE write (monotone CRDT):
  client ──req──▶ node   (apply locally, merge later in background)
  client ◀─resp── node                            latency ≈ local
  ...later...  node ──gossip/merge──▶ peers (async, off critical path)
                                                   ALWAYS available on this node
```

### 6.3 Sharding to avoid cross-shard 2PC

Co-locating an entity group on one shard turns a multi-round cross-shard commit into a single-shard local transaction.

```
BAD: transfer touches two shards → distributed 2PC
   shard-1(from)   coordinator   shard-2(to)
        │  ◀─prepare─┤ ─prepare─▶ │
        │  ─yes────▶ │ ◀────yes── │
        │  ◀─commit─┤ ─commit──▶  │        3+ round trips, blocks if either down

GOOD: co-locate by user_id → single-shard local txn
   shard-K (holds ALL of user's accounts)
        │ BEGIN; debit(from); credit(to); COMMIT │   0 cross-node round trips
```

### 6.4 Escrow splitting a global limit into per-node reservations

The global cap is partitioned into local budgets; nodes spend locally and coordinate only to refill.

```
        GLOBAL LIMIT = 1000 seats
        ┌───────────────┴───────────────┐
     Allocator (enforces sum ≤ 1000)
        │        │         │        │
     ┌──▼──┐  ┌──▼──┐   ┌──▼──┐  ┌──▼──┐
     │ N1  │  │ N2  │   │ N3  │  │ N4  │
     │ 250 │  │ 250 │   │ 250 │  │ 250 │   ← per-node reservations
     └──┬──┘  └──┬──┘   └──┬──┘  └──┬──┘
   claim(1)   claim(1)  claim(1)  ...        ← LOCAL, coordination-free
        │                                     until a node hits 0, then:
        └── refill request ──▶ Allocator      ← RARE coordinated slow path
```

### 6.5 Cell-based architecture isolation

Each cell is a full, independent stack. A failure or hot lock in one cell is contained; coordination never crosses cell boundaries.

```
                    Router (partition key → cell)
        ┌───────────────┼───────────────┐
    ┌───▼────┐      ┌────▼───┐      ┌────▼───┐
    │ CELL A │      │ CELL B │      │ CELL C │
    │ LB     │      │ LB     │      │ LB     │
    │ svcs   │      │ svcs   │      │ svcs   │   coordination stays
    │ store  │      │ store  │      │ store  │   INSIDE each cell
    └────────┘      └───XXX──┘      └────────┘
     healthy        FAILED/hot       healthy
                     (blast radius = 1 cell only; A & C unaffected)
```

A remark on reading these diagrams together: notice that four of the five are variations on a single theme — *partition the problem so that no shared, coordinated resource sits on the hot path*. The lattice diagram (§6.1) partitions *time* into an ever-growing order that any replica can climb independently. The escrow diagram (§6.4) partitions a *global quantity* into per-node budgets. The sharding diagram (§6.3) partitions *data* so transactions stay local. The cell diagram (§6.5) partitions the *entire system* so coordination never crosses cells. In each case the move is the same: take something that would otherwise force nodes to synchronize on a shared point, and decompose it into independent local pieces that only occasionally, and cheaply, need to reconcile. The round-trip diagram (§6.2) is the odd one out because it shows the *cost you are avoiding* — the timeline of a synchronous coordination that the other four diagrams exist to eliminate. If you internalize this single meta-pattern — *decompose the shared coordinated resource into independent local ones* — you have the generative idea behind essentially every technique in this chapter, and you can invent new instances of it for problems not covered here.

---

> **Meta-pattern to carry forward.** Every diagram and every technique in this chapter is an instance of one move: *take a shared resource that would force nodes to synchronize, and decompose it into independent local pieces that reconcile only occasionally and cheaply.* Counters decompose into per-replica slots; limits decompose into per-node reservations; data decomposes into co-located shards; the whole system decomposes into cells. If you remember only one sentence, remember that one — it generates all the rest.

## 7. Code snippet

A complete, runnable, race-free Go program demonstrating a state-based **OR-Set** CRDT (add, remove, re-add) whose merge is a commutative/associative/idempotent join, plus a demo of two replicas diverging and converging. Run with `go run main.go`; verify race-freedom with `go test -race` if you wrap the demo in a test. The consistency guarantee is **strong eventual consistency**: replicas that have observed the same set of operations converge to the same state regardless of message order, duplication, or delay — with *no coordination*.

Why an OR-Set rather than the simpler G-Set for the flagship example? Because the OR-Set is the smallest CRDT that demonstrates the *hard* part of coordination-free design: supporting an operation (removal) that *looks* non-monotone but is made monotone through clever re-encoding (unique tags). The G-Set is instructive but almost trivially monotone — it only adds. The OR-Set shows the real craft: taking a destructive-seeming operation and expressing it as pure accumulation, so that add, remove, and re-add all converge correctly under any message interleaving. If you understand *why* the OR-Set's tag mechanism works — why attaching a unique tag to each add and recording observed tags on remove makes concurrent add-vs-remove resolve deterministically — you understand the central technique of the entire CRDT toolkit. The example is chosen to teach that technique, not merely to show a working merge. Study especially the interplay between the add-tags and the remove-set: an element is present iff it has an add-tag that no remove has cancelled, which means a concurrent add (with a fresh tag the remover never saw) correctly survives a remove, encoding the "add wins" semantics of the observed-remove design.

```go
package main

import (
	"fmt"
	"sync"
)

// tag uniquely identifies a single add operation, so that concurrent
// add/remove/re-add are all encoded as MONOTONE additions to tag-sets.
type tag struct {
	replica string
	seq     uint64
}

// ORSet is a state-based Observed-Remove Set CRDT.
// Invariant maintained: element present iff it has an add-tag that is
// not present in the remove-set. Merge is a semilattice join (ACI).
// Consistency: strong eventual consistency; all mutations are local
// and coordination-free. NOTE: does NOT enforce uniqueness ("at most
// one X") — that invariant is not I-confluent and needs coordination.
type ORSet struct {
	mu      sync.Mutex
	replica string
	seq     uint64
	adds    map[string]map[tag]struct{} // element -> set of add-tags
	removes map[tag]struct{}            // observed-removed tags (grow-only)
}

func NewORSet(replica string) *ORSet {
	return &ORSet{
		replica: replica,
		adds:    map[string]map[tag]struct{}{},
		removes: map[tag]struct{}{},
	}
}

// Add: monotone — creates a fresh unique tag for the element.
func (s *ORSet) Add(elem string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.seq++
	t := tag{replica: s.replica, seq: s.seq}
	if s.adds[elem] == nil {
		s.adds[elem] = map[tag]struct{}{}
	}
	s.adds[elem][t] = struct{}{}
}

// Remove: monotone — records the currently-observed add-tags as removed.
// Re-adding later creates a NEW tag not in removes, so it reappears.
func (s *ORSet) Remove(elem string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for t := range s.adds[elem] {
		s.removes[t] = struct{}{}
	}
}

// Contains: present iff some add-tag is not cancelled by removes.
func (s *ORSet) Contains(elem string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for t := range s.adds[elem] {
		if _, removed := s.removes[t]; !removed {
			return true
		}
	}
	return false
}

// Merge is the JOIN: union of add-tags and union of remove-tags.
// Commutative, associative, idempotent → order/duplicate/delay tolerant.
func (s *ORSet) Merge(other *ORSet) {
	other.mu.Lock()
	snapshotAdds := map[string]map[tag]struct{}{}
	for elem, tags := range other.adds {
		cp := map[tag]struct{}{}
		for t := range tags {
			cp[t] = struct{}{}
		}
		snapshotAdds[elem] = cp
	}
	snapshotRemoves := map[tag]struct{}{}
	for t := range other.removes {
		snapshotRemoves[t] = struct{}{}
	}
	other.mu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	for elem, tags := range snapshotAdds {
		if s.adds[elem] == nil {
			s.adds[elem] = map[tag]struct{}{}
		}
		for t := range tags {
			s.adds[elem][t] = struct{}{}
		}
	}
	for t := range snapshotRemoves {
		s.removes[t] = struct{}{}
	}
}

func main() {
	a := NewORSet("A")
	b := NewORSet("B")

	// Two replicas act independently, no coordination:
	a.Add("apple")
	a.Add("banana")
	b.Add("apple")   // concurrent add of same element (distinct tags)
	b.Remove("apple") // B removes only the tags B has observed (its own)

	fmt.Println("before merge:")
	fmt.Printf("  A apple=%v banana=%v\n", a.Contains("apple"), a.Contains("banana"))
	fmt.Printf("  B apple=%v banana=%v\n", b.Contains("apple"), b.Contains("banana"))

	// Merge both directions (order-independent):
	a.Merge(b)
	b.Merge(a)

	fmt.Println("after merge (converged):")
	fmt.Printf("  A apple=%v banana=%v\n", a.Contains("apple"), a.Contains("banana"))
	fmt.Printf("  B apple=%v banana=%v\n", b.Contains("apple"), b.Contains("banana"))
	// apple stays present: A's add-tag was never observed/removed by B,
	// so the concurrent add "wins" over B's remove — the OR-Set semantics.
}
```

The key correctness property is that every mutation is a *monotone addition* to a grow-only structure (add-tags, remove-tags), so `Merge` is a pure semilattice join and needs no coordination. The `Merge` method also demonstrates careful lock discipline: it snapshots the other replica's state under *its* lock, releases it, then applies under *this* replica's lock, avoiding any lock-ordering deadlock between two concurrently-merging replicas — a small but important detail for race-freedom (`go test -race` clean).

Notice the deliberate distinction this code draws between *distributed* coordination avoidance and *local* thread safety — a distinction beginners frequently blur. The OR-Set needs *no distributed coordination*: replicas never block on one another, and `Merge` produces the correct converged state regardless of message order or duplication. But *within* a single replica, the state is still shared mutable memory that concurrent goroutines might touch, so it *does* need a local mutex to prevent data races. "Coordination-free" is a statement about the *network* — no cross-node blocking — not a license to ignore intra-node synchronization. Conflating the two leads to a classic mistake: assuming that because a CRDT is "conflict-free," you can mutate it from multiple goroutines without a lock. You cannot; the race detector will (correctly) flag it. The mental model to hold is two independent axes: the *distributed* axis (does this operation block on remote nodes? — no, for a CRDT) and the *local* axis (is this in-memory state protected against concurrent goroutines? — yes, via the mutex). A production-grade coordination-free type must be correct on *both* axes.

The lock-ordering care in `Merge` is worth dwelling on because it is a subtle deadlock trap specific to symmetric merge. If replica A calls `A.Merge(B)` while replica B simultaneously calls `B.Merge(A)`, and each grabbed *its own* lock first and then tried to grab the *other's*, you would have the textbook deadlock: A holds `A.mu` waiting for `B.mu`, while B holds `B.mu` waiting for `A.mu`. The code sidesteps this entirely by *never holding two locks at once*: it takes the source lock, copies out a snapshot, releases the source lock, and only *then* takes the destination lock to apply the snapshot. This "snapshot-then-apply" discipline — copy under one lock, mutate under another, never both held together — is a broadly useful pattern for any operation that must read one lock-protected structure and write another, and it is exactly the kind of lock-hierarchy discipline the project's engineering standards mandate. It is a small detail, but it is the difference between a merge that runs clean under `-race` and heavy concurrency and one that deadlocks intermittently in production under exactly the conditions (two replicas merging each other simultaneously) that are hardest to reproduce.

---

> **Two-axis reminder.** "Coordination-free" is a claim about the *network* axis (no cross-node blocking), not the *local* axis (in-memory thread safety). A CRDT eliminates the former but still needs a mutex or single-writer discipline for the latter. Always verify both: run the design through the CALM/I-confluence lens for the distributed axis, and run the code under `-race` for the local axis. A type that is correct on one axis and broken on the other is still broken.

## 7b. Worked example (trace, step by step)

Let us trace two scenarios side by side: a monotone counter that converges without coordination, and a non-monotone uniqueness check that cannot. Seeing them in parallel makes the CALM dividing line visceral.

### 7b.1 Monotone trace — two replicas increment and merge

Two replicas R1 and R2 of a G-Counter, initially both `{R1:0, R2:0}` (value 0). Messages may reorder and duplicate; we show that convergence is guaranteed regardless.

```
t0  R1: Inc(3) → counts={R1:3, R2:0}  value=3   (local, no coordination)
t1  R2: Inc(5) → counts={R1:0, R2:5}  value=5   (local, no coordination)
t2  R1 sends state {R1:3,R2:0} to R2  (may arrive late/duplicated)
t3  R2 sends state {R1:0,R2:5} to R1
t4  R1: Inc(2) → counts={R1:5, R2:0}  value=5
t5  R2 receives {R1:3,R2:0}: merge → max per slot → {R1:3,R2:5} value=8
t6  R1 receives {R1:0,R2:5}: merge → {R1:5,R2:5} value=10
t7  R1 sends {R1:5,R2:5} to R2 (duplicate of some info)
t8  R2 receives {R1:5,R2:5}: merge → {R1:5,R2:5} value=10   ← CONVERGED
t9  R2 receives the SAME message again (duplicate):
       merge → {R1:5,R2:5}  value=10   ← IDEMPOTENT, no change
```

Observe: no step ever required R1 to *wait* for R2 or vice versa; every increment was local and immediate. The final value 10 = 3+2+5 is exactly what a coordinated implementation would have computed, and it was reached despite reordering (t5 before t6) and duplication (t9). This is CALM in action: because increment is monotone and merge is ACI, coordination-free execution is not an approximation — it is *exactly correct*.

Trace through the *intermediate* values and notice something important: at various moments R1 and R2 disagreed about the value (R1 saw 5 while R2 saw 8, for instance, at t5–t6). A naive observer might call these disagreements "inconsistency" and worry. But they are not errors — they are *incompleteness*. Each replica's value at each moment is a *correct lower bound* on the true total, reflecting exactly the increments it has observed so far; it is never *wrong*, merely *not yet complete*. And crucially, every replica's value is *monotonically non-decreasing over time* — it only ever climbs toward the true total as more increments are observed, never overshooting and never retreating. This is the operational meaning of monotonicity in a running system: replicas climb toward the truth from below, at their own pace, and merging accelerates the climb. Contrast this with a non-monotone value, which could be *wrong in either direction* (too high or too low) and could *change direction* as merges arrive — the hallmark of a value you cannot trust until coordination has settled it. The intermediate disagreements in a monotone trace are safe to expose to users (a slightly-low count is usually fine); the intermediate values of a non-monotone computation are not, which is another way of seeing why non-monotone logic needs coordination before its results can be trusted.

### 7b.2 Non-monotone trace — two nodes both approve the last unique username

Now the contrast. Two nodes N1 and N2, partitioned from each other, each receive a request to register the username "alice". The invariant is "at most one 'alice' globally."

```
t0  [PARTITION begins: N1 and N2 cannot communicate]
t1  N1 receives Register("alice", ownerX)
       N1 checks local state: no "alice" present → ABSENCE (negation!)
       N1 accepts: owners={alice→ownerX}; sends confirmation to X
t2  N2 receives Register("alice", ownerY)
       N2 checks local state: no "alice" present → ABSENCE (negation!)
       N2 accepts: owners={alice→ownerY}; sends confirmation to Y
       ── Both states are LOCALLY VALID (each has exactly one "alice") ──
t3  [PARTITION heals]
t4  N1 and N2 merge states. What is the merge?
       union of owners: {alice→ownerX, alice→ownerY}  ← TWO owners!
       INVARIANT VIOLATED: two accepted "alice" registrations.
       Merge CANNOT repair it: X and Y already got confirmations,
       accounts already created. The harm is done.
```

The difference from the monotone case is precisely the `check ABSENCE → accept` step. Absence is non-monotone: "no alice here" was true locally but became false once the other node's registration existed. Two locally-valid states merged to a globally-invalid one — the exact signature of a non-I-confluent invariant. No merge function can fix this, because the decision to accept was made *before* the conflicting fact could arrive, and that decision had irreversible side effects. The only correct design routes all "alice" registrations to a single serialization point (§5.3) so that the two claims are *ordered*, and the second sees the first and is rejected — which necessarily means one of the nodes must *coordinate* (contact the owning shard) before accepting, and will be unavailable if it cannot. That unavailability is CAP's bill for a non-I-confluent invariant, and no cleverness avoids it.

> **Side-by-side takeaway.** The two traces differ in exactly one place: the monotone one only ever *adds* (increment), while the non-monotone one *branches on absence* (uniqueness). That single structural difference is the whole of the CALM theorem in miniature: add-only converges free; branch-on-absence must coordinate.

To drive the contrast home, consider what would happen if we tried to "fix" the username trace with the same tools that made the counter trace work — and watch them fail, which illuminates *why* no coordination-free tool can help. Suppose we made the username registry a G-Set (grow-only set of accepted usernames) and merged by union. The union of `{alice→ownerX}` and `{alice→ownerY}` is `{alice→ownerX, alice→ownerY}` — both survive, invariant still violated. Suppose we used an LWW-Register keyed by username, keeping the write with the higher timestamp. Now one registration silently *wins* and the other silently *loses* — but ownerY already received a confirmation and created an account, so "losing" means ownerY has a confirmed account that the system now says belongs to ownerX: a *worse* outcome, because it is a silent, inconsistent overwrite rather than a visible duplicate. Suppose we used vector clocks to detect the conflict and surfaced both versions (MV-Register). Now we have *detected* the conflict, which is honest, but detection is not *resolution* — someone still has to decide which registration is void and *revoke* the other's account, which is a non-monotone action (retracting a previously-granted fact) that itself requires coordination. Every coordination-free tool either hides the violation, worsens it, or merely relocates the required coordination to a later revocation step. This is the CALM theorem's "only if" direction made concrete: for a non-monotone invariant, there is *no* coordination-free implementation that is correct, and you can feel the impossibility by watching each candidate tool fail in its own way.

The two traces together also illustrate a subtle point about *when* the damage is done. In the monotone counter case, the replicas diverge freely and the merge *fully repairs* the divergence — the intermediate divergent states were never "wrong," just incomplete, and merging completes them. In the non-monotone username case, the divergence *is* the damage: the moment both nodes accepted, two accounts existed and two confirmations were sent, and no later merge can un-send an email or un-create an account. This is the essential difference between monotone and non-monotone divergence: monotone divergence is *reconcilable* (the truth is the union, reachable by merge), while non-monotone divergence is *irreconcilable* (the conflicting decisions had side effects that merge cannot reverse). Coordination on non-monotone operations exists precisely to *prevent the irreconcilable divergence from ever occurring* — to make the conflicting decision *before* the side effects, at a single point that sees both claimants. There is no after-the-fact fix; the coordination must happen *before* the commit, which is exactly why it must be on the critical path and exactly why it costs availability under partition.

---

## 7c. Real-world case studies

Theory earns its keep when you see it shaping real systems at scale. Each case below is a place where coordination-avoidance thinking — often predating the formal CALM/I-confluence vocabulary — drove a major design decision. A recurring pattern across these studies is that the *principle* was often discovered empirically, through the pain of over-coordinated systems that would not scale or stay available, and only later recognized as an instance of the general theory. This is worth noting because it means the theory is not academic decoration; it is the distilled, generalized form of lessons that the industry paid for in outages and rewrites. When you apply CALM or I-confluence in a design review, you are getting for free, up front, the insight that these teams earned the hard way in production.

### 7c.1 Bloom / Bloom^L and the Anna key-value store

The CALM theorem grew directly out of the **Bloom** language project at UC Berkeley (Alvaro, Hellerstein, Conway, and others). Bloom is a declarative language for distributed programming in which the compiler can *statically analyze* whether a program is monotonic — and therefore, by CALM, whether it needs coordination. Where the analysis finds non-monotonicity (a negation, an aggregation, a deletion), Bloom flags exactly those points as requiring coordination, and *only* those points. This is CALM turned into a practical tool: instead of a human guessing where locks are needed, the compiler proves it. **Bloom^L** extended this to lattice-valued state, letting programmers work directly with join-semilattices so that more programs land in the coordination-free class by construction.

There is a broader significance to the Bloom project worth appreciating: it demonstrated that coordination requirements can be *inferred automatically* rather than left to human judgment, which points toward a future where the CALM analysis is a compiler pass rather than a design-review checklist. In Bloom, a programmer writes declarative rules describing what the system computes, and the compiler's monotonicity analysis reports exactly which rules are non-monotone and therefore require coordination — a `dot`-graph of "coordinate here" annotations derived mechanically from the program's logical structure. This is significant because human coordination audits are error-prone (they miss hidden non-monotonicity, they go stale as code changes), whereas a compiler analysis is exhaustive and re-runs on every build. The vision Bloom articulated — that consistency requirements should be *derived from* the program rather than *bolted onto* it — is one of the most intellectually satisfying ideas in the field, and even where full Bloom-style analysis is impractical, the principle informs how thoughtful engineers structure their code: write the logic so that its monotonicity is *visible and checkable*, ideally by tooling, rather than buried in imperative control flow where only a careful human reading can find it.

The lineage continued into **Anna**, a key-value store built by Chandramouli, Wu, Hellerstein, and colleagues, designed to be coordination-free from the ground up by making *all* of its stored values CRDTs (lattices). Because every value merges monotonically, Anna's threads and nodes never coordinate on the data path — they gossip merges asynchronously — which let Anna achieve extraordinary throughput and near-linear scaling from a single multi-core machine up to a large cluster, precisely the linear scaling that CALM predicts for monotone workloads. Anna's design is the purest commercial-grade demonstration of the chapter's thesis: make the state a lattice, and coordination disappears from the hot path while consistency (convergence) is preserved.

Two design details of Anna are worth highlighting because they show coordination avoidance applied *within* a single machine, not just across the network — a scale at which most engineers reflexively reach for locks. First, Anna avoids coordination *between threads on the same multi-core node* by giving each thread its own private partition of the key space and letting threads exchange updates through the same asynchronous, lattice-merge mechanism used across nodes. This means Anna has essentially no lock contention even on a large multi-socket machine, which is why it can scale nearly linearly with core count where a lock-based store would hit a contention wall at a handful of cores. The lesson generalizes: the coordination-avoidance discipline is fractal — the same "decompose into independent, locally-mergeable pieces" move that avoids network coordination also avoids *thread* coordination, and applying it at both scales is what lets a system scale from one core to a thousand nodes with the same architecture. Second, Anna made *consistency levels themselves* composable by choosing lattice representations that could support a spectrum from eventual up to causal and read-committed, demonstrating that coordination avoidance is not synonymous with "weakest consistency" but rather with "the strongest consistency achievable without coordination for the chosen lattice."

### 7c.2 Amazon's shopping cart and Dynamo

Amazon's original **Dynamo** (DeCandia et al., 2007) is the archetypal AP system, and its most famous application — the **shopping cart** — is a coordination-avoidance case study. Dynamo prioritized *write availability* above all: a customer must always be able to add to their cart, even during datacenter partitions, because a rejected "add to cart" is lost revenue. Dynamo therefore accepted writes on any replica without coordination, allowing divergent versions, and reconciled them at read time using vector clocks and application-level merge. For the cart, the merge was essentially a *union* of items — a monotone, grow-only operation — so most conflicts resolved cleanly by keeping the union of both carts' contents.

The famous consequence was that a *removed* item could occasionally *reappear*: because removal is non-monotone, Dynamo's union-based merge could resurrect a deleted item if the delete and a concurrent add-back diverged. Amazon judged this acceptable — a resurrected item is a minor annoyance the customer can re-remove, whereas an unavailable cart is lost business. This is coordination-avoidance economics made explicit: they chose the monotone (union) merge for availability, and paid for it with a rare, tolerable non-monotone anomaly (item resurrection) rather than paying the far higher price of coordinating every cart write. It is also a cautionary tale in miniature: the resurrection bug is *exactly* the predicted failure of applying a coordination-free merge to a non-monotone operation (delete).

The Dynamo lineage — through Riak, Cassandra, Voldemort, and Amazon's own DynamoDB — propagated this design philosophy widely, and with it propagated both the benefits and the sharp edges. Systems in this family expose *tunable consistency* (the `N`, `R`, `W` knobs), letting operators dial coordination up or down per operation: a cart add might use `W=1` for maximum availability, while a rarely-executed operation with a real invariant might use a quorum. This is coordination avoidance as a *runtime dial* rather than a compile-time property, and it puts the burden on the operator to choose correctly — which, without the CALM/I-confluence lens, they frequently do not, leading to the well-documented history of teams misconfiguring quorums and suffering silent data anomalies. The enduring lesson from the Dynamo family is dual: it proved at massive commercial scale that coordination-free writes deliver enormous availability and throughput benefits, *and* it demonstrated, through years of production anomalies, that coordination-free execution of non-monotone operations produces exactly the correctness bugs the theory predicts. Both halves of that lesson are essential; taking only the first (avoid coordination) without the second (only where monotone) is precisely how teams get burned.

### 7c.3 Ticket and seat reservation systems with escrow

High-demand ticketing systems — concert seats, airline inventory, flash-sale stock — face a brutal version of the non-I-confluent "at most N sold" invariant under enormous concurrent load. The industry-standard solution is **escrow / reservation** exactly as in §5.5: the total inventory is partitioned into per-node (or per-shard) reservations, each node sells from its local reservation coordination-free, and only rebalancing or refilling touches a central authority. This is why, during a hot on-sale, the system can serve millions of concurrent buyers without every purchase contending on a single global counter — the coordination is amortized into rare refills.

The visible artifact of escrow is the phenomenon where a site says "sold out" while stock allegedly remains: this is a node whose local reservation is exhausted rejecting a buyer even though another node still holds unsold seats. Ticketing systems accept this imprecision-at-the-boundary in exchange for the ability to sustain the load at all — a coordinated global counter would collapse under the contention. Escrow also underpins the "hold" pattern (a seat is reserved for you for N minutes while you check out): the hold is a local escrow claim that either converts to a sale or is returned to the pool, all without global coordination on the common path. This is the chapter's fast-path/slow-path split (§5.10) applied to one of the highest-stakes coordination problems in commerce.

Seat reservation adds a wrinkle that pure inventory-count escrow does not have: seats are *distinguishable* (seat 14C is not interchangeable with seat 22F), so the reservation is not merely a count but an *assignment* of specific seats to specific nodes. The escrow scheme therefore partitions the *set* of available seats into per-node pools, and a node sells only from its own pool — which keeps selling coordination-free but means that a customer wanting a *specific* seat held by another node's pool must trigger coordination (a cross-node transfer of that seat) or accept a different seat. This is why high-demand on-sales often present you with "best available" rather than a free seat map: "best available" lets the system serve you from the local pool coordination-free, whereas an interactive seat map invites you to request specific seats that may live in other pools, forcing coordination. The user-experience choice ("best available" vs. "pick your seat") is, under the hood, a coordination-avoidance choice, a lovely example of how the theory in this chapter surfaces all the way up into product decisions that users experience directly without ever suspecting the reason.

The stakes also force ticketing systems to confront escrow's failure modes head-on, in ways that make them excellent case studies for §8.5. When a node crashes holding reserved-but-unsold seats, those seats must be *reclaimed* promptly or they are lost to the sale — so reservations are tracked durably and a failure detector returns a crashed node's pool to the central allocator after a timeout. When a "hold" expires without a purchase, the held seat must return to the pool idempotently, even if the expiry event is delivered more than once. And when demand is wildly skewed (everyone wants the front rows), the reservation scheme must rebalance aggressively so that hot pools refill from cold ones. Each of these is coordination — but *rare, background* coordination, off the hot selling path — which is exactly the design target. The ticketing industry has, through hard operational experience, converged on essentially the textbook escrow-with-reclamation design, validating it under some of the most brutal concurrent load any commercial system faces.

### 7c.4 Cell-based architecture at AWS

Amazon Web Services has publicly documented its extensive use of **cell-based architecture** to contain blast radius and bound coordination, precisely as described in §5.7. Services partition their fleet into independent cells, each a complete stack serving a subset of customers, with a thin routing layer directing each request to exactly one cell. The design goals map directly onto this chapter: a failure — including a *coordination* failure like a wedged consensus group or a hot lock — is contained to a single cell, so it degrades a fraction of customers rather than all of them; and any coordination a request needs happens *within* its cell, keeping the coordination cost (and the USL coherency penalty) bounded by cell size rather than fleet size.

AWS's practice adds refinements worth noting: cells are sized so that the largest single cell failure is a tolerable fraction of total capacity; the routing layer is kept deliberately simple (and itself cellular or highly available) so it does not become a global coordination bottleneck; and cells are used as the unit of gradual deployment, so a bad change is rolled out one cell at a time and its blast radius is again one cell. The deep lesson is that *isolation is a form of coordination avoidance*: by ensuring cells share nothing on the request path, AWS guarantees that no cross-cell coordination can ever exist to become a bottleneck or a shared failure. Cells are sharding applied to the whole system, and they turn coordination from a global liability into a locally-contained cost.

A particularly instructive refinement in AWS's writing on this topic is the treatment of *poison-pill* or *gray* failures — the failures that do not cleanly crash a node but cause it to behave badly (corrupt a shared cache, exhaust a shared connection pool, trigger a cascading retry storm). In a non-cellular system these failures propagate through the shared substrate and can take down the entire fleet; a single poisoned request or a single misbehaving dependency becomes a global outage. Cells contain them: a poison pill can corrupt at most one cell, because there is no shared substrate spanning cells to carry the poison. This containment of *correlated* failures is, in a sense, coordination avoidance applied to the failure domain rather than the request path — cells ensure that failures, like requests, do not need to be coordinated across the whole system, so no single failure can require the whole system to respond. The design principle "reduce the scope of impact" is thus revealed to be the same principle as "reduce the scope of coordination," viewed through the lens of failures rather than operations.

AWS also documents the *shuffle sharding* refinement, which is worth mentioning because it shows how far the cell idea can be pushed. Instead of assigning each customer to exactly one cell, shuffle sharding assigns each customer to a random *subset* of nodes, chosen so that no two customers share the exact same subset. The effect is that a failure (or a poison-pill customer) affecting one node's worth of capacity degrades only the tiny fraction of customers whose subset included that node, and — crucially — no *other* customer shares their entire subset with an affected one, so the blast radius per customer is minuscule. This is coordination isolation taken to a combinatorial extreme: by ensuring customers' resource sets overlap only partially and uniquely, you guarantee that no failure and no coordination can span more than a controlled sliver of the customer base. It is a beautiful demonstration that the core move of this chapter — decompose so that nothing shared spans the whole system — admits ever more sophisticated instantiations as the stakes rise.

### 7c.5 Google Ads and I-confluence in practice

Bailis et al.'s I-confluence work was motivated in part by observing how systems like Google's advertising infrastructure handle constraints at massive scale. Ad-serving systems must respect invariants such as budget caps ("do not spend more than the advertiser's daily budget") that are structurally identical to the escrow problem: a global cap that would be a coordination bottleneck if checked exactly on every impression. The practical approach mirrors escrow — budget is partitioned across serving nodes/regions, spent down locally, and reconciled periodically — accepting a small, bounded over- or under-delivery at the boundary in exchange for the ability to serve billions of impressions coordination-free on the hot path. The I-confluence framing makes explicit *why* this works and where its imprecision comes from: the "spend `≤` budget" invariant is not I-confluent for exact enforcement, so the design deliberately relaxes it to an aggregate bound maintained by escrow, coordinating only on the rare rebalance.

What makes the ad-budget case especially illuminating is the *business framing of the imprecision*, which is a masterclass in matching coordination cost to business value. Over-delivery (spending slightly more than the budget) costs the ad platform money — it delivers impressions it cannot bill for. Under-delivery (spending slightly less) disappoints the advertiser and leaves revenue on the table. Neither is catastrophic in small amounts, so the platform can *choose* how to bias the imprecision: a conservative escrow that risks slight under-delivery protects the platform's margins, while an aggressive one that risks slight over-delivery maximizes advertiser satisfaction. Crucially, the *cost of exact enforcement* — coordinating on every one of billions of impressions — vastly exceeds the cost of the small imprecision, so relaxing the invariant is not a reluctant compromise but a clearly correct economic decision. This is coordination avoidance reasoned about in dollars: the question is never "can we enforce this exactly?" (you almost always can, at a price) but "is exact enforcement worth its coordination cost, or is a bounded-imprecision aggregate cheaper overall?" For high-volume, low-stakes-per-unit resources like ad impressions, the answer is overwhelmingly the latter, and I-confluence tells you exactly how to relax the invariant (to an aggregate bound) while preserving the property that matters (total spend stays within a controlled band of the budget).

This reframing — from "exact vs. approximate" to "what does exactness cost and is it worth it?" — is one of the most valuable mental shifts the coordination-avoidance perspective offers. Engineers trained on single-node ACID databases develop a reflex that all invariants must hold *exactly and always*, because on a single node they can, cheaply. At distributed scale that reflex is a liability: insisting on exact enforcement of a hot invariant imports a coordination cost that can dominate the whole system. The mature distributed-systems judgment is to ask, invariant by invariant, whether the *business* requires exactness or merely a bounded approximation — and to recognize that for a large class of aggregate resources (budgets, rate limits, inventory of fungible goods), a bounded approximation is both sufficient and vastly cheaper. Uniqueness and safety-critical invariants still require exactness and coordination; fungible-aggregate invariants usually do not. Knowing which is which, and pricing the coordination accordingly, is the skill.

### 7c.6 RAMP transactions

**RAMP (Read Atomic Multi-Partition) transactions**, introduced by Bailis, Fekete, Ghodsi, Hellerstein, and Stoica, are a beautiful example of finding the *minimum* coordination for a specific consistency goal. RAMP provides *read atomicity* — either all or none of a transaction's writes are visible to any reader, across partitions — which is exactly the guarantee needed for maintaining secondary indexes and foreign-key-like relationships consistently. Crucially, RAMP achieves this *without* the heavy coordination of two-phase commit or locking: it uses metadata attached to writes plus at most one extra round of *read repair* to detect and complete partially-visible transactions. Writers never block readers and readers never block writers; the only "coordination" is a bounded, non-blocking repair read when a reader detects a fractured read.

RAMP is instructive because it shows that "coordination" is not all-or-nothing: by targeting a *specific, weaker-than-serializable* invariant (read atomicity rather than full isolation), the designers found a protocol whose coordination cost is a bounded metadata overhead plus an occasional repair read, rather than a blocking commit. This is the I-confluence mindset applied at the protocol level: identify the *exact* invariant the application needs (atomic visibility of related writes), determine the *minimum* coordination that guarantees it, and refuse to pay for the stronger, more expensive guarantees the application never required. RAMP transactions are now used in systems that need consistent multi-partition indexes without the throughput cost of distributed locking.

The generalizable lesson from RAMP is that *consistency is not a single dial from weak to strong but a rich space of specific guarantees, each with its own minimum coordination cost*. Serializability is the strongest and most expensive, requiring coordination that totally orders conflicting transactions. But most applications do not actually need serializability; they need some specific, narrower property — read atomicity, causal consistency, monotonic reads, read-your-writes, bounded staleness — and each of these narrower properties can be achieved with far less coordination than full serializability. The engineering skill is to *identify the weakest guarantee that is still correct for your application* and then find the cheapest protocol that provides exactly that. Reaching for serializability "to be safe" is the protocol-level version of coordination creep: it is the easy, safe-looking choice that silently overpays. RAMP is the exemplar of the opposite discipline — precisely characterizing the needed guarantee (atomic visibility) and building a protocol that provides that and nothing more, at a coordination cost bounded to metadata plus a rare repair. Every consistency decision in a system design should be made this way: not "how strong can we afford?" but "how weak can we get away with while staying correct?"

RAMP also illustrates a technique that recurs throughout coordination avoidance: *detect-and-repair* instead of *prevent*. Rather than *preventing* a reader from ever seeing a fractured (partially-applied) transaction — which would require blocking coordination — RAMP lets the reader proceed optimistically, *detects* via metadata when it has seen a fracture, and *repairs* by fetching the missing pieces in one extra bounded round. This optimistic detect-and-repair structure keeps the common case (no fracture) fully coordination-free, paying the small repair cost only when a conflict actually occurred, which is rare. It is, once more, the fast/slow-path pattern (§5.10): the common path is coordination-free, and coordination (the repair read) happens only on the rare path where it is genuinely needed. The recurrence of this pattern — optimistic-common-path plus rare-coordinated-repair — across escrow, RAMP, and CRDT garbage collection is not a coincidence; it is the fundamental shape of nearly every successful coordination-avoiding design, because it is the structural realization of "coordinate only where and when you must."

---

## 8. Common pitfalls & gotchas

The pitfalls below are the ways coordination-avoiding designs go wrong in practice. Each is a specific, recurring mistake that even experienced teams make, and each traces back to a violation of the CALM/I-confluence discipline. Notice as you read that nearly all of them are variations on a single root error: *confusing convergence with correctness*, or equivalently, *treating a non-monotone operation as if it were monotone*. The pitfalls manifest in different disguises — a negative counter, a duplicate username, a resurrected item, a dangling reference — but the underlying mistake is always the same failure to check I-confluence before running something coordination-free. Learning to see the shared root beneath the varied symptoms is what lets you catch the next instance, even one not listed here.

### 8.1 Assuming eventual consistency equals correctness

The most pervasive and dangerous pitfall is treating "eventually consistent" as a synonym for "eventually correct." Eventual consistency guarantees only that replicas *converge to the same state* — it says nothing about whether that state satisfies your application's invariants. A PN-Counter converges perfectly and may still be negative; an OR-Set converges perfectly and may still contain two things you wanted to be unique. Convergence is a property of the *merge*; correctness is a property of the *invariant under merge* (I-confluence). Teams that conflate the two ship systems that "converge" beautifully to a globally-invalid state. The discipline is to always ask the *second* question: not merely "will replicas agree?" but "will the state they agree on satisfy my invariant?" If the invariant is not I-confluent, convergence is cold comfort — you have converged on a wrong answer.

The reason this conflation is so seductive is that "eventual consistency" *sounds* like a completeness guarantee — it has the reassuring word "consistency" in it, and "eventually" sounds like "given enough time, everything works out." But the guarantee is far narrower than the words suggest: it promises only *agreement*, not *validity*. A useful corrective mental substitution is to mentally rename "eventual consistency" to "eventual *agreement*" every time you encounter it, which strips away the false comfort and forces the real question. Two replicas that eventually *agree* that the balance is `−50` have achieved eventual consistency perfectly, and yet the balance is invalid. The marketing-friendly term has done real damage in the industry by lulling teams into believing that adopting an eventually-consistent store somehow handles their correctness for them, when in truth it handles only convergence and leaves every invariant's validity as an unsolved problem the team must address separately through I-confluence analysis or coordination.

### 8.2 Mistaking commutativity for monotonicity

A subtler error is assuming that because operations *commute*, they must be coordination-free. Commutativity (order-independence) is *necessary* but not *sufficient* for coordination-free correctness of an invariant. Decrements commute — subtracting 8 then 8 gives the same result as 8 then 8 — yet "balance `≥ 0`" is still not I-confluent, because commuting operations can still *jointly* violate a constraint that each individually respects. The property you actually need is that the *invariant* is preserved under merge, which is strictly stronger than the operations commuting. Do not let the pleasant algebra of commutative operations lull you into skipping the I-confluence check on the invariant. Commutativity buys you convergence; it does not buy you invariant maintenance.

The confusion here often stems from a genuinely important but distinct body of work — CRDT theory and the study of commutative operations — being over-applied. It is *true* that commutativity is central to making operations *converge* to the same state regardless of order, which is why the CRDT literature emphasizes it so heavily. But convergence is only half the correctness story (§8.1), and the other half — invariant maintenance — depends on I-confluence, which commutativity does not imply. The precise relationship is: commutativity (plus associativity and idempotence) gives you a well-defined, order-independent merge, and *that merge* may or may not preserve your invariant. Two decrements commute perfectly and merge to a well-defined result; that result just happens to be `−6`, which violates the invariant. The commutativity did its job (order-independent merge); it simply was never a promise about the invariant. Keeping these two properties mentally separate — "does the merge converge?" (commutativity/ACI) versus "does the converged state satisfy my invariant?" (I-confluence) — is the antidote to this pitfall, and it is the same distinction that underlies the convergence-versus-correctness pitfall of §8.1, viewed from the operation side rather than the state side.

### 8.3 Hidden non-monotonic reads

As discussed in §3.6, non-monotonicity often hides inside a *read*. An operation whose *writes* are all monotone can still be non-monotone overall if its control flow branches on a non-monotone query: "does not exist," "is the maximum," "is the latest," "count `< N`." The `INSERT` after a `SELECT ... WHERE NOT EXISTS` is the canonical trap — the insert is monotone but the guard is a negation. Any time your logic *reads current state to decide whether to act*, and that decision could be flipped by a fact arriving from elsewhere, you have hidden non-monotonicity and you need coordination. Auditing for this requires reading not just the writes but the *predicates the writes are conditioned on*. A useful heuristic: highlight every `if`, `WHERE NOT`, `MAX`, `COUNT`, `LIMIT 1`, and "latest" in your logic and check each one for stability under receiving more input.

The reason hidden non-monotonicity is the *most* dangerous variety is that it defeats the surface-level intuition that guides most engineers. An engineer who has internalized "adds are safe, deletes are dangerous" will correctly flag an explicit delete, but will wave through a `SELECT ... IF NOT EXISTS THEN INSERT` because it *contains no delete* — it only inserts, and inserts are supposed to be safe. The non-monotonicity is not in any write; it is in the *conditional* that gates the write, and conditionals are easy to overlook when auditing for "dangerous operations." This is why the audit must be conducted at the level of the *whole operation's input-output behavior*, not at the level of individual writes: the question is "can more input flip this operation's decision?", and a monotone write gated by a non-monotone read gives a non-monotone operation. Training yourself to see the *read predicate* as the locus of non-monotonicity, rather than the write, is the key skill for catching this class of bug. The writes tell you what changes; the read predicates tell you what the change *depends on*, and it is the dependencies that determine monotonicity.

A closely related trap is non-monotonicity hidden in *aggregation*. A running total, a count, an average, a "top-N" — these are aggregates, and whether an aggregate is monotone depends entirely on the aggregation function and how it is used. A `SUM` used as "the total so far" is monotone if the summands are non-negative and you only ever compare it upward, but the *same* `SUM` used as "is the total below the cap?" reintroduces a non-monotone comparison. `MAX` is monotone (it only rises as you see more); `MIN` is anti-monotone (it only falls); `COUNT` compared against a threshold is non-monotone at the threshold. When your logic aggregates and then *decides* based on the aggregate, scrutinize the decision, because the aggregation has quietly created a global quantity whose comparison against a bound is exactly the kind of non-monotone check that needs coordination. Aggregates feel innocuous — they are just arithmetic — but they are a common hiding place for the global dependencies that force coordination.

### 8.4 The "SELECT then INSERT if not exists" race

This deserves its own entry because it is so common and so often mis-fixed. Developers write "check if the username exists; if not, insert it" and test it single-threaded, where it works perfectly. Under concurrency, two requests both pass the check before either inserts, and both insert — a classic *time-of-check-to-time-of-use* (TOCTOU) race, and, more deeply, a non-monotone operation run without coordination. The naive "fix" of wrapping it in a transaction at a weak isolation level (read committed) *does not help*, because the check can still see a stale absence. The correct fixes are: a unique constraint enforced by the storage engine at the owning shard (which serializes the decision), a single-shard atomic compare-and-set, or `INSERT ... ON CONFLICT`. All of these work by making the check-and-insert a *single atomic, serialized decision* at one authority — i.e., by coordinating, because the operation is non-monotone and coordination is mandatory.

The reason this pitfall is so persistent is that the broken version *works perfectly in every environment where developers typically test*: single-threaded, single-node, low-concurrency. The race requires two requests to interleave in a narrow window on a shared resource, which a developer's local testing almost never produces, which continuous-integration tests rarely produce, and which even a staging environment produces only occasionally. The bug therefore ships, and then manifests in production under exactly the conditions — high concurrency, retries, multiple replicas — that were absent during development. This is why "it passed all the tests" is no defense for a check-then-act on a non-monotone invariant: the tests that would catch it (concurrent, multi-replica, fault-injected) are precisely the ones most teams do not write. The durable defense is to recognize the *shape* of the operation (a decision conditioned on absence) at design time and reach for the storage-level atomic construct reflexively, rather than discovering the need for it after a production incident. A useful team habit is to treat every `SELECT ... IF NOT EXISTS THEN INSERT` in a code review as a red flag requiring justification, the same way you would treat a raw SQL string concatenation as a potential injection risk.

### 8.5 Escrow underflow and stranded budget

Escrow has its own failure modes. **Underflow**: if a node's reservation is exhausted while other nodes hold plenty, that node rejects requests ("sold out") even though global stock remains — acceptable if rare, but a real problem if load is skewed toward one node. The fix is *rebalancing*: periodically redistribute unused budget toward hot nodes, which is coordination, but on the slow path. **Stranded budget**: if a node *crashes* holding an un-spent reservation, that budget can be lost (never sold) unless you track reservations durably and reclaim them on failure detection — otherwise you under-deliver. **Double-spend on refill**: a naive refill that is not idempotent can, under retry (at-least-once delivery), grant the same budget twice, over-allocating the global limit. Refills must carry a unique request ID and be deduplicated (idempotent), and reservations must be durable, or escrow silently violates the very cap it exists to enforce.

These failure modes share a common structural feature worth extracting: escrow's coordination-free fast path *depends on invariants maintained by the slow path*, and if the slow path is buggy, the fast path silently produces wrong results. The fast path (local claim) is correct *only if* the sum of all reservations never exceeds the global cap — an invariant that the slow path (allocation, refill, reclamation) is responsible for maintaining. So a bug in the rarely-exercised slow path (a non-idempotent refill, a missing crash-reclamation) does not manifest as a slow-path failure; it manifests as the fast path over-allocating, which looks like a fast-path correctness bug but is actually a slow-path invariant violation. This is a general hazard of fast/slow-path designs: the fast path's correctness is *contingent* on the slow path maintaining some invariant, and because the slow path runs rarely, its bugs are under-tested and their consequences appear far away, in the fast path. The discipline is to *test the slow path especially hard* — precisely because it runs rarely and its correctness underwrites the fast path's — with fault injection targeting exactly the retry, crash, and reordering conditions under which its invariant-maintenance is most likely to break. The rare path is where the dangerous bugs hide, because it is both least-exercised and most-load-bearing for correctness.

### 8.6 Cross-shard secondary indexes reintroducing coordination

A sharding-for-locality design can be quietly sabotaged by a *secondary index*. You carefully co-locate all of a user's data on one shard so per-user transactions are single-shard — and then someone adds a global secondary index (e.g., "find user by email") that must be updated on every write and lives on a *different* shard. Now every write that was single-shard becomes a *cross-shard* operation to keep the index consistent, reintroducing exactly the 2PC coordination you sharded to avoid. Worse, maintaining the index consistently is itself a multi-partition atomicity problem (the domain of RAMP, §7c.6). The lesson: secondary indexes are coordination in disguise. Options are to make the index *asynchronous* (eventually consistent, accepting stale reads — fine if the index is monotone), to co-locate the index with its base data, or to use a read-atomic protocol like RAMP for the cases that genuinely need cross-partition consistency. Do not let an innocuous-looking index silently convert your coordination-free design back into a coordinated one.

This pitfall generalizes beyond secondary indexes to any *derived, cross-partition view* of your data: materialized views, denormalized copies, aggregation tables, search indexes, cache layers keyed differently from the source. Each of these is a second representation of data that lives on a different shard from its source, and keeping it *synchronously* consistent with the source requires cross-shard coordination on every write. The recurring resolution is the same: make the derived view *asynchronously* maintained (updated by a background process that reads the source's change log and applies updates to the view eventually), which is coordination-free on the write path at the cost of the view being slightly stale. This is almost always the right trade, because derived views are usually read for purposes that tolerate slight staleness (search, analytics, browsing), while the source of truth stays authoritative and coordination-free. The mistake is to reflexively demand that the derived view be *synchronously* consistent with the source, which imports coordination on every write to serve a read-side convenience that rarely needed strong consistency in the first place. Whenever you add a derived representation, ask explicitly: does this view need to be synchronously consistent, or is eventual consistency (async maintenance) sufficient? The answer is "eventual is sufficient" far more often than teams assume.

### 8.7 Tombstone and metadata unbounded growth

Coordination-free removal (2P-Set, OR-Set) works by *adding* tombstones or tags rather than actually deleting, which means the metadata *grows without bound* unless garbage-collected. An OR-Set that has seen millions of add/remove cycles accumulates millions of tags; a tombstone set grows forever. Naive GC of this metadata is itself a coordination problem: you can only safely discard a tombstone once *every* replica has observed it, which requires knowing the state of all replicas — a form of coordination. Production CRDT systems spend significant engineering on causal-stability tracking to GC metadata safely. Underestimating this cost is a common way coordination-free designs become slow and bloated over time. The monotone "never shrink" property that makes merge easy is the same property that makes cleanup hard.

This tension is fundamental and worth internalizing as a general law rather than a mere CRDT quirk: *coordination-free convergence requires remembering, and forgetting requires coordination.* The reason is symmetric to the reason absence needs coordination (§5.3). To merge two states correctly without coordination, each state must carry enough history to distinguish "I never saw this" from "I saw this and it was removed" — otherwise a re-delivered old add could resurrect a removed element. That distinguishing history is the metadata. Discarding it (forgetting) is safe only once you *know* no such ambiguity remains anywhere, which requires knowing the global state — coordination. So the very mechanism that lets you avoid coordination on the write path (keep everything, merge by union) creates a coordination requirement on the *cleanup* path (agree on what everyone has seen before forgetting). Systems resolve this by making the cleanup coordination *rare and background* (periodic causal-stability rounds, or a slow gossip of "I have observed everything up to timestamp T"), keeping the hot path coordination-free while paying a small, deferred coordination cost for GC — once again the fast/slow-path pattern, now applied to memory reclamation rather than to writes.

The practical upshot is that you must *budget for metadata growth* in any coordination-free design and have a concrete GC story before you ship, not after memory blows up in production. Ask, for every grow-only structure: how fast does its metadata grow under realistic churn, how much memory is that over the retention period, and what is the coordination cost of the GC that bounds it? For a small, stable replica set with modest churn, the answer may be "negligible, GC quarterly." For a high-churn structure with ephemeral participants, the metadata can dwarf the actual data, and a coordination-free design may actually be *more* expensive than a coordinated one once you account for it — a genuine case where the coordination-avoidance instinct should be overridden. This is not a reason to avoid CRDTs; it is a reason to include their metadata lifecycle in the design from the start, the way you would include index maintenance or log rotation in any other data system.

---

## 9. Best practices & when to use vs. not

The best practices below distill the chapter into actionable guidance. They are organized around the central decision — when you must coordinate versus when you may avoid it — and around the disciplines that keep a coordination-avoiding design correct as it grows. Treat them not as a rigid checklist but as the considerations an experienced designer weighs; the judgment of *how* to apply them to a specific system is where expertise lives.

### 9.1 When you MUST coordinate

Some invariants are irreducibly non-I-confluent, and for these coordination is mandatory — no reshaping fully removes it. Recognize these on sight:

- **Uniqueness constraints:** unique usernames, emails, primary keys, "at most one leader." Two replicas can each claim the same value; only a single serialization point prevents duplicates.
- **Non-negative / bounded resources with exact enforcement:** balance `≥ 0` enforced exactly (no escrow slack tolerated), "exactly N sold, never N+1." Concurrent decrements can jointly violate the bound.
- **Referential integrity with deletes:** a foreign key must reference a live row, and rows can be deleted. A concurrent delete + insert-reference merges to a dangling reference.
- **Ordering / sequencing with gaps forbidden:** strictly monotonic gapless sequence numbers, "this is the next event in order." Requires a single sequencer.
- **Anything that branches on absence, negation, "the latest," or "the maximum-so-far":** these are non-monotone by construction (§3.6).

For each of these, the correct move is not to avoid coordination but to make it *as cheap and contained as possible*: single-shard rather than cross-shard, scoped lock with a fencing token rather than a global lock, confined to a cell to bound blast radius. Coordinate deliberately and minimally, never by default.

A crucial practical point about the coordination these invariants require: it must use *fencing tokens*, not bare locks, wherever a lock or lease is involved. The reason is that a distributed lock alone is unsafe under the exact conditions coordination exists to handle. Suppose a node acquires a lock to perform a uniqueness check, then suffers a garbage-collection pause (or a network delay) long enough that its lease expires and another node acquires the lock and proceeds. Now two nodes believe they hold the lock, and both may commit — reintroducing the very duplicate the lock was meant to prevent. The fix is a monotonically increasing *fencing token* attached to each lock grant: the protected resource (the storage engine) records the highest token it has seen and rejects any write bearing a lower token. The paused node, resuming with a stale token, is fenced out — its write is rejected because a higher token has since been issued. This is why the project's engineering standards mandate fencing tokens for all distributed locks: a lock without a fencing token is not actually safe, it merely *appears* safe until the first ill-timed pause. When you coordinate on a non-monotone invariant, coordinate *correctly*, which means fencing.

It is also worth stressing that "coordinate only here" does not mean "coordinate here casually." The coordinated islands are, by construction, the parts of your system where correctness is most at risk and where the standard failure modes (split-brain, lost updates, stale leaders) can do real damage. They deserve your *most* rigorous engineering: durable state persisted before responding, fencing tokens, careful quorum sizing with documented `N`/`R`/`W`, deterministic simulation testing under partition and message reordering, and explicit safety-and-liveness verification. The payoff of coordination avoidance is that you have *shrunk* the surface that needs this rigor to a small, well-identified set of operations, so you can afford to be thorough there. A team that has correctly identified its three coordinated invariants can subject exactly those to formal-ish scrutiny, while running the monotone remainder with the lighter-weight confidence that convergence provides. Concentrating rigor where it matters is itself a benefit of the discipline.

### 9.2 How to identify the truly non-monotonic parts

The practical audit, distilled from the decision procedure in §5.9: for each operation, list its *writes* and its *read-predicates*. If all writes are additive (grow a set, raise a counter, append a log) *and* no read-predicate branches on absence/negation/extremal/uniqueness, the operation is monotone — mark it coordination-free. Otherwise, run the I-confluence merge test (§5.4): construct two independently-valid states and check whether their merge can violate the invariant. If it can, the operation is non-monotone and must coordinate. Do this for *every* invariant, not just the ones you suspect — hidden non-monotonicity (§8.3) lives in the ones you did not think to check. Write the classification down; it becomes the map of where your system will have latency floors and availability cliffs.

The written classification is more valuable than it might first appear, because it serves as *institutional memory* that survives team turnover and guides future changes. A document that lists, for each piece of replicated state, its invariants, their I-confluence status, the transaction set they were audited against, and the resulting coordination requirement, is a living specification of *why the system is structured the way it is*. When a new engineer proposes a change, this document tells them immediately which invariants their change might affect and whether it introduces a new coordination requirement — turning what would otherwise be a subtle, easy-to-miss correctness question into an explicit checklist item. Without such a document, the coordination structure of a system lives only in the heads of its original designers, and erodes as those designers leave and as changes accumulate that no one re-audits. The discipline of *writing down the classification* is thus not bureaucratic overhead but the mechanism by which a coordination-avoidance design remains correct and comprehensible over the years and across the people who will maintain it. Treat it as you would an architecture decision record: a durable artifact that captures the reasoning, not just the conclusion.

A practical tip for conducting the audit efficiently: work *invariant-first* rather than operation-first when the two views conflict, because invariants are usually fewer and more stable than operations. A system might have dozens of operations but only a handful of true invariants (uniqueness of email, non-negative balance, referential integrity, an ordering constraint). Enumerate those invariants first, classify each for I-confluence against the full operation set, and you have immediately located every coordination requirement in the system — because coordination is required *by invariants*, and operations only inherit the requirement by touching a non-I-confluent invariant. This invariant-first framing is often faster and more complete than operation-first, because it is easy to enumerate a system's handful of invariants exhaustively but hard to be sure you have considered every operation and every hidden read-predicate within it. Start from what must be *true* (the invariants), determine which truths are fragile under merge (non-I-confluent), and the coordination map falls out.

### 9.3 How to reshape the hot path to be monotone

Once you have located the non-monotone islands, try to shrink or move them before accepting coordination:

- **Replace deletion with tombstones / OR-Set** to make removal a monotone addition.
- **Replace "the latest value" with a merge over timestamped values** (LWW or MV register) to make "current value" a monotone join rather than a non-monotone "most recent."
- **Replace decrement-with-floor with escrow reservations** (§5.5) to convert a global non-monotone check into a local monotone one, coordinating only on rare refills.
- **Split into fast/slow path** (§5.10): serve the monotone 99% free and coordinate the rare 1%.
- **Co-locate by entity group** (§5.6) so that any remaining coordination stays single-shard.
- **Weaken the invariant to what the business actually needs**: does "spend `≤` budget" need to be exact, or is "within 1% of budget" acceptable? Relaxing an over-strict invariant to an I-confluent aggregate bound (as Google Ads does, §7c.5) can eliminate coordination entirely.

The reshaping techniques are worth ranking by how much they buy you, because faced with a non-monotone operation you should try them roughly in this order. The cheapest and most powerful reshaping, when available, is *weakening the invariant* — if the business truly only needs an aggregate bound rather than exact enforcement, you can often eliminate coordination entirely at zero implementation cost beyond the analysis. Next is *re-encoding as monotone accumulation* (tombstones, timestamped values), which keeps the invariant exact but requires implementing merge logic and managing metadata growth. Next is *escrow*, which handles limited-resource invariants at the cost of boundary imprecision and refill machinery. Next is *co-location*, which does not remove coordination but makes it single-shard and cheap. Last, and only when nothing above applies, is *accepting cross-shard coordination* confined to a cell. This ordering reflects a general principle: prefer reshapings that *remove* coordination (weaken invariant, re-encode) over those that merely *cheapen* it (escrow, co-location) over those that merely *contain* it (cells) — but be willing to descend the ladder when the higher rungs do not fit the invariant.

A frequently-overlooked reshaping is *splitting a compound operation into a monotone part and a non-monotone part*, coordinating only on the latter. Many operations that appear monolithically non-monotone are actually a monotone bulk plus a small non-monotone core. Consider "create a user account": most of it — allocating storage, initializing preferences, appending to an audit log — is monotone and can run coordination-free, while only the *uniqueness check on the email* is non-monotone. If you factor the operation so the uniqueness check is a small, isolated coordinated step and everything else is coordination-free, you have shrunk the coordinated surface from "the whole account creation" to "one email check." This factoring — separating the non-monotone kernel from the monotone bulk that surrounds it — is often the single most effective reshaping in practice, because real operations are rarely uniformly non-monotone; they are usually mostly-monotone with a small non-monotone kernel, and the art is to isolate that kernel so coordination touches only it.

### 9.4 When NOT to use coordination avoidance

Coordination avoidance is not free of downsides, and there are cases where you should *not* reach for it. If the invariant is genuinely non-I-confluent *and* the anomaly is unacceptable *and* the operation is rare, just coordinate — a global lock on a once-a-day admin operation is fine, and reshaping it into an escrow scheme is over-engineering. If your scale is small (a single node, or a handful of requests per second), the coordination costs this chapter warns about simply do not bite, and a straightforward coordinated design is simpler, easier to reason about, and correct — premature coordination avoidance is a real form of premature optimization. And if the metadata-growth and GC costs of CRDTs (§8.7) exceed the coordination costs they save, a coordinated design may be cheaper overall. Use the theory to know *where* coordination is required and *where* it is optional; then choose based on scale, anomaly tolerance, and operational cost — not dogma.

The complexity cost of coordination-free designs is real and frequently underestimated, so it deserves an honest accounting. A coordinated design is often *conceptually simpler*: a transaction with a uniqueness constraint is easy to reason about ("the database guarantees uniqueness, done"), whereas an escrow scheme with reservations, refills, rebalancing, crash-reclamation, and boundary imprecision is a substantial piece of machinery with its own failure modes. CRDTs require careful merge functions, metadata lifecycle management, and reasoning about convergence under adversarial message ordering. This complexity is justified when the scale demands it — when coordination would genuinely bottleneck the system — but it is *not* justified for a system that will never approach that scale. The senior judgment is to match the sophistication of the solution to the actual scale and availability requirements: reach for the full coordination-avoidance toolkit when the numbers demand it, and use a simple coordinated design when they do not. Building an escrow system for a resource that sees ten requests a day is as much an engineering error as building a global lock for a resource that sees a million; both are mismatches between the tool and the problem.

A related caution: coordination-free designs shift correctness reasoning from the well-trodden ground of transactions and locks (which most engineers understand and most tools support) onto the less-familiar ground of monotonicity, semilattices, and merge functions (which fewer engineers understand and fewer tools verify). This means a coordination-free design imposes an *ongoing* comprehension cost on the whole team, not just the original author — every future maintainer must understand why the merge is correct, why the invariant is I-confluent, and what the boundary imprecision means. If your team lacks this fluency and the scale does not demand coordination avoidance, a coordinated design may be the responsible choice simply because it is one the team can maintain safely. Coordination avoidance is a powerful technique, but like all powerful techniques it should be deployed where its benefits exceed its costs — including the human cost of comprehension and maintenance — and not reflexively adopted because it is the sophisticated-sounding option.

### 9.5 Documentation and operational practices

Per the project's engineering standards, every API in a coordination-avoiding system must *document its guarantees explicitly*: its consistency model (convergent/eventual vs. linearizable), its ordering guarantee (none/FIFO/causal/total), its delivery semantics (at-least-once with idempotent merge), and, for quorum-replicated pieces, its `N`, `R`, `W` with a justification of `R + W > N` where read-your-write overlap is required. Make all mutations *idempotent* so retries under at-least-once delivery are safe — this is doubly important for coordination-free systems, whose merges must already tolerate duplication. Use `context.Context` deadlines on every operation that *can* coordinate (the slow paths), so that a coordination stall degrades to a bounded timeout rather than an unbounded hang. And test both *safety* (the invariant never breaks) and *liveness* (progress continues) under fault injection: partitions, reordering, duplication, and node crashes are the exact conditions under which coordination-avoidance bugs surface, so they must be exercised deterministically in simulation.

The documentation discipline deserves emphasis because it is the mechanism by which a coordination-avoidance design stays correct *over time and across a team*. A coordination-free API that does not document its guarantees is a trap: a future caller, unaware that reads may be stale or that "unique" is only eventually enforced, will build logic on top of it that assumes stronger guarantees than it provides, and will introduce exactly the correctness bugs the original design was careful to avoid. The guarantee documentation is a *contract* that lets callers reason correctly about what they can and cannot rely on. Concretely, each API should state, in one place a caller cannot miss: what a read may observe (latest? stale by up to how much? causally consistent?), what a write guarantees (durable when? visible when? idempotent under retry?), and which invariants it enforces (exactly? eventually? as an aggregate bound with what slack?). Without this, the ocean of coordination-free operations becomes a minefield of implicit assumptions, and the discipline's benefits evaporate as callers unknowingly depend on guarantees that are not there.

Idempotency deserves a second mention because it is the linchpin that makes coordination-free systems safe under the at-least-once delivery they must assume. In a system that avoids coordination, you cannot afford exactly-once delivery (that itself requires coordination), so you must assume every message may be delivered zero, one, or many times, and design every operation to be *safe under redelivery*. For CRDT merges this is automatic (idempotence is one of the ACI properties), but for the coordinated slow paths — escrow refills, GC rounds, rebalances — you must actively engineer idempotency, typically by attaching a unique request ID to each operation and deduplicating on the receiver. An escrow refill that is not idempotent can, under a retried refill request, grant the same budget twice and silently over-allocate the global cap (§8.5) — a correctness bug that undermines the very invariant escrow exists to protect. The rule is absolute: in a coordination-free system, *every* operation, on both the fast and slow paths, must be idempotent, because at-least-once delivery is not an edge case to handle but the fundamental delivery model the whole design assumes.

---

## 10. Glossary

The terms below are the working vocabulary of coordination-avoiding design. Many are used loosely in casual conversation; the definitions here are the precise senses used throughout this chapter, and getting them precise is part of the discipline — much confusion in this area stems from words like "consistency," "eventual," and "conflict-free" being used to mean subtly different things by different people.

- **CALM theorem** — Consistency As Logical Monotonicity. A program has a consistent, coordination-free distributed implementation if and only if it is monotonic. Proposed by Hellerstein; proved by Ameloot et al.
- **Coordination** — Any mechanism that forces a node to wait for information from another node before committing an action (locks, consensus, 2PC, blocking quorum reads).
- **Coordination-free** — An execution model in which no node ever blocks waiting for another to decide its output; each acts on locally-available inputs.
- **Monotonic (program)** — A computation whose output only grows as its input grows; more input never retracts a previously-produced output.
- **Monotone function** — A function `f` between ordered sets such that `a ⊑ b` implies `f(a) ⊑ f(b)`.
- **Join-semilattice** — A set with a binary join operation `⊔` (least upper bound) that is commutative, associative, and idempotent (ACI).
- **Join (`⊔`)** — The least-upper-bound / merge operation of a semilattice; combines two states into their smallest common superstate.
- **Partial order (`⊑`)** — The order induced by a join: `a ⊑ b` iff `a ⊔ b = b`.
- **ACI** — Associative, Commutative, Idempotent; the three properties a merge needs to tolerate reordering, regrouping, and duplication.
- **Idempotence** — `a ⊔ a = a`; applying/merging the same value twice has no additional effect (tolerates duplicate delivery).
- **Invariant confluence (I-confluence)** — An invariant is maintainable without coordination iff it is preserved under the merge of independently-derived I-valid states (Bailis et al., 2014).
- **I-valid state** — A database state that satisfies the invariant `I`.
- **Confluence** — The property that all nodes converge to the same result regardless of message order, timing, or duplication.
- **CRDT** — Conflict-free Replicated Data Type; a data type whose state is a join-semilattice, giving coordination-free convergence.
- **G-Counter** — Grow-only counter CRDT; per-replica slots merged by max, value = sum.
- **PN-Counter** — Positive-Negative counter CRDT; two G-Counters (increments and decrements); value = P − N.
- **G-Set / OR-Set / 2P-Set / LWW-Register / MV-Register** — CRDT families (grow-only set, observed-remove set, two-phase set, last-write-wins register, multi-value register); see §4.5.
- **Escrow / reservation** — Partitioning a global limited resource into per-node budgets spent coordination-free, coordinating only to refill/rebalance.
- **Sharding for locality** — Partitioning data so that a transaction's touched keys reside on one shard, keeping it single-shard and avoiding cross-shard 2PC.
- **Entity group / co-location** — A set of data co-located on one shard because it is transacted together (e.g., all of one user's data).
- **Cell-based architecture** — Partitioning the entire system into independent self-contained cells to isolate faults and bound coordination.
- **Blast radius** — The scope of impact of a failure; cells bound it to a single cell.
- **Two-phase commit (2PC)** — A blocking atomic-commit protocol across participants; a form of coordination that stalls if any participant is unreachable.
- **Amdahl's Law** — Speedup is capped at `1/s` where `s` is the serial (coordinated) fraction of the work.
- **Universal Scalability Law (USL)** — Extends Amdahl with a coherency penalty that can make throughput *decrease* as nodes are added.
- **PACELC** — If Partitioned, trade Availability vs. Consistency; Else, trade Latency vs. Consistency.
- **Read atomicity** — Guarantee that all or none of a transaction's writes are visible to any reader (provided by RAMP transactions).
- **Tombstone** — A marker recording that an element was removed, added monotonically so removal need not shrink state.
- **TOCTOU** — Time-of-check-to-time-of-use; the race behind "check-then-act" bugs like SELECT-then-INSERT.
- **Fencing token** — A monotonically increasing token attached to a lock so that stale lock-holders are rejected; required for safe distributed locks.
- **Strong eventual consistency (SEC)** — Replicas that have observed the same updates are in the same state; the guarantee CRDTs provide.

---

## 11. Further reading

The literature on coordination avoidance spans the theoretical (impossibility and characterization results), the systems-building (databases and languages that embody the principles), and the industrial (case studies of the techniques at scale). The reading list below is ordered roughly from foundational to applied; the starred first item is the best single entry point for a practitioner who wants the core idea with minimal ceremony, while the remaining items reward deeper study once the central theorem is understood.

- **Hellerstein, J. M. & Alvaro, P. — "Keeping CALM: When Distributed Consistency Is Easy" (Communications of the ACM, 2019 / arXiv 2019).** The definitive, accessible statement of the CALM theorem and its practical implications. Start here.
- **Ameloot, T. J., Neven, F. & Van den Bussche, J. — "Relational Transducers for Declarative Networking" (PODS 2011 / JACM).** The rigorous proof that monotonicity is exactly the class of coordination-free-computable queries, formalizing CALM.
- **Bailis, P., Fekete, A., Franklin, M. J., Ghodsi, A., Hellerstein, J. M. & Stoica, I. — "Coordination Avoidance in Database Systems" (VLDB 2014).** Introduces invariant confluence (I-confluence); the essential reference for auditing database constraints.
- **Shapiro, M., Preguiça, N., Baquero, C. & Zawirski, M. — "Conflict-free Replicated Data Types" (SSS 2011) and the accompanying tech report "A Comprehensive Study of CRDTs" (2011).** The foundational CRDT papers; state-based and operation-based formalizations and the semilattice framework.
- **Alvaro, P., Conway, N., Hellerstein, J. M. & Marczak, W. R. — "Consistency Analysis in Bloom: A CALM and Collected Approach" (CIDR 2011).** The Bloom language and static monotonicity analysis; CALM as a practical compiler tool.
- **Conway, N., Marczak, W. R., Alvaro, P., Hellerstein, J. M. & Maier, D. — "Logic and Lattices for Distributed Programming" (Bloom^L, SoCC 2012).** Lattice-valued state for coordination-free programming.
- **Wu, C., Faleiro, J., Lin, Y. & Hellerstein, J. M. — "Anna: A KVS for Any Scale" (ICDE 2018).** The coordination-free, all-CRDT key-value store; CALM realized at scale.
- **DeCandia, G. et al. — "Dynamo: Amazon's Highly Available Key-value Store" (SOSP 2007).** The archetypal AP system and the shopping-cart case study.
- **Bailis, P., Fekete, A., Ghodsi, A., Hellerstein, J. M. & Stoica, I. — "Scalable Atomic Visibility with RAMP Transactions" (SIGMOD 2014).** Read-atomic multi-partition transactions with minimal coordination.
- **Kleppmann, M. — "Designing Data-Intensive Applications" (2017), chapters 5, 7, 9.** Excellent practical grounding on replication, transactions, and consistency that contextualizes coordination avoidance.
- **O'Hearn, N. (AWS) — "Reducing the Scope of Impact with Cell-Based Architecture" and related AWS Well-Architected guidance.** The industrial practice of cell-based isolation.
- **Gunther, N. — "Guerrilla Capacity Planning" (2007).** The Universal Scalability Law, the quantitative model of coordination's throughput cost.

---

## 12. Test your understanding

The questions below increase in difficulty from conceptual recall through applied design to interview-style synthesis. Attempt each before revealing the answer; the value is in the struggle to articulate the reasoning, not merely in recognizing the correct response. If any answer surprises you, return to the corresponding section, because a surprise here usually indicates a subtle misunderstanding of the convergence-versus-correctness or monotone-versus-non-monotone distinction that will cause real bugs if left uncorrected.

**Q1 (conceptual).** State the CALM theorem precisely, including both directions of the "if and only if," and explain what "monotonic," "consistent," and "coordination-free" each mean in the statement.

<details><summary>Answer</summary>
A program has a consistent, coordination-free distributed implementation *if and only if* it is monotonic. "Monotonic" means the output only grows as the input grows — more input never retracts a previously-produced output (formally, the computed function is monotone with respect to the natural lattices on inputs/outputs). "Consistent" means confluent: all nodes converge to the same result regardless of message order, timing, or duplication (the result is a function of the input *set*, not the sequence). "Coordination-free" means no node ever blocks waiting for a message from another to decide its output. The "if" direction says monotone programs *can* be run coordination-free and stay correct; the "only if" direction says non-monotone programs *cannot* — coordination is mandatory, as a proven impossibility, not a current limitation.
</details>

**Q2 (conceptual).** Why is incrementing a counter monotone but decrementing-with-a-floor (balance `≥ 0`) not? Which theorem tells you the latter requires coordination?

<details><summary>Answer</summary>
Incrementing only ever raises the value — the state moves up the lattice, and merging two independently-incremented states (by summing per-replica slots via max) always yields a valid, larger value. Decrement-with-floor is non-monotone because a local "yes, this withdrawal keeps balance `≥ 0`" can be invalidated by a concurrent withdrawal elsewhere: two replicas each seeing balance 10 can each approve a withdrawal of 8 (locally valid), but the merged effect drives the balance to −6, violating the invariant. I-confluence (Bailis et al.) tells you this: "balance `≥ 0` under withdrawals" is not I-confluent because merging two I-valid states can produce an I-invalid one, so coordination is required.
</details>

**Q3 (applied).** You are asked to enforce unique email addresses in a globally-distributed signup service. Is this I-confluent? What is the cheapest correct design?

<details><summary>Answer</summary>
Uniqueness is *not* I-confluent: two partitioned replicas can each see an email as absent and each accept it, and the merge contains two accounts with the same email. Coordination is mandatory. The cheapest correct design routes all signups for a given email to a *single owning shard* (by hashing the email), where an atomic check-and-set or a storage-level unique constraint serializes the decision so the second claimant is rejected. This keeps coordination single-shard (cheap) and confines unavailability under partition to signups for emails owned by the unreachable shard, while all other operations remain coordination-free. Optionally place the shard within a cell to bound blast radius.
</details>

**Q4 (applied).** A distributed rate limiter must allow at most 1,000,000 requests/minute globally across 100 nodes. How do you serve the hot path coordination-free?

<details><summary>Answer</summary>
Use escrow: partition the global budget (1,000,000 tokens/minute) into per-node reservations (e.g., 10,000 each). Each node spends its local reservation coordination-free — a purely local decrement, no round trip, always available. Only when a node exhausts its reservation does it coordinate (request more from a central allocator, or rebalance from peers), and the allocator ensures the sum of reservations never exceeds the global cap. This makes 99%+ of decisions coordination-free while enforcing the global limit in aggregate. The cost is imprecision at the boundary: a node may reject ("rate limited") while other nodes hold unused tokens. Refills must be idempotent (unique request IDs) to avoid over-granting under at-least-once retries.
</details>

**Q5 (conceptual).** Explain the difference between "convergence" and "invariant maintenance," and give a CRDT that converges but fails to maintain a common invariant.

<details><summary>Answer</summary>
Convergence means all replicas reach the *same* state (a property of the merge). Invariant maintenance means that state *satisfies the application's constraint* (I-confluence). They are different: a PN-Counter always converges, but it can converge to a *negative* value if concurrent decrements exceed the balance, failing the common invariant "balance `≥ 0`." Similarly an OR-Set converges but can contain two elements you intended to be unique. Convergence is necessary but not sufficient for correctness; you must separately verify the invariant is I-confluent under the CRDT's merge.
</details>

**Q6 (interview).** Why does over-coordination create a throughput *ceiling* that more hardware cannot break, and what law describes it?

<details><summary>Answer</summary>
Coordination serializes work: a fraction `s` of the workload must run one-at-a-time. Amdahl's Law caps total speedup at `1/s` regardless of node count — if 5% is coordinated, you can never exceed 20× a single machine. The Universal Scalability Law adds a coherency-cost term (the overhead of coordinating nodes keeping each other consistent) that grows with node count, causing the throughput curve to peak and then *decline* — so past an inflection point, adding nodes makes the system slower. More hardware cannot break the ceiling because the ceiling is set by the *coordinated fraction*, not by capacity. The only cure is to reduce coordination by moving work across the monotonicity line.
</details>

**Q7 (applied).** You co-located each user's data on one shard to keep per-user transactions single-shard, then added a global "find user by email" secondary index. What went wrong and how do you fix it?

<details><summary>Answer</summary>
The secondary index lives on a *different* shard (indexed by email, not user_id), so every write that updates the index becomes a *cross-shard* operation, reintroducing the 2PC coordination you sharded to avoid — and keeping the index consistent is itself a multi-partition atomicity problem. Fixes: (a) make the index *asynchronous / eventually consistent* if stale lookups are acceptable (the index is monotone, so this is safe); (b) co-locate the index with its base data if the access pattern allows; or (c) use a read-atomic protocol like RAMP for cross-partition consistency without blocking. The general lesson: secondary indexes are coordination in disguise; audit them explicitly.
</details>

**Q8 (interview).** Give an example of "hidden non-monotonicity" and explain why an experienced engineer is trained to be suspicious of certain query shapes.

<details><summary>Answer</summary>
"INSERT if not exists" is the classic example: the INSERT is monotone (grows the database), but the "if not exists" is a *negation* over current state, and negation is non-monotone — a "not present" answer can be flipped to "present" by a row arriving from another replica. So the overall operation is non-monotone despite containing only an insert. Experienced engineers are suspicious of any logic branching on absence ("not exists"), negation ("no record with P"), extremal queries ("the maximum," "the latest"), or uniqueness ("is the only") because all of these can be invalidated by later input and therefore require coordination even when surrounded by monotone operations. The heuristic: highlight every `WHERE NOT`, `MAX`, `LIMIT 1`, and "latest" and check each for stability under more input.
</details>

---

## 13. Hands-on exercises

The exercises below progress from implementing the simplest coordination-free structure to auditing a realistic feature specification. Each is designed to make one facet of the theory tangible through hands-on work, because the concepts in this chapter — especially the difference between convergence and invariant maintenance — are far easier to *feel* by building and breaking systems than by reading about them. Run every concurrency exercise under the race detector (`go test -race`), and for the ones involving replicas, inject reordered and duplicated message delivery, because those are exactly the conditions under which coordination-avoidance correctness is tested.

### Exercise 1 — Starter: Implement and test a G-Counter
Implement a state-based G-Counter in Go with `Inc`, `Value`, and `Merge`. Write a table-driven test that increments two replicas independently, merges them in *both* orders and with a *duplicate* merge, and asserts all replicas converge to the same value. Run it with `go test -race`.

*Why this matters:* the G-Counter is the "hello world" of coordination-free design, and building it yourself makes the ACI properties concrete — you will *see* that merge order and duplication do not change the result. The race-detector run drives home that coordination-free does not mean synchronization-free *within* a node: shared state still needs a mutex or single-writer discipline. This is the foundation every CRDT builds on.

### Exercise 2 — Intermediate: Falsify I-confluence for a real invariant
Write a property-based test (Go with `testing/quick`, or Python with `hypothesis`) that, for a given invariant and transaction set, searches for two I-valid states whose merge violates the invariant. Run it on (a) "balance `≥ 0`, deposits only" (should find no counterexample) and (b) "balance `≥ 0`, withdrawals allowed" (should find one). Report the counterexample.

*Why this matters:* this turns the I-confluence theorem into an executable audit you can run on any invariant in a real design. Discovering that the withdrawal case *is* falsifiable — and the deposit case is not — makes the abstract theorem viscerally real, and the harness becomes a reusable tool: whenever you are tempted to run something coordination-free, try to break its invariant by merging first.

### Exercise 3 — Intermediate: Build an escrow-based seat reservation service
Implement a seat-reservation service with a central allocator holding a total cap and `K` nodes each with a local reservation. Nodes serve `Claim` coordination-free from local budget and request a refill (with idempotent, deduplicated request IDs) when exhausted. Simulate concurrent load and a node crash; verify the global cap is *never* exceeded and that stranded budget is reclaimed on crash.

*Why this matters:* escrow is the single most valuable coordination-avoidance pattern in commerce (tickets, inventory, rate limits, ad budgets), and building it reveals its subtleties: boundary imprecision, idempotent refills, and crash-reclamation. You will experience firsthand how a non-I-confluent invariant ("`≤` cap") becomes serveable at scale by paying coordination only on the rare refill path.

### Exercise 4 — Advanced: OR-Set with garbage collection
Extend the OR-Set from §7 with causal-stability tracking so that tombstones/tags can be safely garbage-collected once *all* replicas have observed them. Simulate a 3-replica cluster with reordered, duplicated message delivery; verify convergence is preserved *and* that metadata does not grow without bound. Measure metadata size with and without GC.

*Why this matters:* the unbounded metadata growth of coordination-free removal (§8.7) is the hidden operational cost that sinks naive CRDT deployments. Implementing safe GC teaches you that discarding tombstones is *itself* a coordination problem (you must know all replicas have caught up), a beautiful illustration that the monotone "never shrink" property that makes merge easy makes cleanup hard. This is the difference between a toy CRDT and a production one.

### Exercise 5 — Project: Coordination audit of a real feature spec
Take a real (or realistic) feature specification — e.g., a collaborative task board with assignments, due dates, unique board slugs, and a per-board task limit. Produce a written *coordination audit*: classify every operation and invariant as monotone/I-confluent or not (using §5.9), identify the irreducibly non-monotone islands, propose a reshaping for each (tombstones, escrow, co-location, fast/slow split), and specify exactly where coordination remains and why. Document the consistency/ordering/delivery guarantee of each API.

*Why this matters:* this is the actual job. In practice you rarely implement a CRDT from scratch; you *audit designs* to decide where coordination is required and where it can be avoided. Doing a full audit end-to-end — including the honest admission of which parts must coordinate (the unique slug, the exact task limit) — builds the senior-engineer instinct of predicting a system's latency floors, availability cliffs, and scaling ceilings *before* it is built, from the shape of its invariants alone.

---

## 14. Common misconceptions

The misconceptions below are the ones that trip up even experienced practitioners, because each is a *half-truth* — a belief that is correct in a narrow sense but dangerously wrong when over-generalized. The ❌/✅ format contrasts the tempting wrong belief with the correct nuance. Read each slowly, and if the "wrong" version sounds reasonable to you, that is precisely the belief most worth correcting, because it is the one most likely to produce a silent correctness bug in a system you build.

### Misconception 1: Eventual consistency means the system is eventually correct
- ❌ **Wrong:** If replicas eventually converge, the result is eventually correct.
- ✅ **Right:** Eventual consistency guarantees only that replicas converge to the *same* state, not that the state satisfies your invariants. A PN-Counter converges to a value that may be negative; an OR-Set converges to a set that may contain duplicates you wanted unique. Correctness requires the invariant to be *I-confluent* under the merge — a separate, stronger property than convergence. Always ask both "will they agree?" and "will the agreed state be valid?"

### Misconception 2: If operations commute, you don't need coordination
- ❌ **Wrong:** Commutative operations are automatically safe to run coordination-free.
- ✅ **Right:** Commutativity is necessary but not sufficient. Decrements commute, yet "balance `≥ 0`" is still not I-confluent because commuting operations can *jointly* violate a bound each respects individually. The property you need is that the *invariant* is preserved under merge, which is strictly stronger than the operations commuting. Commutativity buys convergence; it does not buy invariant maintenance.

### Misconception 3: Coordination-free is a weaker, approximate version of consistency
- ❌ **Wrong:** Coordination-free execution is a performance hack that sacrifices some correctness.
- ✅ **Right:** For *monotonic* logic, coordination-free execution is *exactly* correct — it converges to precisely the answer a coordinated execution would produce, guaranteed, regardless of message order/duplication/delay. It is not an approximation. It only degrades to "sometimes wrong" when misapplied to *non-monotonic* logic. The CALM theorem's whole point is that monotone workloads get full correctness *and* availability *and* low latency simultaneously.

### Misconception 4: CRDTs solve the uniqueness / limited-resource problem
- ❌ **Wrong:** Use a CRDT and you can enforce "at most one X" or "at most N sold" without coordination.
- ✅ **Right:** CRDTs guarantee *convergence*, not arbitrary invariant maintenance. "At most one" (uniqueness) and exact "at most N" are not I-confluent, so no CRDT enforces them coordination-free — an OR-Set will happily converge to two "unique" elements, and a PN-Counter to a value past its intended floor. For uniqueness you need a serialization point; for limited resources you need escrow (which relaxes the invariant to an aggregate bound) or coordination.

### Misconception 5: Sharding by itself eliminates coordination
- ❌ **Wrong:** Once data is sharded across nodes, operations become coordination-free.
- ✅ **Right:** Sharding only helps if it achieves *locality* — if each transaction's data lives on a single shard. A transaction spanning shards still needs cross-shard coordination (2PC), which is *more* expensive than a single lock. And a global secondary index silently turns single-shard writes into cross-shard ones. Sharding must be *designed for locality* (co-location by entity group) and audited for index-induced coordination; otherwise it can even make coordination worse.

---

## 15. Summary and connections

Coordination avoidance is, at its core, a single disciplined question applied relentlessly: *does this operation need to wait for a remote node, or can it act locally and reconcile later?* The astonishing gift of the CALM theorem is that this question has a precise, checkable answer — an operation can be coordination-free if and only if it is monotonic — and the gift of invariant confluence is that the same precision extends to application constraints: an invariant is maintainable without coordination if and only if merging valid states preserves it. Together they convert a fuzzy engineering judgment into a mathematical audit, letting you predict a system's latency floors, availability cliffs, and scaling ceilings from the *shape of its invariants* before a line of code is written.

Looking back over the chapter, notice how relentlessly a small number of ideas recurred in different guises. "Decompose the shared coordinated resource into independent local pieces" appeared as per-replica counter slots, per-node escrow reservations, per-shard entity groups, and per-cell system stacks. "Serve the monotone common case free, coordinate the rare non-monotone case" appeared as escrow refills, RAMP repair reads, CRDT garbage collection, and the general fast/slow-path split. "Re-encode a destructive operation as monotone accumulation" appeared as tombstones, PN-counters, OR-set tags, and timestamped registers. These are not a dozen unrelated techniques; they are a handful of deep moves, each instantiated at different scales and for different data. Recognizing the moves beneath the techniques is what lets you invent new instances for problems this chapter did not anticipate — which is the true measure of having understood it.

The engineering machinery of the chapter — CRDTs, sharding for locality, escrow, cell-based architecture, fast/slow-path splits — is all in service of one strategy: *reshape the workload so that the maximum possible fraction of it falls on the monotone, coordination-free side of the line, and confine the irreducible non-monotone remainder to the cheapest, most contained coordination that suffices.* A well-designed scalable system is a large coordination-free ocean dotted with a few small, carefully-fenced coordinated islands — the unique constraints, the exact resource caps, the referential-integrity-with-deletes — each coordinated single-shard, with fencing tokens, inside a cell. This is the difference between a system that scales linearly across its monotone majority and one that hits an Amdahl/USL wall no hardware can break.

The connections radiate outward through the rest of distributed systems. To *consistency and replication*: coordination avoidance tells you which consistency model you can *afford* (monotone logic buys convergent consistency at eventual-consistency latency/availability; non-monotone logic forces you up toward linearizability and CAP bills you). To *CAP and PACELC*: those are the pessimistic statements of coordination's cost; CALM and I-confluence are the optimistic, constructive statements of when you avoid the cost entirely. To *CRDTs*: they are the concrete artifact that makes monotone state trivial to merge. To *consensus and 2PC*: those are the coordination you invoke *only* on the non-monotone islands, made as cheap as sharding-for-locality allows. To *messaging*: idempotent, at-least-once delivery with merge-based reconciliation is the natural transport for coordination-free state.

If you carry one instinct away from this chapter, let it be the reflex to ask, for every operation and every invariant, *"is this monotonic / I-confluent?"* — and, if not, *"can I reshape it, and if not, how do I make its coordination as cheap and contained as possible?"* That reflex, applied in every design review, is the mark of an engineer who understands not just how to build distributed systems, but *where* they will hurt and *why* — and who therefore spends the scarce coordination budget exactly where the golden cup lives, and nowhere else.

Step back and appreciate what the CALM theorem accomplishes intellectually, because it is rare and beautiful. Most of distributed systems is a catalog of techniques, heuristics, and hard-won operational wisdom — valuable, but ad hoc. CALM is different: it is a *characterization theorem*, a clean mathematical statement that draws an exact, provable line through the space of all possible programs, separating those that can be distributed cheaply from those that cannot, with the line placed at exactly the right spot (monotonicity) and proven to be exactly right (the biconditional). It converts a fuzzy engineering art ("do I need coordination?") into a decidable question about a program's logical structure. Very few results in systems have this character; it belongs in the company of CAP and FLP as one of the field's genuine theorems, and unlike those two, its message is *constructive and optimistic*: here is precisely the large class of programs for which you can have everything at once. Understanding it is not just learning a technique; it is acquiring a lens that reorganizes your entire perception of distributed systems around a single, correct, load-bearing distinction.

And appreciate, finally, how *practical* this abstract theorem turns out to be. The entire toolkit of scalable systems design — CRDTs, escrow, sharding for locality, cell-based architecture, RAMP, tunable consistency, offline-first sync — is, viewed correctly, a collection of techniques for pushing work onto the monotone side of the CALM line or for cheaply coordinating the irreducible non-monotone remainder. When you learn a new scalability technique in the years ahead, you will find you can place it immediately: "ah, this is another way to make an operation monotone," or "this is another way to cheapen coordination on a non-monotone island," or "this is another way to contain coordination's blast radius." The theorem gives you the coordinate system in which all these techniques are located, so that instead of memorizing a growing pile of unrelated tricks, you understand them as instances of one principle. That is the deepest gift of this chapter: not a set of techniques, but the organizing idea that makes every future technique legible.

---

## 16. Notation / quick reference

Consistent notation makes the algebra of monotonicity readable. The conventions used throughout this chapter are collected here for quick reference. The two symbols worth burning into memory are the join `⊔` (how states merge) and the partial order `⊑` (how state grows), because together they *are* the formal content of monotonicity: state evolves upward through `⊑`, and divergent states reconcile via `⊔`. If you can read a claim like "the update moves the state to a value `⊒` the previous one, and any two divergent replicas have a join `⊔` they both reach," you can read the formal statements of nearly every result in this chapter.

- **`⊔` (join)** — the least-upper-bound / merge of a join-semilattice; `a ⊔ b` is the smallest state containing everything both `a` and `b` know. Commutative, associative, idempotent (ACI).
- **`⊑` (partial order)** — `a ⊑ b` means `a ⊔ b = b`, i.e., `b` already contains everything `a` knows; state evolves *upward* through this order.
- **`⊒`** — the reverse of `⊑`; `b ⊒ a` means `b` is at or above `a`.
- **Bottom `⊥`** — the least element of a lattice (e.g., `∅` for sets, `0` for grow-only counters).
- **Top `⊤`** — the greatest element, if one exists (e.g., the full universe set).
- **Monotone function `f`** — `a ⊑ b ⟹ f(a) ⊑ f(b)`; feeding more input yields more output. The CALM condition: a program is coordination-free-implementable iff the function it computes is monotone.
- **I-confluence predicate** — invariant `I` is I-confluent w.r.t. transactions `T` iff for all I-valid states `s₁, s₂` reachable via `T`, `I(merge(s₁, s₂))` holds. In shorthand: `∀ s₁,s₂ : I(s₁) ∧ I(s₂) ⟹ I(s₁ ⊔ s₂)`.
- **`R + W > N`** — quorum overlap rule: with `N` replicas, read quorum `R` and write quorum `W`, choosing `R + W > N` guarantees a read quorum intersects every write quorum, giving read-your-writes. Document `N`, `R`, `W` and their justification for any quorum-replicated component.
- **`s` (serial fraction)** — the coordinated fraction of a workload; Amdahl's Law caps speedup at `1/s`.
- **RTT** — round-trip time; the minimum latency of one synchronous cross-node coordination step.
- **SEC** — strong eventual consistency; replicas that have observed the same updates are in the same state.

A final reading note: authors vary in symbols (`∨` or `⊕` for join; `≤` for the order) and in whether they state CALM/I-confluence semantically or syntactically, but the *meaning* — monotone growth through a semilattice, merge-preservation of invariants — is universal. Translating an unfamiliar paper's notation into the conventions above is a good first step toward understanding it.

(End of file)
