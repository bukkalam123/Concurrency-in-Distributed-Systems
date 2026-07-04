# 04 — Conflict Resolution and CRDTs

> **Mental model:** Think of a CRDT as a *shared shopping list that can never be argued about*. Several friends each keep their own copy of the list, editing it independently — one adds "milk," another adds "eggs," a third crosses off "bread" — and they only occasionally sync with each other. A naive shared list would be a mess: whose version wins when they merge? A CRDT list is designed so that *any* two copies, merged in *any* order, *any* number of times, always produce the exact same result — "milk, eggs, bread-crossed-off" — with no lost edits and no need to ask "who was right?" The secret is that the *merge operation* is mathematically forced to be order-independent: it does not *choose* between conflicting versions, it *combines* them in a way that is commutative (order doesn't matter), associative (grouping doesn't matter), and idempotent (merging the same thing twice is harmless). Those three properties are what make convergence *automatic and guaranteed*, turning "eventual consistency" from a hope into a theorem.

> **A second analogy:** Imagine two accountants, each keeping a running tally of donations at separate collection points, who reconcile at the end of the day. If each simply reported "the total is 50" and "the total is 30," merging would be ambiguous — is the real total 50, 30, or 80? But if instead each keeps a *per-collector* tally ("I collected 50; you collected 30") and the merge is "take the max of each collector's own count and sum them," then no matter how often or in what order they reconcile, they always agree the total is 80, and no donation is ever lost. This is exactly a *grow-only counter (G-counter)*: each replica tracks its *own* contribution separately, the merge takes the per-replica maximum, and the value is the sum. The genius is that by structuring the data so that concurrent updates *never overwrite each other's territory*, the merge becomes a simple, order-independent combination. CRDTs are the systematic study of how to structure data — counters, sets, registers, sequences — so that this always works, and this file develops both the theory (the lattice math that guarantees convergence) and the practice (working implementations of the standard CRDT types).

### Prerequisites
- Consistency models (file 01): eventual and strong eventual consistency, causal consistency
- Replication strategies (file 02): multi-leader and leaderless replication, where concurrent writes arise
- Quorums (file 03): how R + W > N gives strong reads but does *not* order concurrent writes
- Version vectors for detecting concurrent versus causally-ordered writes (file 01 §5.5)
- Basic abstract algebra helps: partial orders, least upper bounds, and the notion of a lattice (developed here)
- Logical time and the happens-before relation (Phase 1)

### Builds toward
- Collaborative editing systems (Google Docs, Figma) built on sequence CRDTs
- Local-first and offline-first applications where devices merge after long disconnection
- Multi-region active-active databases that merge concurrent writes automatically
- The complete leaderless stack: quorums (file 03) for read consistency plus CRDTs for write conflict resolution
- Distributed caches and session stores that must converge without coordination
- The theoretical foundation of strong eventual consistency (SEC), the "done right" form of eventual consistency

Files 02 and 03 left a problem unsolved: multi-leader and leaderless replication *permit* concurrent writes to the same data, and quorum overlap gives strong reads but does *not* order those concurrent writes — it hands you divergent versions and says "you resolve them." This file is the resolution. It develops the two approaches: *detecting* conflicts (version vectors) and choosing a policy (last-write-wins, with its data-loss danger), and — the main event — *avoiding* conflicts entirely with **CRDTs**, data types whose merge functions are mathematically guaranteed to converge without coordination. CRDTs are the escape hatch that makes eventual consistency *correct*: they turn "the replicas will converge to *some* value" into "the replicas will converge to a *well-defined, deterministic* value computed by an order-independent merge." Mastering CRDTs completes the leaderless stack and equips you for the collaborative, offline-first, and multi-region systems that dominate modern distributed applications.

---

## 1. What is it?

### 1.1 The problem: concurrent updates and divergence

When replication allows more than one replica to accept writes concurrently — multi-leader (file 02) or leaderless (files 02–03) — two clients can update the *same* data at the *same* time, on *different* replicas, without either knowing about the other. The result is **divergence**: the replicas now hold different values for the same key, and there is no single "correct" value, because both writes were legitimate and neither causally preceded the other. This is not a failure of the replication mechanism; it is an *inherent consequence* of accepting writes without coordination, which is exactly what buys these strategies their availability and low latency.

The central question this file answers is: *what do we do about the divergence?* There are, broadly, three answers. First, we can *detect* the conflict (with version vectors) and surface both versions to the application to resolve — correct but burdensome. Second, we can pick a *policy* like last-write-wins that automatically chooses one version — simple but lossy. Third, and best where applicable, we can structure the data as a **CRDT** so that the divergent versions *merge* automatically and correctly into a single value that preserves everyone's intent — the escape hatch that makes eventual consistency safe. The rest of §1 develops all three, building toward CRDTs as the principled solution.

It is worth being precise about what "concurrent" means here, because it is the crux. Two writes are **concurrent** if neither *happens-before* the other — neither writer had seen the other's write when they made theirs. This is the causal-ordering notion from file 01, detected by version vectors: if write A's version vector dominates write B's, then A causally followed B (and A wins, no conflict); if neither dominates, they are concurrent (a genuine conflict). Concurrent writes are the *only* case that needs conflict resolution — causally-ordered writes have a clear winner (the later one). So the whole subject is really "what to do when two writes are concurrent," and CRDTs are the answer that merges them rather than choosing between them.

This precision about "concurrent" matters because it bounds the scope of the whole conflict-resolution problem. If two writes are causally ordered (one saw the other), there is no conflict — the later write is simply the current value, and any approach (even LWW) handles it correctly. The *entire* difficulty is the concurrent case, where neither write saw the other, so neither is "the answer" and they must be reconciled. This is why version vectors (which detect concurrency) are prerequisite to conflict resolution: they identify *which* write pairs are actually the hard case. And it is why the difference between approaches (LWW discards one, CRDTs merge, consensus rejects one) is entirely about the concurrent case. Keeping this scope clear — conflict resolution is about *concurrent* writes only — focuses the whole subject: everything in this file is about the specific question of what to do when two writes are genuinely concurrent, and the three answers (discard, merge, reject) are the three ways to resolve that specific, bounded case.

### 1.2 Last-write-wins and its data-loss danger

The simplest conflict-resolution policy is **last-write-wins (LWW)**: attach a timestamp to each write, and when two concurrent writes conflict, keep the one with the higher timestamp, discarding the other. LWW is appealing because it is trivial to implement (compare timestamps) and always produces a single value (no siblings to surface to the application). Many systems use it as a default, and for some data it is perfectly acceptable. But LWW has a serious and often-underappreciated danger: it *silently discards data*.

The data-loss problem is fundamental, not an implementation bug. When two concurrent writes conflict, LWW *throws one away* — one client's legitimate update simply vanishes, with no error and no trace. If two users concurrently edit different fields of the same document and the system stores the whole document as one LWW value, one user's edit is lost entirely. This is acceptable for data where losing a concurrent update is harmless (a "last seen" timestamp, a cache entry), but catastrophic for data where every update matters (a shopping cart, a collaborative document, a bank balance). The silent nature of the loss makes it especially dangerous: nothing signals that data was discarded, so the loss can go undetected for a long time.

Worse, LWW's reliance on *timestamps* introduces a second hazard: **clock skew**. If the timestamps come from wall clocks on different nodes, and those clocks are skewed (as they always are, to some degree), then the write with the "higher" timestamp may not be the one that actually happened *later* in real time — the write that truly came last can be the one discarded, because a lagging clock stamped it with an earlier time. This makes LWW not just lossy but *arbitrarily* lossy: it may discard the wrong write. Using logical clocks or hybrid logical clocks mitigates the skew problem but not the fundamental data-loss problem — LWW discards a concurrent write regardless of how the "last" is determined. The lesson is that LWW is a valid choice *only* when discarding concurrent updates is genuinely acceptable, and that its silent, skew-dependent data loss must be a conscious, informed decision.

### 1.3 Version vectors: detecting rather than discarding

The alternative to blindly discarding is to *detect* whether two writes are truly concurrent (a real conflict) or causally ordered (a clear winner), using **version vectors**. A version vector is a map from replica identifiers to counters, attached to each version of a value, recording how many writes from each replica the writer had observed. Comparing two version vectors tells you their causal relationship: if one *dominates* the other (is ≥ in every component), the dominating one causally followed the other and wins cleanly; if *neither* dominates, the writes are concurrent — a genuine conflict.

The power of version vectors is that they let the system distinguish the cases LWW conflates. LWW treats *every* pair of writes as a potential conflict to resolve by timestamp, discarding one. Version vectors reveal that most pairs are actually causally ordered (one clearly followed the other, so keep the later one — no loss), and only the genuinely concurrent pairs are real conflicts. For those real conflicts, the system can do something better than blind discarding: surface *both* versions (siblings) to the application, or — best — merge them with a CRDT. Version vectors thus turn "always resolve by discarding" into "detect, and only the true conflicts need resolution," which is a large reduction in unnecessary data loss.

The trade-off of version vectors is *metadata cost and complexity*: each value carries a vector whose size grows with the number of replicas that have written it, and the application (or a CRDT) must handle the siblings that concurrent writes produce. This is more machinery than LWW's single timestamp, but it is the price of *not silently losing data*. Dynamo and Riak use version vectors precisely so that concurrent writes are detected and surfaced rather than discarded, and the natural next step — automatically merging the detected siblings — is exactly what CRDTs provide. Version vectors are the *detection* half of conflict handling; CRDTs are the *resolution* half done correctly.

### 1.4 CRDTs: conflict-free by construction

A **Conflict-free Replicated Data Type (CRDT)** is a data type designed so that concurrent updates can be *merged automatically and deterministically*, with the merge guaranteed to converge to the same value on all replicas regardless of the order in which updates or merges are applied. The name captures the goal: the data type is *conflict-free* not because conflicts cannot occur (they can — replicas do diverge) but because the merge function *resolves* every possible divergence to a single, well-defined value with no ambiguity and no lost data (where the type's semantics permit). CRDTs deliver **strong eventual consistency (SEC)**: any two replicas that have received the same set of updates are in the same state, *independent of the order* they received them.

CRDTs come in two families, distinguished by *what* is communicated between replicas. **State-based CRDTs (CvRDTs, convergent)** communicate their entire *state*: a replica periodically sends its full state to another, which *merges* it into its own via a merge function. **Operation-based CRDTs (CmRDTs, commutative)** communicate individual *operations*: a replica broadcasts each operation (e.g., "add x"), and other replicas apply it. The two families have different requirements — state-based needs a merge that forms a *semilattice* (§1.6), operation-based needs operations that *commute* — and different trade-offs (state-based is simpler and more robust to message loss/duplication; operation-based sends smaller messages but needs reliable, exactly-once-ish delivery). Both achieve SEC, and understanding both is understanding CRDTs.

The profound thing about CRDTs is that convergence becomes a *provable property of the data type*, not a hope about the network or a policy the application must get right. Once you prove that a CRDT's merge is commutative, associative, and idempotent (for state-based) or that its operations commute (for operation-based), convergence follows mathematically — the replicas *will* converge to the identical value, no matter how messages are delayed, reordered, or duplicated, and no matter how long replicas are disconnected. This is what makes CRDTs the "escape hatch" for AP systems: they let you have availability and low latency (accept writes anywhere, anytime, even offline) *and* correctness (guaranteed convergence to a well-defined value), a combination that seemed impossible before CRDTs and that is now the foundation of collaborative and offline-first applications.

The phrase "provable property of the data type" deserves emphasis because it locates the guarantee in the *right place*. In non-CRDT approaches, convergence (if it happens at all) depends on the network behaving (delivering messages in order, once) or on the application's merge logic being correct — both fragile, hard-to-verify dependencies. CRDTs move the guarantee into the *data type itself*: once the type's merge satisfies the three properties, convergence holds regardless of network behavior or application code, because the mathematics of the lattice forces it. This relocation — from "convergence if the network and application cooperate" to "convergence guaranteed by the data type's algebra" — is what makes CRDTs *trustworthy* in a way ad hoc approaches are not. You verify the type once (its merge satisfies the properties), and every use of it inherits convergence, just as you verify a correct sorting algorithm once and every use inherits sortedness. This is the sense in which CRDTs make convergence a *property you can rely on* rather than a behavior you hope for.

### 1.5 The three algebraic properties that guarantee convergence

State-based CRDTs converge because their merge function satisfies three algebraic properties, and understanding *why each is necessary* is the theoretical heart of the subject. **Commutativity**: merge(a, b) = merge(b, a) — the order in which two replicas' states are merged does not matter. This is necessary because in a distributed system, replica A might merge B's state before B merges A's, or vice versa, and both must reach the same result. If merge were not commutative, the outcome would depend on who merged first, and replicas would diverge.

**Associativity**: merge(merge(a, b), c) = merge(a, merge(b, c)) — the grouping of merges does not matter. This is necessary because with three or more replicas, states can be merged in any grouping (A merges B then C; or A merges (B-merged-with-C)), and all groupings must agree. Without associativity, the result would depend on the merge tree's shape, which varies unpredictably with network topology and timing, again causing divergence.

**Idempotence**: merge(a, a) = a — merging a state with itself (or with a state it already contains) changes nothing. This is necessary because messages in a distributed system can be *duplicated* and *redelivered*: a replica might receive and merge the same state multiple times, and this must be harmless. Without idempotence, a duplicated merge would double-count or otherwise corrupt the state. Together, these three properties — commutativity (order-independence), associativity (grouping-independence), and idempotence (duplicate-safety) — are *exactly* the properties needed to survive the three things a distributed network does to messages: reorder them, regroup them, and duplicate them. A merge with all three converges under *any* message delivery, which is why they are the mathematical foundation of state-based CRDTs.

### 1.6 The lattice structure and the join operation

The three properties of §1.5 have a beautiful algebraic characterization: a set with a merge operation that is commutative, associative, and idempotent forms a **join-semilattice**, and the merge is the **join** (least upper bound) operation. A semilattice is a partially ordered set in which any two elements have a least upper bound — a smallest element that is greater than or equal to both. The merge of two CRDT states is precisely this least upper bound: the smallest state that "includes" both, in the lattice's ordering.

This lattice view makes convergence intuitive and provable. Every CRDT update *moves the state upward* in the lattice (a G-counter only increases, a G-set only grows), and the merge (join) always moves to the least upper bound of the merged states. Because updates only go up and merge takes the least upper bound, the replicas' states form an ascending sequence that converges to the least upper bound of *all* the updates — the same value on every replica, regardless of order. The lattice structure is thus not incidental decoration; it is the mathematical machine that *guarantees* convergence. Designing a state-based CRDT *is* designing a lattice with a monotonic update and a join merge, and verifying a CRDT is correct *is* verifying it forms a semilattice.

Understanding the lattice view also explains the design constraints on CRDTs. The state must only ever move *up* the lattice (updates are monotonic — a G-counter cannot decrease, which is why *decrementing* requires the more elaborate PN-counter of §1.8). The merge must be the *join* (least upper bound), which forces the commutativity, associativity, and idempotence. And the value the application reads is a function of the lattice state (the counter's value is the sum of the per-replica counts). This lattice discipline is what makes CRDT design principled rather than ad hoc: you are not inventing a merge and hoping it converges; you are constructing a lattice whose join *provably* converges. The rest of §1 applies this discipline to the standard CRDT types.

### 1.7 The G-counter: a grow-only counter

The simplest non-trivial CRDT is the **G-counter (grow-only counter)**, which supports only *increment* (no decrement) and is the second-analogy accountants' tally made precise. Each replica maintains a *vector* of per-replica counts: replica i tracks its own count in position i, and (from merges) the counts it has learned for other replicas. To *increment*, a replica increases *only its own* position — it never touches another replica's count, which is the key to conflict-freedom. To read the *value*, sum all the per-replica counts. To *merge* two G-counters, take the *element-wise maximum* of their vectors.

The element-wise-maximum merge is what makes the G-counter a CRDT, and it satisfies all three properties. It is *commutative* (max(a, b) = max(b, a) per element). It is *associative* (max is associative). It is *idempotent* (max(a, a) = a, so re-merging the same state changes nothing). Because each replica only increments its own position, two concurrent increments on different replicas touch *different* positions, so the merge (max) preserves *both* — no increment is ever lost, which is exactly the property the naive "store the total" approach failed to provide. The G-counter is the canonical first CRDT because it is simple enough to fully understand yet rich enough to exhibit every essential CRDT idea: per-replica partitioning of updates, a join merge, and provable no-loss convergence.

The G-counter also cleanly illustrates the lattice view. The state is a vector of counts; the ordering is "vector A ≤ vector B if A is ≤ B in every component"; the join (merge) is the element-wise maximum, which is exactly the least upper bound in this ordering. Increments move the state strictly upward (a count only increases); the merge moves to the least upper bound. So the G-counter is a join-semilattice, and its convergence follows from the lattice theorem. Its one limitation — it cannot decrement, because decrementing would move the state *down* the lattice, violating monotonicity — motivates the PN-counter, the next type.

### 1.8 The PN-counter: supporting decrement

To support *decrement* while preserving conflict-freedom, the **PN-counter (positive-negative counter)** uses a clever trick: it maintains *two* G-counters, one for increments (P) and one for decrements (N), and the value is P's sum minus N's sum. Because each of P and N is a grow-only G-counter (both only increase — you increment P to add, increment N to subtract), the whole structure inherits the G-counter's conflict-freedom: concurrent increments and decrements never conflict, because they touch different grow-only counters, and the merge is just the two G-counter merges.

The PN-counter demonstrates a powerful CRDT design pattern: *compose simpler CRDTs to build more complex ones*. Rather than trying to design a single lattice that supports both increment and decrement (hard, because decrement moves down the lattice), the PN-counter *reduces* the problem to two grow-only counters (each of which moves only up) and combines their values by subtraction. This "compose CRDTs" pattern recurs throughout the field — maps of CRDTs, sets of CRDTs, and so on — and it is the practical way complex CRDTs are built: not from scratch, but by composing the handful of well-understood primitives (G-counter, G-set, LWW-register) whose convergence is already established.

The PN-counter also reveals a subtle limitation worth understanding: it never *forgets*. Because P and N are grow-only, a value that goes up by 100 and down by 100 stores both the 100 increments and the 100 decrements forever — the metadata grows without bound as operations accumulate, even though the value returns to zero. This "the metadata only grows" characteristic is a general CRDT challenge (also seen in the 2P-set and OR-set), and it motivates techniques like *garbage collection* and *delta-state CRDTs* that bound the metadata. For a counter that is mostly incremented, the PN-counter is fine; for one with heavy churn, the unbounded metadata is a real cost, and knowing this limitation is part of knowing when a PN-counter is the right tool.

### 1.9 Set CRDTs: G-set, 2P-set, and OR-set

Sets are the richest and most instructive family of CRDTs, because the "obvious" designs have subtle flaws that reveal the deep challenges of conflict resolution. The **G-set (grow-only set)** is the simplest: it supports only *add* (no remove), and the merge is set *union*. Union is commutative, associative, and idempotent, so the G-set is trivially a CRDT — concurrent adds never conflict (both elements end up in the union). But it cannot remove, which is often too limiting.

The **2P-set (two-phase set)** adds removal by maintaining *two* G-sets: an "added" set (A) and a "removed" set — a *tombstone* set (R). An element is *in* the set if it is in A but not in R. To add, put it in A; to remove, put it in R. The merge is the union of both underlying G-sets. This works and converges, but it has a severe semantic limitation: *once removed, an element can never be re-added*, because it stays in the tombstone set R forever, and "in A but not in R" will always be false for it. So "add x, remove x, add x" leaves x *absent* — usually not what you want. The 2P-set illustrates that making a set removable while staying conflict-free is genuinely hard.

The **OR-set (observed-remove set)** is the sophisticated solution that supports add, remove, and *re-add* correctly. Its trick is to tag each add with a *unique identifier* (a tag): adding x creates a new (x, unique-tag) pair, and removing x removes *only the specific tags that the remover has observed*. An element is in the set if it has *any* tag that has not been removed. This resolves the add/remove concurrency correctly: a concurrent add-and-remove of x results in x being *present* (the concurrent add created a new tag that the remove did not observe, so it survives) — the intuitive "add wins" semantics for concurrent add/remove. The OR-set is the CRDT that makes collaborative sets (shared tag lists, group memberships) work correctly, and its unique-tag mechanism is a beautiful example of the ingenuity CRDT design sometimes requires. Understanding the progression G-set → 2P-set → OR-set is understanding why conflict-free sets are hard and how the difficulty was overcome.

The progression G-set → 2P-set → OR-set is a small masterclass in CRDT design, and it repays study beyond sets specifically. Each step adds a capability by adding *structure*: the G-set (just elements) supports add; the 2P-set (elements plus tombstones) adds remove but at the cost of no re-add; the OR-set (elements plus per-add unique tags) adds correct remove *and* re-add. The pattern is that richer capability requires richer state — you cannot get remove-and-re-add from the simple structures, you must enrich the state (with tags) until the desired semantics become expressible as a monotonic, mergeable operation. This "enrich the state to gain capability while preserving mergeability" pattern is exactly how CRDT designers work: when a data type's naive representation cannot support an operation conflict-freely, they add structure (tags, tombstones, version metadata) until it can. The OR-set's tags are the archetypal example, and internalizing *why* they are needed — to distinguish a specific add from other adds so that remove can target only observed ones — is internalizing the general CRDT design move of enriching state to make hard operations mergeable.

### 1.10 The LWW-register and sequence CRDTs

A **register** is a CRDT holding a single value (not a counter or set), and the **LWW-register** resolves concurrent writes to it by — as the name says — last-write-wins, using a timestamp (ideally a logical or hybrid logical clock to mitigate skew). The LWW-register is a CRDT (its merge, "keep the higher-timestamp value," is commutative, associative, and idempotent given a total order on timestamps), but it carries LWW's data-loss danger: a concurrent write is discarded. It is the right choice when a single value must be stored and losing a concurrent write is acceptable (a user's status message, a configuration value), and the wrong choice when concurrent writes must be preserved (use a set or a more structured CRDT instead). A **multi-value register (MV-register)** is the alternative that *keeps all concurrent values* (like Dynamo's siblings) for the application to resolve, trading LWW's simplicity for no data loss.

**Sequence CRDTs** are the most complex family, designed for *ordered lists* where elements can be inserted and deleted at arbitrary positions — the data structure behind collaborative text editors. The challenge is that concurrent insertions at "the same position" must be ordered consistently on all replicas without a central coordinator. The solution is to give each element a *dense, unique, immutable identifier* that determines its position, chosen so that new identifiers can always be generated *between* any two existing ones (a dense order). Algorithms like *Logoot*, *Treedoc*, *LSEQ*, and *RGA* (Replicated Growable Array) implement this, and modern libraries like *Yjs* and *Automerge* use optimized sequence CRDTs to power real-time collaborative editing. Sequence CRDTs are where the theory meets its most demanding application, and while their full implementation is beyond this file's scope, understanding that they exist — and that they solve concurrent ordered insertion via dense unique identifiers — completes the picture of what CRDTs can do.

The register-and-sequence types round out the CRDT toolkit: counters for numeric aggregation (G-counter, PN-counter), sets for membership (G-set, 2P-set, OR-set), registers for single values (LWW-register, MV-register), and sequences for ordered lists. With these primitives — and the composition pattern of §1.8 — you can build the CRDT for almost any application data structure, which is why CRDTs are the foundation of collaborative and offline-first systems. Each type embodies the same core discipline (a lattice with a monotonic update and a join merge, or commutative operations), applied to a different data shape, and knowing the toolkit is knowing which primitive fits which application need.

Sequence CRDTs deserve a final note because they are both the hardest and the most impactful. The difficulty is that ordered insertion is inherently harder than the other operations: a counter increment or a set add is *position-independent*, but inserting into a list requires establishing *where* the new element goes relative to others, and doing so consistently across replicas without coordination is genuinely subtle. The solution — dense, unique, immutable position identifiers that can always be generated between any two existing ones — is a beautiful piece of design, but it introduces challenges (identifier size growth, tombstones for deletions) that make production sequence CRDTs (RGA, and the optimized versions in Yjs and Automerge) considerably more complex than the counter and set CRDTs. Yet the impact is enormous: sequence CRDTs are what power collaborative text editing, arguably the most visible and demanding CRDT application. So while this file develops the counter and set types in full, the sequence types are worth knowing *exist* and *how they work in principle* (dense unique identifiers for consistent concurrent insertion), because they are where CRDTs meet their most important real-world use, and understanding the principle prepares you to use the libraries (Yjs, Automerge) that implement them.

### 1.11 State-based versus operation-based, precisely

The two CRDT families deserve a precise comparison because the choice between them is a real engineering decision. A **state-based (CvRDT)** replica, when it wants to propagate, sends its *entire current state*; the receiver *merges* it via the join. The requirement is that the state forms a join-semilattice (merge is commutative, associative, idempotent). The advantage is *robustness*: because merge is idempotent and order-independent, the network can lose, duplicate, delay, and reorder messages freely — even sending the full state occasionally is enough to converge, so state-based CRDTs work over gossip protocols and tolerate almost any network misbehavior. The disadvantage is *message size*: sending the entire state is expensive for large CRDTs (mitigated by *delta-state CRDTs*, which send only the changed portion).

An **operation-based (CmRDT)** replica broadcasts each *operation* (e.g., "increment," "add x") rather than its state; receivers *apply* the operation. The requirement is that concurrent operations *commute* (applying them in either order yields the same result). The advantage is *small messages*: an operation is typically much smaller than the full state. The disadvantage is *delivery requirements*: operation-based CRDTs need the operations delivered *reliably and exactly once* (or with causal-order delivery for some designs), because a lost or duplicated operation would corrupt the state — unlike state-based merges, applying an operation is *not* idempotent by default. This makes operation-based CRDTs depend on a more capable messaging layer (reliable causal broadcast), which is a real infrastructure requirement.

In practice, the choice depends on the environment. State-based CRDTs suit unreliable networks and gossip-based dissemination, where their robustness to message misbehavior is worth the larger messages (and delta-state variants close much of the size gap). Operation-based CRDTs suit systems that already have reliable, ordered messaging (or can build it), where the small messages are worth the delivery requirements. Interestingly, the two families are *equivalent* in expressiveness — any CvRDT can be emulated by a CmRDT and vice versa — so the choice is about engineering trade-offs (message size versus delivery requirements), not about what can be expressed. Understanding both, and when each fits, is understanding the full CRDT design space.

A useful way to remember the essential difference is that state-based CRDTs put the *robustness in the merge* (an idempotent, order-independent merge that tolerates any delivery), while operation-based CRDTs put the *robustness in the delivery layer* (reliable, deduplicated, sometimes causal delivery of operations). Both need robustness against reordering and duplication; they just locate it differently — state-based in the algebra of the merge, operation-based in the guarantees of the messaging. This is why state-based CRDTs are "self-contained" (they work over any transport, even lossy gossip) while operation-based CRDTs "depend on infrastructure" (they need the messaging layer to be reliable). When you choose between them, you are really choosing *where to put the robustness*: in the data type (state-based, works anywhere) or in the network layer (operation-based, needs a good network). For most systems without an existing reliable-broadcast layer, putting the robustness in the data type (state-based) is the simpler and safer choice.

### 1.12 Where CRDTs fit and where they don't

CRDTs are powerful but not universal, and knowing their boundaries is as important as knowing their capabilities. They excel where the data has *mergeable* semantics — where concurrent updates should *combine* (both increments count, both adds appear) rather than one *winning*. Counters, sets, maps, and collaborative documents fit beautifully. They are the correct tool for high-availability, low-latency, offline-capable, and multi-region-active-active systems, precisely because they need no coordination to stay correct.

CRDTs do *not* fit where the data has *non-mergeable* semantics — where concurrent updates genuinely conflict in a way no automatic merge can resolve correctly. The classic example is a constraint like "this seat can be booked by only one person" or "this username must be unique": concurrent bookings or claims *cannot* both succeed, and no merge function can correctly resolve them — you need *coordination* (consensus) to serialize and reject one. Similarly, an invariant spanning multiple keys ("total inventory across warehouses must not go negative") cannot be maintained by independent per-key CRDTs. For these, CRDTs are the wrong tool, and consensus (Phase 4) is required.

The mature design stance is therefore *hybrid*: use CRDTs for the (usually large) fraction of data with mergeable semantics, and reserve coordination (consensus) for the (usually small) fraction with hard constraints. This mirrors the per-operation consistency philosophy of the whole phase: most data merges cleanly (CRDT, no coordination), a little needs a single agreed order (consensus). Knowing which data falls into which category — mergeable versus constraint-bound — is the key judgment, and getting it right lets you have CRDT availability for most operations and consensus correctness for the few that need it. CRDTs are the escape hatch for the mergeable majority; consensus is the fallback for the constrained minority.

A refinement worth internalizing is that the mergeable-versus-constrained boundary is about *invariants*, not about data types per se. The same *kind* of data can be mergeable in one context and constraint-bound in another: a set of items is mergeable if any items may coexist (a cart), but constraint-bound if the set must satisfy an invariant (a set of exactly-one-elected-leader). So the question is not "is this a set/counter/register?" but "does concurrent modification of this data risk violating an invariant that requires rejecting one update?". Counters that must stay non-negative, sets that must have a unique element, values that must satisfy a cross-key constraint — these have invariants that concurrent CRDT merges could violate, and they need coordination *for the invariant* even if the underlying data shape is a standard CRDT type. This invariant-centered framing is more precise than a data-type-centered one, and it is what lets you correctly identify the (sometimes surprising) cases where seemingly-mergeable data actually needs coordination because of a lurking invariant.

### 1.13 Historical context

CRDTs were formalized by Marc Shapiro, Nuno Preguiça, Carlos Baquero, and Marek Zawirski in a series of papers around 2011, most notably "Conflict-free Replicated Data Types" (2011), which unified and named the concept and proved the convergence theorems. But the underlying ideas were in the air earlier: Amazon's Dynamo (2007) used version vectors to detect concurrent writes and surfaced siblings for application resolution, and the notion of commutative operations for replication appeared in earlier collaborative-editing research (Operational Transformation, dating to the late 1980s and 1990s, solved the same concurrent-editing problem by a different, more fragile mechanism).

The formalization was a significant intellectual achievement because it turned ad hoc conflict-resolution hacks into a *principled theory* with *provable guarantees*. Before CRDTs, systems handled concurrent updates with application-specific merge logic that was error-prone and hard to verify; after CRDTs, there was a menu of well-understood types with mathematically proven convergence, and a design methodology (build a lattice with a join merge) for creating new ones. This is why CRDTs matter so much: they moved conflict resolution from craft to science, giving practitioners a reliable, verifiable foundation for the eventual-consistency systems that Dynamo had made popular but left with the "resolve conflicts yourself" burden.

The modern era has seen CRDTs move from theory into ubiquitous practice. Riak added CRDT data types as first-class citizens. Redis added CRDT-based active-active geo-replication (Redis Enterprise). Collaborative-editing libraries (Yjs, Automerge) brought CRDTs to the browser, powering local-first applications. Databases like Azure Cosmos DB, and countless bespoke systems, use CRDTs for multi-region merge. The trajectory — from Dynamo's version vectors, through Shapiro et al.'s formalization, to today's ubiquitous collaborative and offline-first applications — is the story of the field learning to make eventual consistency *correct*, and CRDTs are the tool that accomplished it. They are the fitting capstone to this phase: the mechanism that turns the weakest consistency model into a well-defined, convergent, trustworthy guarantee.

---

## 2. Why does it matter?

If §1 explained what CRDTs are, this section explains why they are the capstone of the consistency-and-replication phase and increasingly central to modern application architecture. CRDTs are what make eventual consistency *correct*, and they enable a class of systems — collaborative, offline-first, multi-region-active-active — that would otherwise be impossible or require painful, error-prone custom merge logic.

### 2.1 They make eventual consistency correct

The deepest reason CRDTs matter is that they transform eventual consistency from "the replicas will converge to *some* value" into "the replicas will converge to a *well-defined, deterministic* value that preserves everyone's updates." Plain eventual consistency (or LWW) might converge to an arbitrary or lossy value; CRDTs converge to a *specified* value computed by an order-independent merge, with mathematical guarantees. This is **strong eventual consistency (SEC)**, and it is the difference between eventual consistency as a liability (unpredictable, lossy) and eventual consistency as an asset (predictable, correct, available).

Recall from file 01 that eventual consistency is a *liveness* property (replicas converge *eventually*) with no guarantee about *what* value they converge to. CRDTs add the missing *safety* content: not only do replicas converge, but they converge to a *specific, deterministic* value that a well-defined merge computes and that preserves the updates it should. This upgrade from "converges to something" to "converges to the right thing, deterministically" is precisely what makes SEC usable where plain eventual consistency is not. It is the reason CRDTs are described as "eventual consistency done right" — they take the cheapest, most available consistency model and, by structuring the data, make it *correct* and *predictable* without sacrificing the availability and latency that made it attractive. This transformation of the weakest model into a trustworthy one is the culminating contribution of the whole consistency-and-replication phase.

This correctness-without-coordination is CRDTs' unique value proposition. Every other way to get correctness under concurrent writes requires *coordination* — a leader, a consensus round, a lock — which costs latency and availability. CRDTs get correctness *for free* (no coordination) by structuring the data so that concurrent updates cannot conflict destructively. This is why they are the "escape hatch" for AP systems: they let you keep availability and low latency (the whole point of AP) while gaining the correctness that AP systems otherwise lack. No other technique achieves correct, coordination-free convergence, which is why CRDTs are indispensable wherever both availability and correctness matter.

### 2.2 They enable collaborative editing

Real-time collaborative editors — Google Docs, Figma, Notion — are perhaps the most visible application of CRDTs (and their cousin, Operational Transformation). These systems require dozens of users to edit the same document simultaneously, from different locations, with instant local responsiveness (no waiting for a server round trip per keystroke) *and* guaranteed eventual agreement on the final document. This is exactly what CRDTs provide: each user's edit is applied locally immediately (availability), and the sequence CRDT guarantees all replicas converge to the identical document (correctness), regardless of network delays or the order edits arrive.

Without CRDTs (or OT), collaborative editing would be impossible to do correctly. The naive approaches — locking the document, or last-write-wins on the whole document — either destroy the collaborative experience (locking serializes users) or lose edits (LWW discards concurrent changes). CRDTs are what make the magic of watching a collaborator's cursor move and their text appear, instantly and consistently, actually work. As collaborative and local-first applications proliferate, CRDT literacy becomes increasingly essential for building the responsive, correct multi-user experiences users now expect.

It is worth noting that collaborative editing was historically solved first by *Operational Transformation (OT)*, not CRDTs — Google Docs famously uses OT. OT achieves the same goal (concurrent editing with convergence) by *transforming* operations against each other so they can be applied in different orders, but it is notoriously difficult to implement correctly (the transformation functions must satisfy tricky properties, and bugs cause subtle divergence). Sequence CRDTs achieve the same goal by a different, arguably cleaner mechanism (dense unique identifiers), and they have the advantage of not requiring a central server to order operations (OT typically relies on a server), making them better suited to peer-to-peer and offline-first scenarios. The choice between OT and CRDTs for collaborative editing is a real engineering decision with a rich history, and while both work, the trend in newer systems (Figma, and the Yjs/Automerge ecosystem) is toward CRDTs for their decentralization and their freedom from OT's implementation subtleties. Understanding that collaborative editing has *two* solutions — OT (transform operations) and CRDTs (dense identifiers) — and why CRDTs are increasingly favored, rounds out the picture of this important application.

### 2.3 They enable offline-first applications

Offline-first applications — note-taking apps, mobile clients, field-data-collection tools — must let users work *fully offline*, accumulating changes locally, and then *merge* those changes correctly when connectivity returns, possibly after hours or days of divergence and against changes from other devices. This is the extreme case of concurrent updates: replicas (devices) diverge for long periods and must reconcile large batches of changes. CRDTs are ideal here because their convergence guarantee holds *regardless of how long replicas were divergent* — a device offline for a week merges just as correctly as one offline for a second.

The alternative to CRDTs for offline-first is manual conflict resolution, which is a notoriously poor user experience (prompting users to resolve merge conflicts) and error-prone for developers. CRDTs make offline-first *automatic and correct*: the user works offline, reconnects, and their changes merge with everyone else's without prompts or lost data. This is why the "local-first software" movement is built on CRDTs — they are the technology that makes truly offline-capable, collaborative, correct applications feasible. As applications increasingly need to work on flaky mobile networks and support offline use, CRDTs move from niche to essential.

### 2.4 They enable multi-region active-active databases

Geo-distributed databases that accept writes in *multiple regions simultaneously* (active-active) face the multi-leader conflict problem of file 02: concurrent writes in different regions must be merged. CRDTs are the principled solution, letting each region accept writes locally (low latency) and merge concurrent cross-region writes automatically and correctly (no data loss, guaranteed convergence). Redis Enterprise's active-active geo-replication, Azure Cosmos DB's multi-region writes, and Riak's multi-datacenter replication all use CRDTs for exactly this.

The value is that active-active multi-region is otherwise extremely hard: without CRDTs, you either serialize all writes through one region (defeating the purpose of active-active) or use LWW (losing concurrent cross-region updates). CRDTs let each region be a full write leader with local latency, and the cross-region merge just works. For global applications needing low write latency everywhere *and* correctness, CRDT-based active-active is the enabling technology, and understanding CRDTs is prerequisite to designing or operating such systems.

### 2.5 They eliminate a class of error-prone custom code

Before CRDTs (and still, in systems that do not use them), handling concurrent updates meant writing *custom merge logic* per data type — bespoke, application-specific code to reconcile conflicting versions. This code is notoriously error-prone: it is hard to get the order-independence right, easy to introduce subtle divergence bugs, and difficult to test (the failure cases require specific concurrent-update sequences). CRDTs replace this custom code with *proven* primitives: use a G-counter, and you *know* it converges correctly; use an OR-set, and you *know* add/remove concurrency is handled right.

This shift from custom, unverified merge logic to proven, reusable primitives is a major reliability improvement. It is the same kind of shift that libraries of correct data structures brought to single-machine programming — you do not reimplement a hash table, you use a proven one. CRDTs are the proven data structures for the *distributed* setting, and using them means you inherit their convergence guarantees rather than trying (and often failing) to reinvent them. For any team handling concurrent updates, reaching for a CRDT instead of writing custom merge logic is a large reduction in bug surface and verification burden.

The verification-burden reduction is especially significant because merge-logic bugs are among the *hardest* to catch. A custom merge that is not truly order-independent fails only under specific concurrent-update-and-delivery sequences, which are exactly the cases that ordinary testing misses (tests usually apply operations in order, once). So a subtly-wrong custom merge passes all the tests and diverges in production under conditions no test reproduced — the worst kind of bug. Proven CRDTs eliminate this entire failure class: their convergence is established by the algebra (verified once, for the type), so every use inherits it without per-use verification. This is the deepest form of the reliability improvement: not just fewer bugs, but the elimination of a whole category of hard-to-catch, production-only divergence bugs, replaced by the mathematical certainty that a correct CRDT converges. For distributed data, where such divergence bugs are catastrophic and hard to diagnose, this certainty is worth a great deal, and it is the strongest argument for preferring proven CRDTs over custom merge logic wherever a CRDT fits.

### 2.6 They complete the leaderless stack

CRDTs are the final piece of the leaderless-replication puzzle that files 02 and 03 assembled. File 02 showed leaderless replication accepts concurrent writes; file 03 showed quorums give strong reads but do *not* order concurrent writes, leaving divergent siblings; and this file shows CRDTs *resolve* those siblings automatically and correctly. Together — leaderless replication for availability, quorums for tunable read consistency, CRDTs for conflict resolution — they form the complete stack that delivers strong eventual consistency: available, low-latency, and correct.

This completion matters because it turns leaderless replication from "available but you must resolve conflicts yourself" into "available and conflicts resolve automatically." Riak's combination of tunable quorums and built-in CRDT data types is the reference implementation of this complete stack, and it is why Riak can offer both high availability and correct convergence without burdening the application. Understanding CRDTs is thus what lets you complete the leaderless design — without them, you have availability without correct conflict resolution, which is the burden Dynamo left to applications and which CRDTs finally lift.

### 2.7 They embody a transferable design methodology

Beyond the specific types, CRDTs teach a *methodology* — "design a lattice with a monotonic update and a join merge" — that transfers to any convergence problem. Once you internalize that convergence follows from commutativity, associativity, and idempotence (or from commuting operations), you can *design new CRDTs* for application-specific data structures, not just use the standard ones. This design skill is valuable because real applications have data shapes beyond counters and sets, and knowing how to construct a convergent merge for them — by building a lattice, or by composing existing CRDTs — is a genuinely powerful capability.

The methodology also sharpens your reasoning about convergence in general. Even outside CRDTs, the question "is this merge order-independent?" (commutative, associative, idempotent) is the right question to ask about any reconciliation logic, and CRDTs give you the vocabulary and the tests to answer it rigorously. This transferable rigor — knowing exactly what convergence requires and how to verify it — is a lasting benefit of studying CRDTs, applicable whenever you must reconcile divergent state, which is a pervasive need in distributed systems.

### 2.8 They represent the frontier of coordination-free computing

Finally, CRDTs matter because they are at the frontier of a deep idea: *how much can we compute correctly without coordination?* Coordination (consensus, locks) is expensive and limits availability, so the field has long sought to minimize it. CRDTs are a major result in this quest — they identify a large class of computations (mergeable data types) that need *zero* coordination while remaining correct. The CALM theorem (Consistency As Logical Monotonicity) and related research formalize this: monotonic computations (which CRDTs embody) can be coordination-free, while non-monotonic ones require coordination.

Understanding CRDTs thus connects you to one of the most important ongoing themes in distributed systems: the search for the boundary between what needs coordination and what does not. This boundary determines the achievable performance and availability of distributed systems, and CRDTs are the practical embodiment of "as much as possible on the coordination-free side." As systems push for ever-lower latency and ever-higher availability, the pressure to move computations to the coordination-free side grows, and CRDTs — the toolkit for coordination-free mergeable data — become ever more central. They are not just a useful technique but a window into the fundamental limits and possibilities of distributed computation.

### 2.9 They are becoming infrastructure, not a specialty

Finally, CRDTs matter increasingly because they are moving from a specialized technique that experts hand-implemented to *infrastructure* that developers use transparently. Redis Enterprise offers CRDT-backed active-active for its ordinary data types; Riak offers CRDT data types as first-class citizens; Yjs and Automerge let application developers add collaborative features without understanding the underlying CRDT theory. This trajectory — from expert craft to transparent infrastructure — mirrors how other hard distributed-systems techniques (consensus via managed services, replication via databases) became accessible, and it means CRDT literacy is increasingly valuable not just for building CRDTs but for *using* the growing number of CRDT-backed systems correctly.

The practical implication is that even developers who never implement a CRDT will increasingly *depend* on them, and understanding their guarantees and limits is what lets you use CRDT-backed infrastructure correctly. Knowing that a CRDT-backed store gives strong eventual consistency (not linearizability), that it handles mergeable data (not constraints), and that its metadata can grow, is exactly the knowledge needed to configure and rely on these systems without the surprises that catch developers who treat them as black boxes. As CRDTs become infrastructure, the ability to reason about what that infrastructure guarantees — the core content of this file — becomes a broadly applicable skill, not a niche one. This is why CRDTs are worth studying even if you never write a merge function: you will use systems built on them, and understanding them is what lets you use those systems well.

---

## 3. What happens without it?

The value of CRDTs is clearest in the failures that befall systems handling concurrent updates without them — usually silent data loss, divergence, or the burden of error-prone custom merge code. This section catalogs those failures.

### 3.1 Silent data loss from last-write-wins

The most common failure without CRDTs is silent data loss from LWW. A system that stores mergeable data (a shopping cart, a set of tags, a collaborative field) as a single LWW value *discards* one of every pair of concurrent writes, with no error and no trace. A user adds an item to their cart on their phone while another device concurrently adds a different item; LWW keeps one and silently drops the other, and the user's cart is missing an item they added. Because the loss is silent, it goes undetected, eroding data integrity invisibly over time.

The insidiousness is that LWW *works* for causally-ordered writes (the common case) and only loses data for *concurrent* writes (the rarer case), so the loss is intermittent and hard to reproduce — it requires the specific timing of concurrent updates. A team using LWW without understanding its data-loss danger attributes the missing cart items to a mysterious bug, never realizing that LWW is *designed* to discard concurrent writes. The fix — use a CRDT (a set for the cart) that *merges* concurrent adds instead of discarding one — is invisible to a team that does not know CRDTs exist. This is the canonical failure that CRDTs prevent.

The connection to the whole-file theme is direct: this failure is *convergence without correct semantics* (§ throughout). LWW *converges* — all replicas agree on the surviving value — so the system looks healthy (no divergence, no error). But it converges by *discarding* data, which is the wrong semantics for a cart. A team monitoring for divergence would see none; a team monitoring for errors would see none; only the users, missing their cart items, experience the failure, and even they cannot easily prove data was lost (it just isn't there). This is why the LWW-on-mergeable-data failure is the canonical CRDT-motivating example: it is silent, convergent-looking, and semantically wrong, and it is fixed by choosing a CRDT whose convergence semantics (merge, don't discard) match the data. The lesson generalizes to the file's core message: convergence is necessary but not sufficient — you also need the *right* convergence semantics, which is exactly what choosing the appropriate CRDT (rather than LWW) provides.

### 3.2 Arbitrary loss from clock skew

Beyond LWW's fundamental data loss, using *wall-clock timestamps* for LWW adds *arbitrary* loss from clock skew: the write with the higher timestamp — kept by LWW — may not be the one that actually happened later, because a skewed clock stamped the truly-later write with an earlier time. So LWW-with-wall-clocks does not even reliably keep the "last" write; it keeps whichever write a possibly-skewed clock happened to stamp higher. A team using this discards writes essentially at random relative to real-time order.

This failure compounds the data-loss problem: not only does LWW discard a concurrent write, but with skewed clocks it may discard the *wrong* one, keeping an older value over a newer one. Debugging this is nearly impossible without understanding that the timestamps are unreliable — the team sees writes that "shouldn't" have won, with no apparent pattern. The fix requires either logical/hybrid clocks (mitigating skew) or, better, a CRDT that does not rely on timestamps to choose a winner (merging instead of choosing). A team that trusts wall clocks for ordering, unaware of skew, ships a system that loses writes unpredictably.

### 3.3 Permanent divergence from ad hoc merge logic

A team that writes *custom* merge logic to reconcile concurrent writes, without the discipline of the CRDT properties (commutativity, associativity, idempotence), typically introduces subtle bugs that cause *permanent divergence*: replicas that merge in different orders, or merge duplicated messages, end up in different states that never reconcile. The merge logic "seems right" but is not order-independent, so under the reordering and duplication a real network produces, it diverges. Without knowing that convergence *requires* the three properties, the team cannot even diagnose why their replicas disagree.

This is a deep and common failure because getting order-independent merge right *by intuition* is genuinely hard — the human mind does not naturally reason about all the orderings and duplications a network produces. The CRDT properties are precisely the checklist that ensures order-independence, and a merge that satisfies them provably converges. A team without this checklist writes merge logic that works in testing (where messages arrive in order, exactly once) and diverges in production (where they do not), a failure mode that is agonizing to debug and that the CRDT discipline would have prevented by construction.

The debugging agony deserves emphasis because it is what makes this failure so costly. When replicas silently diverge from a subtly-wrong merge, the symptom (different replicas return different values) appears far from the cause (a merge that isn't idempotent, triggered by a duplicated message hours earlier), and reproducing it requires recreating the exact network conditions (specific reordering or duplication) that triggered it. Teams can spend weeks chasing such divergence, adding logging, staring at merge code that "looks right," never realizing the issue is a missing algebraic property that only manifests under specific delivery. The CRDT discipline short-circuits all of this: verify the three properties up front (a quick property test, §5.7), and divergence is *impossible by construction*, so it never needs debugging. The contrast — weeks of production divergence debugging versus a few minutes of up-front property verification — is the strongest practical argument for the CRDT discipline: it moves the effort from expensive, uncertain production debugging to cheap, certain design-time verification.

### 3.4 Impossible collaborative editing

A team building a collaborative editor without CRDTs (or OT) faces an impossible task: the naive approaches all fail. Locking the document serializes users, destroying the collaborative experience. LWW on the whole document loses concurrent edits. Custom merge of text is exactly the hard problem CRDTs (and OT) exist to solve, and reinventing it is a massive, error-prone undertaking. Without the CRDT (or OT) foundation, correct real-time collaborative editing is effectively unbuildable.

This is not hyperbole — the difficulty of concurrent ordered insertion (two users typing at "the same position") is genuinely hard, and it took decades of research (OT in the 1990s, sequence CRDTs in the 2010s) to solve correctly. A team attempting it from scratch, unaware of this research, will produce a system that loses edits, shows different documents to different users, or requires manual conflict resolution — all of which defeat the purpose. Knowing that sequence CRDTs (or OT) solve this, and using a proven library (Yjs, Automerge), is what makes collaborative editing feasible rather than a research project.

### 3.5 Painful offline-first user experience

A team building an offline-first application without CRDTs must handle the merge of long-divergent replicas manually, which produces a painful user experience: prompting users to resolve conflicts ("your version or theirs?"), or silently losing changes, or requiring complex custom reconciliation. Users hate merge-conflict prompts, and silent loss erodes trust. The offline-first promise — work offline, sync seamlessly — is broken by manual conflict handling.

CRDTs make offline-first *seamless*: the user works offline, reconnects, and their changes merge automatically with no prompts and no loss. Without CRDTs, the team either delivers a poor experience (conflict prompts) or a buggy one (silent loss or divergence). As offline-first becomes a standard expectation (mobile apps, unreliable networks), the inability to merge divergent replicas correctly and seamlessly becomes a competitive disadvantage. CRDTs are what let offline-first deliver on its promise, and their absence relegates a team to the poor experiences that make users abandon offline-capable apps.

The offline-first case is where CRDTs' convergence-regardless-of-divergence-duration guarantee shines most brightly, and it is worth appreciating why alternatives fail here specifically. A device offline for a week accumulates a large batch of changes that must merge against equally large batches from other devices — a *massive* divergence. LWW would discard huge swaths of concurrent edits; manual resolution would overwhelm the user with conflicts; custom merge logic would almost certainly have a bug that manifests on some interleaving in such a large batch. CRDTs handle it effortlessly: their merge is correct regardless of how long or how far replicas diverged, so a week's offline changes merge exactly as correctly as a second's. This *scale-of-divergence independence* is a property no alternative offers, and it is precisely what offline-first (with its potentially very long offline periods) demands. It is why the local-first software movement is built on CRDTs and not on OT or custom merge: only CRDTs guarantee correct convergence after arbitrary divergence, which is the defining requirement of software where the device is a full, potentially-long-offline replica.

### 3.6 Coordination overhead where it wasn't needed

The mirror-image failure is *over-coordinating*: a team that does not know CRDTs exist may reach for coordination (consensus, locks) to handle *all* concurrent updates, including the mergeable ones that CRDTs would resolve for free. This makes the system slow (coordination latency) and less available (coordination fails under partition), paying a heavy price for correctness that CRDTs would have provided coordination-free. A shopping cart wrapped in a distributed lock, when a CRDT set would have merged concurrent adds cheaply, is a classic over-coordination mistake.

This failure is the CRDT-specific version of the over-strong-consistency mistake from file 01. The team, wanting correctness, coordinates everything, not realizing that *mergeable* data (most data) needs no coordination at all — a CRDT converges it for free. The fix — use CRDTs for the mergeable majority, reserve coordination for the constraint-bound minority — requires knowing CRDTs exist and which data is mergeable. Without that knowledge, the team over-coordinates, sacrificing the availability and latency that made distributed replication attractive in the first place.

The cost of over-coordination is often invisible because the system *works* — it is correct, just needlessly slow and fragile. A shopping cart behind a distributed lock functions correctly (no lost items) but pays lock-acquisition latency on every add and becomes unavailable if the lock service is partitioned — costs the team may not attribute to the over-coordination, blaming general "distributed systems are slow" instead. The CALM-theorem framing (§2.8) is the deep diagnosis: the cart is *monotonic* (adds only accumulate), so it *can* be coordination-free (a CRDT), and coordinating it is paying for coordination the computation's monotonicity makes unnecessary. Recognizing that a large fraction of application data is monotonic/mergeable — and therefore should be coordination-free — is what lets a team reclaim the availability and latency that over-coordination silently squanders. The fix is not just "use CRDTs" but the underlying realization that coordination is *avoidable* for mergeable data, and that avoiding it where possible is the path to systems that are both correct and fast.

### 3.7 Unbounded metadata from naive CRDT-like structures

A team that *does* attempt CRDT-like structures without understanding their metadata characteristics may build tombstone-accumulating designs (like a naive 2P-set or PN-counter) that grow their metadata without bound, eventually consuming excessive storage. Because grow-only structures never forget, a heavily-churned CRDT (many adds and removes, or increments and decrements) accumulates metadata proportional to the *total operations*, not the current value. Without knowing about garbage collection and delta-state techniques, the team's storage grows until it becomes a problem.

This is a subtle, expert-level failure that shows CRDTs are not free of costs. The unbounded-metadata characteristic is inherent to the grow-only foundation, and managing it (via garbage collection of tombstones, delta-state CRDTs that send only changes, or bounded designs) requires understanding the trade-offs. A team that uses CRDTs naively, unaware of the metadata cost, may find their "correct" CRDT consuming unexpected storage. Knowing this limitation — and the techniques to manage it — is part of using CRDTs well, and its absence leads to storage surprises.

### 3.8 Misapplying CRDTs to non-mergeable data

Finally, a team that over-enthusiastically applies CRDTs to *non-mergeable* data (unique constraints, single-winner bookings) gets *wrong* results, because no merge can correctly resolve genuinely conflicting updates. Using a CRDT set for seat bookings, when only one person can book a seat, results in *both* bookings succeeding (the set merges both adds) — a double-booking, exactly the constraint violation the data required to prevent. CRDTs converge, but to a state that violates the application's invariant, because the invariant needed *coordination* (reject one booking), which CRDTs cannot provide.

This failure is the flip side of §3.6: not over-coordinating, but *under*-coordinating, by using a coordination-free CRDT where coordination was actually required. It stems from not understanding CRDTs' boundary — they resolve *mergeable* conflicts, not *genuine* constraint conflicts. The fix requires recognizing that some data needs coordination (consensus) and cannot be handled by CRDTs, no matter how convenient CRDTs are elsewhere. A team that reaches for CRDTs reflexively, ignoring the mergeable-versus-constrained distinction, ships constraint violations (double-bookings, duplicate usernames) that look like convergence but are correctness failures.

### 3.9 Metadata bloat degrading a long-lived CRDT

A final failure specific to CRDTs used *without ongoing operational care* is metadata bloat over a system's lifetime. Because many CRDTs accumulate metadata (OR-set tags, tombstones, PN-counter history) proportional to total operations, a long-lived, high-churn CRDT can grow its metadata until it dominates storage and slows every operation — a CRDT that was correct at launch becomes a performance problem years later. Without understanding that CRDT metadata needs *garbage collection* (safely removing tags/tombstones once all replicas have seen the relevant removals) and that *delta-state* techniques bound message size, a team ships a CRDT that works fine initially and degrades slowly and silently as metadata accumulates.

This failure is particularly treacherous because it is invisible at launch and in short-term testing — the metadata is small when the CRDT is young — and only manifests after months or years of accumulated operations. The team, having verified correctness (convergence) at launch, does not anticipate the *operational* problem of unbounded growth, because convergence and metadata-bloat are separate concerns: the CRDT remains correct (it converges) while becoming impractical (it is huge and slow). The fix — implement garbage collection and delta-state, and monitor metadata size — requires understanding that a correct CRDT is not automatically a *sustainable* one, and that CRDTs demand the same ongoing operational attention (bounding growth, monitoring health) as any distributed-systems component. A team that treats CRDTs as "correct by construction, therefore maintenance-free" ships a system that is correct but eventually unusable, a subtle but real long-term failure that operational awareness would prevent.

---

## 4. Side-by-side comparison

The tables below compress the conflict-resolution and CRDT trade-offs into scannable form. Read them as decision aids: given a requirement (preserve concurrent updates; support remove-and-re-add; small messages; work offline), the tables point to the right approach and the surrounding prose explains how to decide.

### 4.1 Conflict-resolution approaches

| Approach | Behavior on concurrent writes | Data loss? | Complexity | When to use |
|---|---|---|---|---|
| Last-write-wins (LWW) | Keep higher timestamp, discard other | Yes (silent) | Low | Data where losing a concurrent write is fine |
| Version vectors + siblings | Detect concurrency, surface both | No (app resolves) | Medium | When app can resolve, no data loss allowed |
| CRDT (state-based) | Merge via lattice join | No (merges) | Medium | Mergeable data, unreliable network |
| CRDT (op-based) | Apply commuting operations | No (merges) | Medium | Mergeable data, reliable messaging |
| Coordination (consensus) | Serialize, reject one | No (but rejects) | High | Non-mergeable constraints (uniqueness) |

The decisive column is "data loss?", and it cleanly separates the approaches. LWW is the only one that *loses data* (silently discards a concurrent write), which is why it is acceptable only when that loss is genuinely harmless. Version vectors avoid loss by *surfacing* both versions (the app resolves), and CRDTs avoid loss by *merging* them automatically — the best of both, no loss and no app burden, where the data is mergeable. Coordination avoids loss by *rejecting* one write (correct for constraints, but rejects rather than merges). The choice flows from the data's semantics: mergeable data wants a CRDT (no loss, no coordination), constraint-bound data wants coordination, and only genuinely-loss-tolerant data should use LWW.

The "complexity" column tempers the choice with implementation cost. LWW is simplest but lossy; CRDTs and version vectors are moderately complex (metadata, merge logic) but lossless; coordination is most complex (consensus) but handles constraints. The engineering sweet spot for the common case of mergeable data is a CRDT: moderate complexity, no data loss, no coordination. Reaching for LWW's simplicity where data loss matters, or coordination's power where a CRDT would suffice, are the two ways to get this choice wrong — the former loses data, the latter over-pays in latency and availability.

Note that "use a proven CRDT library" largely eliminates the complexity concern for the common types. The moderate complexity of CRDTs is real if you implement them yourself, but for the standard types (counters, sets, maps, sequences), mature libraries (Riak data types, Yjs, Automerge, Redis CRDTs) provide correct, tested implementations, so using a CRDT is often no harder than using LWW while being lossless. This shifts the practical calculus strongly toward CRDTs for mergeable data: the complexity that once argued for LWW's simplicity is now absorbed by libraries, leaving CRDTs as the low-effort, no-loss choice. The remaining case for hand-implementing a CRDT is application-specific data structures no library provides, where the design recipe (§5.8) and property testing (§5.7) apply — but for the common shapes, the choice is "use a library CRDT (lossless) or hand-roll LWW (lossy)," and the former is usually both easier and better.

### 4.2 State-based versus operation-based CRDTs

| Property | State-based (CvRDT) | Operation-based (CmRDT) |
|---|---|---|
| What is sent | Entire state | Individual operations |
| Merge/apply requirement | Commutative, associative, idempotent (semilattice) | Operations commute |
| Message size | Large (mitigated by delta-state) | Small |
| Delivery requirements | Tolerant (loss, dup, reorder OK) | Reliable, exactly-once-ish (or causal) |
| Robustness | High (idempotent merge) | Lower (needs good messaging) |
| Best for | Unreliable networks, gossip | Reliable messaging, low bandwidth |

The core trade-off is *message size versus delivery requirements*. State-based CRDTs send large messages (the full state) but tolerate any network misbehavior — loss, duplication, reordering — because the merge is idempotent and order-independent, so re-sending the whole state occasionally is enough to converge. Operation-based CRDTs send small messages (single operations) but require reliable, exactly-once (or causal-order) delivery, because applying an operation is not idempotent by default — a lost or duplicated operation corrupts the state. So the choice hinges on your network and messaging infrastructure: unreliable network favors state-based robustness; reliable messaging favors operation-based efficiency.

A key practical point is that the two families are *equivalent in expressiveness* — anything expressible as a CvRDT can be expressed as a CmRDT and vice versa — so the choice is purely an engineering trade-off, not a capability question. Delta-state CRDTs largely close the message-size gap for state-based (sending only the changed portion rather than the full state), making state-based CRDTs practical even for large states while retaining their robustness. This is why state-based (especially delta-state) CRDTs are often preferred in practice: they get most of operation-based's efficiency while keeping the delivery-tolerance that makes them robust over gossip and unreliable networks. Understanding this trade-off — and that delta-state narrows the gap — guides the practical choice.

For most practitioners, the operative advice is: prefer state-based (delta-state) CRDTs unless you have a specific reason not to, because their delivery-tolerance is a major robustness advantage and delta-state closes most of the size gap. The scenarios that favor operation-based are those where you *already have* reliable, ordered messaging (so the delivery requirement is free) and where message size is critical (very large states where even deltas are expensive, or very high operation rates where per-operation messages are cheaper than periodic state deltas). Absent those, state-based's "works over any network, tolerates loss/duplication/reorder" robustness usually outweighs operation-based's smaller messages, especially since a mistake in the delivery layer (a lost or duplicated operation) corrupts an operation-based CRDT but is harmless to a state-based one. The default choice, then, leans state-based for its forgiveness, with operation-based reserved for the specific efficiency-critical cases where reliable delivery is already available.

### 4.3 The standard CRDT types

| Type | Supports | Merge | Limitation |
|---|---|---|---|
| G-counter | Increment only | Element-wise max of per-replica counts | No decrement |
| PN-counter | Increment, decrement | Two G-counters (P, N) | Unbounded metadata |
| G-set | Add only | Union | No remove |
| 2P-set | Add, remove | Union of add-set and tombstone-set | No re-add after remove |
| OR-set | Add, remove, re-add | Union of tagged elements | Metadata (tags) grows |
| LWW-register | Set single value | Higher-timestamp wins | Data loss (LWW) |
| MV-register | Set single value | Keep all concurrent values | App must resolve siblings |
| Sequence (RGA/Logoot) | Ordered insert/delete | Dense unique identifiers | Complex, metadata |

This table is the CRDT menu, organized by data shape (counter, set, register, sequence) and capability. The pattern within each family is instructive: the simplest type (G-counter, G-set) supports only monotone growth and is trivially conflict-free; adding the "reverse" operation (decrement, remove) requires cleverness (PN-counter's two counters, 2P-set's tombstones, OR-set's tags) and introduces limitations (unbounded metadata, no re-add, growing tags). The progression within each family — grow-only, then the harder full-featured version — reflects the fundamental difficulty that *monotone* operations are easy to make conflict-free (they only move up the lattice) while *non-monotone* ones (decrement, remove) require encoding them as monotone operations on richer state.

The "limitation" column is the practical guide to choosing among types. If you never decrement, use the simpler G-counter (no unbounded metadata). If you never remove, use the G-set. If you remove but never re-add, the 2P-set suffices; if you need re-add, pay for the OR-set. If a single value with acceptable concurrent-write loss, LWW-register; if no loss allowed, MV-register (and resolve siblings) or a richer CRDT. Matching the type to the *minimal* capability your data needs avoids paying for capabilities (and their metadata costs) you do not use — the same weakest-adequate discipline that runs through the whole phase, applied to CRDT type selection.

The table also encodes a recurring structural lesson: within each data-shape family, the metadata cost *rises with capability*. The grow-only types (G-counter, G-set) have the least metadata (just the accumulated state) and the fewest capabilities (no reverse operation). Adding the reverse operation (decrement, remove) always costs additional metadata — the PN-counter's second counter, the 2P-set's tombstones, the OR-set's tags — because the reverse must be encoded as monotonic growth of extra state (§5.4's pattern). So there is an inherent trade: more capability means more metadata. This is why choosing the *minimal* type matters — not just simplicity, but bounded metadata. A team that reflexively uses the most capable type (OR-set for everything) pays maximal metadata cost even for data that only ever grows (which a G-set handles with far less overhead). Selecting the least-capable type that meets your needs is thus both a simplicity and an efficiency decision, and the "limitation" column, read as "capabilities you get and metadata you pay," is the guide to making it.

### 4.4 CRDTs versus consensus

| Property | CRDTs | Consensus (Raft/Paxos) |
|---|---|---|
| Coordination needed | None | Yes (multi-round) |
| Availability under partition | Full (AP) | Reduced (CP) |
| Latency | Low (local, async merge) | Higher (coordination) |
| Handles mergeable data | Yes (merges) | Yes (but overkill) |
| Handles non-mergeable constraints | No | Yes (serialize, reject) |
| Convergence | Guaranteed by merge algebra | Guaranteed by agreed order |
| Best for | Mergeable data, high availability | Uniqueness, constraints, single order |

This table draws the crucial boundary of §1.12: CRDTs and consensus are complementary, not competing. CRDTs handle *mergeable* data (concurrent updates should combine) coordination-free, giving full availability and low latency. Consensus handles *non-mergeable constraints* (concurrent updates conflict, one must be rejected) at the cost of coordination, availability, and latency. Using CRDTs for constraint-bound data gives wrong results (double-bookings); using consensus for mergeable data over-pays. The design skill is classifying data into mergeable (CRDT) and constraint-bound (consensus), and applying each mechanism where it fits.

The mature architecture is *hybrid*, using both: CRDTs for the (large) mergeable fraction and consensus for the (small) constrained fraction. This mirrors the per-operation philosophy of the whole phase — most data merges cleanly (CRDT, no coordination), a little needs a single agreed order (consensus). The two mechanisms sit at opposite ends of the coordination spectrum (none versus multi-round), and a well-designed system places each piece of data at the right end. Understanding that CRDTs and consensus are the coordination-free and coordination-full answers to concurrent writes — and that the right system uses both — is the culminating insight of the consistency-and-replication phase.

The "convergence" row of this table is worth dwelling on because it shows that both mechanisms *guarantee* convergence, but by fundamentally different means. CRDTs guarantee convergence through *merge algebra* — the commutative, associative, idempotent merge makes replicas converge without any agreement on order. Consensus guarantees convergence through *agreed order* — replicas agree on a single sequence of operations and apply them identically. So both reach a consistent state, but CRDTs do it by making order *not matter* (any order converges), while consensus does it by *establishing* a single order (all replicas use the same order). This is the deepest characterization of the two approaches: CRDTs achieve consistency by *order-independence*, consensus by *order-agreement*. Order-independence is cheaper (no coordination to agree on order) but requires the data to be mergeable (order-independent merge must exist); order-agreement is more expensive (coordination to agree) but works for any data (including constraints). The choice between them is, at root, the choice between "make order irrelevant" (CRDT, if you can) and "agree on order" (consensus, if you must).

---

## 5. How it works — step by step

This section implements the standard CRDTs with runnable code and proves their convergence properties. We build from the LWW-register and version vectors (detection), through the G-counter, PN-counter, and set CRDTs (the core types), to the algebraic property checks that verify convergence. Each implementation is complete and race-free; predict each merge's behavior before reading the explanation.

A meta-point before diving in: as you read each CRDT, focus on *two* questions — "what is the merge, and why is it commutative, associative, and idempotent?" (or, for operation-based, "why do the operations commute?"), and "what does the merge do with *concurrent* updates — combine them or discard one?". The first question is about *convergence* (does it reach a single value?); the second is about *semantics* (is that value the right one?). Both matter: a CRDT that converges to a lossy value (LWW-register, 2P-set) is convergent but often semantically wrong for mergeable data, while one that converges by combining (G-counter, OR-set) is what you usually want. Keeping both questions in mind as you read the implementations is what distinguishes understanding CRDTs deeply from merely recognizing their code.

### 5.1 An LWW-register and its data-loss danger

The LWW-register stores a single value with a timestamp and resolves concurrent writes by keeping the higher timestamp. This snippet shows both the implementation and the data loss it causes.

```go
package crdt

// LWWRegister holds one value, resolving conflicts by highest timestamp.
type LWWRegister struct {
	Value     string
	Timestamp int64 // logical clock preferred over wall clock
	NodeID    string // tiebreaker for equal timestamps
}

// Set updates the value with a new timestamp.
func (r *LWWRegister) Set(value string, ts int64, node string) {
	if ts > r.Timestamp || (ts == r.Timestamp && node > r.NodeID) {
		r.Value = value
		r.Timestamp = ts
		r.NodeID = node
	}
}

// Merge keeps the higher-timestamp value (ties broken by node id).
func (r *LWWRegister) Merge(other LWWRegister) {
	if other.Timestamp > r.Timestamp ||
		(other.Timestamp == r.Timestamp && other.NodeID > r.NodeID) {
		r.Value = other.Value
		r.Timestamp = other.Timestamp
		r.NodeID = other.NodeID
	}
}
```

The merge is a valid CRDT merge — commutative, associative, and idempotent given a total order on (timestamp, node) pairs, so replicas converge. But observe the data loss: if two replicas concurrently `Set` different values with different timestamps, the merge keeps *one* and silently discards the *other*. The node-id tiebreaker ensures determinism (both replicas agree which wins) but does not prevent the loss — the losing write vanishes. This is the LWW danger made concrete: the register *converges* (both replicas agree on the value), but it converges by *throwing away* a concurrent write. Use the LWW-register only when discarding a concurrent write is acceptable; when it is not, use a set or MV-register instead. The tiebreaker also fixes the "equal timestamps" ambiguity that would otherwise cause divergence — without it, two replicas with equal-timestamp writes might each keep their own, never converging.

It is worth appreciating that the LWW-register *is* a legitimate CRDT — it converges, satisfying strong eventual consistency — which is precisely why it is dangerous: its correctness (convergence) is real, but its *semantics* (silent data loss) are the problem. This distinction between *convergence* (all replicas agree) and *semantic correctness* (the agreed value preserves everyone's intent) is subtle and important. A CRDT guarantees convergence, but convergence to a *good* value depends on the type's semantics: the G-counter converges to the correct sum (good), while the LWW-register converges to one write with the other lost (convergent but lossy). So "it's a CRDT" is not the same as "it does what you want" — you must also check that the type's convergence *semantics* match your data's needs. The LWW-register is the cautionary example: a perfectly valid CRDT whose semantics are wrong for mergeable data, reminding us that choosing a CRDT means choosing both convergence *and* the right merge semantics.

### 5.2 Version vectors for conflict detection

Version vectors detect whether two writes are concurrent (real conflict) or causally ordered (clear winner), enabling detection rather than blind discarding. This is the mechanism that distinguishes the cases LWW conflates.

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
        """True if self >= other in every component (self causally after)."""
        keys = set(self.clock) | set(other.clock)
        return all(self.clock.get(k, 0) >= other.clock.get(k, 0) for k in keys)

    def concurrent_with(self, other: "VersionVector") -> bool:
        """Neither dominates: the writes are concurrent (a real conflict)."""
        return not self.dominates(other) and not other.dominates(self)


# Causally ordered: b saw a's write, so b dominates a — clear winner, no conflict.
a = VersionVector({"n1": 1})
b = VersionVector({"n1": 1, "n2": 1})
assert b.dominates(a) and not a.concurrent_with(b)

# Concurrent: neither saw the other — a real conflict needing resolution.
x = VersionVector({"n1": 1})
y = VersionVector({"n2": 1})
assert x.concurrent_with(y)
```

Version vectors turn "resolve every pair by discarding" (LWW) into "detect, and only resolve the genuinely concurrent pairs." The `dominates` check identifies causally-ordered writes (the dominating one clearly followed, so keep it — no loss), and `concurrent_with` identifies the real conflicts (neither followed the other). Only the concurrent pairs need resolution, and for those, the system can surface both siblings or — better — merge them with a CRDT. This is the *detection* half of correct conflict handling: it dramatically reduces unnecessary data loss by revealing that most write pairs are causally ordered (clear winner) and only the truly concurrent ones are conflicts. The CRDTs that follow are the *resolution* half, merging the detected conflicts correctly.

The relationship between version vectors and CRDTs is worth making explicit, because they are complementary rather than alternative. Version vectors *detect* concurrency but do not *resolve* it — they tell you "these two writes conflict" but leave the resolution to the application (surface siblings) or to a merge function. CRDTs *resolve* concurrency automatically via their merge, but many CRDTs internally *use* version-vector-like causality tracking to know which updates are concurrent and must be merged versus which are ordered. So version vectors are often a *building block* within CRDTs, not a competing approach: the detection they provide is exactly what a CRDT's merge needs to combine concurrent updates correctly. Understanding version vectors is thus prerequisite to understanding many CRDTs, and the two together — detection (version vectors) plus resolution (CRDT merge) — form the complete machinery for handling concurrent writes without loss.

### 5.3 The G-counter

The G-counter is the canonical CRDT: each replica increments only its own position, and the merge takes the element-wise maximum, so no increment is ever lost.

```go
package crdt

// GCounter is a grow-only counter: increment only, no loss under merge.
type GCounter struct {
	NodeID string
	Counts map[string]int // per-replica increment counts
}

func NewGCounter(node string) *GCounter {
	return &GCounter{NodeID: node, Counts: map[string]int{}}
}

// Increment increases ONLY this replica's own count.
func (c *GCounter) Increment() {
	c.Counts[c.NodeID]++
}

// Value is the sum of all per-replica counts.
func (c *GCounter) Value() int {
	total := 0
	for _, v := range c.Counts {
		total += v
	}
	return total
}

// Merge takes the element-wise maximum of the two count maps.
func (c *GCounter) Merge(other *GCounter) {
	for node, count := range other.Counts {
		if count > c.Counts[node] {
			c.Counts[node] = count // keep the higher per-replica count
		}
	}
}
```

The G-counter's conflict-freedom comes from two design choices working together. First, each replica increments *only its own* position (`c.Counts[c.NodeID]++`), so two concurrent increments on different replicas touch *different* map entries and cannot overwrite each other. Second, the merge takes the *element-wise maximum*, which preserves the highest count seen for each replica. Because concurrent increments touch different entries, the max-merge keeps *both* — no increment is lost, which is exactly what the naive "store the total" approach failed to do (two replicas both incrementing a shared total to 11 would merge to 11, losing one). The merge is commutative, associative, and idempotent (max has all three), so the G-counter converges under any message delivery. This is the CRDT in its purest, most understandable form.

Why element-wise *maximum* rather than, say, sum? Because sum would violate idempotence — merging the same state twice would double-count, so a duplicated message (which networks produce) would corrupt the counter. Maximum is idempotent (max(a, a) = a), so re-merging an already-seen state is harmless. This is a subtle but crucial design point: the merge must be chosen so that it is safe under duplication, and for the per-replica-count representation, maximum is exactly that safe merge — it captures "the highest count I've heard for this replica," which is monotonically correct and duplicate-safe. If you tried to design a G-counter with a summing merge, it would appear to work in testing (where messages arrive once) and silently over-count in production (where they duplicate). The choice of maximum over sum is the choice that makes the merge idempotent, and it is a microcosm of the care CRDT merge design requires — the "obvious" combine function (sum) is wrong, and the correct one (max) is what makes the lattice work.

### 5.4 The PN-counter

The PN-counter supports decrement by composing two G-counters — one for increments (P), one for decrements (N) — with the value being P's sum minus N's sum.

```go
package crdt

// PNCounter supports increment and decrement via two G-counters.
type PNCounter struct {
	P *GCounter // increments
	N *GCounter // decrements
}

func NewPNCounter(node string) *PNCounter {
	return &PNCounter{P: NewGCounter(node), N: NewGCounter(node)}
}

func (c *PNCounter) Increment() { c.P.Increment() }
func (c *PNCounter) Decrement() { c.N.Increment() } // increment the N counter

// Value is (sum of increments) - (sum of decrements).
func (c *PNCounter) Value() int {
	return c.P.Value() - c.N.Value()
}

// Merge merges both underlying G-counters.
func (c *PNCounter) Merge(other *PNCounter) {
	c.P.Merge(other.P)
	c.N.Merge(other.N)
}
```

The PN-counter is the "compose CRDTs" pattern in action: rather than designing a single lattice that supports both increment and decrement (hard, because decrement moves down the lattice), it *reduces* the problem to two grow-only G-counters (each moving only up) and combines their values by subtraction. `Decrement` is implemented as `N.Increment()` — decrementing the value means incrementing the decrement-counter. Because both P and N are G-counters (proven conflict-free), and the merge is just their two merges, the PN-counter inherits conflict-freedom for free. This composition pattern — build complex CRDTs from simple ones — is how most real CRDTs are constructed, and the PN-counter is its simplest illustration. Note the limitation from §1.8: P and N only grow, so a value that oscillates accumulates metadata forever, a cost to weigh for high-churn counters.

The trick of encoding a non-monotonic operation (decrement, which moves the value down) as a *monotonic* operation on richer state (incrementing a second grow-only counter) is a deep and recurring CRDT design idea. The lattice discipline demands that state only move *up*, so any operation that seems to move it *down* must be re-expressed as an *up* move on an enlarged state. Decrement becomes "grow the decrement counter"; remove (in the 2P-set) becomes "grow the tombstone set"; remove (in the OR-set) becomes "grow the set of removed tags." In every case, the apparent "reverse" operation is re-cast as a *forward* (monotonic) operation on additional state, and the value is *computed* from the monotonic state (P minus N; added minus removed; tags minus removed-tags). Recognizing this pattern — "make the reverse operation monotonic by adding state" — is what lets you design CRDTs for operations that seem to violate monotonicity, and it is the single most transferable trick in CRDT construction.

### 5.5 The G-set and 2P-set

The G-set (add-only, merge by union) and the 2P-set (add/remove via tombstones) show the progression from trivial to tricky in set CRDTs.

```python
from __future__ import annotations


class GSet:
    """Grow-only set: add only, merge by union."""

    def __init__(self) -> None:
        self.elements: set = set()

    def add(self, element) -> None:
        self.elements.add(element)

    def merge(self, other: "GSet") -> None:
        self.elements |= other.elements  # union: commutative, assoc, idempotent


class TwoPSet:
    """Two-phase set: add/remove via a tombstone set. No re-add after remove."""

    def __init__(self) -> None:
        self.added: set = set()
        self.removed: set = set()  # tombstones

    def add(self, element) -> None:
        self.added.add(element)

    def remove(self, element) -> None:
        if element in self.added:
            self.removed.add(element)  # tombstone it

    def contains(self, element) -> bool:
        return element in self.added and element not in self.removed

    def merge(self, other: "TwoPSet") -> None:
        self.added |= other.added
        self.removed |= other.removed


s = TwoPSet()
s.add("x")
assert s.contains("x")
s.remove("x")
assert not s.contains("x")
s.add("x")  # re-add attempt
assert not s.contains("x")  # STILL absent: tombstone is permanent!
```

The G-set is trivially a CRDT: union is commutative, associative, and idempotent, so concurrent adds never conflict (both elements end up in the union). The 2P-set adds removal by keeping a tombstone set, and it converges (both underlying sets merge by union), but the assertion at the end reveals its fatal semantic flaw: *once removed, an element can never be re-added*, because the tombstone is permanent and `contains` requires "in added AND not in removed." So "add x, remove x, add x" leaves x *absent* — usually wrong. The 2P-set illustrates that making a set removable while conflict-free is genuinely hard: the tombstone approach works mechanically but breaks the intuitive re-add semantics, which is exactly the problem the OR-set solves.

The 2P-set is a valuable object lesson in the difference between *convergence* and *correct semantics*, echoing the LWW-register point. The 2P-set *does* converge — all replicas agree on the set's contents — and it *does* support remove (unlike the G-set), so it looks like progress. But its convergence semantics (permanent tombstones, no re-add) are wrong for most applications, just as the LWW-register's are. This pattern — a mechanically-correct CRDT with wrong semantics — recurs, and it is why designing CRDTs is not merely about achieving convergence (many designs converge) but about achieving convergence to the *right* value. The progression G-set (no remove) → 2P-set (remove but no re-add) → OR-set (correct remove and re-add) is a progression not in *convergence* (all three converge) but in *semantic correctness*, and understanding that convergence is necessary but not sufficient — you also need the right semantics — is a key CRDT insight that the 2P-set teaches by being convergent-but-wrong.

### 5.6 The OR-set (observed-remove set)

The OR-set supports add, remove, and re-add correctly by tagging each add with a unique identifier and removing only the observed tags.

```python
from __future__ import annotations

import uuid


class ORSet:
    """Observed-remove set: add/remove/re-add via unique tags."""

    def __init__(self) -> None:
        # element -> set of unique tags currently present for it
        self.elements: dict[object, set[str]] = {}

    def add(self, element) -> str:
        tag = str(uuid.uuid4())  # unique tag for THIS add
        self.elements.setdefault(element, set()).add(tag)
        return tag

    def remove(self, element) -> None:
        # Remove only the tags we have OBSERVED (currently see).
        if element in self.elements:
            self.elements[element].clear()

    def contains(self, element) -> bool:
        return element in self.elements and len(self.elements[element]) > 0

    def merge(self, other: "ORSet") -> None:
        # Union the tag sets for each element (surviving tags win).
        for element, tags in other.elements.items():
            self.elements.setdefault(element, set())
            self.elements[element] |= tags


# Concurrent add-and-remove: the add creates a new tag the remove didn't see,
# so the element SURVIVES (add wins for concurrent add/remove).
a = ORSet()
b = ORSet()
tag = a.add("x")           # a adds x with tag T1
a.remove("x")              # a removes the observed tag T1
b_tag = b.add("x")         # b CONCURRENTLY adds x with a different tag T2
a.merge(b)                 # merge: T1 removed, but T2 survives
assert a.contains("x")     # x is PRESENT: concurrent add won
```

The OR-set's genius is the *unique tag per add*. Removing an element removes only the tags the remover has *observed*; a concurrent add creates a *new* tag the remover did not observe, so that add *survives* the merge — giving the intuitive "add wins for concurrent add/remove" semantics. The example demonstrates this: replica a adds x (tag T1) and removes it, while replica b *concurrently* adds x (tag T2); after merging, T1 is gone but T2 survives, so x is *present*. This correctly resolves the concurrent add/remove that the 2P-set could not, and it supports re-add (a new add always creates a new tag). The OR-set is the CRDT that makes collaborative sets work correctly, and its unique-tag mechanism is a beautiful example of the ingenuity CRDT design sometimes requires. Its cost, per §1.9, is metadata: tags accumulate and need garbage collection.

Note the simplification in this implementation's `remove`: it clears all *currently observed* tags for the element (`self.elements[element].clear()`), which models "remove the tags I can see right now." A fully correct distributed OR-set must remove only the *specific* tags the remover observed *at the time of removal* and propagate *which* tags were removed, so that a concurrent add's tag (created after or unseen by the remover) is not accidentally removed. The subtlety is that "observed" is a per-replica, point-in-time notion, and getting it exactly right requires tracking the observed tag set carefully — which is why production OR-sets (like Riak's) are more elaborate than this teaching version. The simplification here captures the essential *idea* (remove observed tags, concurrent adds survive) while eliding the bookkeeping needed for full correctness across all concurrency patterns. When you implement an OR-set for real, this observed-tag precision is exactly the detail that must be gotten right, and it is why the OR-set is considered a genuinely subtle CRDT rather than a trivial one.

### 5.7 Proving the merge properties

The convergence of a state-based CRDT rests on its merge being commutative, associative, and idempotent. This code *tests* those properties for the G-counter, turning the abstract proof into executable verification.

```python
from __future__ import annotations

import copy


def merge_gcounters(a: dict[str, int], b: dict[str, int]) -> dict[str, int]:
    """Element-wise max merge of two G-counter states."""
    result = dict(a)
    for node, count in b.items():
        result[node] = max(result.get(node, 0), count)
    return result


def test_crdt_properties() -> None:
    a = {"n1": 3, "n2": 1}
    b = {"n1": 1, "n2": 5}
    c = {"n1": 2, "n3": 2}

    # Commutativity: merge(a, b) == merge(b, a)
    assert merge_gcounters(a, b) == merge_gcounters(b, a)

    # Associativity: merge(merge(a, b), c) == merge(a, merge(b, c))
    left = merge_gcounters(merge_gcounters(a, b), c)
    right = merge_gcounters(a, merge_gcounters(b, c))
    assert left == right

    # Idempotence: merge(a, a) == a
    assert merge_gcounters(a, a) == a

    # Convergence under any order: all merge orders reach the same state.
    import itertools
    states = [a, b, c]
    results = []
    for perm in itertools.permutations(states):
        acc: dict[str, int] = {}
        for s in perm:
            acc = merge_gcounters(acc, s)
        results.append(acc)
    assert all(r == results[0] for r in results)  # all orders agree


test_crdt_properties()
```

This test is the executable form of the convergence proof. It verifies the three properties directly — commutativity (merge order of a pair doesn't matter), associativity (grouping doesn't matter), idempotence (self-merge is harmless) — and then the payoff: it merges three states in *every possible order* (all permutations) and confirms they *all reach the identical result*. That final check is convergence itself: no matter which order or grouping the replicas merge in, they converge to the same state. This is why the three properties matter — they are exactly what guarantees the "all orders agree" property, and testing them (and the all-orders convergence) is how you verify a candidate CRDT is actually correct. When you design a new CRDT, running this kind of property test is the practical way to check it converges before trusting it.

Property-based testing is especially well-suited to CRDTs, and worth adopting as a methodology beyond this hand-written example. Because the correctness of a CRDT *is* the three algebraic properties, a property-testing library (Hypothesis in Python, gopter or rapid in Go, QuickCheck-style tools) can generate *random* states and operation sequences and automatically check that the merge is commutative, associative, and idempotent, and that all merge orders converge. This catches subtle bugs — a merge that is *usually* order-independent but fails on some edge case — that hand-written examples miss, because the library explores the state space far more thoroughly than you would by hand. For any CRDT you build, a property-based test of the three laws (and convergence under random merge orders) is the gold standard of verification, far stronger than a few example-based unit tests. This is the CRDT-specific form of the general principle that properties, not examples, are the right way to test convergent, order-independent code.

### 5.8 The lattice join, made explicit

The three properties mean the merge is a lattice *join* (least upper bound). This code makes the lattice structure explicit for the G-set, showing the merge is the least upper bound in the subset ordering.

```python
from __future__ import annotations


def is_lattice_join(a: set, b: set, merged: set) -> bool:
    """Verify `merged` is the least upper bound of a and b in subset order."""
    # Upper bound: merged contains (>=) both a and b.
    is_upper_bound = a <= merged and b <= merged
    # Least: any other upper bound (a candidate) contains merged.
    # For sets, the least upper bound is exactly the union.
    return is_upper_bound and merged == (a | b)


a = {"x", "y"}
b = {"y", "z"}
merged = a | b  # union = the join
assert is_lattice_join(a, b, merged)     # union is the least upper bound
assert merged == {"x", "y", "z"}

# The ordering: a <= b means a is a subset of b (a is "below" b in the lattice).
# Updates (adds) move UP the lattice; merge (union) is the least upper bound.
```

This code exposes the lattice structure that underlies every state-based CRDT. For the G-set, the ordering is the subset relation (a ≤ b means a ⊆ b), and the join (least upper bound) is the union — the smallest set containing both. The `is_lattice_join` check verifies that the merge really is the least upper bound: it is an upper bound (contains both inputs) and it is the *least* such (exactly the union, nothing extra). This is the mathematical machine of §1.6: updates (adds) move the state *up* the lattice, the merge (join) moves to the least upper bound, and because updates only go up and merge takes the least upper bound, all replicas converge to the least upper bound of all updates — the same value regardless of order. Seeing the merge *as* a lattice join is the deep understanding that turns CRDT design from guessing at merges to constructing lattices.

The lattice view also gives you a *design recipe* for new CRDTs, which is its greatest practical value. To design a state-based CRDT for some data, ask: (1) What is the *state* (the lattice elements)? (2) What is the *ordering* (when is one state "below" another)? (3) What is the *join* (least upper bound = merge)? (4) Are *updates monotonic* (do they only move state up)? (5) What is the *read function* (value computed from state)? If you can answer these such that the join is a genuine least upper bound and updates are monotonic, you have a correct CRDT by construction — no separate convergence proof needed, because the lattice theorem guarantees it. This recipe transforms CRDT design from ad hoc merge-invention (guess a merge, hope it converges, discover bugs) into principled lattice construction (build a lattice, get convergence for free). It is the difference between craft and engineering, and it is why the lattice view, abstract as it seems, is the most useful tool for anyone who needs to design a CRDT beyond the standard types.

### 5.9 Operation-based CRDT: a commutative counter

An operation-based CRDT broadcasts operations rather than state; here a counter broadcasts increment/decrement operations that commute, so applying them in any order converges.

```python
from __future__ import annotations


class OpBasedCounter:
    """Operation-based counter: apply commuting +/- operations."""

    def __init__(self) -> None:
        self.value = 0
        self.applied: set[str] = set()  # dedup: operation ids already applied

    def make_increment(self, op_id: str) -> tuple[str, str, int]:
        return (op_id, "add", 1)  # an operation to broadcast

    def make_decrement(self, op_id: str) -> tuple[str, str, int]:
        return (op_id, "add", -1)

    def apply(self, op: tuple[str, str, int]) -> None:
        op_id, _kind, delta = op
        if op_id in self.applied:
            return  # already applied: dedup makes apply idempotent
        self.applied.add(op_id)
        self.value += delta  # addition commutes, so order doesn't matter


# Two replicas apply the same set of operations in DIFFERENT orders.
op1 = ("id1", "add", 1)
op2 = ("id2", "add", -1)
op3 = ("id3", "add", 1)

r1 = OpBasedCounter()
for op in [op1, op2, op3]:
    r1.apply(op)

r2 = OpBasedCounter()
for op in [op3, op1, op2]:  # different order
    r2.apply(op)

assert r1.value == r2.value == 1  # converge: addition commutes
```

The operation-based counter converges because its operations *commute*: addition is commutative, so applying +1, −1, +1 in any order yields the same result. The example applies the same three operations in *different* orders on two replicas and confirms they converge to the same value. Note the `applied` set: it deduplicates operations so that a redelivered operation is not applied twice — this is how the operation-based counter handles the duplicate-delivery that would otherwise corrupt it (recall operation-based CRDTs need reliable, exactly-once-ish delivery, and this dedup provides the "ish"). The contrast with state-based is clear: this counter sends small *operations* (a delta) rather than the full state, but it needs the dedup (and reliable delivery) that state-based CRDTs get for free from idempotent merge. Both converge; they differ in what they send and what delivery they require.

The `applied` dedup set is doing the same job that idempotence does in a state-based CRDT — making re-delivery harmless — but it must do it *explicitly* because applying an operation is not naturally idempotent. This reveals a deep symmetry: both families must defend against duplication, but state-based gets it *for free* from the idempotent merge (max, union), while operation-based must *build* it via explicit deduplication. Similarly, both must handle reordering: state-based via commutative/associative merge, operation-based via commuting operations (and, for some designs, causal-order delivery). The dedup set is thus not an incidental detail but the operation-based family's *substitute* for the idempotence that state-based CRDTs enjoy structurally. Seeing this — that the two families solve the *same* problems (reorder, duplicate) by *different* means (algebraic merge properties versus explicit dedup and commuting ops) — clarifies why they are equivalent in power but different in engineering requirements, which is the essence of the state-versus-operation choice.

### 5.10 A CRDT map composing other CRDTs

The composition pattern of §1.8 scales to a *map* of CRDTs: a map whose values are themselves CRDTs, merged key-wise. This is how complex application state (a document with counters, sets, and registers) is built.

```python
from __future__ import annotations


class CRDTMap:
    """A map from keys to CRDT values, merged key-wise."""

    def __init__(self) -> None:
        self.entries: dict[str, GSet] = {}  # values are CRDTs (GSets here)

    def add_to(self, key: str, element) -> None:
        self.entries.setdefault(key, GSet()).add(element)

    def get(self, key: str) -> set:
        return self.entries[key].elements if key in self.entries else set()

    def merge(self, other: "CRDTMap") -> None:
        for key, crdt in other.entries.items():
            if key not in self.entries:
                self.entries[key] = GSet()
            self.entries[key].merge(crdt)  # merge each value CRDT


m1 = CRDTMap()
m1.add_to("tags", "red")
m2 = CRDTMap()
m2.add_to("tags", "blue")   # concurrent add to the same key on another replica
m1.merge(m2)
assert m1.get("tags") == {"red", "blue"}  # both survive: value CRDT merged
```

The CRDT map shows that composition scales: because each *value* is itself a CRDT (a G-set here), merging the map is just merging each value CRDT key-wise, and the whole map inherits convergence from its values. The example demonstrates concurrent adds to the *same key* on different replicas both surviving, because the value CRDT (G-set) merges them by union. This composition — a map of CRDTs, or a CRDT of CRDTs — is how real applications build complex convergent state: a collaborative document might be a map from field names to field CRDTs (counters, sets, registers, sequences), each converging independently, so the whole document converges. This is the practical payoff of the composition pattern: you assemble application-specific convergent data structures from the proven primitives, inheriting their guarantees rather than proving convergence anew for each application.

One subtlety the simple map elides is *key removal*: this map only ever adds keys (it is a grow-only map), and removing a key from a CRDT map raises the same challenges as removing an element from a set — you need tombstones (like a 2P-set) or observed-remove semantics (like an OR-set) to handle concurrent add/remove of *keys* correctly. Production CRDT maps (like Riak's map or Automerge's) therefore use OR-set-style key management so that concurrently adding and removing a key resolves correctly. The lesson is that composition inherits not just the *convergence* of its components but also their *limitations*: a map of CRDTs is only as capable at key-level operations as the set-CRDT logic managing its keys. So designing a full-featured CRDT map means composing not just the *value* CRDTs but also an OR-set-like structure for the *keys* — composition all the way down, with each level using the appropriate primitive for its operations. This "composition inherits both capabilities and limitations" point is important for building correct complex CRDTs rather than assuming composition magically solves everything.

---

## 6. Mental models / diagrams

The diagrams below turn the CRDT machinery into pictures. Internalize them until you can sketch each from memory; most CRDT questions reduce to drawing the lattice or the merge. The properties-and-behaviors diagram (§6.1) is the conceptual heart — it explains *why* CRDTs need exactly the three properties. The lattice diagram (§6.2) is the geometric intuition for convergence. The G-counter and OR-set diagrams (§6.3, §6.4) show the two core mechanisms — per-replica partitioning and unique tags — that prevent data loss. And the spectrum diagram (§6.5) places CRDTs against consensus, unifying the phase. Together these five pictures answer nearly every CRDT question; when a CRDT or a conflict-resolution problem is described to you, sketching the matching diagram is usually the quickest route to understanding what converges, to what value, and why.

### 6.1 The three properties and the three network behaviors

```
   Network does...        CRDT merge needs...       so that...
   ─────────────────      ────────────────────      ──────────────────
   REORDERS messages  →   COMMUTATIVITY         →   order doesn't matter
                          merge(a,b)=merge(b,a)

   REGROUPS (topology)→   ASSOCIATIVITY         →   grouping doesn't matter
                          merge(merge(a,b),c)
                            = merge(a,merge(b,c))

   DUPLICATES messages→   IDEMPOTENCE           →   duplicates are harmless
                          merge(a,a)=a

   All three ⇒ converges under ANY delivery ⇒ Strong Eventual Consistency
```

This diagram is the conceptual heart of CRDTs: each of the three algebraic properties defends against one thing the network does to messages. Commutativity defends against *reordering* (the merge gives the same result regardless of which replica's state arrives first). Associativity defends against *regrouping* (any merge-tree shape, imposed by the network topology, gives the same result). Idempotence defends against *duplication* (receiving and merging the same state twice is harmless). Because a real network reorders, regroups, and duplicates messages, a merge with all three properties converges under *any* delivery — which is precisely strong eventual consistency. This one-to-one mapping (property ↔ network behavior) is the memorable way to understand *why* CRDTs need exactly these three properties: they are the mathematical armor against exactly the three things distributed networks do.

This mapping is also the fastest diagnostic when a candidate merge *fails* to converge. If replicas diverge under reordering, your merge lacks commutativity; under different grouping (topology), it lacks associativity; under duplication, it lacks idempotence. So a convergence bug points directly at the missing property, and the diagram tells you which network behavior to test to expose it. This makes debugging CRDT convergence systematic rather than mysterious: reproduce the specific network behavior (reorder, regroup, duplicate) and check which one breaks convergence, then fix the corresponding property. It is the same diagnostic logic in reverse — the properties defend against the behaviors, so a failure under a behavior reveals the missing property. Carrying this bidirectional mapping (property protects against behavior; behavior-failure reveals missing property) turns both the design and the debugging of CRDTs into a systematic process anchored on these three properties and the three things networks do.

### 6.2 The lattice and monotonic updates

```
        {x,y,z}  ← least upper bound (all updates merged)
       /   |   \
   {x,y} {y,z} {x,z}   ← merges of pairs (joins)
     |  X  |  X  |
    {x}  {y}  {z}      ← individual adds (updates move UP)
       \  |  /
         {}            ← initial empty state (bottom)

   Updates move UP the lattice (adds only grow the set).
   Merge (join) = least upper bound of the merged states.
   All replicas climb toward the top ⇒ converge to {x,y,z}.
```

This diagram visualizes the lattice structure that guarantees convergence for a G-set. The empty set is at the bottom; each add moves *up* (a bigger set); the merge (union = join) of any two states is their least upper bound (the smallest set containing both). Because updates only move up and merge takes the least upper bound, every replica's state climbs monotonically toward the least upper bound of *all* updates — the top element {x,y,z} — regardless of the order they merge. This is the geometric intuition for convergence: replicas are climbing a lattice, always upward, always to the join, so they inevitably meet at the top. Designing a state-based CRDT *is* designing such a lattice (with a bottom, monotonic updates, and a join merge), and this picture is what "design a lattice" looks like.

The "always climbing, always meeting at the top" intuition is worth holding onto because it makes convergence feel *inevitable* rather than fragile. In a non-CRDT system, convergence is precarious — a merge in the wrong order or a duplicated message can send replicas to different states. In a CRDT, convergence is *forced* by the lattice geometry: no matter what path a replica takes up the lattice (which updates it sees, in what order, with what duplicates), it can only move up and can only reach the least upper bound of what it has seen, and once all replicas have seen the same set of updates, they are all at the same unique least upper bound. There is no way for two replicas that have seen the same updates to end up at different points, because the least upper bound is unique. This inevitability is the deep source of CRDTs' reliability, and the lattice picture is what makes it visible: convergence is not something the system carefully arranges but something the lattice structure makes impossible to avoid.

### 6.3 The G-counter merge preserving concurrent increments

```
   Replica A:  {A:2, B:0}   (A incremented twice)
   Replica B:  {A:0, B:3}   (B incremented three times)
                    │  concurrent — neither saw the other
                    ▼  MERGE = element-wise max
   Both:       {A:2, B:3}   value = 2 + 3 = 5

   Contrast the NAIVE "store the total" approach:
   A: total=2   B: total=3   →  merge = max(2,3) = 3  ← LOST 2 increments!

   G-counter partitions updates per-replica, so max preserves BOTH.
```

This diagram shows *why* the G-counter's per-replica partitioning prevents the data loss that a naive counter suffers. Replica A incremented twice (A:2) and B three times (B:3), concurrently. The G-counter merge (element-wise max) preserves *both* per-replica counts, giving a correct total of 5. The contrast is stark: a naive counter storing just the *total* (A has 2, B has 3) would merge by max to 3, *losing* A's two increments — the classic lost-update bug. The G-counter avoids this precisely because each replica increments *only its own* position, so concurrent increments touch different entries and the max-merge keeps them all. This picture is the clearest demonstration of the core CRDT insight: *partition updates so they don't overwrite each other, and the merge preserves everything*.

The "partition updates so they don't overwrite each other" insight generalizes far beyond counters and is worth extracting as a design principle. The reason concurrent updates conflict is that they *contend* for the same piece of state; if you can restructure the data so that each source of updates has its *own* territory that only it modifies, then concurrent updates from different sources touch different territories and cannot conflict — the merge just combines the territories. The G-counter partitions by replica (each replica owns its count); the OR-set partitions by unique tag (each add owns its tag); the PN-counter partitions increments from decrements. In every case, the design move is the same: *find a partitioning under which concurrent updates fall into disjoint territories, and the merge becomes a simple combination of territories*. This is the master pattern of CRDT design, and the G-counter is its clearest instance. When you face a new data type to make convergent, the first question is "how can I partition the updates so concurrent ones don't contend?" — and if you can answer it, the merge usually falls out.

### 6.4 The OR-set resolving concurrent add/remove

```
   Replica A:  add x → x:{T1}   then  remove x → x:{}  (removed observed tag T1)
   Replica B:  add x → x:{T2}   (CONCURRENT add, different tag T2)
                         │  merge = union of tag sets per element
                         ▼
   Both:  x:{T2}   (T1 removed, but T2 survives) → x is PRESENT

   Concurrent add/remove ⇒ ADD WINS, because the concurrent add's tag
   was not observed by the remove, so it survives the merge.
```

This diagram shows the OR-set's clever resolution of concurrent add/remove. Replica A adds x (tag T1) then removes it (removing the observed tag T1, leaving x's tag set empty). Replica B *concurrently* adds x with a *different* tag T2. The merge unions the tag sets: T1 is gone (A removed it), but T2 survives (A's remove never saw T2), so x has a surviving tag and is *present*. This gives the intuitive "add wins for concurrent add/remove" semantics — a concurrent add is not destroyed by a remove that did not observe it. The unique-tag mechanism is what makes this work: by tagging each add uniquely and removing only observed tags, the OR-set ensures a concurrent add always survives, correctly resolving the add/remove race the 2P-set could not.

### 6.5 CRDTs versus consensus on the coordination spectrum

```
   NO COORDINATION ◀──────────────────────────────▶ FULL COORDINATION

   CRDTs                          |                  Consensus (Raft/Paxos)
   merge concurrent updates       |                  serialize, agree on order
   AP: available under partition  |                  CP: consistent under partition
   low latency (local + async)    |                  higher latency (rounds)
   MERGEABLE data                 |                  NON-MERGEABLE constraints
   (counters, sets, docs)         |                  (uniqueness, single-winner)

   Mature systems use BOTH: CRDTs for the mergeable majority,
   consensus for the constrained minority.
```

This spectrum places CRDTs and consensus as the two ends of the coordination axis, and it is the culminating picture of the phase. CRDTs sit at the no-coordination end: they merge concurrent updates, stay available under partition (AP), and have low latency, but handle only *mergeable* data. Consensus sits at the full-coordination end: it serializes updates into an agreed order, is consistent under partition (CP), has higher latency, but handles *non-mergeable* constraints (uniqueness, single-winner). Neither is universally right — mergeable data wants CRDTs (coordination-free), constraint-bound data wants consensus. The mature architecture uses *both*, placing each piece of data at the right end of the spectrum. This picture unifies the whole consistency-and-replication phase: it is the map of coordination-free versus coordination-full answers to concurrent writes, and knowing which data goes where is the culminating design skill.

This spectrum also connects to the deepest theoretical result in the area, the CALM theorem (§2.8): the boundary between the CRDT end and the consensus end is precisely the boundary between *monotonic* and *non-monotonic* computation. Monotonic computations (where more inputs only add to the output, never retract it) can live at the coordination-free CRDT end; non-monotonic ones (where a later input can *retract* an earlier output, like enforcing uniqueness by rejecting a duplicate) require the coordination of the consensus end. So this picture is not just a practical design map but the visible form of a fundamental theorem: the coordination you can avoid is exactly the coordination monotonicity lets you avoid. Placing data on this spectrum is thus placing it on the monotonic/non-monotonic divide, and the CALM theorem is the deep reason the divide exists. This connection — practical spectrum, theoretical theorem — is the intellectually satisfying capstone of the phase: the everyday question "CRDT or consensus?" is, at bottom, the profound question "is this computation monotonic?"

---

## 7. Code snippet

The following is a complete, runnable Python program tying the file together: a small replicated system with a G-counter, an OR-set, and a merge simulation across replicas that diverge and reconcile, demonstrating convergence under out-of-order, duplicated merges. Run it and experiment.

Before reading it, predict the outcomes: after three replicas increment a G-counter concurrently and merge in an arbitrary, duplicated order, what value do they converge to, and is any increment lost? And after a concurrent add/remove of the same element in an OR-set, is the element present or absent? Committing to predictions before running is the fastest way to verify that your mental model of no-loss convergence and add-wins semantics matches the executable truth — and where your prediction is wrong, that disagreement is exactly the CRDT subtlety worth internalizing.

```python
from __future__ import annotations

import uuid


class GCounter:
    def __init__(self, node: str) -> None:
        self.node = node
        self.counts: dict[str, int] = {}

    def increment(self) -> None:
        self.counts[self.node] = self.counts.get(self.node, 0) + 1

    def value(self) -> int:
        return sum(self.counts.values())

    def merge(self, other: "GCounter") -> None:
        for node, c in other.counts.items():
            self.counts[node] = max(self.counts.get(node, 0), c)


class ORSet:
    def __init__(self) -> None:
        self.elements: dict[object, set[str]] = {}

    def add(self, element) -> None:
        self.elements.setdefault(element, set()).add(str(uuid.uuid4()))

    def remove(self, element) -> None:
        if element in self.elements:
            self.elements[element].clear()

    def contains(self, element) -> bool:
        return element in self.elements and len(self.elements[element]) > 0

    def merge(self, other: "ORSet") -> None:
        for element, tags in other.elements.items():
            self.elements.setdefault(element, set())
            self.elements[element] |= tags


def main() -> None:
    # Three replicas of a G-counter, incremented concurrently.
    a, b, c = GCounter("a"), GCounter("b"), GCounter("c")
    a.increment(); a.increment()   # a: 2
    b.increment()                  # b: 1
    c.increment(); c.increment(); c.increment()  # c: 3

    # Merge in an arbitrary, out-of-order, duplicated way.
    a.merge(b)
    a.merge(c)
    a.merge(b)   # duplicate merge — idempotent, harmless
    b.merge(c); b.merge(a)
    c.merge(a); c.merge(b)

    print("G-counter values (should all be 6):", a.value(), b.value(), c.value())
    assert a.value() == b.value() == c.value() == 6  # converged, no loss

    # OR-set: concurrent add/remove, add wins.
    s1, s2 = ORSet(), ORSet()
    s1.add("x"); s1.remove("x")   # s1: add then remove x
    s2.add("x")                   # s2: concurrent add x (new tag)
    s1.merge(s2); s2.merge(s1)
    print("OR-set contains x (should be True):", s1.contains("x"))
    assert s1.contains("x") and s2.contains("x")  # concurrent add survived


if __name__ == "__main__":
    main()
```

Running this program prints that all three G-counter replicas converge to 6 (2 + 1 + 3, no increment lost) despite being merged in an arbitrary, out-of-order, *duplicated* way — the duplicate `a.merge(b)` is harmless because merge is idempotent. It also prints that the OR-set correctly resolves a concurrent add/remove with "add wins" (x is present). This is the whole file made executable: the G-counter demonstrates no-loss convergence under adversarial merge order and duplication (the three properties in action), and the OR-set demonstrates correct concurrent add/remove resolution. Edit the program — add more replicas, merge in different orders, duplicate more merges — and watch convergence hold every time. That robustness under any merge order and duplication *is* strong eventual consistency, and seeing it hold no matter what you throw at it is the most convincing demonstration of why CRDTs work.

The most instructive experiment with this program is to *try to break it*: shuffle the merges into a random order, duplicate arbitrary merges, add and remove elements in every interleaving you can think of, and observe that convergence *never* fails. This is the experiential form of the convergence proof — no matter how adversarially you sequence the merges, the replicas end up identical, because the merge's algebraic properties make divergence impossible. Contrast this with a naive (non-CRDT) merge, where a single reordering or duplication would produce divergence: try replacing the G-counter's max-merge with a sum-merge and watch the duplicate `a.merge(b)` corrupt the count. That contrast — CRDT converges under any abuse, naive merge breaks under the first abuse — is the most memorable possible lesson in why the three properties matter. Spend time trying to break the CRDT and failing; the failure to break it is exactly the guarantee CRDTs provide, and feeling that guarantee firsthand is worth more than any amount of reading about it.

---

## 7b. Worked example (numerical/trace, step by step)

Nothing cements the CRDT convergence guarantee like tracing a G-counter by hand through concurrent increments, out-of-order merges, and a duplicate merge, watching the value converge without loss at every step. Follow along with pencil and paper, tracking each replica's count map; the goal is to *feel* that no increment can be lost and that the duplicate merge is harmless, because those two facts — no loss, duplicate-safe — are the essence of what makes the G-counter a correct CRDT. This trace is the numerical heart of the file, turning the abstract three-properties argument into specific numbers you can verify.

Let us trace a G-counter across three replicas through concurrent increments and out-of-order merges, verifying convergence and no loss at each step.

**Step 1 — Initial state.** Three replicas a, b, c, each with an empty count map `{}`, value 0.

**Step 2 — Concurrent increments.** Replica a increments twice: `{a:2}`, value 2. Replica b increments once: `{b:1}`, value 1. Replica c increments three times: `{c:3}`, value 3. These happen *concurrently* — no replica has seen the others. Total increments across the system: 2 + 1 + 3 = 6. A correct CRDT must eventually show value 6 on all replicas, losing none.

**Step 3 — First merge: a merges b.** a's map `{a:2}` merges with b's `{b:1}` by element-wise max. The maps have disjoint keys, so the result is `{a:2, b:1}` — both counts preserved. a's value is now 2 + 1 = 3. Crucially, *neither* increment was lost: the max-merge kept a's own count (2) and adopted b's count (1), because they occupy different positions.

**Step 4 — Second merge: a merges c.** a's `{a:2, b:1}` merges with c's `{c:3}`. Again disjoint keys, result `{a:2, b:1, c:3}`, value 6. Replica a now has the correct total.

**Step 5 — Duplicate merge: a merges b again.** a's `{a:2, b:1, c:3}` merges with b's `{b:1}` *again*. Element-wise max: max(a's b-count 1, b's b-count 1) = 1 — unchanged. The state stays `{a:2, b:1, c:3}`, value 6. This is *idempotence* in action: re-merging a state already incorporated changes nothing. In a real network, this duplicate delivery would corrupt a non-idempotent merge, but the max-merge is safe.

**Step 6 — Cross-merges to propagate.** Now b merges c (`{b:1}` ∪ `{c:3}` = `{b:1, c:3}`, value 4), then b merges a (`{b:1, c:3}` ∪ `{a:2, b:1, c:3}` = `{a:2, b:1, c:3}`, value 6). And c merges a and b similarly, reaching `{a:2, b:1, c:3}`, value 6. After the merges propagate, *all three replicas* hold `{a:2, b:1, c:3}` and value 6.

**Step 7 — Verify convergence and no loss.** All three replicas agree: value 6, the exact sum of all increments (2 + 1 + 3), with *no increment lost*. This held despite merges happening in different orders on different replicas and despite a duplicate merge. This is strong eventual consistency, traced by hand: the replicas received the same set of updates (via merges) and reached the same state, independent of order. Contrast with a naive total-storing counter: a=2, b=1, c=3, merged by max, would give 3 — losing 3 increments. The G-counter's per-replica partitioning is exactly what prevents that loss, and the trace makes the mechanism undeniable.

**Step 8 — The lattice view of the trace.** Each replica's state climbed *upward* in the lattice (component-wise, counts only increased), and each merge moved to the least upper bound of the merged states. The trace is thus a walk up the lattice: from the bottom (empty), through individual increments, up through merges, to the top (the least upper bound of all updates, `{a:2, b:1, c:3}`). Every replica took a different path up, but all arrived at the same top, because the lattice's least-upper-bound structure guarantees a unique meeting point. This is the geometric meaning of convergence, and the trace is a concrete instance of it — the abstract lattice theorem playing out in specific numbers.

**Step 9 — Contrast with a broken (non-CRDT) merge.** To appreciate what the G-counter's design buys, retrace with a *naive* counter that stores only the total. a=2, b=1, c=3. Merge a and b by max: max(2,1) = 2 — b's increment is *already lost*. Merge with c by max: max(2,3) = 3 — a's and b's increments are lost, leaving 3 instead of 6. And the duplicate merge (a merges b again) would, under a *summing* naive merge, double-count. So the naive counter loses increments (with max) or double-counts (with sum), diverging from the correct 6, while the G-counter — by partitioning per replica and merging by max — preserves all six increments and is safe under duplication. This side-by-side trace is the most convincing demonstration of *why* the G-counter's per-replica-plus-max design is necessary: the naive alternatives fail on exactly the concurrent-and-duplicated conditions that the G-counter handles correctly. Tracing both, and watching the naive one fail where the G-counter succeeds, cements the core CRDT insight in a way abstract argument cannot.

---

## 7c. Real-world case studies

Each case study maps a production system onto the CRDT machinery. Try to name the CRDT type or mechanism before reading the explanation; that mapping from a real system back to G-counters, OR-sets, version vectors, and the mergeable-versus-constrained boundary is the mark of genuine understanding. The five case studies span the breadth of CRDT application — Riak (database data types), Redis (multi-region active-active), Yjs/Automerge (client-side collaborative editing), Dynamo (the historical version-vector ancestor), and the uniqueness-constraint negative case (where CRDTs *don't* fit) — so together they show both where CRDTs succeed across the stack and, crucially, where their boundary lies.

### Case study 1 — Riak's CRDT data types

Riak is the production system that most directly embodies this file, offering CRDTs as first-class, built-in data types (Riak calls them "Riak Data Types"): counters, sets, maps, registers, and flags, all with automatic, correct merge. Riak's motivation was exactly the problem this file addresses: as a Dynamo descendant, Riak's leaderless replication permits concurrent writes, and early Riak surfaced conflicting *siblings* to the application to resolve — correct but burdensome and error-prone. By adding CRDT data types, Riak moved conflict resolution from a developer responsibility (handle siblings correctly, easy to get wrong) to a system guarantee (use a Riak counter or set, and merge is automatic and provably convergent). A Riak counter is a PN-counter; a Riak set is an OR-set; a Riak map composes these. Riak is the clearest demonstration of the complete leaderless stack — tunable quorums (file 03) for read consistency plus CRDTs (this file) for write conflict resolution — delivering strong eventual consistency without burdening the application. It is the reference implementation of "eventual consistency done right."

Riak's evolution from "surface siblings" to "built-in CRDTs" is a microcosm of the field's maturation and a strong argument for CRDTs as *productized* primitives. Early Riak was philosophically correct — it did not silently lose data (unlike LWW), instead surfacing all concurrent versions for the application to resolve — but this correctness came at a heavy usability cost: developers had to write sibling-resolution logic, which many got wrong (leading to ballooning sibling counts or ad hoc lossy resolution). By packaging the correct resolution *into the data types themselves*, Riak made the correct thing the *easy* thing, which is the hallmark of good API design. This arc — from "here are your conflicts, resolve them" to "use these types and resolution is automatic and correct" — is exactly the value CRDTs add over raw version-vector siblings, and Riak's decision to invest in CRDT data types validates that the theory of this file translates into a genuine, productizable usability and correctness improvement over the sibling-surfacing approach Dynamo pioneered.

### Case study 2 — Redis Enterprise active-active geo-replication

Redis Enterprise's active-active geo-replication (based on the "CRDB" — Conflict-free Replicated Database — technology) uses CRDTs to let *multiple regions accept writes simultaneously* and merge concurrent cross-region writes automatically. Each Redis data type (strings, counters, sets, hashes, sorted sets) is backed by a CRDT so that, for example, a counter incremented concurrently in three regions converges to the correct sum (a G/PN-counter), and a set with concurrent adds in different regions converges to the union (an OR-set). This is the multi-region active-active application of §2.4: without CRDTs, active-active Redis would have to serialize writes through one region (defeating the purpose) or use LWW (losing concurrent updates). With CRDTs, each region is a full write leader with local latency, and cross-region merge just works. Redis's choice to build active-active on CRDTs is a strong production validation of CRDTs as the enabling technology for multi-region active-active databases, and it shows CRDTs applied not to a niche use case but to one of the most widely-used data stores in the world.

What is particularly instructive about Redis's CRDT approach is how it maps *familiar* data types (the Redis strings, counters, sets, hashes, sorted sets that developers already use) onto CRDTs *transparently*, so that developers get active-active geo-replication without changing their code or learning CRDT theory. A Redis counter behaves like a counter; behind the scenes it is a CRDT that merges concurrent cross-region increments correctly. This transparency is the ideal end state for CRDTs: the developer thinks in ordinary data types, and the CRDT machinery handles convergence invisibly. It is the same goal Riak's data types pursue and that Automerge pursues for documents — hiding the CRDT complexity behind familiar abstractions. Redis's achievement of transparent CRDT-backed active-active for its everyday data types shows that CRDTs can be *infrastructure* (invisible to application developers) rather than a specialized concern, which is what will drive their broad adoption as multi-region and offline-first requirements become standard.

### Case study 3 — Collaborative editing with Yjs and Automerge

Yjs and Automerge are the two most prominent CRDT libraries powering real-time collaborative and local-first applications, bringing sequence CRDTs (§1.10) to the browser and mobile. Yjs uses an optimized sequence CRDT to support collaborative text and rich-text editing (used by editors, whiteboards, and design tools), delivering instant local edits with guaranteed convergence — dozens of users can edit the same document simultaneously, and all converge to the identical result. Automerge takes a broader approach, providing a general-purpose CRDT document (a JSON-like structure of nested maps, lists, counters, and text) with automatic merge, targeting local-first applications where each device works offline and merges on reconnection. Both demonstrate CRDTs at their most demanding — concurrent ordered insertion, the hardest CRDT problem — solved via dense unique identifiers, and both are the technology behind the local-first software movement (§2.3). They show that CRDTs are not just a database backend concern but a client-side application technology, increasingly essential as collaborative and offline-capable apps proliferate.

The rise of client-side CRDT libraries marks a significant shift in where CRDTs live and who uses them. Originally CRDTs were a *database* concern (Dynamo, Riak, Redis) — infrastructure that backend engineers configured. Yjs and Automerge move CRDTs to the *client*, into the browser and mobile app, where *application* developers use them directly to build collaborative and offline features. This shift matters because it puts CRDT-powered convergence in the hands of the developers building user-facing features, enabling a whole class of "local-first" applications where the client is a full replica that works offline and syncs peer-to-peer or through a simple relay, rather than depending on a central authoritative server. The local-first vision — software that is fast (local), collaborative (CRDT merge), and works offline (device as replica) — is enabled precisely by these client-side CRDT libraries, and their maturation is why local-first is moving from research vision to practical reality. Understanding that CRDTs now span from database backends to browser clients is understanding the full breadth of where conflict-free convergence is applied today.

### Case study 4 — Amazon Dynamo's shopping cart and version vectors

Amazon Dynamo (2007) is the ancestor of CRDT-based conflict resolution, and its shopping cart is the canonical motivating example. Dynamo's leaderless replication accepts cart writes even during failures (availability über alles), which permits concurrent writes to the same cart on different replicas. Dynamo detects these with *version vectors* (§1.3) and, when it finds concurrent writes, surfaces *both* versions (siblings) to the application. For the shopping cart specifically, Amazon's resolution logic *merged* the concurrent versions by taking the *union* of cart items — which is exactly a G-set (or OR-set) CRDT semantics applied by hand. The famous consequence was the "resurrecting deleted item" anomaly: because the merge biased toward keeping items (union), a removed item could reappear if a concurrent write re-added it — Amazon judged that a re-appearing item (minor annoyance) was better than a lost item (lost revenue). This is a pre-formalization CRDT: Dynamo hand-rolled the union-merge that CRDTs later systematized, and its resurrecting-item behavior is exactly the "add wins" semantics that OR-sets provide correctly. Dynamo is the historical bridge from ad hoc conflict resolution to the principled CRDTs this file develops.

The resurrecting-deleted-item anomaly is worth dwelling on because it shows *why* the OR-set's sophistication is needed. Dynamo's cart used a simple union merge (essentially a G-set): concurrent adds combine (good), but a *remove* concurrent with an *add* loses to the add, because a plain union has no way to express "this item was removed" — so the removed item, if concurrently re-added or present in another replica's version, reappears. This is exactly the concurrent add/remove case that the 2P-set handles badly (permanent tombstone) and the OR-set handles well (add wins via unobserved tags, but a remove that *observed* the add does suppress it). Dynamo, predating the OR-set, could not distinguish "this item was deliberately removed" from "this item was never added here," so it erred toward keeping items (a business decision: annoying reappearance beats lost revenue). Had Dynamo used an OR-set, the remove would have correctly suppressed the specific observed add while letting genuinely-concurrent adds survive — the precise, correct semantics. Dynamo's anomaly is thus the concrete motivation for the OR-set's existence: it is what happens when you use the too-simple set CRDT (union/G-set) for data that needs the sophisticated one (OR-set).

### Case study 5 — CRDTs where they don't fit: the uniqueness constraint

An instructive negative case study is what happens when CRDTs are applied to *non-mergeable* data, illustrating §1.12's boundary. Consider a system enforcing unique usernames, and imagine (wrongly) modeling the set of claimed usernames as an OR-set CRDT. Two users concurrently claim "alice" on different replicas; the OR-set merges both claims (union of tags), so *both* claims succeed — a uniqueness violation, a double-claim. The CRDT *converged* (both replicas agree the set contains two "alice" claims), but it converged to a state that *violates the application's invariant*, because uniqueness is a *non-mergeable constraint*: concurrent claims genuinely conflict and one *must* be rejected, which no merge can do. This case study shows the hard limit of CRDTs — they resolve mergeable conflicts, not genuine constraint conflicts — and it motivates the hybrid architecture: use a CRDT for the mergeable data (the user's profile, their tags) but *consensus* (a linearizable compare-and-set, Phase 4) for the uniqueness constraint (the username claim). Recognizing which data is mergeable and which is constraint-bound is the key judgment, and misapplying CRDTs to constraints — as this case study warns — produces convergence that is nonetheless incorrect.

The subtle danger illustrated here is that the failure is *silent and looks like success*: the CRDT converges (both replicas agree the username set contains two "alice" claims), so all the usual health signals are green — no divergence, no error, no crash. Only the *application invariant* (uniqueness) is violated, and nothing in the CRDT machinery detects that, because CRDTs guarantee convergence, not invariant preservation. This is why misapplying CRDTs to constraints is so insidious: it does not fail loudly like a crash; it *succeeds at the wrong thing*, converging to a state that violates a constraint the CRDT was never designed to enforce. The lesson is that convergence and invariant-preservation are different guarantees: a CRDT gives the former, consensus gives the latter for constraints, and confusing them — assuming that a converging CRDT also preserves your constraints — is exactly how double-bookings and duplicate usernames reach production. Always ask whether your data has *invariants that concurrent updates could violate*, and if so, no CRDT can protect them — you need coordination.

The reason this negative case is included as a full case study, rather than a footnote, is that knowing where a tool *does not* apply is as important as knowing where it does — and CRDT enthusiasm makes the uniqueness-constraint misapplication a genuinely common production mistake. A team that has just discovered CRDTs and their coordination-free availability is tempted to model *everything* as a CRDT, and the uniqueness constraint is the trap they fall into: a set of claimed usernames *looks* like a set, so an OR-set *looks* like the right tool, and it converges beautifully in every test (which never triggers the concurrent-claim-on-different-replicas timing). The mistake surfaces only in production, as duplicate usernames or double-booked seats, and by then it is a data-integrity incident. Studying this negative case up front — internalizing that "looks like a set/counter" is not the same as "is mergeable," and that invariants require coordination no matter the data shape — inoculates against the most common way CRDT knowledge is misapplied. The complete mental model is therefore two-sided: CRDTs for mergeable data (most data, case studies 1-4), and *never* CRDTs for invariant-bound data (case study 5), with consensus reserved for the latter.

Taken together, the five case studies trace both the reach and the boundary of CRDTs. Cases 1 through 4 show CRDTs succeeding across the entire stack — database data types (Riak), multi-region active-active (Redis), client-side collaboration (Yjs/Automerge), and the historical origin (Dynamo) — demonstrating that conflict-free convergence is applicable from backend infrastructure to browser clients, wherever data is mergeable. Case 5 draws the hard line: where data has invariants that concurrent updates could violate, no CRDT applies, and coordination is mandatory. The mark of genuine mastery is holding both truths at once — reaching for a CRDT confidently for the large mergeable majority (and knowing which library or type fits), while recognizing instantly the constraint-bound minority that needs consensus instead. That two-sided judgment, exercised across real systems, is exactly what these case studies are meant to build, and it is the practical culmination of the entire consistency-and-replication phase.

---

## 8. Common pitfalls & gotchas

The pitfalls below are ordered roughly from most common to most subtle. Many produce silent data loss, divergence, or constraint violations rather than crashes. Notice how many stem from misunderstanding what CRDTs can and cannot do, or from getting the merge properties subtly wrong. The two root causes to watch for are *misjudging the mergeable-versus-constrained boundary* (using CRDTs where consensus is needed, or LWW where a CRDT is needed) and *getting the merge properties or metadata subtly wrong* (a merge that isn't idempotent, metadata that grows unboundedly). Guarding against these two categories — right tool for the data's semantics, and correct/bounded merge — prevents the majority of real-world CRDT failures.

1. **Using LWW for mergeable data.** LWW silently discards a concurrent write. For data where concurrent updates should combine (carts, sets, collaborative fields), use a CRDT that *merges* instead of an LWW that *discards*. Reserve LWW for data where losing a concurrent write is genuinely fine.

2. **Trusting wall-clock timestamps for LWW ordering.** Clock skew means the "higher timestamp" write may not be the one that truly happened later, so LWW can discard the wrong write. Use logical or hybrid logical clocks, and prefer a merging CRDT over LWW where possible.

3. **Writing custom merge logic without the three properties.** A merge that is not commutative, associative, and idempotent will diverge under the reordering and duplication a real network produces. Verify all three properties (test them, as in §5.7) before trusting a custom merge.

4. **Applying CRDTs to non-mergeable constraints.** CRDTs merge concurrent updates; they cannot enforce uniqueness or single-winner constraints (a CRDT set of username claims lets *both* concurrent claims succeed). Use consensus for constraints, CRDTs for mergeable data.

5. **Forgetting that grow-only CRDTs never forget.** G-counters, PN-counters, 2P-sets, and OR-sets accumulate metadata proportional to *total operations*, not current value. For high-churn data, this unbounded growth is a real cost; use garbage collection or delta-state CRDTs.

6. **Using a 2P-set when you need re-add.** The 2P-set's tombstones are permanent, so a removed element can never be re-added. If your data needs remove-and-re-add, use an OR-set, not a 2P-set.

7. **Assuming operation-based CRDTs tolerate duplicate delivery.** Applying an operation is not idempotent by default, so a duplicated operation corrupts the state. Operation-based CRDTs need reliable, exactly-once-ish (or deduplicated) delivery; state-based CRDTs are more forgiving.

8. **Comparing CRDT states with equality when they should merge.** Two replicas of a CRDT may hold different *representations* (different metadata) that are *semantically equal*; comparing raw state can wrongly report divergence. Compare the *value* (the read function's output), or merge and check convergence.

9. **Sending full state when delta-state would do.** Naive state-based CRDTs send the entire state on every sync, which is expensive for large CRDTs. Use delta-state CRDTs (send only the changed portion) to bound message size while keeping state-based robustness.

10. **Ignoring the LWW-register's loss in a "register" abstraction.** An LWW-register looks like a simple value holder, but it silently loses concurrent writes. If concurrent writes to the value must be preserved, use an MV-register (keep all) or a richer CRDT, not an LWW-register.

11. **Not garbage-collecting tombstones/tags.** OR-set tags and 2P-set tombstones accumulate; without garbage collection (safely, once all replicas have seen the removal), they grow unboundedly. Garbage collection is subtle (must not remove a tag a lagging replica still needs) but necessary for long-lived CRDTs.

12. **Assuming CRDTs give linearizability.** CRDTs give strong *eventual* consistency (converge to a well-defined value), not linearizability (a single real-time order). Concurrent updates merge rather than being ordered in real time. For linearizability, use consensus.

13. **Mismatching state-based and operation-based across replicas.** All replicas of a CRDT must use the *same* family and merge/apply logic; mixing a state-based replica with an operation-based one, or differing merge implementations, breaks convergence. Ensure uniform CRDT logic across all replicas.

14. **Overlooking that CRDT convergence assumes eventual delivery.** CRDTs converge *if* replicas eventually exchange states/operations. A replica that is *permanently* partitioned never converges (there is no message to merge). CRDTs guarantee convergence given eventual connectivity, not despite permanent isolation.

15. **Confusing "converged" with "correct for the application."** A CRDT guarantees all replicas reach the *same* value, but that value is only correct if the CRDT's merge semantics match what the application wants. An LWW-register converges (all agree on the surviving write) yet is wrong for a cart (it discarded items); an OR-set converges yet is wrong if the application actually needed remove to win over concurrent add (add-wins versus remove-wins is a semantic choice). Always check that the *specific* convergence semantics — not just "it converges" — match the application's intent, because two CRDTs can both converge to *different* values from the same operations, and only one may be what you want.

16. **Letting client-side CRDT replicas accumulate unbounded history.** In local-first and collaborative apps, each client is a full CRDT replica, and naive implementations retain the entire operation history or all tombstones forever, so a long-lived document's metadata grows without bound and eventually dominates storage and sync cost. Production libraries (Automerge, Yjs) invest heavily in compaction, run-length encoding of identifiers, and safe history pruning precisely to bound this. If you build on CRDTs for long-lived client-side data, plan for metadata compaction from the start rather than discovering the growth problem after documents have accumulated months of edits.

The unifying lesson: most CRDT pitfalls come from either misjudging the mergeable-versus-constrained boundary (using CRDTs where consensus is needed, or LWW where a CRDT is needed) or getting the merge properties/metadata subtly wrong. Knowing exactly what CRDTs guarantee (convergence for mergeable data via order-independent merge), what they cost (metadata growth), and what they cannot do (constraints, linearizability) prevents the large majority of real-world CRDT failures.

---

## 9. Best practices & when to use vs. not

Good CRDT practice is about matching the data's semantics to the right approach — CRDT for mergeable data, consensus for constraints, LWW only where loss is fine — and using proven CRDT primitives rather than custom merge logic. The guidance below distills the file into actionable rules. The governing principle is *match the mechanism to the data's semantics*: ask "should concurrent updates combine, or should one win/be rejected?" for each piece of data, and route mergeable data to CRDTs (the simplest that fits), constraint-bound data to consensus, and only genuinely-loss-tolerant data to LWW. This semantic-matching discipline, applied per data type, is what produces a system that is correct (right resolution everywhere) and efficient (coordination only where truly needed).

### 9.1 Use a CRDT when…
- The data has *mergeable* semantics: concurrent updates should *combine*, not one *winning* (counters, sets, maps, collaborative documents).
- You need high availability and low latency (accept writes anywhere, anytime, even offline).
- You are building collaborative, offline-first, or multi-region-active-active systems.
- You want convergence *guaranteed* by the data type rather than hoped-for or hand-coded.

CRDTs are the right tool whenever the data is mergeable and you value availability — which describes a large fraction of application data. The key test is "should concurrent updates combine or should one win?" If combine (both increments count, both adds appear), a CRDT is ideal: it converges correctly with no coordination, giving availability and correctness together. Reach for the *simplest* CRDT that fits (G-counter over PN-counter if you never decrement; G-set over OR-set if you never remove) to minimize metadata cost, and *compose* CRDTs (a map of CRDTs) for complex application state rather than inventing new merges.

A practical way to identify mergeable data is to imagine two users making the two concurrent updates and ask, "what would both users *expect* to happen?" If both would expect their updates to *coexist* (I added milk, you added eggs — we both expect both in the cart), the data is mergeable and wants a CRDT. If one would expect their update to *win* or the other's to be *rejected* (I booked the last seat, you booked the last seat — one of us must be told no), the data is constraint-bound and wants coordination. This "what would both users expect?" test is more reliable than trying to classify data abstractly, because it grounds the mergeable-versus-constrained question in concrete user expectations. Most collaborative and accumulative data passes the "both coexist" test (carts, tags, likes, documents) and is a CRDT fit; most scarcity and uniqueness data fails it (seats, usernames, inventory) and needs consensus.

### 9.2 Use version vectors + application resolution when…
- The data is not cleanly mergeable by a standard CRDT, but you cannot afford LWW's data loss.
- The application has domain knowledge to resolve concurrent versions correctly.
- You want to detect concurrency precisely (siblings) and handle each conflict with custom logic.

Version vectors are the middle ground between LWW (lossy) and CRDTs (automatic but requires mergeable semantics): they *detect* concurrency and surface siblings, letting the application resolve with domain knowledge. Use them when the resolution needs application-specific logic that no standard CRDT provides — but be aware this puts the resolution burden (and its correctness) on the application, which is why CRDTs (automatic, proven) are preferred where they fit. Dynamo and early Riak used this approach before CRDTs matured; today, prefer a CRDT if one fits, and fall back to version-vector siblings only when it does not.

The cautionary lesson from Dynamo and early Riak is that sibling-surfacing, though correct, is a *usability trap*: developers frequently mishandle siblings, leading to unbounded sibling accumulation or ad hoc lossy resolution that reintroduces the data loss version vectors were meant to prevent. So even when you must use version-vector siblings (because no standard CRDT fits), invest in getting the resolution logic right and *tested*, treating it with the same rigor as a custom CRDT merge (verify order-independence). Better still, ask whether your application-specific data could be *expressed* as a composition of standard CRDTs — often data that seems to need custom resolution can be modeled as a map of counters, sets, and registers, each with proven merge, avoiding the sibling-handling burden entirely. The progression from "surface siblings, resolve manually" to "model as composed CRDTs, resolve automatically" is exactly Riak's history, and preferring the latter wherever possible is the mature choice.

### 9.3 Use LWW when…
- Losing a concurrent write is genuinely harmless (a "last seen" timestamp, a status message, a cache entry).
- Simplicity matters and the data does not need concurrent updates preserved.
- You use logical/hybrid clocks (not wall clocks) to mitigate skew.

LWW is a valid, simple choice — but *only* when discarding a concurrent write is acceptable, which is a narrower set of cases than its popularity suggests. Be honest about whether the data tolerates loss: a status message overwriting a concurrent status message is fine; a cart item overwriting a concurrent cart item is not. When LWW is appropriate, use logical or hybrid logical clocks rather than wall clocks to avoid skew-induced arbitrary loss. And document that LWW is in use, because its silent data loss is a property future maintainers must know about.

The "narrower than its popularity suggests" point deserves emphasis, because LWW is the *default* in many systems and libraries, so teams often use it *by inertia* rather than by deliberate choice — and inherit its data loss for data that could not tolerate it. The discipline is to treat LWW as an *opt-in for genuinely-loss-tolerant data*, not a default for everything. When you find LWW being used, ask "was this a deliberate decision that this data tolerates losing concurrent writes, or a default no one examined?" — and if the latter, examine whether the data is actually mergeable (in which case switch to a CRDT). Many production data-loss bugs trace to LWW-by-default on data that needed merging, so scrutinizing LWW usage — is it deliberate and appropriate, or inherited and dangerous? — is a high-value audit. The single most common CRDT-adjacent mistake is not misusing CRDTs but *failing to use them where LWW's default loss was silently corrupting mergeable data*.

### 9.4 Use consensus (not CRDTs) when…
- The data has *non-mergeable* constraints: uniqueness, single-winner, "only one can succeed."
- An invariant spans multiple keys and cannot be maintained by independent per-key CRDTs.
- You need linearizability (a single real-time order), which CRDTs do not provide.

Consensus is the fallback for the data CRDTs cannot handle: genuine constraints where concurrent updates conflict and one *must* be rejected. Using a CRDT here gives wrong results (double-bookings, duplicate usernames) because no merge can enforce a constraint. Recognize the signature — "only one of these concurrent updates can succeed" — and use consensus (a linearizable compare-and-set) for exactly those operations, while using CRDTs for the mergeable rest. This hybrid — CRDTs for the mergeable majority, consensus for the constrained minority — is the mature architecture.

It is worth noting that even constraint-bound operations can often be *structured* to minimize the coordination they need, keeping most of the system CRDT-based. For example, instead of coordinating *every* inventory operation, you might use consensus only for the final "reserve the last unit" decision while tracking the count with a PN-counter (a CRDT) most of the time, coordinating only when the count approaches zero (where the constraint actually bites). Or you might partition a constraint so that each partition is uncontended (each user reserves from their own allocation, a CRDT, and only cross-allocation borrowing needs coordination). These techniques — coordinate only at the constraint boundary, partition to reduce contention — let you shrink the coordinated fraction toward the theoretical minimum, keeping the availability benefits of CRDTs for as much of the system as possible. The art is not just "CRDT or consensus?" per data type but "how can I structure this constraint so that coordination is needed as rarely as possible?", pushing the boundary toward the coordination-free side wherever the semantics allow.

### 9.5 Tips
- **Choose the simplest CRDT that fits** to minimize metadata (G-counter over PN-counter, G-set over OR-set, when the extra capability is unneeded).
- **Compose CRDTs** (maps of CRDTs) for complex state rather than inventing new merges.
- **Use proven CRDT libraries** (Yjs, Automerge, Riak data types) rather than hand-rolling, to inherit correct convergence.
- **Prefer delta-state CRDTs** for large states to bound message size while keeping state-based robustness.
- **Garbage-collect tombstones and tags** (safely, once all replicas have seen removals) to bound metadata growth.
- **Use logical/hybrid clocks, not wall clocks**, wherever timestamps order anything (LWW-register).
- **Test the three merge properties** (commutativity, associativity, idempotence) for any custom CRDT before trusting it.
- **Classify data as mergeable or constraint-bound** and route each to CRDTs or consensus respectively.
- **Compare CRDT *values*, not raw states**, when checking convergence, since equal values can have different representations.
- **Ensure uniform CRDT logic** (same family, same merge) across all replicas.

These tips distill the accumulated experience of teams building CRDT-based systems, and nearly every one addresses a specific pitfall from §8. The unifying thread is that CRDTs are powerful but require *deliberate* choices — the right type (simplest that fits), the right family (state versus operation), proven implementations (libraries over hand-rolling), bounded metadata (garbage collection, delta-state), and the right mechanism for the data's semantics (CRDT for mergeable, consensus for constraints). Follow them and you inherit CRDTs' convergence guarantees while avoiding their costs and boundaries; ignore them and you risk the silent data loss, metadata bloat, or constraint violations that the pitfalls catalog. The tips are, in effect, the operational discipline that turns CRDTs' theoretical correctness into practical, sustainable systems.

### 9.6 A decision checklist
When handling concurrent updates, walk this sequence. First, *do concurrent updates to this data conflict in a way that requires rejecting one (a constraint)?* If yes, use consensus, not a CRDT. Second, *should concurrent updates combine (mergeable)?* If yes, use a CRDT — the simplest that fits. Third, *is the data not cleanly mergeable by a standard CRDT, but loss is unacceptable?* If so, version vectors plus application resolution. Fourth, *is losing a concurrent write genuinely harmless?* If yes, LWW (with logical clocks) is acceptable. This four-question pass routes each piece of data to the right conflict-resolution approach.

The order of the questions is deliberate and important. Checking for *constraints first* (question one) is crucial because a constraint rules out all the merging approaches — no CRDT, no sibling resolution, and no LWW can enforce "only one wins," so if the data is constraint-bound you must recognize it immediately and use consensus, before considering any merge. Only after ruling out constraints do you ask whether the data is mergeable (question two, the CRDT case), then fall back to sibling resolution (question three) or LWW (question four) as the mergeability and loss-tolerance decrease. Asking the constraint question last would be a mistake, because you might reach for a CRDT (mergeable-looking) and only later discover the constraint it violates. Constraint-first, then mergeability, then loss-tolerance is the sequence that routes each piece of data correctly, and it prevents the most dangerous error — using a coordination-free approach (CRDT, LWW) on data that actually needed coordination.

### 9.7 Operating CRDT-based systems over time
Beyond design, CRDT systems demand ongoing attention to metadata growth and convergence health. Monitor the *size* of CRDT metadata (counter maps, set tags, tombstones) and ensure garbage collection keeps it bounded — unbounded growth is the most common CRDT operational problem. Monitor convergence (are replicas actually exchanging states/operations and converging?), since CRDTs converge only given eventual delivery, and a stuck replication path silently prevents convergence. Watch for representation bloat in long-lived CRDTs and apply delta-state or compaction techniques. The CRDT's correctness is guaranteed by its algebra, but its *operational health* — bounded metadata, actual convergence — requires the same monitoring discipline as any distributed system, and neglecting it turns a theoretically-correct CRDT into a practically-problematic one.

### 9.8 Verifying CRDTs before you trust them
The single highest-leverage practice for any CRDT you did not get from a proven library is *property-based testing of convergence* (§5.7). Generate random sequences of operations, apply them to multiple simulated replicas in *random orders* with *random duplication and reordering* of the exchanged states, merge the replicas in *random pairings*, and assert that all replicas end at the *same value*. This directly exercises the network misbehavior (reorder, duplicate, delay) that breaks incorrect merges, and it will catch a merge that violates commutativity, associativity, or idempotence far more reliably than example-based tests, which apply operations in a fixed order and thus never trigger the failure. Treat "converges under random operation orders and random merge sequences" as the acceptance criterion for any custom CRDT.

Complement the convergence property test with a *semantics* test that pins down the *specific* value the CRDT should converge to, not merely that it converges. Convergence-only tests would pass for an LWW-register used as a cart (it converges — to the wrong value), so you additionally need tests asserting the application-meaningful outcome: after concurrent adds, *both* items are present; after an add-wins OR-set sees concurrent add and remove, the element is *present*; and so on. This two-layer testing — convergence (all replicas agree) plus semantics (they agree on the *right* value) — mirrors the file's recurring lesson that convergence is necessary but not sufficient, and it is the testing discipline that catches both classes of CRDT bug: the divergence bugs (wrong algebra) and the wrong-value bugs (wrong semantics for the application).

Finally, run these tests under a *deterministic simulation* with a seeded random source (per the project's simulation-testing convention) so that any failure is exactly reproducible from its seed. Distributed convergence bugs are notoriously timing-dependent, and a non-deterministic test that fails once and then passes is nearly useless for debugging; a seeded deterministic simulation turns "it diverged sometimes" into "it diverges on seed 4172, here is the exact operation and merge sequence," which is the difference between an unfixable flake and a tractable bug. Determinism plus property-based coverage plus semantic assertions is the complete verification recipe for a CRDT you intend to depend on.

---

## 10. Glossary

The terms below recur throughout CRDT literature and libraries. Attach to each both a picture (the lattice or a specific type's merge) and the guarantee or limitation it relates to. A term you can define but cannot connect to *both* its convergence property (why it works) and its semantic behavior (what it does with concurrent updates) is not yet fully yours — the distinction between convergence and semantics, which the LWW-register and 2P-set entries illustrate, is exactly the kind of nuance that separates recognizing CRDT vocabulary from understanding it.

| Term | Definition |
|---|---|
| **Conflict-free Replicated Data Type (CRDT)** | A data type whose concurrent updates merge automatically and converge deterministically |
| **Strong eventual consistency (SEC)** | Replicas with the same update set are in the same state, order-independently |
| **State-based CRDT (CvRDT)** | Communicates full state; merge forms a semilattice (commutative, assoc, idempotent) |
| **Operation-based CRDT (CmRDT)** | Communicates operations; concurrent operations must commute |
| **Merge (join)** | The operation combining two CRDT states into their least upper bound |
| **Join-semilattice** | A partial order where any two elements have a least upper bound |
| **Commutativity** | merge(a,b) = merge(b,a); defends against message reordering |
| **Associativity** | merge(merge(a,b),c) = merge(a,merge(b,c)); defends against regrouping |
| **Idempotence** | merge(a,a) = a; defends against message duplication |
| **Last-write-wins (LWW)** | Resolve conflicts by keeping the higher-timestamp value (lossy) |
| **Version vector** | Per-replica counters detecting concurrent vs. causally-ordered writes |
| **Sibling** | One of multiple concurrent versions surfaced for resolution |
| **G-counter** | Grow-only counter: per-replica counts, merge by element-wise max |
| **PN-counter** | Increment/decrement counter: two G-counters (P, N) |
| **G-set** | Grow-only set: add only, merge by union |
| **2P-set** | Two-phase set: add/remove via tombstones; no re-add |
| **OR-set** | Observed-remove set: add/remove/re-add via unique tags |
| **LWW-register** | Single-value register resolving by highest timestamp (lossy) |
| **MV-register** | Multi-value register keeping all concurrent values |
| **Sequence CRDT** | Ordered-list CRDT for collaborative editing (RGA, Logoot, etc.) |
| **Tombstone** | A marker recording a removal (2P-set) |
| **Tag** | A unique identifier per add (OR-set) enabling correct remove/re-add |
| **Delta-state CRDT** | State-based CRDT sending only the changed portion to bound message size |
| **Monotonic** | Only moving up the lattice (updates never decrease the state) |
| **CALM theorem** | Consistency As Logical Monotonicity: monotone computations need no coordination |

Revisit this glossary alongside file 03 (quorums, which produce the concurrent writes CRDTs resolve) and Phase 4 (consensus, the fallback for non-mergeable constraints). The terms commutativity, associativity, and idempotence are the convergence vocabulary; the type names (G-counter, OR-set, etc.) are the toolkit vocabulary. Command of both — the properties that guarantee convergence and the types that embody them — is command of CRDTs.

---

## 11. Further reading

- **Shapiro, Preguiça, Baquero, Zawirski (2011), "Conflict-free Replicated Data Types"** — The foundational paper that formalized and named CRDTs; the source of the theory in §1.
- **Shapiro et al. (2011), "A comprehensive study of Convergent and Commutative Replicated Data Types"** — The longer technical report cataloging the standard types.
- **DeCandia et al. (2007), "Dynamo: Amazon's Highly Available Key-value Store"** — Version vectors and sibling resolution, the CRDT ancestor (case study 4).
- **Preguiça et al. (2018), "Conflict-free Replicated Data Types: An Overview"** — An accessible survey of CRDTs and their applications.
- **Almeida, Shoker, Baquero (2018), "Delta State Replicated Data Types"** — Delta-state CRDTs that bound message size.
- **Kleppmann & Beresford (2017), "A Conflict-Free Replicated JSON Datatype"** — The theory behind Automerge (case study 3).
- **Hellerstein & Alvaro (2020), "Keeping CALM: When Distributed Consistency is Easy"** — The CALM theorem on coordination-free computation (§2.8).
- **The Yjs and Automerge documentation** — Practical sequence CRDTs for collaborative and local-first apps (case study 3).
- **The Riak Data Types documentation** — Production CRDTs (counters, sets, maps) (case study 1).
- **"Local-first software" (Kleppmann et al., 2019)** — The vision of offline-first apps built on CRDTs (§2.3).
- **Kleppmann (2017), "Designing Data-Intensive Applications", Chapter 5** — Practitioner treatment of conflict resolution and CRDTs.

Use this list by goal. For the *foundations*, the Shapiro et al. 2011 papers are essential — they formalize CRDTs and prove convergence. For *practitioner intuition*, Kleppmann's DDIA Chapter 5 is the best starting point, and the Preguiça overview is an accessible survey. For *the deep theory of coordination-free computation*, the CALM theorem paper connects CRDTs to the broader question of when coordination is avoidable. For *practice*, the Yjs, Automerge, and Riak documentation ground the theory in real libraries you can use. And for the *historical bridge*, the Dynamo paper shows the version-vector-and-siblings approach that CRDTs later systematized. A good path: read this file, then Kleppmann's DDIA Chapter 5 for practitioner framing, then the Shapiro et al. 2011 CRDT paper for the theory, then experiment with Yjs or Automerge to see sequence CRDTs in action.

For those interested in the frontier, two directions reward further reading. First, *delta-state CRDTs* (the Almeida et al. paper) address the practical message-size problem of state-based CRDTs and are increasingly the form used in production, so understanding them bridges the theory to real deployment. Second, the *local-first software* essay (Kleppmann et al.) articulates the broader vision that CRDTs enable — software that is fast, collaborative, and works offline, with the client as a full replica — which is where much of the excitement about CRDTs now lives. Together with the sequence-CRDT work behind Yjs and Automerge (the Kleppmann JSON CRDT paper), these show CRDTs moving from database backends into a foundational client-side application technology. Reading in this direction connects the algebra of §1 to the applications that are making CRDTs mainstream, and it is where the field is most actively advancing.

---

## 12. Test your understanding

Work these without looking back first. The questions escalate from conceptual (do you understand *why* CRDTs converge and where their boundary lies?), through applied (can you *choose and use* the right CRDT for a scenario?), to interview (can you *design* a conflict-resolution architecture with the mergeable-versus-constrained judgment?) and advanced (can you *prove* convergence from the lattice and connect to the CALM theorem?). Resist peeking at the answers until you have committed to your own; the struggle to prove convergence or to classify data as mergeable versus constrained is where the deepest understanding forms.

### Conceptual questions

The conceptual questions test whether you understand *why* CRDTs converge and where their boundary lies — the properties, the lattice, and the mergeable-versus-constrained distinction.

1. State the three algebraic properties a state-based CRDT merge must satisfy, and explain which network behavior each defends against.

<details><summary>Answer</summary>
Commutativity (merge(a,b) = merge(b,a)) defends against message *reordering* — the result is the same regardless of which replica's state arrives first. Associativity (merge(merge(a,b),c) = merge(a,merge(b,c))) defends against *regrouping* — any merge-tree shape (imposed by network topology) gives the same result. Idempotence (merge(a,a) = a) defends against *duplication* — receiving and merging the same state twice is harmless. Together they guarantee convergence under any delivery (reorder, regroup, duplicate), which is strong eventual consistency.
</details>

The reason this is the very first question is that these three properties are the conceptual core of the entire file: every CRDT type, every convergence guarantee, and every merge you might design reduces to satisfying them. If you can state each property *and* name the specific network misbehavior it neutralizes, you understand *why* CRDTs work rather than merely *that* they work, and you can evaluate any candidate merge by checking it against this three-item list. A common partial answer names the properties but cannot connect them to network behavior; the connection (commutativity↔reorder, associativity↔regroup, idempotence↔duplicate) is what turns abstract algebra into an operational understanding of why the properties are exactly the right ones for an asynchronous, lossy, duplicating network.

2. Why does the G-counter avoid the lost-update problem that a naive shared counter suffers?

<details><summary>Answer</summary>
A naive counter stores a single total; two replicas both incrementing it to 11 merge (by max) to 11, losing one increment. The G-counter instead partitions updates *per replica*: each replica increments *only its own* position in a count vector. Concurrent increments on different replicas touch *different* positions, so the element-wise-max merge preserves *both* — no increment is lost. The value is the sum of all per-replica counts. The key is partitioning updates so they never overwrite each other, making the max-merge lossless.
</details>

The G-counter's per-replica partitioning is the single most transferable idea in the whole file, worth extracting as a general technique: *when concurrent updates would overwrite each other on shared state, give each writer its own private region and combine the regions on read*. This "partition the state so writers never collide, then aggregate" pattern reappears everywhere — the PN-counter's separate P and N counters, the OR-set's per-add unique tags, and version vectors' per-node entries all apply it. Recognizing this pattern lets you *design* new conflict-free structures, not just use the standard ones: faced with any "concurrent writers clobber each other" problem, ask "can I partition the state per writer and aggregate on read?", and if so you have a conflict-free design. The G-counter is the simplest, clearest instance of this deep and widely-applicable idea.

3. Explain why the 2P-set cannot re-add a removed element, and how the OR-set solves this.

<details><summary>Answer</summary>
The 2P-set keeps a permanent tombstone set; an element is present if it is in the add-set but *not* the tombstone-set. Once removed (tombstoned), "not in tombstone-set" is forever false, so it can never be present again — no re-add. The OR-set solves this by tagging each add with a *unique* identifier and removing only *observed* tags. A re-add creates a *new* tag not in the removed set, so the element becomes present again. The unique-tag mechanism also makes concurrent add/remove resolve as "add wins" (the concurrent add's tag was not observed by the remove, so it survives).
</details>

The progression from 2P-set to OR-set illustrates the general CRDT design move of *enriching the state to gain capability*: the 2P-set's limitation (no re-add) is not a bug to be patched but a fundamental consequence of its impoverished state (a set can only be tombstoned, not distinguished across add-instances), and the fix is to *carry more information* — unique tags per add — that lets the merge make finer distinctions. This is a recurring pattern: when a simple CRDT cannot express a needed distinction (this add versus that add, this remove observed which adds), the solution is a richer state that encodes the distinction, at the cost of more metadata. Understanding this — that capability and metadata trade off, and that you buy capability by enriching state — lets you reason about *why* the more capable CRDTs cost more and *when* the extra capability (and cost) is warranted.

4. What is the difference between eventual consistency and strong eventual consistency, and how do CRDTs provide the latter?

<details><summary>Answer</summary>
Eventual consistency promises replicas converge to *some* value if writes stop, but says nothing about *which* value (it could be lossy or arbitrary). Strong eventual consistency (SEC) adds: any two replicas that have received the *same set* of updates are in the *same state*, *independent of the order* they received them — a deterministic, order-independent convergence. CRDTs provide SEC because their merge is commutative, associative, and idempotent (state-based) or their operations commute (operation-based), which mathematically guarantees that the same update set yields the same state regardless of delivery order. SEC is "eventual consistency done right."
</details>

The practical significance of the SEC-versus-eventual distinction is that it is the difference between a *guarantee* and a *hope*. Plain eventual consistency, as often implemented (for example with last-write-wins), converges but may converge to a lossy or effectively-arbitrary value, so "it will be consistent eventually" is true yet unsatisfying — consistent on *what* value? SEC removes the ambiguity: given the same updates, the value is *determined*, and it is determined by the CRDT's semantics (union for a set, sum for a counter), which you chose to match the application. So SEC is what makes eventual consistency *usable* for real data: you know not just that replicas will agree but *what* they will agree on, and you chose that outcome deliberately. This is why "strong eventual consistency" — not plain eventual consistency — is the guarantee CRDTs are prized for, and articulating the distinction is a reliable signal that a candidate genuinely understands what CRDTs provide over naive eventual consistency.

### Applied questions

The applied questions test whether you can *choose and use* the right CRDT for a scenario and reason about its behavior under concurrency.

5. You need a replicated counter that can go up and down and must never lose an update. Which CRDT, and how does it work?

<details><summary>Answer</summary>
A PN-counter. It maintains two G-counters: P (increments) and N (decrements). To increment the value, increment P; to decrement, increment N. The value is P's sum minus N's sum. Because both P and N are grow-only G-counters (each per-replica-partitioned and merged by element-wise max), no increment or decrement is ever lost — concurrent updates touch different positions and the merge preserves all. The trade-off is unbounded metadata (P and N only grow, even if the value oscillates), so for high-churn counters, consider garbage collection or accept the metadata cost.

The elegant trick worth appreciating in the PN-counter is *how it turns a non-monotonic operation (decrement) into a monotonic one*. Decrement, applied directly to a count, moves the value *down*, which violates the monotonicity that convergence requires (Q9). The PN-counter sidesteps this by not decrementing anything: a "decrement" is recorded as an *increment* of the separate N counter, so both underlying counters only ever grow (monotonic), and the *value* — computed as P minus N on read — can still go down without any stored quantity going down. This "encode the down-operation as growth of a separate up-only counter, and take the difference on read" trick is the general recipe for making non-monotonic operations CRDT-friendly, and it directly connects to the CALM insight (Q10): decrement is not inherently non-monotonic; it can be *reformulated* monotonically, which is precisely why a coordination-free decrementable counter is possible. Recognizing this reformulation trick — separate the increases and decreases into two monotonic streams, combine on read — is a powerful general technique for CRDT design.
</details>

6. Two users concurrently edit a shared set of tags: one adds "urgent," the other removes "draft." How does an OR-set resolve this, and would LWW be acceptable?

<details><summary>Answer</summary>
The OR-set resolves this correctly with *no loss*: the two operations touch different elements (add "urgent," remove "draft"), so the merge (union of tag sets) keeps "urgent" added and "draft" removed — both intents preserved. Even if they concurrently operated on the *same* element (one adds x, the other removes x), the OR-set gives "add wins" (the concurrent add's tag survives). LWW would be *unacceptable* here if the whole set were stored as one LWW value: it would keep one user's version and *discard* the other's entire edit — losing either the "urgent" add or the "draft" remove. The OR-set merges both; LWW discards one. Use the OR-set.
</details>

The critical subtlety this question probes is the *granularity* of the LWW comparison. LWW is catastrophic here only if applied to the *whole set as one value* — then one user's entire edit overwrites the other's. If instead you applied LWW *per element* (each tag independently an LWW-flag: present/absent with a timestamp), the two edits touch *different* elements and would *not* clobber each other, and even the same-element concurrent add/remove would resolve deterministically (by timestamp) rather than losing an unrelated edit. This reveals a general and often-missed point: the *granularity* at which you apply a conflict-resolution strategy dramatically changes its behavior — coarse-grained LWW (whole object) loses far more than fine-grained LWW (per field/element). The OR-set is still preferable (it gives principled add-wins semantics without relying on clocks), but the lesson that *granularity matters as much as the strategy* is a valuable general insight: many "LWW lost my data" incidents are really "LWW applied at too coarse a granularity" incidents, fixable by resolving conflicts per field rather than per whole object.

7. Design the conflict resolution for a collaborative to-do list app that works offline. What CRDTs would you use for the list and for each item's "completed" flag?

<details><summary>Answer</summary>
Use an *OR-set* (or a sequence CRDT if order matters) for the *list of items*, so concurrent adds and removes of items across offline devices merge correctly with add/remove semantics and re-add support. For each item's *completed flag*, use an *LWW-register* or an *enable-wins/disable-wins flag CRDT* depending on desired semantics (e.g., "completed wins" so marking done takes precedence). Compose these into a *CRDT map* (item id → item CRDT). Each device works offline, accumulating changes to the OR-set and the flags, and on reconnection the map merges key-wise, the OR-set merges the item membership, and the flags merge — all converging to a well-defined shared to-do list with no lost items and no merge prompts. This is exactly the local-first pattern (§2.3) that Automerge implements.
</details>

Notice that this answer surfaces a *semantic choice* that has no single correct answer: for the completed flag, should "completed wins" or "uncompleted wins" when one device marks an item done while another marks it not-done concurrently? Both are legitimate; the right choice depends on what the *product* wants (arguably "completed wins" is friendlier, since an accidentally-uncompleted item is more annoying than an accidentally-completed one). The deeper lesson is that CRDT design is not purely mechanical: once you have identified the data as mergeable, you often still must *choose the convergence semantics* (add-wins versus remove-wins, completed-wins versus not), and that choice is a product decision the CRDT then enforces consistently. A strong answer names this choice explicitly rather than picking one silently, because recognizing that mergeable data can still have *multiple valid merge semantics* — and that selecting among them is a deliberate design act — is a mark of real CRDT fluency beyond just knowing the types.

### Interview questions

The interview questions test whether you can *design and justify* a conflict-resolution architecture, including the mergeable-versus-constrained judgment.

8. You are designing a multi-region e-commerce system. For the shopping cart, product inventory (must not oversell), and product reviews, choose a conflict-resolution approach for each and justify.

<details><summary>Answer</summary>
Use *different* approaches per data type based on mergeability. **Shopping cart**: mergeable (concurrent adds should combine), so use an *OR-set* (or a map of item→quantity CRDTs) — concurrent adds across regions merge by union, no lost items, biasing toward keeping adds (the Dynamo cart lesson). **Product inventory** (must not oversell): a *non-mergeable constraint* — two concurrent purchases of the last item *cannot* both succeed, and no CRDT can enforce "don't go negative," so use *consensus* (a linearizable decrement-if-positive, or reserve-via-compare-and-set) for the inventory decrement, serializing purchases and rejecting the over-sell. **Product reviews**: mergeable (concurrent reviews from different users should all appear), so use a *G-set* or *OR-set* of reviews — union merges them all, no loss. This hybrid — CRDTs for mergeable cart and reviews, consensus for the inventory constraint — is the mature architecture, applying each mechanism where its semantics fit. The key judgment is recognizing inventory as constraint-bound (needs coordination) while cart and reviews are mergeable (CRDTs suffice).
</details>

What distinguishes a strong answer to this interview question from a weak one is not naming the CRDT types but *justifying the per-data-item classification* — explicitly identifying inventory as the one constraint-bound item (needs consensus) and cart and reviews as mergeable (CRDTs suffice), and explaining *why* (concurrent purchases of the last unit genuinely conflict; concurrent cart adds and reviews genuinely coexist). A candidate who says "use CRDTs for everything" has missed the constraint (and would ship an overselling bug); a candidate who says "use consensus for everything" has missed the availability opportunity (and would ship a needlessly slow, partition-intolerant cart). The right answer demonstrates the *per-item* discipline that is the whole point of the phase: run the mergeable-versus-constrained test on each piece of data separately, and route each to the mechanism its semantics demand. Interviewers use this question precisely because it cannot be answered well without that discipline, which is the practical skill the material is meant to build.

### Advanced / stretch questions

The advanced questions push toward proofs and the theoretical frontier — the lattice foundation and the coordination-free boundary.

9. Prove that a state-based CRDT whose merge is a join-semilattice's least-upper-bound operation converges, and explain the role of monotonic updates.

<details><summary>Answer</summary>
Model each replica's state as an element of a join-semilattice (a partial order where any two elements have a least upper bound, the join). The merge is the join. Updates are *monotonic*: each update moves the state to a *higher* element (a G-counter increment increases a count; a G-set add enlarges the set). Now consider replicas exchanging and merging states. Each replica's state is the join of the updates it has seen; the join is commutative, associative, and idempotent (semilattice properties), so the order and grouping of merges do not matter, and duplicates are harmless. As replicas exchange states, each replica's state ascends toward the join of *all* updates in the system — the least upper bound of the entire update set. Because this least upper bound is *unique* (a defining property of the lattice), every replica that has seen the same update set converges to the *same* state — that unique least upper bound. Monotonic updates are essential: if an update could move the state *down*, the states would not form an ascending sequence converging to a unique top, and convergence would fail (which is exactly why decrement cannot be a direct G-counter operation and must be encoded via the PN-counter's two grow-only counters).
</details>

The payoff of this proof is that it reduces the entire question "will my CRDT converge?" to two checkable conditions: *is the state a semilattice under merge?* and *are all updates monotonic (ascending)?* If both hold, convergence follows by the argument above — no case analysis over delivery orders is needed, because the lattice algebra already accounts for all of them. This is why the lattice framing is not merely elegant but *practical*: it gives you a two-item checklist that, once satisfied, guarantees convergence with mathematical certainty, replacing the impossible task of testing all delivery orderings with the tractable task of verifying two algebraic properties. Being able to reproduce this proof — and, more importantly, to *use* its two conditions as a design test — is the deepest level of CRDT understanding, because it lets you certify a *new* CRDT correct rather than only recognizing the standard ones.

10. Explain the CALM theorem's claim about coordination and how CRDTs relate to it.

<details><summary>Answer</summary>
The CALM theorem (Consistency As Logical Monotonicity, Hellerstein and Alvaro) states that a distributed computation can be implemented *without coordination* (consistently, with any message order) *if and only if* it is *monotonic* — meaning that receiving more inputs only ever *adds* to the output, never *retracts* a previous output. Monotonic computations (set union, counting, "has this ever been true?") are coordination-free; non-monotonic ones (set difference, "is this the maximum so far?", counting *distinct* with later deletions) require coordination. CRDTs are the practical embodiment of the monotonic, coordination-free side: their updates move monotonically up a lattice, so they compute correctly without coordination. The theorem thus explains *why* CRDTs can be coordination-free (they are monotonic) and *where* the boundary lies (non-monotonic operations — like enforcing a uniqueness constraint, which must *retract* a duplicate — need coordination, which is exactly why §1.12's constraints require consensus, not CRDTs). CALM is the deep theoretical statement of the mergeable-versus-constrained boundary this file draws practically.
</details>

The reason CALM is the natural final question is that it elevates the file's central practical distinction — mergeable versus constrained — to a *theorem* with an *iff*. The file argues operationally that mergeable data needs no coordination and constrained data does; CALM proves that the precise dividing line is *monotonicity*, and that it is not just sufficient but *necessary* (the "only if" direction means non-monotonic computations *provably cannot* be coordination-free, so no cleverer CRDT will ever avoid coordination for a genuine constraint). This is why understanding CALM is the capstone: it tells you the mergeable-versus-constrained boundary is not a heuristic or a current-technology limitation but a *fundamental* one, grounded in the logic of monotonicity. A candidate who connects CRDTs to CALM demonstrates that they grasp not just how CRDTs work but *why their boundary is exactly where it is and cannot be moved* — which is the difference between knowing the tool and knowing its theoretical limits.

---

## 13. Hands-on exercises

Reading builds recognition; implementing builds understanding. Do these in Python or Go, and test convergence under out-of-order, duplicated merges (the adversarial conditions CRDTs must survive). The exercises progress from the canonical G-counter through the sophisticated OR-set to a composed collaborative document — the same build-up from primitive to composed application state that the file traces. The single most valuable habit these exercises build is *testing convergence under adversarial conditions*: merge in every order, duplicate merges, diverge for long periods, and assert convergence holds every time. That adversarial testing is how you verify a CRDT is actually correct, and the final exercise — deliberately *breaking* a CRDT on constraint data — cements the crucial mergeable-versus-constrained boundary by showing where CRDTs stop working.

### Exercise 1 — Starter: implement and test a G-counter
Implement the G-counter (§5.3) and write a test that increments it on several replicas concurrently, merges them in *every possible order* (all permutations), and asserts they all converge to the same value with no increment lost. *Why this matters:* this is the canonical first CRDT, and testing all merge orders makes the order-independence (convergence) concrete. Extend it to verify the three properties directly (§5.7).

### Exercise 2 — Intermediate: implement the OR-set and demonstrate add-wins
Implement the OR-set (§5.6) and demonstrate that a concurrent add and remove of the same element resolves as "add wins," and that remove-and-re-add works (unlike the 2P-set). *Why this matters:* the OR-set is the sophisticated set CRDT, and implementing its unique-tag mechanism reveals how correct add/remove concurrency is achieved. Extend by implementing the 2P-set too and showing its re-add failure, to appreciate why the OR-set's complexity is necessary.

### Exercise 3 — Intermediate: build a PN-counter by composition
Implement the PN-counter (§5.4) by composing two G-counters, and demonstrate concurrent increments and decrements converging correctly. *Why this matters:* this teaches the composition pattern — build complex CRDTs from simple ones — that is how real CRDTs are constructed. Extend by measuring the metadata growth as operations accumulate, to see the unbounded-metadata limitation firsthand.

### Exercise 4 — Advanced: verify CRDT properties and lattice structure
Write a property-based test (using all permutations, or a property-testing library) that verifies a CRDT's merge is commutative, associative, and idempotent, and that it forms a lattice (merge is the least upper bound). Apply it to the G-counter, G-set, and OR-set. *Why this matters:* this turns the convergence *proof* into executable *verification*, and it is the practical way to check a custom CRDT is correct before trusting it. It also builds the habit of thinking about convergence as a provable property, not a hope.

### Exercise 5 — Project: a collaborative document with composed CRDTs
Build a simplified collaborative document as a CRDT map (§5.10) whose values are CRDTs: a title (LWW-register), a set of tags (OR-set), a like counter (PN-counter), and (stretch) a text body (a simple sequence CRDT). Simulate multiple replicas editing concurrently and offline, then merging, and verify the document converges correctly with no lost edits. *Why this matters:* this capstone integrates the whole file — composition, multiple CRDT types, offline merge, convergence — and mirrors how real collaborative and local-first apps (Automerge, Yjs) are built. Pay attention to which fields need which CRDT (mergeable set for tags, LWW for a single title, counter for likes) and to testing convergence under adversarial merge orders and long offline divergence.

### Exercise 6 — Bonus: find where a CRDT breaks (the constraint case)
Take your OR-set and try to use it to enforce a uniqueness constraint (e.g., unique usernames): let two replicas concurrently add the same username, merge, and observe that *both* survive — a constraint violation. Then implement the correct solution (a consensus-backed compare-and-set, or a simulation of one) and contrast. *Why this matters:* this makes §1.12's boundary concrete by *breaking* a CRDT on non-mergeable data, which is the most memorable way to learn that CRDTs resolve mergeable conflicts but *cannot* enforce constraints. It cements the mergeable-versus-constrained judgment that determines when to use CRDTs versus consensus.

---

## 14. Common misconceptions

Each misconception below trips up even experienced engineers, usually because CRDTs' guarantees are subtle — powerful for mergeable data, but bounded. If any "wrong" version sounds reasonable, correct it before it causes a bug. The recurring theme is that CRDTs are *bounded* — they guarantee convergence (a lot) but not linearizability, they resolve mergeable conflicts (a lot) but not constraints, and they are not free (metadata, messages, delivery costs). Getting the *boundaries* right in your mental model — what CRDTs guarantee, what they cost, and what they cannot do — is the single most valuable outcome of studying them, because overstating any boundary leads directly to a class of bugs (using them for constraints, assuming linearizability, ignoring metadata growth).

### Misconception 1: CRDTs eliminate all conflicts
- ❌ **Wrong:** With CRDTs, replicas never conflict.
- ✅ **Right:** CRDTs do not prevent replicas from *diverging* (they do — replicas hold different states between merges); they guarantee that divergence *merges* to a well-defined, convergent value. "Conflict-free" means the merge resolves every divergence deterministically, not that divergence never happens. And CRDTs only resolve *mergeable* conflicts — genuine constraint conflicts (uniqueness) they cannot resolve at all.

### Misconception 2: CRDTs provide strong (linearizable) consistency
- ❌ **Wrong:** CRDTs give strong consistency, so they can replace consensus.
- ✅ **Right:** CRDTs give strong *eventual* consistency (converge to a well-defined value, order-independently), *not* linearizability (a single real-time order). Concurrent updates *merge* rather than being ordered in real time, and there is no single agreed order. For linearizability, or for constraints requiring a single winner, you need consensus, which CRDTs do not replace.

### Misconception 3: Last-write-wins is a safe default
- ❌ **Wrong:** LWW is a simple, safe way to resolve conflicts.
- ✅ **Right:** LWW *silently discards* a concurrent write — safe only when losing a concurrent update is genuinely harmless. For mergeable data (carts, sets, collaborative fields), LWW loses data invisibly, and with wall-clock timestamps it may discard the *wrong* (truly-later) write due to skew. Use a merging CRDT for mergeable data; reserve LWW for data where concurrent-write loss is acceptable, and use logical clocks even then.

### Misconception 4: A CRDT's merge can be any "reasonable" combine function
- ❌ **Wrong:** As long as my merge combines the two states sensibly, it converges.
- ✅ **Right:** Convergence requires the merge to be commutative, associative, *and* idempotent (a lattice join). A "reasonable-looking" merge that lacks any of these will *diverge* under the reordering, regrouping, or duplication a real network produces. You must verify all three properties (test them) — intuition is not enough, because the human mind does not naturally check all orderings and duplications.

### Misconception 5: CRDTs are free (no cost)
- ❌ **Wrong:** CRDTs give convergence with no downside.
- ✅ **Right:** CRDTs have real costs: metadata that grows with operations (G-counters, OR-set tags, tombstones accumulate, sometimes unboundedly without garbage collection), larger messages (state-based, mitigated by delta-state), and delivery requirements (operation-based needs reliable, deduplicated delivery). They also *cannot* handle non-mergeable constraints. CRDTs are powerful and often the right choice for mergeable data, but "convergence for free" ignores the metadata, message, and applicability costs that using them well requires managing.

---

## 15. Summary and connections

CRDTs are the mechanism that makes eventual consistency *correct*, and this file developed both the theory and the practice. The problem, left unsolved by files 02 and 03, is that multi-leader and leaderless replication *permit* concurrent writes that quorums do not order — leaving divergent versions to resolve. The three answers are: *detect* with version vectors (and surface siblings), *choose* with last-write-wins (simple but silently lossy), or *merge* with CRDTs (automatic, correct, coordination-free). CRDTs — the main event — are data types whose merge is commutative, associative, and idempotent (state-based, forming a lattice join) or whose operations commute (operation-based), which *mathematically guarantees* convergence to a well-defined value regardless of message order, grouping, or duplication. This is strong eventual consistency: replicas with the same update set reach the same state, order-independently. The standard toolkit — G-counter, PN-counter, G-set, 2P-set, OR-set, LWW/MV-register, sequence CRDTs — plus the composition pattern (maps of CRDTs) covers most application data, and the three algebraic properties (each defending against one thing the network does to messages) are the theoretical foundation.

The connections complete the phase. **Backward to file 03:** the concurrent writes that quorums leave as unresolved siblings are exactly what CRDTs merge — Riak's combination of tunable quorums (file 03) and CRDT data types (this file) is the complete leaderless stack delivering strong eventual consistency. **Backward to file 02:** the multi-leader conflict problem is resolved by CRDTs, enabling active-active multi-region and offline-first systems. **Backward to file 01:** CRDTs provide strong *eventual* consistency, the "done right" form of the weakest model in the hierarchy, turning eventual consistency from a liability into a well-defined, convergent asset. **Forward to Phase 4:** CRDTs are the coordination-*free* answer to concurrent writes; consensus is the coordination-*full* answer, needed for the non-mergeable constraints (uniqueness, single-winner) that CRDTs cannot handle — and the mature architecture uses both, CRDTs for the mergeable majority and consensus for the constrained minority. This CRDTs-versus-consensus boundary, formalized by the CALM theorem (monotonic computations need no coordination), is the culminating insight of the consistency-and-replication phase.

A second idea worth carrying is the *convergence-versus-semantics* distinction that recurs throughout the file. A CRDT guarantees *convergence* (all replicas reach the same value), but convergence to the *right* value depends on the type's *semantics* — the G-counter converges to the correct sum (good semantics), while the LWW-register and 2P-set converge to lossy or surprising values (convergent but often wrong semantics). So "it's a CRDT, so it's correct" is a fallacy: choosing a CRDT means choosing both convergence (which all CRDTs provide) *and* the right merge semantics (which only the appropriate type provides for your data). This is why the file spends so much effort distinguishing the types — G-set versus 2P-set versus OR-set, LWW-register versus MV-register — because they differ not in *whether* they converge but in *what they converge to*, and matching the semantics to your data's needs is as important as getting convergence at all.

If you take away one idea, let it be the *mergeable-versus-constrained* judgment. CRDTs are extraordinarily powerful for *mergeable* data — where concurrent updates should combine, and an order-independent merge converges them correctly with no coordination, giving availability and correctness together. But they are the *wrong* tool for *non-mergeable constraints* — where concurrent updates genuinely conflict and one must be rejected, which requires coordination (consensus). The design skill that this file builds, and that completes the phase, is classifying each piece of data as mergeable (use a CRDT — the simplest that fits, composed as needed) or constraint-bound (use consensus), and applying each mechanism where it fits. Master this judgment, and the convergence discipline that makes CRDTs work (a lattice with a monotonic update and a join merge, or commuting operations), and you can build the collaborative, offline-first, and multi-region-active-active systems that define modern distributed applications — with eventual consistency that is not a hope but a theorem.

---

## 16. Notation / quick reference

Consistent notation prevents confusion; the conventions used throughout this file are collected here for quick reference.

- **CRDT** — Conflict-free Replicated Data Type.
- **CvRDT / CmRDT** — state-based (convergent) / operation-based (commutative) CRDT.
- **SEC** — strong eventual consistency (same updates ⇒ same state, order-independent).
- **merge / join (⊔)** — the operation combining two states into their least upper bound.
- **≤** — the lattice partial order (a ≤ b means a is "below" b, e.g., subset or component-wise ≤).
- **LWW** — last-write-wins conflict resolution (lossy).
- **VV** — version vector (map replica-id → counter) for concurrency detection.
- **G-counter / PN-counter** — grow-only / positive-negative counter.
- **G-set / 2P-set / OR-set** — grow-only / two-phase / observed-remove set.
- **LWW-register / MV-register** — single-value register (last-write-wins / multi-value).
- **The three properties** — commutativity, associativity, idempotence (the semilattice merge requirements).

A quick reference for the core ideas: **the three properties** (commutative, associative, idempotent) defend against the three things networks do (reorder, regroup, duplicate), together guaranteeing convergence = **SEC**. **The merge is a lattice join** (least upper bound); **updates are monotonic** (move up the lattice). **CRDTs handle mergeable data** coordination-free; **consensus handles non-mergeable constraints**. And the type-selection rule: pick the *simplest* CRDT that fits (grow-only if you never reverse; full-featured only when you need remove/decrement/re-add), and *compose* CRDTs (maps of CRDTs) for complex state.

Keep the "three properties ↔ three network behaviors" mapping (§6.1) and the CRDTs-versus-consensus spectrum (§6.5) handy; they are the two mental models that answer most CRDT questions. The single most important skill is the mergeable-versus-constrained judgment — given a piece of data, decide whether concurrent updates should *combine* (CRDT) or one must *win/be rejected* (consensus), because that judgment determines the entire conflict-resolution architecture.

A final compression to carry: CRDTs make eventual consistency *correct* by structuring data so that concurrent updates *merge* rather than *conflict*, guaranteed by a commutative-associative-idempotent merge (a lattice join) or by commuting operations. They deliver strong eventual consistency (same updates ⇒ same state, order-independent) coordination-free, for *mergeable* data. Use the *simplest* CRDT that fits, *compose* them for complex state, and reserve *consensus* for the *non-mergeable constraints* CRDTs cannot handle. Remember that convergence is not the same as correct semantics (LWW-register and 2P-set converge but often wrongly), and that CRDTs are powerful but bounded (not linearizable, not free of metadata cost, not for constraints). Those principles, plus the mergeable-versus-constrained judgment and the design recipe (build a lattice with a monotonic update and a join merge, or use commuting operations), are enough to build the collaborative, offline-first, and multi-region-active-active systems that CRDTs uniquely enable.

## 17. Quick self-assessment checklist

Before considering this topic mastered, confirm you can do each of the following from memory. If any item is shaky, revisit the corresponding section — the numbers in parentheses point you there. The two most important items are the first (the three properties and what each defends against) and the eighth (the mergeable-versus-constrained boundary): the former is why CRDTs work, the latter is when to use them, and together they are the conceptual core. If those two are solid, the specific types and their trade-offs tend to follow.

- State the three merge properties and the network behavior each defends against (§1.5, §6.1).
- Explain why the G-counter avoids lost updates via per-replica partitioning (§1.7, §6.3).
- Describe the lattice/join view and why monotonic updates guarantee convergence (§1.6, §12 Q9).
- Explain the 2P-set's re-add failure and how the OR-set fixes it with unique tags (§1.9, §5.6).
- Compare state-based and operation-based CRDTs and when each fits (§1.11, §4.2).
- Explain last-write-wins' data-loss danger and the clock-skew hazard (§1.2, §14).
- Choose the right CRDT for a given data type (counter, set, register, sequence) (§1.9–1.10, §4.3).
- State the mergeable-versus-constrained boundary and when to use consensus instead (§1.12, §4.4).
- Explain strong eventual consistency and how CRDTs provide it (§1.4, §12 Q4).
- Relate CRDTs to the CALM theorem and coordination-free computation (§2.8, §12 Q10).

If you can do all ten fluently — especially the three properties, the lattice view, and the mergeable-versus-constrained judgment — you have the working understanding this file aims to build, and you have completed the consistency-and-replication phase: you can now specify consistency (file 01), choose a replication strategy (file 02), tune quorums (file 03), and resolve conflicts with CRDTs (this file), and you are ready for the coordination-full answer — consensus — in Phase 4.

Stepping back, it is worth appreciating what this phase has assembled. File 01 gave you the vocabulary of *guarantees* (the consistency hierarchy); file 02 gave you the *mechanisms* that deliver copies (replication strategies); file 03 gave you the *tuning* that trades consistency for availability (quorums); and this file gave you the *resolution* that makes the weakest guarantee correct (CRDTs). The arc is from specification, through mechanism, to tuning, to conflict resolution — a complete toolkit for building replicated systems that are available, low-latency, and correct. The one piece that remains is the *coordination-full* answer for the data that CRDTs cannot handle — consensus — which Phase 4 provides. With the consistency-and-replication phase complete, you can reason about any replicated store's guarantees, choose its strategy and quorum tuning, and resolve its conflicts correctly, which is the foundational competence for nearly all of distributed data systems. Consensus, next, adds the ability to *coordinate* where coordination is unavoidable, completing the picture.

There is one final synthesis worth stating explicitly, because it ties the whole phase together into a single decision procedure. Faced with any piece of replicated data, ask three questions in order. First: *what consistency does this operation actually need?* (file 01 — most operations need less than you think, and per-operation choice is the lever). Second: *given that need, what replication strategy and quorum tuning deliver it?* (files 02 and 03 — single-leader for a global order, leaderless with R+W>N for tunable strong-ish reads, multi-leader or leaderless-with-merge for availability). Third: *for the concurrent writes this admits, is the data mergeable or constraint-bound?* (this file — mergeable data gets a CRDT and needs no coordination; constraint-bound data needs consensus). Those three questions, answered in order, take you from a vague "we have some data to replicate" to a precise, justified design: a consistency level, a replication topology, a quorum configuration, and a conflict-resolution mechanism, each chosen for a reason you can defend. That decision procedure — not any single algorithm — is the real deliverable of the consistency-and-replication phase, and being able to run it fluently for any piece of data is what it means to have mastered this material.

A closing caution keeps that decision procedure honest: the answers are per-data-item, not per-system. The single most common mistake this phase guards against is treating consistency, replication, and conflict resolution as *system-wide* choices ("our database is eventually consistent," "we use last-write-wins") when they are properly *per-operation* and *per-data-item* choices. A single application will typically have some data that needs linearizability and consensus (account balances, unique constraints), some that needs causal consistency (comment threads, social feeds), and a great deal that is mergeable and needs only a CRDT (carts, counters, collaborative documents, presence). Running the three-question procedure *per data item* — rather than picking one answer for the whole system — is what produces designs that are correct where they must be and cheap where they can be. That per-item discipline, applied consistently, is the mark of an engineer who has internalized this phase rather than merely memorized its vocabulary, and it is the note on which the consistency-and-replication material rightly ends.


