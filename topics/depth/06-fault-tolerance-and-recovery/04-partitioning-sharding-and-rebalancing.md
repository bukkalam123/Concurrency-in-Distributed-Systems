# 04 — Partitioning, Sharding, and Rebalancing

> **Mental model:** Imagine a gigantic library whose collection has grown far beyond what any single building can hold. You cannot simply buy a bigger building forever — walls, floors, and budgets impose hard limits. Instead you open many branch libraries across the city and split the collection among them. *Partitioning* is the discipline of deciding which books go to which branch, how a reader finds the branch that holds the book they want, and — crucially — how you reorganize the collection when you open a new branch without shutting the whole city's libraries down for a week. Sharding is the same idea applied to data: you break one enormous dataset into many smaller, independently managed pieces so that both storage and load spread across many machines.

> **A second analogy:** Think of a coat-check at a huge concert. If there were one clerk (one machine), the line would stretch out the door — that clerk is a bottleneck. So you install ten coat-check windows and give each window a range of ticket numbers, or you hash the ticket number to pick a window. When a patron returns, they need a way to find *which* window holds their coat — that is request routing. And when the crowd doubles and you add ten more windows mid-show, you must move only a fair share of coats to the new windows rather than dumping every coat on the floor and re-sorting all of them from scratch. The clever schemes in this chapter — consistent hashing, virtual nodes, rendezvous hashing — are all about moving as *few* coats as possible when the number of windows changes.

### Prerequisites

- **Hashing fundamentals** — what a hash function does, uniformity, avalanche behavior, and why a good hash spreads inputs evenly across an output range.
- **Replication basics** — leaders, followers, and quorums (covered in earlier chapters); you should understand that a *copy* of data is different from a *piece* of data.
- **Big-O and basic probability** — expectation, variance, and the intuition behind the balls-into-bins model, because load balance is fundamentally a probability question.
- **Failure models and resilience patterns** — from file `01` in this chapter: crash-stop vs. crash-recovery, failure detection, and why timeouts are ambiguous.
- **Distributed transactions** — from file `02`: two-phase commit and the difficulty of atomic operations that span more than one machine.
- **Checkpointing, logging, and recovery** — from file `03`: how a single node durably persists and restores its own state.

### Builds toward

- **Cross-shard transactions** — once data is split across shards, a single logical operation may need to touch several shards atomically, which forces you back into the two-phase-commit and saga territory of file `02`.
- **Elastic scaling and autoscaling** — the ability to add and remove capacity in response to load rests entirely on cheap, safe rebalancing.
- **Geo-distribution and locality** — partitioning by region, and the interplay between where data lives and where it is read.
- **Load-aware placement and hot-spot mitigation** — advanced schemes that combine partitioning with real-time load feedback.

This chapter sits at the heart of horizontal scalability. Replication (making copies) answers the question *"how do we survive a machine dying and serve more reads?"*, while partitioning (splitting the whole) answers the orthogonal question *"how do we store and serve more data and writes than one machine can handle?"*. Real systems combine both: every partition is itself replicated. The subtle, failure-prone, and interview-favorite part of partitioning is not the initial split — it is the *rebalancing*: what happens when the set of machines changes. We will spend most of our energy there, and we will prove, not merely assert, why the naive approach (`hash(key) % N`) is catastrophic and why consistent hashing and its cousins are not.

---

## 1. What is it?

### 1.1 Why partition at all, and partitioning vs. replication

Partitioning (also called *sharding*) is the act of splitting a large dataset into smaller subsets called *partitions* (or *shards*, *regions*, *tablets*, *vBuckets* — the vocabulary varies by system), such that each partition can be stored and served by a different node. The motivation is brutally simple and physical: a single machine has a finite amount of RAM, disk, CPU, and network bandwidth. When your dataset or your request rate exceeds what one machine can hold or handle, you have exactly two choices — buy a bigger machine (vertical scaling, which hits a ceiling and gets exponentially expensive), or spread the work across many machines (horizontal scaling). Partitioning is the mechanism that makes horizontal scaling of *data* possible, because it lets ten machines each hold a tenth of the data and serve a tenth of the traffic.

The goal of partitioning is *balance*. If the data and query load were perfectly evenly spread across `N` nodes, then adding nodes would linearly increase both storage capacity and throughput, and no single node would be a bottleneck. A partition that receives disproportionately more data or traffic than its peers is called a *hot spot*, and hot spots are the enemy of scalability — a single overloaded shard caps the whole system's effective throughput even if every other shard is idle. Much of the craft of partitioning is the pursuit of even balance in the face of skewed, adversarial, and time-varying workloads.

It is essential to understand that partitioning and replication are **orthogonal** concerns that are almost always **combined** in practice. Replication stores multiple *copies* of the *same* data on different nodes, for durability (survive a node loss) and read throughput (serve reads from any copy). Partitioning stores *different* data on different nodes, for capacity and write throughput. A production system typically does both: it splits the dataset into, say, 256 partitions, and then replicates each partition three times across different nodes and racks. So a single node holds several partitions, and for each partition it may be the leader of some and a follower of others. The two techniques answer different questions and their design decisions interact, but you reason about them mostly independently.

A crisp way to remember the distinction: *replication answers "how many copies of each piece?"* while *partitioning answers "how many pieces?"*. Increasing replication improves durability and read capacity but does nothing for write capacity or total storage, because every replica must hold and apply everything. Increasing partitioning improves storage and write capacity but does nothing, by itself, for durability, because a single copy of a piece still dies with its node. Only the *combination* gives you all three properties at once — more storage, more write throughput, and survival of node loss — which is why every serious distributed datastore is a two-dimensional grid of `partitions × replicas`. Picture a table whose rows are partitions and whose columns are replica slots; each cell is a `(partition, replica)` placed on some node, and the two axes are tuned independently to hit your capacity and durability targets.

The interactions between the two axes, while secondary, are real and worth anticipating. Replica *placement* must respect partitioning: the `r` copies of a partition should sit on distinct nodes and, ideally, distinct racks and availability zones, so a single failure domain cannot take out a quorum. Rebalancing must move whole `(partition, replica)` units and preserve those placement constraints as it goes, which is more delicate than moving standalone data. And consistency protocols (quorums, `R + W > N`) operate *per partition*, so the consistency model is chosen once but enforced independently on each shard. These couplings are why a production placement engine is topology-aware rather than a naive hash: it is simultaneously solving the partitioning game and the replica-placement game on the same physical fleet.

**Formal definition (partitioning).** Given a key space `K` (all possible keys) and a set of nodes `S = {n₁, …, n_N}`, a *partitioning scheme* is a function `owner: K → S` (or, with replication factor `r`, a function `owners: K → S^r` returning `r` distinct nodes). A *good* scheme is (1) *balanced* — each node owns roughly `|K|/N` of the actually-used keys and roughly `1/N` of the load; (2) *stable* — when `S` changes, `owner` changes for as few keys as possible; and (3) *cheap to evaluate and to distribute* — computing `owner(k)` and disseminating the current `owner` map to clients must be fast and small.

It helps to separate two layers that are often conflated. The *logical* partitioning is the assignment of keys to *partitions* — an intermediate abstraction that usually does not change when nodes come and go. The *physical* placement is the assignment of partitions to *nodes* — the layer that actually moves during rebalancing. Many robust designs introduce this intermediate partition layer deliberately (fixed partitions, vnodes) precisely so that keys never change *partition*, only partitions change *host*. When you hear "a key is in partition 47, and partition 47 currently lives on node C," you are hearing this two-layer design, and it is the structural reason those systems can rebalance without touching individual keys. Keeping the two layers distinct in your head prevents a great deal of confusion when reasoning about what actually moves.

A final framing point: partitioning is fundamentally an *addressing* problem layered on top of a *balancing* problem. The addressing problem asks "given a key, which node holds it, right now, cheaply, from anywhere in the system?" — this is the routing and metadata concern of §1.11. The balancing problem asks "are data and load spread evenly, and do they stay even as the workload and the fleet evolve?" — this is the hashing, vnode, and hot-spot concern of §1.5–§1.9. Almost every design decision in this chapter is a move in one of these two games, and the very best schemes (consistent hashing with vnodes plus a watched consensus store) solve both games at once with a small, stable, cheaply-distributed map. Holding both games in mind simultaneously is what separates a scheme that looks correct on a whiteboard from one that survives a real production scale-out.

### 1.2 Key-range partitioning

The first natural strategy is *key-range partitioning*: you keep keys in sorted order and assign each partition a contiguous range of the key space, exactly like the letter-tabbed volumes of a paper encyclopedia (A–C in volume 1, D–F in volume 2, and so on). Node 1 owns keys `[aardvark, camel)`, node 2 owns `[camel, elephant)`, and so on. The boundaries need not be evenly spaced in the *alphabet*; they are chosen to balance the *actual data*, so a dataset with millions of keys starting with "s" would give the "s" range narrow boundaries and lots of partitions. Bigtable, HBase, and many B-tree-backed databases use range partitioning.

The great advantage of range partitioning is that it preserves *sort order*, which makes *range scans* efficient. If you want all events between two timestamps, or all usernames alphabetically between "m" and "n", the relevant keys live contiguously in one or a few adjacent partitions, and you can stream them in order without touching every node. This is invaluable for time-series data, analytics, and any query that says "give me everything between X and Y." Applications that rely on ordered iteration essentially require range partitioning; a hash scheme destroys the order and turns a range scan into a full fan-out.

The great danger of range partitioning is *hot spots on sequential keys*. If your key is a timestamp (or a monotonically increasing ID), then at any given moment *all* writes target the single partition that owns the current time range. That partition becomes a write hot spot while every other partition sits idle — you have accidentally serialized your writes onto one node, defeating the entire point of partitioning. The classic mitigation is to prefix the key with something high-cardinality (e.g., `sensor_id + timestamp`) so writes spread across partitions, at the cost of making a global time-range scan fan out. Range boundaries also require care: choosing them well demands knowledge of the data distribution, and a badly chosen boundary can leave one partition ten times larger than another.

Because data distributions shift over time, range-partitioned systems use *dynamic range splitting*. A partition that grows beyond a size threshold is split into two at a chosen midpoint, and the two halves can migrate to different nodes; conversely, tiny adjacent partitions can be merged. HBase and Bigtable split "tablets" automatically as they grow, and this automatic split/merge keeps partitions within a target size band as the dataset evolves. This adaptivity is a defining strength of range partitioning: the scheme reshapes itself to the data rather than forcing the data into fixed buckets.

Choosing the split point is itself an interesting problem. The naive choice — the arithmetic midpoint of the key range — is wrong when data is unevenly distributed within the range, because it may leave one half nearly empty and the other still overfull. Good implementations split at the *median key by data size*, i.e., the key such that roughly half the bytes fall on each side, which they estimate from block-level statistics or a running histogram of key sizes. This ensures each half is genuinely balanced rather than merely halving the key-space width. The same reasoning applies to merges: two adjacent partitions are merged only when their *combined* size is safely below the split threshold, with hysteresis so a partition hovering near the boundary does not thrash between splitting and merging repeatedly.

There is a deeper reason ordered storage engines and range partitioning go together. Systems built on B-trees or LSM-trees already keep keys sorted on disk, so range partitioning aligns naturally with the storage layout — a partition is simply a contiguous slice of the sorted keyspace, and a split is a cheap logical cut rather than a data reshuffle. Hash partitioning, by contrast, would scatter logically adjacent keys across the storage structure, losing the sequential-I/O benefits that make range scans fast in the first place. So the choice between range and hash partitioning is not purely about query patterns; it is entangled with the storage engine's on-disk data structure, and picking range partitioning is partly a decision to exploit an ordered engine's sequential-access strengths.

### 1.3 Hash partitioning

The second natural strategy is *hash partitioning*: you apply a hash function to the key and use the hash value to decide the partition. Because a good hash function scatters even adjacent keys (`"user1"` and `"user2"`) to wildly different hash values, hashing destroys locality and therefore spreads keys *uniformly* across partitions regardless of the input distribution. This uniformity is the whole point — it prevents the sequential-key hot spots that plague range partitioning, and it makes each partition's size and load statistically even without any knowledge of the data distribution.

The price you pay for uniformity is the *loss of efficient range queries*. Once keys are scattered by a hash, adjacent keys in the original order land on arbitrary, unrelated partitions, so "give me everything between X and Y" degenerates into a query that must fan out to *every* partition and merge the results. Some systems (like MongoDB and Cassandra's compound keys) offer a middle path: hash-partition on one column (the partition key) to spread load, but keep sort order *within* a partition on another column (the clustering key), so you get spread across shards plus ordered scans inside a shard.

A subtle and crucial point is *how* you turn a hash value into a partition assignment. The tempting, naive approach — `partition = hash(key) % N` where `N` is the number of nodes — is a trap that we dismantle in §1.4. The better approaches keep the *number of buckets* fixed and independent of the number of *nodes* (fixed-partition schemes), or map hashes onto a *ring* (consistent hashing), or compute a per-node score (rendezvous hashing). The choice of how the hash space maps to nodes is the single most consequential decision in a partitioning design, because it determines what happens during rebalancing.

**Formal note.** Let `h: K → [0, M)` be a hash function whose outputs are approximately uniform over the range `[0, M)`. Uniformity means that for any target sub-interval of width `w`, the probability that a random key hashes into it is `≈ w/M`. All of the schemes below assume such a hash. If your hash is *not* uniform — e.g., you use `id % 10` as a "hash" and your ids are all even — every downstream balance guarantee silently evaporates. Choosing a genuinely good hash (FNV, MurmurHash, xxHash, or a CRC when speed matters more than cryptographic strength) is a prerequisite, not a detail.

### 1.4 Why `hash(key) % N` is bad — the remapping catastrophe

The naive hash scheme `partition = hash(key) % N` works fine as long as `N` never changes. The catastrophe strikes the moment you add or remove a node, changing `N`. Because the modulus itself changes, the mapping is recomputed against a *different* divisor, and almost every key's assignment flips. This is not a corner case; it is the *typical* case, and it is easy to prove.

**The proof.** Suppose you go from `N` nodes to `N+1` nodes. Consider a key with hash value `h`. Before, it lived on node `h mod N`; after, it lives on node `h mod (N+1)`. The key *stays put* only if `h mod N == h mod (N+1)`. Fix a hash value `h` uniformly distributed over a large range. The fraction of hash values for which `h mod N == h mod (N+1)` is small: roughly, a key stays only when it happens to fall into the aligned overlap of the two moduli, and the probability of that is approximately `1/(N+1)` (equivalently, about `1/N` for large `N`). Therefore the *expected fraction of keys that move* is approximately `1 − 1/(N+1) = N/(N+1) ≈ (N−1)/N` for the general resize — that is, **almost all keys move**. Going from 9 nodes to 10 relocates roughly 90% of all keys; going from 99 to 100 relocates roughly 99%.

**Worked numeric example.** Take `N = 4` and the eight hash values `h = 0,1,2,3,4,5,6,7`. Under mod 4 the owners are `0,1,2,3,0,1,2,3`. Now add a node so `N = 5`; under mod 5 the owners become `0,1,2,3,4,0,1,2`. Compare position by position: `h=0` stays (0→0), `h=1` stays (1→1), `h=2` stays (2→2), `h=3` stays (3→3), but `h=4` moves (0→4), `h=5` moves (1→0), `h=6` moves (2→1), `h=7` moves (3→2). Four of eight moved here (50%), which already understates the effect for small samples; with a realistic hash spread over billions of values the fraction converges to `N/(N+1) = 4/5 = 80%`. Contrast this with the ideal: adding a 5th node to a balanced 4-node cluster *should* move only about `1/5 = 20%` of keys (the newcomer's fair share). Mod-N moves four times more data than necessary.

Why does this matter so violently in production? Every moved key is a cache miss, a disk read, and a network transfer. When 90% of your keys suddenly relocate, you get a *remapping storm*: caches everywhere are simultaneously invalidated, the backing database is hammered by a stampede of misses (a "cache stampede" or "thundering herd"), and the cluster can brown out or fall over exactly when you were trying to *add* capacity. The whole scheme punishes you for scaling up, which is precisely when you can least afford an outage. This single failure mode is the reason consistent hashing was invented.

It is worth appreciating *why* the intuition "I only added one node, surely only a little should change" is so badly wrong for `hash % N`. The mistake is treating the modulus as if it were a stable coordinate system. But `mod N` and `mod (N+1)` are *entirely different* coordinate systems: they carve the number line into different residue classes with almost no alignment between them. A key at hash value `h` isn't nudged one bucket over — it is re-projected onto a completely different grid, and its new bucket bears no relation to its old one except for a small aligned prefix. This is a structural property of modular arithmetic, not a tuning problem, and no choice of hash function or bucket ordering can rescue `hash % N`; the flaw is the `% N` itself, because the divisor is tied to the mutable node count. The only cure is to *decouple* the mapping from the node count, which is exactly what every scheme in §1.5 onward does.

The same catastrophe hits *removal*, symmetrically. Going from `N` to `N−1` nodes under `hash % N` again re-projects onto a different modulus and moves nearly everything — so a single machine *failure* would, under this scheme, trigger a cluster-wide reshuffle at the worst possible moment (you have fewer machines and one of them just died). A scheme that reshuffles the world both when you add capacity and when you lose a node is unusable for any system that expects nodes to come and go, which is to say every distributed system. Remember: nodes coming and going is not an exceptional event you can design around; in a large fleet it is a *constant background rate*, so the cost of a topology change must be small enough to absorb continuously, not merely survivable once.

### 1.5 Consistent hashing and the ring

*Consistent hashing*, introduced by Karger et al. in 1997 for distributed web caching, solves the remapping catastrophe by decoupling the number of *buckets* from the number of *nodes*. The idea is geometric. Imagine the entire output range of the hash function bent into a circle — a *ring* — so that the largest hash value wraps around to meet the smallest. Both nodes and keys are hashed onto this same ring. A node's position is `hash(node_id)`; a key's position is `hash(key)`. The rule for ownership is: **a key belongs to the first node encountered when walking clockwise from the key's position on the ring.** Equivalently, each node owns the arc of the ring between itself and its predecessor going counter-clockwise.

The magic is in what happens when the node set changes. When you *add* a node, it is hashed to some position on the ring and immediately becomes responsible for the arc between itself and its clockwise-previous node — but *only that arc*. All keys in other arcs keep their existing owners, untouched. When you *remove* a node, only the keys it owned migrate, and they all go to the single next node clockwise; every other key is unaffected. In other words, a change to the node set disturbs keys in *one region of the ring* rather than remapping the entire key space. This is the **minimal movement property**, and it is the entire reason consistent hashing exists.

**Formal definition (consistent hashing).** Let `h` be a hash into `[0, M)` viewed modulo `M` (the ring). Place each node `nᵢ` at position `h(nᵢ)`. For a key `k` at position `h(k)`, define `owner(k) = argmin over nodes n of ((h(n) − h(k)) mod M)` — i.e., the node whose position is the smallest clockwise distance ahead of the key. Ownership is thus determined entirely by relative ring positions, not by the *count* of nodes, which is what gives the scheme its stability.

Ring lookup can be made fast. Keep the node positions in a *sorted* array. To find the owner of a key at position `p`, binary-search for the smallest node position `≥ p`; if none exists (the key is past the last node), wrap around to the first node. This is `O(log V)` where `V` is the number of ring positions. In the Go implementation later in this chapter we store node hashes in a sorted `[]uint32` and use `sort.Search` for exactly this lookup, guarded by an `sync.RWMutex` so that concurrent readers and occasional topology writers never race.

Consistent hashing also gives replication almost for free, which is why Dynamo-style systems adopted it wholesale. To place `r` replicas of a key, you do not need a separate placement scheme: you simply continue walking clockwise from the key's position and collect the next `r` *distinct physical* nodes (skipping additional vnodes that belong to a node already chosen). This ordered set of `r` nodes is Dynamo's *preference list*. Because it is derived deterministically from the ring, every client and node computes the same replica set for a key without coordination, and when the topology changes the preference list shifts minimally — the same minimal-movement property that governs primary ownership also governs replica placement. The subtlety is the "distinct physical" requirement: with vnodes, the next few clockwise positions may all belong to the same physical machine, so a correct implementation must skip duplicates to avoid placing two replicas on one machine (and, better still, skip to distinct racks or availability zones for failure independence).

A practical note on the "skip to distinct physical/rack" rule: it must be applied consistently by everyone who computes the preference list — clients, coordinators, and the repair machinery — or different participants would disagree on where a key's replicas live, which would be a correctness catastrophe. Because the ring and the skip rule are both deterministic functions of the shared topology, this consistency comes for free as long as everyone uses the same topology snapshot; during a topology change, the brief disagreement is resolved the same way routing staleness is — via redirects and eventual convergence on the new map. This is another instance of the theme that a deterministic ownership function over a shared node set is what lets a distributed system agree without extra coordination.

There is one more property worth naming: *monotonicity*, in the sense of the original Karger paper. When a node is added, keys only ever move *from* an old node *to* the new node — never between two old nodes. When a node is removed, its keys move only to the single successor — no other key moves. This monotonic behavior is what makes the movement not just small but *predictable and directional*, which in turn makes the data-streaming step of a rebalance simple to reason about: the new node knows exactly which ranges to pull and from whom, and no incumbent has to renegotiate ownership with another incumbent. Monotonicity is a subtle but crucial reason consistent hashing is operationally pleasant, not merely theoretically economical.

### 1.6 The minimal-movement guarantee — a proof sketch

We now justify quantitatively *why* consistent hashing moves so little data. Consider `K` keys spread uniformly on the ring and `N` nodes also placed (via their hashes) approximately uniformly on the ring. Because both are uniform and independent, each node owns, in expectation, an arc of length `M/N`, and therefore about `K/N` keys. This is the balance claim.

**Minimal movement on addition.** Now add one node, bringing the total to `N+1`. The new node lands at a uniformly random ring position and captures exactly the keys in the arc between itself and its clockwise-next existing node. In expectation this arc — and hence the set of keys that must move — contains about `K/(N+1)` keys, because the newcomer simply carves out one fair share from the arc it landed in. **Crucially, no other key moves**: every key not in that one arc still has the same clockwise-next node it had before. So the expected fraction of keys relocated on adding the `(N+1)`-th node is `≈ 1/(N+1)`, versus the `≈ N/(N+1)` of the mod-N scheme — a difference of a factor of `N`.

**Formal statement (minimal-movement guarantee).** When the node set changes from `S` to `S'` differing by a single node, the number of keys whose owner changes is, in expectation, `Θ(K / |S|)` — proportional to one node's fair share — and every moved key moves to or from that one node. This is asymptotically optimal: *any* scheme that keeps balance must move at least `Θ(K/|S|)` keys when a node is added or removed, because the newcomer must acquire its fair share from somewhere. Consistent hashing hits that lower bound in expectation.

**Worked comparison.** With `K = 1,000,000` keys and `N = 10` nodes, adding an 11th node under mod-N moves roughly `10/11 × 1,000,000 ≈ 909,000` keys; under consistent hashing it moves roughly `1/11 × 1,000,000 ≈ 91,000` keys — a tenfold reduction. Removing a node is symmetric: consistent hashing moves only that node's `≈ K/N` keys to its single clockwise successor, while mod-N again reshuffles nearly everything. This tenfold-to-hundredfold reduction in data movement is the difference between a smooth, invisible scale-out and a cluster-wide brownout.

### 1.7 Virtual nodes (vnodes)

Naive consistent hashing has a real flaw: with only `N` random points on the ring, the arcs between them are *not* equal — some are large, some tiny, purely by the luck of where the node hashes landed. The result is *load imbalance*. Probability theory tells us that with `N` uniformly random points, the largest arc is `Θ((log N)/N)` of the ring rather than the ideal `1/N`, so the busiest node can own on the order of `log N` times its fair share. With 100 nodes that is roughly a 4–5× imbalance between the hottest and average node — unacceptable. A second problem: when a node is removed, *all* of its load dumps onto its single clockwise successor, suddenly doubling that one node's burden rather than spreading the departed load across the cluster.

The fix, used by Dynamo, Cassandra, and virtually every production system, is *virtual nodes* (vnodes, also "tokens"). Instead of placing each physical node at *one* point on the ring, you place it at *many* points — say 100 or 256 — each computed by hashing `node_id` together with a replica index (`hash("node3#0")`, `hash("node3#1")`, …). Each of these vnodes owns a small arc, and the physical node owns the *union* of its vnodes' arcs, scattered all around the ring. Because a physical node is now an average over many independent small arcs, its total load concentrates tightly around the mean: the standard deviation of load shrinks like `1/√(vnodes)`. With 256 vnodes per node, the relative load spread is only a few percent instead of a few hundred percent.

Virtual nodes also fix the removal problem. When a physical node with 256 vnodes leaves, its 256 arcs are each inherited by a *different* clockwise successor, so its load spreads across many nodes rather than crushing one neighbor. Symmetrically, when a node joins, it steals many small slices from many different nodes, so the incoming data-transfer load is shared across the cluster and the rebalance completes faster and more smoothly. This parallelism — many small transfers from many peers instead of one giant transfer from one peer — is a major operational win.

Finally, vnodes enable *heterogeneous capacity*. A physical machine with twice the RAM and disk of its peers can simply be assigned twice as many vnodes, so it owns twice the ring and twice the data — proportional to its capacity — with no special logic. This makes it trivial to run mixed-hardware clusters and to gradually decommission old, small machines. The one cost of vnodes is bookkeeping: the ring now has `N × vnodes` positions, so lookups are `O(log(N·V))` and the routing metadata is larger, but both remain cheap in practice.

How many vnodes should you choose? The `1/√(vnodes)` variance law gives the guidance. With `v` vnodes per node the relative standard deviation of load is roughly `1/√(N·v)` per node when you account for `N` nodes, so the excess imbalance of the *busiest* node shrinks quickly as `v` grows. Going from 1 to 4 vnodes roughly halves the excess; from 4 to 16 halves it again; by 128–256 the busiest node is typically within a few percent of the mean, which is where most production systems settle. Pushing far beyond a few hundred yields diminishing returns on balance while linearly inflating the ring size, the gossip payload, and the number of small ranges to stream during a rebalance — so there is a genuine sweet spot rather than "more is always better." Cassandra historically defaulted to 256 and later moved toward smaller counts (like 16) precisely because very high vnode counts made certain operations (repair, streaming, token allocation) more expensive than the marginal balance gain justified.

A subtle interaction worth flagging: vnodes and replication together affect *availability* during multiple failures. With many vnodes per node, a physical node's ranges are scattered across many ring neighbors, which spreads recovery load nicely — but it also means that the loss of *any two* physical nodes is more likely to affect *some* range's replica set, because each node participates in the replica sets of many ranges. This is a real, studied trade-off: high vnode counts improve balance and rebalancing smoothness but can slightly worsen the probability that a given multi-node failure loses a quorum for *some* partition. The mitigation is rack- and zone-aware placement so that a range's replicas never share a failure domain, which decouples the balance benefit of vnodes from the availability cost. The lesson is that vnode count is not purely a load-balancing knob; it touches durability math too, and mature designs choose it with both in view.

### 1.8 Rendezvous (highest-random-weight / HRW) hashing

*Rendezvous hashing*, also called *highest-random-weight (HRW)* hashing (Thaler & Ravishankar, 1996 — actually predating the consistent-hashing paper's publication), achieves the same minimal-movement goal by a completely different and arguably simpler mechanism, with **no ring at all**. To find the owner of a key, you compute, for *every* node, a combined hash `w = hash(key, node_id)`, and you pick the node with the **maximum** weight `w`. The winning node is the key's owner. That's the entire algorithm.

The elegance is that ownership is defined per key, independently, with no shared global ring structure to maintain. **Minimal disruption** falls out naturally: if you remove a node, only the keys for which that node had the *maximum* weight need a new owner, and each such key simply falls to its *second*-highest node — every other key keeps its top choice untouched. If you add a node, a key changes owner only if the newcomer's weight for that key beats the previous winner, which happens for exactly `≈ 1/(N+1)` of keys in expectation. So rendezvous hashing gives the same `Θ(K/N)` movement guarantee as consistent hashing.

Rendezvous hashing has some genuine advantages over consistent hashing. Load is *naturally* even without vnodes: each key independently picks a uniformly random winner among `N` nodes, so each node gets `≈ 1/N` of keys with low variance and no ring-gap problem — you get good balance for free. Weighting for heterogeneous capacity is clean: multiply or transform each node's weight by a capacity factor (there are principled weighted-HRW formulas) so a bigger node wins more keys. It also naturally yields a *ranked* list of owners for a key (top-1, top-2, top-3), which is exactly what you want for choosing replica placement.

The trade-off is *lookup cost*: a naive rendezvous lookup is `O(N)` per key because you must score every node, whereas a consistent-hash ring lookup is `O(log(N·V))`. For small-to-moderate `N` (dozens to low hundreds of nodes), the `O(N)` scan is trivially fast and rendezvous hashing is often the better, simpler choice; there are also `O(log N)` tree-structured variants (skeleton-based HRW) for very large clusters. In summary: consistent hashing wins on lookup speed at huge scale and has deep production tooling; rendezvous hashing wins on simplicity, balance-without-vnodes, and natural replica ranking. Both solve the remapping catastrophe; picking between them is an engineering judgment, not a correctness one.

Why does rendezvous hashing balance well without any vnode trickery? The reason is subtle and worth internalizing. In consistent hashing, each *node* is placed once (or a few times) on the ring, so the *arc sizes* are the random quantity, and with few placements those arcs are lumpy. In rendezvous hashing, the randomness is *per key*: each individual key independently runs a fresh `N`-way contest, and the winner of each contest is uniform over the nodes. So instead of `N` lumpy arcs shared by all keys, you have `K` independent uniform draws — and independent uniform draws into `N` bins is the classic balls-into-bins model, whose imbalance is far gentler than the arc-length model. In effect, rendezvous hashing pays a per-key `O(N)` cost and in exchange gets per-key independence, which buys balance directly; consistent hashing amortizes lookup to `O(log)` but must *reconstruct* per-key independence artificially via vnodes. Seen this way, vnodes are consistent hashing's way of *approximating* the per-key independence that rendezvous hashing has for free.

Rendezvous hashing's *weighting* story is also cleaner than it first appears. The naive "multiply the score by capacity" is subtly wrong because it distorts the distribution; the principled form transforms each node's hash into a uniform variate and then applies a capacity-weighted function (for example, `−weight / ln(uniform_hash)`), taking the max as before. The result is that a node with twice the weight wins roughly twice as many keys, *provably* and without the ring's discretization error. This makes weighted rendezvous a clean choice for heterogeneous fleets and for gradually shifting load (you can nudge weights up or down and only the boundary keys move). Combined with its natural top-k replica ranking — sort nodes by score, take the first `k` distinct ones — rendezvous hashing gives you weighted placement *and* replica selection from a single, small, stateless computation, which is why it has been quietly adopted in load balancers, CDNs, and cache fleets where `N` is modest and simplicity is prized.

### 1.9 Hot spots and skew

Even a perfectly uniform partitioning scheme cannot save you from a *skewed workload*. Uniformity guarantees that *keys* are spread evenly, but it says nothing about *access frequency*. If a single key is a "celebrity" — the account of a global pop star, a viral post, the inventory row for a flash-sale item — then all requests for that key hammer the one partition that owns it, regardless of how cleverly you hashed. This is a *hot key*, and it is the failure mode that survives good partitioning. Hashing spreads *many* keys evenly but cannot subdivide the load of *one* key; a single key is atomic under any key-based scheme.

Skew comes in several flavors. *Key skew*: a few keys hold most of the data (a power-law distribution of key sizes). *Access skew*: a few keys receive most of the traffic (the celebrity problem). *Temporal skew*: monotonic keys concentrate all *current* writes on the newest partition (the sequential-key hot spot from §1.2). Each requires different mitigation, and no single scheme addresses all three, which is why hot-spot handling is a design discipline rather than a one-line fix.

The mitigations for a hot *key* are pragmatic and often application-level. **Key salting / splitting** takes one hot key `k` and spreads it across `s` sub-keys `k#0 … k#(s−1)` by appending a random or round-robin suffix on write, so the load fans out across `s` partitions; the cost is that a *read* must now gather from all `s` sub-keys and merge, so you apply this only to the handful of keys known to be hot. **Request-level caching** puts a cache in front of the hot partition so most reads never reach it; this is extremely effective for read-heavy hot keys and is why CDNs and read-through caches exist. **Randomness suffix** is the write-path version used for monotonic keys: prefix or suffix the key with a few random bits so today's writes spread across many partitions. **Dedicated shards** physically isolate a known celebrity onto its own machine(s) so its traffic cannot starve ordinary keys.

The hard part is *detection* — you must know *which* keys are hot before you can mitigate them, and hotness shifts over time (yesterday's viral post is today's cold archive). Production systems run online *heavy-hitter* detection (count-min sketches, top-K trackers) to identify hot keys in real time and apply salting or dedicated caching automatically. The lesson is that partitioning gives you even *storage* distribution essentially for free, but even *load* distribution requires ongoing, workload-aware effort.

The detection machinery deserves a moment because it is where theory meets streaming-algorithms practice. You cannot afford to keep an exact counter for every key — there may be billions — so you approximate. A *count-min sketch* is a compact array of counters hashed several ways that gives you, with bounded error, an estimate of any key's frequency using memory independent of the key count; pairing it with a *heavy-hitters* structure (like the Space-Saving algorithm) surfaces the current top-K keys in real time. These run on the request path or on a sampled stream and feed a control loop: when a key crosses a hotness threshold, the system can automatically enable salting for it, promote it into a front cache, or flag it for a dedicated shard. Because the sketches decay or use sliding windows, they naturally forget keys that cool off, matching the reality that hotness is temporal.

There is also a *write-vs-read* asymmetry in mitigation that is easy to get backwards. A *read-hot* key can be tamed by adding *copies* — front caches, additional read replicas of its shard — because reads can be served from any copy. But a *write-hot* key cannot be helped by copies at all, because *every* copy must apply *every* write; replication multiplies write load rather than dividing it. The only way to divide a single key's write load is to *split the key itself* into sub-keys (salting), accepting the gather cost on reads. Getting this asymmetry right is the difference between a mitigation that works and one that makes things worse: throwing read replicas at a write-hot key is a classic, expensive non-fix. Whenever you face a hot key, the first diagnostic question is therefore not "how hot?" but "read-hot or write-hot?", because it dictates which entire family of remedies applies.

Finally, some skew is *structural* and better prevented than mitigated. If your natural key has low cardinality in a leading position — say a status flag that is "active" for 95% of rows, or a country code where one country dominates — then any hash of that leading component concentrates a huge fraction of keys onto a few partitions no matter what. The fix is upstream: choose a partition key with high cardinality and even distribution, or construct a compound key that leads with a high-cardinality field. Preventing structural skew at schema-design time is vastly cheaper than detecting and salting it at runtime, which is why partition-key selection is treated as a first-class design decision rather than an afterthought.

### 1.10 Rebalancing strategies

*Rebalancing* is the process of moving partitions between nodes so that load stays even as nodes are added, removed, or fail. We have already seen the cardinal sin: **rebalancing by changing `mod N`** relocates nearly all keys and must never be used. The good strategies all share a common principle — decouple the number of *partitions* from the number of *nodes* so that changing the node count moves only a fair share of data.

**Fixed number of partitions.** Choose a large, fixed number of partitions `P` up front — many more than you will ever have nodes, e.g. `P = 1024` partitions for a cluster that starts at 4 nodes and might grow to 100. Assign these `P` partitions across the `N` nodes (roughly `P/N` each). When you add a node, it *steals a few whole partitions* from each existing node until balance is restored; when you remove a node, its partitions are redistributed among the survivors. The key set of each partition never changes — only which node hosts a partition changes — so a key is always in the same partition, and only whole-partition ownership moves. Riak and Elasticsearch use this model. The catch: `P` is fixed forever (or expensive to change), so you must choose it wisely — too few and you can't spread across many future nodes; too many and each partition carries per-partition overhead.

**Dynamic partitioning.** Instead of fixing the count, let partitions *split and merge* based on size. A partition that grows past an upper threshold splits into two; two small adjacent partitions merge into one. This is the range-partitioning approach of HBase and Bigtable (splitting "tablets"/"regions"). The number of partitions adapts to the data volume automatically, which is elegant, but there is a cold-start wrinkle: a brand-new empty database has *one* partition, so all early load hits one node until enough data accumulates to trigger splits (mitigated by *pre-splitting*).

**Partitioning proportional to nodes.** Make the number of partitions grow with the number of *nodes* rather than the data. Cassandra's vnode scheme is the canonical example: each node owns a fixed number of vnodes (tokens), so total partitions `= N × vnodes`, and a new node grabs random slices from existing nodes proportional to its share. This keeps per-node partition count roughly constant as the cluster grows and pairs naturally with consistent hashing.

Finally, *automatic vs. manual* rebalancing. Fully automatic rebalancing (the system detects imbalance and moves data without human approval) is convenient but **dangerous when combined with automatic failure detection**, because it creates a feedback loop: a node that is merely slow (not dead) gets declared failed, its data is rebalanced onto others, the extra load makes *those* nodes slow, they get declared failed, and the cluster cascades into a death spiral. For this reason many mature systems keep a *human in the loop* for the final "commit" of a rebalance, even if the system computes the plan automatically. Automation should propose; a human (or a very conservative, rate-limited controller) should dispose.

Beyond *whether* to rebalance, there is the equally important question of *how fast*. Even a perfectly minimal, monotonic rebalance can harm the cluster if it moves its (small) fair share of data *as fast as the network allows*, because that burst competes with live foreground traffic for the same disk and network bandwidth. Production rebalancers therefore expose a throttle — a cap on streaming bandwidth or on the number of concurrent range transfers — and prioritize foreground requests over background movement. The right pace is often "slow enough to be invisible": a scale-out might trickle data over hours rather than minutes, trading rebalance latency for zero user-visible impact. This is why "consistent hashing makes scaling instant" is a misconception; consistent hashing makes scaling *cheap in total bytes moved*, but a wise operator still moves those bytes *gradually*.

A further nuance is *pre-splitting* and *warm-up*. Dynamic (split/merge) systems suffer a cold-start problem: a brand-new table has a single partition, so all initial load hammers one node until enough data accumulates to trigger a split. The standard remedy is to *pre-split* the key space into many partitions up front based on an expected key distribution, so the load is spread from the first write. Similarly, when a new node joins and begins serving ranges, its caches are cold, so it may be slow for its newly acquired keys until they warm up; some systems deliberately warm caches or ramp traffic to a new node gradually rather than flipping all its ranges to it at once. These operational refinements — pre-splitting, cache warm-up, gradual traffic ramp — are the difference between a rebalance that is *theoretically* minimal and one that is *actually* seamless in production.

### 1.11 Request routing

Once data is partitioned, a client that wants key `k` faces the *service discovery* problem: *which node currently owns `k`?* The mapping changes as the cluster rebalances, so the answer is not static. There are three canonical architectures for solving this, differing in *who* holds the routing knowledge.

**Client-side routing (partition-aware client).** The client library itself knows the partitioning scheme and the current node map, computes `owner(k)` locally, and connects directly to the right node. This is the fastest path — one network hop, no proxy — and is used by Cassandra and Dynamo-style clients. The challenge is keeping every client's copy of the node map fresh; clients learn topology changes via gossip or by subscribing to a metadata store, and a stale client may briefly contact the wrong node (which then redirects it).

**Routing tier / proxy.** A dedicated routing layer sits between clients and data nodes; clients send every request to a proxy, which knows the map and forwards to the owner. MongoDB's `mongos` and Redis's Twemproxy are examples. This centralizes routing knowledge (clients stay dumb and simple) at the cost of an extra hop and the need to scale and make the proxy tier itself highly available. The proxy is a natural place to also do connection pooling, request batching, and metrics.

**Coordinator / node-forwarding.** Clients may contact *any* node; if that node does not own the key, it forwards the request to the node that does (or replies with a redirect). Cassandra can operate this way: any node acts as a *coordinator* for a request, using gossip-learned topology to route internally. This removes the need for a smart client or a separate proxy tier, at the cost of an extra internal hop and putting routing work on the data nodes themselves.

These three models are not mutually exclusive, and real systems often blend them. A common hybrid is a *partition-aware client with coordinator fallback*: the client tries to route directly using its cached map (the fast path), but if its map is stale and it hits the wrong node, that node coordinates the request internally rather than failing (the safe path). This gives the one-hop performance of client-side routing in the common case and the robustness of coordinator forwarding during topology churn. The design lesson is that the "who holds the map" question need not have a single answer; layering a fast client-side path over a correct server-side fallback captures the best of both, which is exactly why mature drivers implement token-aware routing *and* tolerate redirects.

Across all three, the *authoritative* source of routing metadata is often a dedicated, strongly-consistent coordination service: **ZooKeeper or etcd**. The cluster's canonical map of "which node owns which partition, and which is the current leader" lives there; nodes and proxies watch it for changes and update their local caches when the topology shifts. Using a consensus-backed store for metadata (small, rarely-changing, must-be-consistent) while keeping the bulk data in the sharded store (huge, high-throughput, eventually-consistent-ish) is a common and wise separation of concerns. MongoDB's *config servers* play exactly this role for `mongos`.

The separation of the *control plane* (topology metadata) from the *data plane* (the actual sharded data) is one of the most important architectural patterns in this space, and it works because the two have opposite characteristics. The control plane is tiny (kilobytes of "who owns what"), changes rarely (only on topology events), and must be *strongly consistent* (everyone must agree on the map or requests go astray) — a perfect fit for a consensus store like etcd or ZooKeeper, whose modest throughput is more than enough for infrequent metadata updates. The data plane is enormous, changes constantly, and can tolerate weaker consistency per shard — a poor fit for consensus on every operation, which is why you never route the bulk data *through* the consensus store. Getting this division right lets you have strong consistency exactly where you need it (routing correctness) without paying its cost where you don't (every data operation).

A crucial subtlety in routing is handling the *window of inconsistency* during a topology change. Between the moment a partition's ownership changes in the authoritative store and the moment every client and proxy has observed that change, some requests will be routed to the old owner. Robust systems handle this with *redirects* (the old owner replies "not mine anymore, try node X") or with a brief *forwarding* period where the old owner proxies to the new one, plus client-side cache invalidation and bounded retry. Without such handling, a topology change would produce a burst of misrouted, failed requests. The design principle is that clients are *allowed* to hold a briefly stale map, because the data nodes and the redirect protocol will correct them — routing correctness is maintained end-to-end even though no single participant's cached map is guaranteed fresh at every instant.

### 1.12 Secondary indexes — local vs. global

Partitioning by primary key is only half the story; real applications also query by *other* attributes ("find all users in city X", "find all products with color red"). These *secondary indexes* must themselves be partitioned, and there are two fundamentally different ways to do it, each with a sharp trade-off.

**Local (document-partitioned) secondary indexes.** Each partition maintains a secondary index over *only the documents it stores*. Writes are cheap: when you write a document to its partition, you update that partition's local index in the same place, no cross-node coordination. Reads are expensive: to find "all products with color red", you have no idea which partitions hold red products, so you must *scatter* the query to every partition and *gather* the results — a "scatter/gather" read whose latency is bounded by the slowest partition. This is the model used by MongoDB, Cassandra (SASI/secondary indexes), and Elasticsearch's per-shard indexes. It favors write-heavy workloads and queries that are already scoped to a partition.

**Global (term-partitioned) secondary indexes.** The secondary index is itself partitioned by the *indexed term* rather than by the document's home partition. All entries for "color = red" live together on the partition that owns the term "red" (via range or hash partitioning of terms), so a read is a single, efficient lookup on one partition — no fan-out. The price is on the *write* path: writing one document may touch *several* index partitions (one per indexed attribute), each possibly on a different node, turning a single write into a *distributed, multi-node update*. Keeping global indexes perfectly in sync with the base data ideally needs a distributed transaction; in practice they are usually updated *asynchronously*, so the index can briefly lag the data (read-your-writes on the index is not guaranteed).

**The trade-off in one sentence:** local indexes make *writes* cheap and *reads* expensive (scatter/gather), while global indexes make *reads* cheap and *writes* expensive (distributed, often async). Which to choose depends on your read/write ratio and your tolerance for index staleness — a write-heavy log store leans local, a read-heavy catalog leans global. Many systems offer both and let you pick per index.

The scatter/gather cost of local indexes deserves a closer look, because it is easy to underestimate. A scatter/gather query's *latency* is bounded by the *slowest* partition it touches, not the average — so if you fan out to 100 partitions and 99 respond in 5ms but one is doing a GC pause and takes 200ms, your query takes 200ms. This is the *tail-latency amplification* problem: the more partitions you touch, the more likely you are to hit *some* partition's bad moment, so p99 latency degrades as fan-out grows even if per-partition latency is unchanged. Worse, the query's *availability* also degrades: it fails (or must retry) if *any* touched partition is unavailable, so a query over 100 partitions is far more failure-prone than a single-partition lookup. This is why local secondary indexes are acceptable for occasional queries but treacherous for hot-path reads, and why read-heavy systems reach for global indexes despite their write cost.

Global indexes carry their own operational hazard: because a single document write may touch several term-partitioned index shards, and those updates are usually applied *asynchronously*, the index can lag the base data by some window. During that window a query on the index may return stale results — a just-deleted product might still appear "in stock" under the color index, or a just-added record might not yet be findable by a secondary attribute. Systems mitigate this by driving index updates off a durable, ordered change log (change-data-capture) so updates are idempotent and eventually converge, and by exposing the staleness bound to application developers so they can decide where read-your-writes on the index matters. The deeper point is that a global secondary index is effectively a *derived, separately-partitioned replica* of a projection of your data, and it inherits all the consistency questions of any replica: how stale can it be, how is it kept converged, and what happens when the update pipeline falls behind under load.

---

## 2. Why does it matter?

### 2.1 Breaking the single-machine ceiling

The most fundamental reason partitioning matters is that it is the *only* way to store and serve a dataset larger than one machine can hold. Vertical scaling — buying a bigger box — hits hard physical and economic ceilings: the biggest available server has a finite RAM and disk, and the price-per-unit-capacity rises steeply at the top of the range. Once your data crosses that ceiling, partitioning is not one option among many; it is the *only* option. Every internet-scale datastore — from Google's Bigtable to Amazon's Dynamo to your favorite cloud database — is partitioned precisely because their datasets are orders of magnitude larger than any single machine.

Beyond raw capacity, partitioning breaks the *throughput* ceiling. A single machine has a finite number of IOPS, a finite network card, and a finite CPU. If your write rate exceeds what one machine can absorb — and replication does *not* help here, because every replica must also absorb every write — then you *must* split the writes across independent machines, which is exactly what partitioning does. Ten shards can accept roughly ten times the write rate of one, because each shard's writes are independent. This is why write-heavy systems (metrics, logs, event streams, chat) are always sharded.

### 2.2 Enabling elastic, incremental scaling

Partitioning done right (with consistent hashing, vnodes, or fixed partitions) lets you add capacity *incrementally and online*. You can start with three nodes and grow to three hundred one node at a time, and each addition moves only a fair share of data and causes no downtime. This *elasticity* is what makes cloud-native architectures possible: you scale out for Black Friday and scale back in on Monday, paying only for what you need. Without cheap rebalancing, scaling would be a rare, terrifying, downtime-inducing event rather than a routine, automated operation.

The contrast with the naive scheme is stark and worth internalizing. Under `hash % N`, adding one node relocates ~90% of data — a change so disruptive that teams simply *avoid scaling*, over-provisioning massively "so we never have to reshard." Under consistent hashing, adding a node is a background trickle of a few percent of data, invisible to users. The scheme you choose does not merely affect performance; it determines whether *scaling is a routine event or a crisis*. That operational difference is the entire justification for the mathematics in §1.

Elasticity is not only about growing — it is equally about *shrinking*, which is where cloud economics really bite. If scaling in is cheap and safe, you can run the cluster lean during quiet periods and pay only for what you use, letting an autoscaler add nodes for a traffic spike and remove them afterward. If scaling in triggers a remapping storm, you never dare shrink, so you leave the peak-sized fleet running 24/7 and pay for capacity you use only a few hours a week. Cheap, minimal-movement rebalancing therefore unlocks the *downward* half of elasticity, which is often the larger cost saving. The symmetry of consistent hashing — adds and removes each move only a fair share — is precisely what makes bidirectional autoscaling practical.

There is also a *human* dimension to elasticity worth naming. When a topology change is a crisis, it requires a change-management process: a scheduled maintenance window, an on-call rotation staffed for the event, a rollback plan, and executive sign-off. When it is a routine background trickle, it can be fully automated and happens without anyone noticing. This shift — from "scaling is a project" to "scaling is a setting" — changes the entire operational posture of a team, freeing engineering attention for building features rather than nursing the cluster through capacity changes. The mathematics of minimal movement thus pays a dividend not just in machine cost but in human cost, which is frequently the more expensive of the two.

### 2.3 Fault isolation and blast-radius containment

Partitioning naturally limits the *blast radius* of a failure. If a shard's node crashes, only the keys owned by that shard are affected (and even those are usually served by a replica); the other `N−1` shards keep serving normally. Contrast a single giant machine, where a failure takes down *everything*. By spreading data across many independent failure domains, partitioning turns a total outage into a partial degradation — a `1/N` dent instead of a cliff. This dovetails with the resilience patterns of file `01`: partitions are independent bulkheads.

Good partitioning further ensures failures are *statistically independent* by placing partitions and their replicas across different racks, availability zones, and power domains. A well-designed scheme guarantees that no single rack failure can take down all replicas of any partition. This placement discipline — replica-aware, failure-domain-aware partitioning — is what turns "we have three copies" into "we can actually survive a rack loss," and it is impossible without a partitioning layer that understands topology.

The blast-radius argument extends beyond hardware failure to *operational* failure, which is often the more common cause of outages. A bad deployment, a poison-pill query, a runaway migration, or a corrupt configuration can be rolled out one shard at a time (a "canary" or staged rollout across shards), so a defect is caught after affecting `1/N` of traffic rather than everything at once. Partitioning thus provides a natural unit of *change isolation*, not just failure isolation: you can test risky operations on a single shard, observe, and proceed only if it is healthy. Systems that lack this shard-level granularity are forced into all-or-nothing deployments, where every change risks a total outage — a far more dangerous way to operate at scale.

It is important, though, to guard against a hidden coupling that can silently erase your fault isolation: *shared dependencies*. If every shard talks to the same metadata service, the same authentication backend, or the same single message broker, then that shared component becomes a common failure mode that no amount of data partitioning can isolate. True blast-radius containment requires partitioning (or at least redundifying) the *dependencies* too, so that no single component sits in the critical path of all shards. This is why mature architectures partition not just data but entire *cells* or *availability zones* — self-contained stacks including their metadata and control plane — so that a failure is confined to a cell rather than leaking through a shared dependency into the whole fleet.

### 2.4 Performance through parallelism and locality

Partitioning unlocks *parallelism*. A large analytical query, a bulk import, or a background compaction can run on all shards simultaneously, so wall-clock time drops by a factor of `N`. MapReduce, Spark, and every parallel query engine exploit exactly this: the data is already partitioned, so the work is already divided. A query that would take an hour on one machine can finish in a minute across sixty shards, purely because partitioning pre-divided the problem.

Range partitioning additionally preserves *locality* for ordered access, and hash partitioning provides *load spreading* for point access. Choosing the partition key well means related data that is queried together lives together (fewer cross-shard hops) while unrelated load spreads out (no hot spots). The partition key is one of the most consequential schema decisions you will make, because it silently determines both your query latency and your load balance for the life of the system.

The parallelism benefit compounds with the *tail-latency* discipline of well-designed fan-out. A query that must touch many shards is only as fast as its slowest shard, so naive parallelism can actually *hurt* p99 latency (as discussed for scatter/gather). The systems that get the most from partitioning therefore design their common queries to touch *one* shard (via a well-chosen partition key) and reserve fan-out for genuinely parallel batch work where throughput matters more than latency. The art is to align the partition key with the access pattern so that the *hot path* is single-shard (fast, isolated, resilient) while the *cold path* — analytics, reindexing, backups — exploits full parallelism. This alignment is why the partition-key decision is often described as the single most important schema choice in a sharded system.

Locality also has a *write* dimension that is easy to overlook. When related records that are frequently updated together live on the same shard, a multi-record update stays local — no cross-shard coordination, no distributed transaction. Designing the partition key so that a natural *transactional unit* (an order and its line items, a user and their profile, an account and its recent transactions) hashes to a single shard means the common write path avoids the two-phase-commit machinery of file `02` entirely. Conversely, a partition key that scatters a transactional unit across shards turns every such update into an expensive, failure-prone distributed transaction. Thus the partition key silently governs not only read latency and load balance but also *write atomicity cost* — three properties decided by one schema choice.

### 2.5 Cost efficiency

Horizontal scaling on commodity hardware is dramatically cheaper than vertical scaling on exotic hardware. Ten mid-range machines cost far less than one machine with ten times their combined specs — and the giant machine may not even exist. Partitioning lets you build enormous systems out of cheap, replaceable parts, which is the economic foundation of the entire cloud. It also lets you *retire* old, small machines gracefully (drain their partitions, then decommission) and adopt new hardware incrementally, matching spend to need.

Vnodes and weighted schemes let a heterogeneous fleet — a mix of old and new machines — coexist, each carrying load proportional to its capacity. You are never forced to replace the whole fleet at once or to leave capacity stranded on your biggest machines. This *incremental, mixed-hardware* economics is only possible because the partitioning layer can assign fractional or capacity-weighted shares of the keyspace to each node.

The cost-efficiency argument has a compelling reliability corollary. Commodity machines fail more often individually than exotic "big iron," but a partitioned-and-replicated system built from commodity parts is *more* reliable as a whole, because no single failure is catastrophic and failed parts are cheap to replace. This is the same insight that underlies RAID for disks and that Google popularized for servers: build reliability into the *system* through redundancy and partitioning rather than paying a premium for individually reliable *components*. The economics and the reliability reinforce each other — cheap parts plus a smart partitioning-and-replication layer beat expensive parts plus hope, both on cost and on uptime.

There is also a *procurement* flexibility that partitioning grants. Because you add capacity one node at a time, you buy hardware just in time rather than in giant, capital-intensive batches, and you can adopt the latest, most cost-effective machine on each purchase rather than being locked into a single generation. Over a multi-year system lifetime this incremental, latest-generation procurement — enabled entirely by the partitioning layer's ability to weight heterogeneous nodes — can dramatically lower total cost of ownership compared to periodic forklift upgrades of a monolithic system.

### 2.6 Foundation for geo-distribution

Partitioning is the substrate for *geographic* data placement. By partitioning on a key that encodes region (or by pinning certain partitions to certain datacenters), you can keep European users' data in Europe (for latency and for legal residency requirements like GDPR) and American users' data in America. Without a partitioning layer that can direct specific keys to specific locations, geo-residency and geo-latency optimization are impossible. Global systems are, under the hood, geo-aware partitioning schemes.

Geo-partitioning introduces constraints that pure load-balancing schemes do not have. A region-pinned partition cannot be freely rebalanced onto a node in another continent just because that node has spare capacity — the *placement* must respect the residency constraint even as the *balance* within a region is optimized. This turns partitioning into a *constrained* optimization: balance load subject to "these keys must stay in this jurisdiction," "these replicas must span at least two zones," and "keep a copy near the primary readership." Systems like Google Spanner and CockroachDB expose exactly these placement policies, and they implement them by layering geo-affinity and zone constraints on top of a range-partitioning-and-replication engine. The takeaway is that at global scale, partitioning is rarely about balance alone; it is about balance *within* a lattice of legal, latency, and durability constraints.

### 2.7 The interview and system-design centerpiece

Partitioning, and consistent hashing in particular, is one of the most frequently examined topics in distributed-systems interviews and design reviews, for good reason: it concentrates a remarkable amount of important reasoning — hashing, probability, the cost of data movement, failure handling, routing — into one compact, provable idea. Being able to *derive* why `mod N` moves `(N−1)/N` of keys and why consistent hashing moves only `K/N`, and to explain vnodes and hot-key mitigation, is a reliable signal of distributed-systems maturity. This chapter aims to make you fluent enough to derive these on a whiteboard, not merely recite them.

The interview value goes beyond the algorithm itself to the *trade-off reasoning* it forces. A strong candidate does not just recite "use consistent hashing"; they ask about the workload (range scans or point lookups?), the fleet (homogeneous or mixed?), the scale (dozens or thousands of nodes?), the access pattern (any hot keys?), and the consistency needs (cross-shard transactions?) — and *then* selects range vs. hash, consistent hashing vs. rendezvous, fixed vs. dynamic rebalancing, and a routing model to match. This ability to navigate a decision space rather than pattern-match a single answer is exactly what senior-level interviews probe, and partitioning is a rich enough topic to reveal it. Practicing the derivations in §1 until they are second nature frees your attention, in an interview, for the higher-order trade-off discussion that actually distinguishes candidates.

### 2.8 It composes with everything else in this chapter

Partitioning does not stand alone; it interacts with every other topic in fault tolerance and recovery. Each partition is *replicated* (consistency and quorum concerns per shard). A transaction that spans shards needs *cross-shard atomicity* (the 2PC/saga machinery of file `02`). Each shard *checkpoints and recovers* its own state independently (file `03`), so recovery parallelizes across shards. And the whole edifice rests on *failure detection and resilience patterns* (file `01`), because rebalancing decisions are triggered by — and can be poisoned by — failure signals. Understanding partitioning is therefore a prerequisite for reasoning about the system as a whole.

This composability is why partitioning is best learned last among the fault-tolerance topics: it is the layer that *ties the others to physical machines*. Consistency models describe how replicas of a piece agree; transactions describe how multiple pieces change atomically; recovery describes how a single node restores durable state; and partitioning is the addressing and placement scheme that says *which* physical node holds *which* piece and *which* replica, right now, as the fleet churns. Every one of the other mechanisms ultimately runs "per partition" or "across partitions," so partitioning is the coordinate system in which the rest of the fault-tolerance story is told. Master it, and the other pieces snap into a coherent whole; skip it, and they float as disconnected abstractions.

---

## 3. What happens without it?

### 3.1 The single-node bottleneck

Without partitioning, all data lives on one node (plus, at best, read replicas). That node's RAM caps your dataset size, its disk caps your durable storage, its CPU caps your query rate, and its NIC caps your throughput. You can defer the wall with a bigger machine, but you cannot remove it — every workload that grows will eventually slam into the ceiling of the largest machine money can buy, and then simply *stop scaling*. The symptom is a system that runs fine until a threshold and then degrades non-linearly: latency climbs, queues back up, and no amount of tuning helps because the bottleneck is physical.

Read replicas partially help *reads* but do nothing for *writes*: every replica must apply every write, so the write ceiling is still one machine's write capacity. Write-heavy workloads (ingestion, logging, counters) hit this wall hardest and earliest. The only escape is to split writes across independent machines — i.e., to partition — which is why every high-write-rate system is sharded and no amount of read-replica scaling can substitute.

The historical record is unambiguous on this point: every system that has crossed internet scale has been forced to partition, regardless of how much it resisted. Databases that began as proudly single-node (or single-primary) eventually grew sharding layers, either natively or bolted on, because the alternative was to stop growing. The pattern is so reliable that "how will this shard?" is a question worth asking on day one even for a small system, since retrofitting partitioning onto a schema and query layer that assumed a single node is one of the most painful migrations in software — far harder than designing for it from the start. The single-node ceiling is not a distant abstraction; it is a wall that every successful system eventually meets.

The single-node ceiling is also insidious because it arrives *non-linearly*. A machine at 50% utilization feels perfectly healthy, and even at 80% latencies may look acceptable; but as utilization approaches saturation, queueing theory takes over and latency shoots up like `1/(1−utilization)`, so the last 10% of capacity brings a cliff, not a gentle slope. Teams relying on vertical scaling often get a false sense of security from months of headroom, then hit the cliff over a single busy weekend with no time to react — because the only remedy left, migrating to a bigger machine, requires downtime and lead time they don't have. Partitioning changes the shape of this curve entirely: because you can add a node at any time and it absorbs a fair share of load, you can respond to rising utilization *incrementally and continuously*, staying safely on the flat part of the latency curve rather than gambling that you'll never reach the cliff.

### 3.2 The remapping storm on scale-up

Suppose you *do* eventually shard, but naively with `hash % N`. The first time you add a node under load, ~90% of keys change owner simultaneously. Every cache keyed by the old mapping is invalidated at once, producing a *cache stampede*: a flood of cache misses all hit the backing store in the same instant. The backing store, sized for the steady-state miss rate, is overwhelmed; latencies spike, timeouts fire, retries pile on, and the cluster can brown out or fall over — *during a capacity-addition operation that was supposed to make things better*. Teams that hit this once often refuse to ever scale again, freezing their architecture out of fear.

This is not hypothetical: the original consistent-hashing paper was motivated by exactly this failure in distributed web caches, and countless production incidents trace back to a `% N` mapping somewhere in the stack (often hidden in a client library or a load balancer config). The remapping storm is the single most common self-inflicted scaling wound, and it is entirely avoidable with the schemes in §1.

What makes the remapping storm especially cruel is its *timing correlation* with the events that trigger it. You add a node because you are *already* under heavy load and need capacity; you lose a node because a machine *failed*, again when you are least resilient. In both cases the `% N` reshuffle strikes precisely when the system has the least headroom to absorb a stampede of cache misses and data transfers. The failure is thus not merely "occasionally we move a lot of data" but "we move a lot of data exactly when we can least afford it," which is why teams who experience it once often develop a lasting, capacity-hoarding aversion to ever touching the cluster — the wrong lesson, since the real fix is to remove the `% N`, not to freeze the architecture.

### 3.3 Hot partitions overwhelming a single shard

Even with sharding, a poor partition-key choice or a skewed workload produces a *hot partition* that receives far more than its fair share of traffic, saturating one node while the rest idle. Your cluster's *effective* throughput is then capped by the hottest shard, not the average — you may have 100 nodes but the throughput of one. This is the "you sharded but forgot about skew" failure, and it is insidious because your average utilization looks healthy (say 20%) while one shard is at 100% and dropping requests.

The classic instances are monotonic keys (all current writes to the newest shard) and celebrity keys (all reads to one shard). Without deliberate hot-spot mitigation — salting, caching, dedicated shards, or a randomized key prefix — a single hot key can nullify the benefit of an entire large cluster. Partitioning gives even *storage* by default but not even *load*; ignoring that distinction leads directly to hot-partition outages.

The insidiousness of hot partitions is that your *aggregate* dashboards look healthy while one shard burns. Average CPU across 100 nodes might read 20%, well within comfort, even as a single shard sits pinned at 100% and drops requests — the average hides the outlier. Teams monitoring only cluster-wide averages are therefore blind to hot-partition failures until users complain about errors for a specific entity. The remedy is *per-partition* observability: track load, latency, and error rate at the shard level and alert on the *hottest* shard, not the mean. Without shard-granular metrics you cannot even *see* the failure mode, let alone mitigate it, which is why per-partition instrumentation is a prerequisite for operating any sharded system at scale.

### 3.4 Cross-shard queries fanning out uncontrollably

Without careful key design, common queries end up needing data from *many* shards, forcing a *scatter/gather* whose latency is bounded by the slowest shard and whose failure probability rises with the number of shards touched. A query that fans out to 100 shards fails if *any one* of them is slow or down — the tail latency and failure rate compound. Systems that partitioned on the wrong key discover that their bread-and-butter queries now hit every node, and performance is *worse* than the single-node version they replaced, because they added network round-trips without adding parallelism benefit.

Secondary-index reads over local indexes are the canonical fan-out trap (§1.12): every non-primary-key query scatters to all shards. Without anticipating this — by choosing global indexes for read-heavy attributes, or by denormalizing — the "we'll just add an index" reflex from single-node databases becomes a cluster-wide performance problem.

The fan-out trap is compounded by the *pagination and sorting* problem. A single-node database can `ORDER BY ... LIMIT 10` cheaply, but over a scatter/gather query each shard must return enough candidates for the coordinator to merge and sort, and deep pagination (`OFFSET 10000`) forces each shard to produce and ship a large prefix so the merge is correct. What was a trivial query on one node becomes an expensive, memory-hungry distributed merge-sort across every shard. Teams that partitioned without redesigning their query layer discover that their pagination endpoints, previously instant, now dominate their latency and memory budgets. The lesson is that partitioning is not transparent to the query layer: queries that implicitly assumed a single ordered dataset must be rethought, or they will fan out and merge in ways that erase the benefits of sharding.

### 3.5 Rebalancing downtime

Without a *minimal-movement* rebalancing strategy, every topology change is a maintenance event. If reshuffling data requires taking the system offline (or degrades it so badly it is effectively offline), then adding capacity, replacing a failed node, or upgrading hardware all require downtime windows, on-call heroics, and careful scheduling. This turns routine operations into rare, dreaded events and pushes teams toward massive over-provisioning to avoid ever touching the cluster. The absence of cheap rebalancing quietly dictates the entire operational culture around the system.

Worse, if rebalancing is not *rate-limited*, even a "correct" scheme can saturate the network by trying to move all the data at once, starving live traffic of bandwidth and causing the very brownout you were trying to avoid. Rebalancing must be both *minimal* (move little) and *throttled* (move it slowly); lacking either, topology changes become outages.

A further hazard is *rebalancing during a failure*, which stacks two stresses on top of each other. If a node dies and the system immediately re-replicates its lost partitions onto survivors, that re-replication traffic competes with the already-elevated load the survivors are now absorbing (they picked up the dead node's requests too). Without careful throttling and prioritization, the recovery rebalance can push the survivors over the edge, converting a single-node failure into a multi-node cascade. This is why re-replication after a failure is typically deliberately *slow* and *rate-limited* — you trade a longer window of reduced redundancy for the safety of not overwhelming the survivors, a subtle but crucial operational choice that only makes sense once you appreciate how rebalancing and failure recovery contend for the same finite resources.

### 3.6 The automatic-rebalancing feedback loop

Systems that combine fully-automatic failure detection with fully-automatic rebalancing can enter a *cascading failure* without any node actually being broken. A transiently slow node (GC pause, network blip) is misdeclared dead; its data is auto-rebalanced onto neighbors; the extra load and transfer traffic slow the neighbors; they are misdeclared dead; more rebalancing; and the cluster tears itself apart. Without a human-in-the-loop check or aggressive damping and rate limits, the "self-healing" system self-destructs. This is a real and repeatedly-observed failure mode, and it is why mature systems deliberately make rebalancing conservative and often manual.

The feedback loop is a specific instance of a general distributed-systems pathology: *positive feedback under load*. Any automated response that *increases* load in reaction to a load-induced symptom risks a runaway. Naive rebalancing on suspected failure is one; unbounded retries on timeout is another; aggressive re-replication on redundancy loss is a third. The defenses are the same across all of them — hysteresis (require sustained, not momentary, symptoms before acting), rate limits (cap the response magnitude), circuit breakers (stop responding when the system is already stressed), and backpressure (shed or slow work rather than pile on). A partitioning system that automates rebalancing without these dampers has effectively wired a positive-feedback amplifier into its control plane, and it is only a matter of time before a transient blip sets it oscillating into collapse.

### 3.7 Inability to isolate blast radius

Without partitioning, a single poison-pill request, a runaway query, or a corrupt data page can take down the *entire* dataset, because there is only one failure domain. Partitioning would have confined the damage to `1/N` of the keyspace; its absence means every incident is potentially total. The lack of bulkheads turns local problems into global outages — the opposite of the fault isolation that a well-partitioned, replica-aware system provides.

The absence of isolation also removes your ability to *degrade gracefully*. In a partitioned system, if one shard is unhealthy you can keep serving the other `N−1` shards, offering a degraded-but-alive experience where most users are unaffected. In an unpartitioned system there is no such middle ground — the system is either up or down for everyone. This binary failure mode is far worse for user trust and for incident response, because there is no "small blast radius" incident to learn from; every failure is a full outage. Partitioning, by contrast, converts most incidents into partial degradations that are survivable, observable, and instructive, which is why bulkheading via partitions is a cornerstone of the resilience patterns in file `01`.

### 3.8 Stranded capacity and inability to use heterogeneous hardware

Without a partitioning layer that supports weighted assignment (via vnodes or weighted rendezvous), you cannot make good use of a mixed fleet. A new, powerful machine added to a cluster of old ones will either be under-utilized (given only an equal share) or you will be forced to give every node the same load and leave the big machine's extra capacity stranded. Over time this makes hardware refresh painful and wasteful. The ability to assign load proportional to capacity — a direct benefit of the partitioning schemes in §1.7 and §1.8 — is what keeps a long-lived cluster economical as its hardware evolves.

The stranded-capacity problem is quietly expensive because it compounds over the years a cluster runs. Without weighted assignment, the *slowest, smallest* node effectively caps what every node may hold (you cannot give any node more than the weakest can handle without unbalancing), so your total capacity is `N ×` the weakest node rather than the sum of actual capacities. As you add newer, larger machines over time, the gap between what you *paid for* and what you can *use* widens, and you find yourself unable to retire the old small nodes without a disruptive reshard. Weighted partitioning breaks this trap by letting each node carry its own true capacity, so total usable capacity equals the actual sum and old nodes can be drained and decommissioned gracefully. Over a multi-year lifetime, this is often the difference between a cluster that ages gracefully and one that must be rebuilt from scratch.

---

## 4. Side-by-side comparison

### 4.1 Range vs. hash partitioning

| Dimension | Range partitioning | Hash partitioning |
| --- | --- | --- |
| Key order preserved | Yes (sorted) | No (scattered) |
| Range scans | Efficient (contiguous) | Must fan out to all partitions |
| Load spread | Uneven if keys skewed | Even (uniform hash) |
| Sequential/timestamp keys | Hot spot on newest range | Spread evenly |
| Boundary choice | Needs data-distribution knowledge | None (hash decides) |
| Adaptivity | Dynamic split/merge (HBase, Bigtable) | Fixed or vnode schemes |
| Typical users | HBase, Bigtable, CockroachDB | Cassandra, Dynamo, Riak |

Range and hash partitioning represent the two poles of a fundamental trade-off between *order preservation* and *uniform load*. Range partitioning keeps keys sorted, which is a gift for any workload that scans by range — time series, alphabetical listings, analytics — but that same order is a liability for sequential keys, which pile all current writes onto one partition. Hash partitioning inverts every property: it guarantees even spread precisely *because* it destroys order, which is exactly why range scans become expensive fan-outs. The practical resolution most systems reach is a *compound key*: hash on a high-cardinality partition key to spread load, then keep sort order on a clustering key *within* each partition, capturing much of both worlds.

Notice that the two schemes also demand different *operational* competencies. Range partitioning requires ongoing attention to boundaries — monitoring for partitions that grow too large or too hot, triggering splits, and choosing split points from data statistics — so it carries a heavier automatic-maintenance burden but adapts to data volume without a fixed guess. Hash partitioning front-loads the decision (choose the hash and the bucket count) and then largely leaves you alone on balance, but gives you no help with range scans and no adaptivity if your key distribution changes shape. In short, range partitioning trades *more runtime machinery* for *adaptivity and order*, while hash partitioning trades *a fixed upfront decision* for *hands-off balance*, and the right choice depends as much on which operational burden your team can carry as on the query patterns themselves.

### 4.2 hash%N vs. consistent hashing vs. rendezvous hashing

| Dimension | `hash % N` | Consistent hashing (+vnodes) | Rendezvous (HRW) |
| --- | --- | --- | --- |
| Keys moved on node add | `≈ (N−1)/N` (almost all) | `≈ K/(N+1)` (fair share) | `≈ K/(N+1)` (fair share) |
| Lookup cost | O(1) | O(log(N·V)) | O(N) naive, O(log N) tree |
| Load balance | Even (while N fixed) | Uneven w/o vnodes; even with | Even without vnodes |
| Extra structure | None | Sorted ring array | None |
| Heterogeneous capacity | Awkward | Via vnode count | Via weighted formula |
| Replica ranking | No | Walk ring clockwise | Natural (top-k weights) |
| Production maturity | (anti-pattern) | Very high (Dynamo, Cassandra) | High, growing |

This is the central comparison of the chapter. `hash % N` is fast to compute but *never* acceptable in a system whose node count can change, because it relocates almost all keys on any resize — an anti-pattern, listed only as a cautionary baseline. Consistent hashing and rendezvous hashing both achieve the essential minimal-movement property (`≈ K/N` keys move per node change), differing mainly in mechanism and lookup cost: consistent hashing maintains a shared sorted ring (fast `O(log)` lookup, needs vnodes for balance), while rendezvous hashing scores every node per key (`O(N)` lookup but naturally balanced and cleanly weighted, with a natural top-k for replicas). For dozens-to-hundreds of nodes, rendezvous's simplicity often wins; for very large clusters or where ring tooling already exists, consistent hashing dominates.

The deeper way to see the equivalence is that all three schemes are answering "which node owns this key?", and the good two share the property that the answer for a *given key* depends only on that key and the *set* of nodes — never on the node *count* as a divisor. `hash % N` fatally makes the answer depend on the count `N` itself, so changing the count perturbs every answer. Consistent hashing makes it depend on relative ring positions (a set property); rendezvous hashing makes it depend on per-node scores (also a set property). This is the unifying principle to carry away: *a rebalance-friendly scheme's ownership function must be a function of the key and the node set, not of the cardinality of that set.* Any scheme obeying this principle will have the minimal-movement property; any scheme violating it (like `mod N`) will not.

### 4.3 Fixed vs. dynamic vs. proportional rebalancing

| Dimension | Fixed partitions | Dynamic (split/merge) | Proportional to nodes |
| --- | --- | --- | --- |
| Partition count | Fixed `P` up front | Adapts to data size | `N × vnodes` |
| What moves on rescale | Whole partitions | Split halves migrate | Random slices |
| Cold-start problem | No | Yes (1 partition at first) | No |
| Must guess a number | Yes (`P`) | No | Yes (`vnodes`) |
| Adapts to data volume | No (P fixed) | Yes | No |
| Typical users | Riak, Elasticsearch | HBase, Bigtable | Cassandra |

The three rebalancing families each fix the `mod N` catastrophe by decoupling partition count from node count, but they make different bets. *Fixed partitions* pick a big number `P` once and only ever move whole partitions between nodes — simple and predictable, but `P` is a permanent guess (Elasticsearch famously cannot change a shard count without reindexing). *Dynamic partitioning* lets partitions split and merge with the data, adapting automatically at the cost of a cold-start hot spot and the operational complexity of online splits. *Proportional* schemes (Cassandra vnodes) tie partition count to node count, keeping per-node partition counts stable as the cluster grows. There is no universally best choice; it depends on whether your data volume or your node count is the thing that varies most.

A useful heuristic: pick the family based on which quantity you can predict and which you cannot. If you can bound your maximum node count but not your data growth, dynamic partitioning shines because it tracks data automatically. If you can bound your data but expect the node count to grow steadily, proportional (vnode) partitioning keeps per-node overhead stable. If you want operational simplicity and can make a good one-time estimate of your ceiling, fixed partitions give the most predictable behavior with the least runtime machinery. Many large systems end up combining ideas — for instance, a fixed generous partition count *plus* vnode-style placement of those partitions — because no single family is optimal across every dimension of growth. The meta-lesson is that "how do I rebalance?" is really "which dimension of my growth is uncertain?", and you choose the family that best absorbs that uncertainty.

### 4.4 Client-side vs. proxy vs. coordinator routing

| Dimension | Client-side | Proxy / routing tier | Coordinator forwarding |
| --- | --- | --- | --- |
| Network hops | 1 (direct) | 2 (via proxy) | 2 (via any node) |
| Client complexity | High (partition-aware) | Low (dumb client) | Low (dumb client) |
| Extra tier to run | No | Yes (must be HA) | No |
| Stale-map risk | On client | On proxy | On coordinator |
| Metadata source | Gossip / ZK / etcd | Config servers / ZK | Gossip |
| Typical users | Cassandra, Dynamo | MongoDB (mongos), Twemproxy | Cassandra (any node) |

Request routing is the question of *who knows the map*, and the three answers trade client simplicity against network hops and operational surface. Client-side routing is fastest (one direct hop) but pushes topology awareness and map-freshness into every client library. A proxy tier keeps clients trivially simple and centralizes routing logic, but adds a hop and a whole tier you must scale and keep highly available. Coordinator forwarding needs neither smart clients nor a proxy, letting any data node route on behalf of a request, at the cost of an internal hop. All three ultimately depend on an authoritative metadata source — frequently a consensus store like ZooKeeper or etcd (or MongoDB's config servers) — for the canonical, consistent view of the topology.

A practical consideration that often decides the choice is *client heterogeneity*. If your data store must be accessed from many languages and many teams, maintaining a smart, partition-aware client in every language is a real burden, and a proxy tier (which presents a simple protocol to any client) becomes attractive despite its extra hop. If, conversely, you control the small set of clients and can afford a well-maintained driver, client-side routing gives you the best latency and removes a tier to operate. Coordinator forwarding is the pragmatic middle when you want dumb clients *and* no separate proxy tier, accepting that data nodes do double duty as routers. The routing decision, then, is as much about your *organizational* surface — how many clients, in how many languages, maintained by whom — as about raw performance.

### 4.5 Local (document) vs. global (term) secondary indexes

| Dimension | Local / document-partitioned | Global / term-partitioned |
| --- | --- | --- |
| Index partitioned by | Document's home partition | Indexed term |
| Write cost | Cheap (local, one node) | Expensive (multi-partition) |
| Read cost | Expensive (scatter/gather) | Cheap (single partition) |
| Consistency | Trivially consistent w/ data | Often async (can lag) |
| Failure sensitivity | Read fails if any shard down | Read hits one shard |
| Typical users | MongoDB, Cassandra, Elasticsearch | DynamoDB GSI, Riak (term) |

Secondary indexing under partitioning is a direct read-vs-write trade-off. *Local* indexes co-locate the index with the data it describes, so writes touch only one node (cheap, always consistent) but reads must scatter to every partition and gather (expensive, and fragile to any shard being slow). *Global* indexes partition the index by term, so a read is a single targeted lookup (cheap) but a write may fan out to several index partitions on different nodes (expensive, and usually updated asynchronously so the index can lag the base data). The right choice follows your read/write ratio and staleness tolerance: write-heavy logs lean local, read-heavy catalogs lean global.

The choice also interacts with the *selectivity* of the indexed queries. For a highly *selective* query (few matching rows), a global index is dramatically better because it goes straight to the small result set on one partition instead of asking every partition "do you have any?". For a *non-selective* query (many matches spread everywhere), the difference narrows because the results genuinely live on many partitions regardless. So a good rule of thumb is to reserve global indexes for the high-selectivity, read-hot lookups where their single-partition read shines, and accept local indexes (scatter/gather) for occasional, low-selectivity, or write-heavy cases. Recognizing that the index-type decision is per-index and per-query-pattern — not a one-size-fits-all cluster setting — is what lets you spend the write-amplification cost of global indexes only where it buys a real read win.

### 4.6 Hot-spot mitigation techniques

| Technique | How it works | Best for | Cost |
| --- | --- | --- | --- |
| Key salting / splitting | Fan one hot key across `s` sub-keys | Write-hot single key | Reads must gather `s` sub-keys |
| Request-level caching | Cache in front of hot partition | Read-hot key | Staleness; cache invalidation |
| Random suffix/prefix | Spread monotonic keys | Timestamp/sequential keys | Loses range-scan on that key |
| Dedicated shard | Isolate celebrity on own nodes | Known, stable hot keys | Manual; wasteful if key cools |
| Read replicas of hot shard | Serve reads from copies | Read-hot, read-heavy | No help for writes |
| Compound key spreading | Prefix with high-cardinality field | Structural skew | Complicates cross-prefix scans |

No single technique cures all skew, so mitigation is a toolbox chosen by *type* of hotness. For a write-hot single key, *salting* fans the writes across sub-keys (paying for it on reads); for a read-hot key, *caching* or *read replicas* absorb the traffic without touching the write path; for monotonic keys, a *random prefix* spreads the current write front across partitions. *Dedicated shards* physically isolate a known, stable celebrity, and *compound keys* prevent structural skew from ever forming. The prerequisite for all of them is *detection* — you must identify hot keys online (via heavy-hitter sketches) before you can apply the right remedy, and because hotness drifts, mitigation must be continuous rather than one-time.

The techniques also differ in whether they are *preventive* or *reactive*, and a mature system uses both. Preventive measures — compound keys, high-cardinality partition keys, random prefixes on monotonic keys — are baked into the schema and stop hot spots from ever forming; they cost nothing at runtime but require foresight about the workload. Reactive measures — salting a specific detected key, promoting a key into a dedicated cache, spinning up a dedicated shard — respond to hotness that emerges at runtime, often unpredictably (a post goes viral). Because you cannot foresee every hot key, you need reactive capability; because reactive mitigation is more expensive and slower to kick in, you want prevention to handle the structural cases so reaction is reserved for genuine surprises. Designing for both — prevent the predictable, detect-and-react to the unpredictable — is the hallmark of a system that stays healthy under real, adversarial, shifting load.

---

## 5. How it works — step by step

This section builds up the machinery of partitioning through a graded sequence of runnable examples. We begin with the naive `hash % N` scheme so we can *measure* the remapping catastrophe empirically, then progress to a consistent-hash ring with virtual nodes, an experiment that counts keys moved on a node addition, rendezvous hashing, hot-key salting, a fixed-partition rebalancer, and a routing lookup. The Go code is written to the project's standards: shared ring state is protected by a `sync.RWMutex`, ring lookups are `O(log V)` via `sort.Search` over a sorted `[]uint32`, hashing uses the standard library's `hash/fnv` and `hash/crc32`, and there are no unbounded goroutines. Every example is deterministic given a fixed set of keys and node ids, so you can reproduce the numbers exactly.

Read the examples in order. Each one isolates a single idea, and later examples assume the primitives introduced earlier (the `hash32` helper, the ring type). The prose before each block explains *what* the code demonstrates and *why* it is written the way it is, so that even without running it you can follow the argument. Where a protocol is more naturally described abstractly, we give pseudocode rather than a specific language.

A methodological note before we begin: notice that several of these examples are *measurement* experiments, not just implementations. The most persuasive way to understand partitioning is not to read that "`hash % N` moves most keys" but to run code that counts them and see 90% printed on your terminal, then run the ring version and see 25%. This measure-don't-assert approach is exactly the deterministic-simulation philosophy the project favors: fix a seed or a key set, run the scheme, count the outcome, and let the numbers teach the lesson. As you read, treat the expected outputs quoted in the prose as predictions you could verify, because you can — every example is self-contained and reproducible.

### 5.1 The naive `hash % N` scheme and its remapping fraction

We start with the anti-pattern so we can quantify exactly how bad it is. The function below assigns a key to a node by taking `hash(key) mod N`. The important part is the *experiment*: we assign a large set of keys under `N` nodes, then re-assign the same keys under `N+1` nodes, and count how many changed owner. The result will hover near `(N−1)/N` — almost all of them — confirming the proof from §1.4. Note the use of a real, uniform hash (`fnv`) rather than something like `len(key)`, because the whole analysis assumes uniformity.

```go
package main

import (
	"fmt"
	"hash/fnv"
)

func hash32(s string) uint32 {
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return h.Sum32()
}

// modNOwner returns the node index in [0, n) for a key under hash%N.
func modNOwner(key string, n int) int {
	return int(hash32(key) % uint32(n))
}

func main() {
	const numKeys = 100_000
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}

	const n = 10
	before := make([]int, numKeys)
	for i, k := range keys {
		before[i] = modNOwner(k, n)
	}

	moved := 0
	for i, k := range keys {
		if modNOwner(k, n+1) != before[i] {
			moved++
		}
	}
	frac := float64(moved) / float64(numKeys)
	fmt.Printf("mod-N %d->%d moved %d/%d = %.1f%% (theory ~%.1f%%)\n",
		n, n+1, moved, numKeys, frac*100, float64(n)/float64(n+1)*100)
}
```

Running this prints roughly `mod-N 10->11 moved ~90909/100000 = 90.9% (theory ~90.9%)`. The empirical fraction matches the theoretical `N/(N+1)` almost exactly, because the keys are uniformly hashed. This is the number that makes `hash % N` unusable in any elastic system: adding a single node relocates 91,000 of 100,000 keys, each relocation being a cache miss and a data transfer. Keep this baseline in mind — every scheme that follows will be judged by how much *less* it moves.

Try modifying this example to sweep across cluster sizes — measure the moved fraction going from `N` to `N+1` for `N = 2, 5, 10, 50, 100` — and you will watch the fraction climb toward 100% as `N` grows, exactly tracking `N/(N+1)`. This is a counterintuitive and important result: `hash % N` does not merely fail to be minimal; it gets *worse* as your cluster gets larger, because a bigger `N` means a single addition is a smaller *fraction* of the fleet yet still reshuffles nearly *everything*. A 100-node cluster adding its 101st node under `hash % N` moves ~99% of all data to gain 1% more capacity — a ruinous ratio that alone justifies every line of ring code that follows.

### 5.2 A consistent-hash ring with virtual nodes (Go)

Now the centerpiece. The `Ring` type stores, for each *virtual node*, its hash position, in a sorted `[]uint32` called `sorted`, and a parallel map `hashToNode` from position to the owning *physical* node id. `Add` places `replicas` vnodes for a node by hashing `nodeID#i`; `Remove` deletes them; `Get` binary-searches the sorted slice for the first vnode position clockwise of the key's hash, wrapping to index 0 if the key is past the last vnode. The `sync.RWMutex` lets many concurrent `Get` calls proceed in parallel while `Add`/`Remove` (rare topology changes) take the write lock. The lookup is `O(log V)` where `V = N × replicas`.

The design choices matter. We keep `sorted` sorted so `sort.Search` gives us the clockwise successor in logarithmic time; a linear scan would make lookups `O(V)` and defeat the point at scale. We store vnode positions rather than physical-node positions so that each physical node is smeared across the ring (the vnode idea from §1.7), which is what makes load even. And we resort only on mutation, not on lookup, so the hot path stays cheap.

One more implementation subtlety deserves mention: hash *collisions* between vnode positions. With a 32-bit hash and thousands of vnodes, the birthday paradox makes occasional collisions likely, so `Add` checks `if _, exists := r.hashToNode[h]` and skips a colliding position rather than clobbering an existing node's slot. Skipping a rare collision costs one node a single vnode out of hundreds — a negligible balance impact — whereas overwriting would silently steal an arc from another node and corrupt ownership. This defensive handling of collisions is easy to forget and important to get right; a robust ring must decide, deliberately, what happens when two vnodes want the same position, and "skip and keep the incumbent" is the safe choice.

```go
package main

import (
	"fmt"
	"hash/crc32"
	"sort"
	"strconv"
	"sync"
)

type Ring struct {
	mu         sync.RWMutex
	replicas   int               // vnodes per physical node
	sorted     []uint32          // sorted vnode hash positions
	hashToNode map[uint32]string // vnode position -> physical node id
}

func NewRing(replicas int) *Ring {
	return &Ring{
		replicas:   replicas,
		hashToNode: make(map[uint32]string),
	}
}

func ringHash(s string) uint32 {
	return crc32.ChecksumIEEE([]byte(s))
}

// Add inserts a physical node with `replicas` virtual nodes.
func (r *Ring) Add(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 0; i < r.replicas; i++ {
		h := ringHash(nodeID + "#" + strconv.Itoa(i))
		if _, exists := r.hashToNode[h]; exists {
			continue // rare collision; skip this vnode
		}
		r.hashToNode[h] = nodeID
		r.sorted = append(r.sorted, h)
	}
	sort.Slice(r.sorted, func(a, b int) bool { return r.sorted[a] < r.sorted[b] })
}

// Remove deletes all virtual nodes of a physical node.
func (r *Ring) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := r.sorted[:0]
	for _, h := range r.sorted {
		if r.hashToNode[h] == nodeID {
			delete(r.hashToNode, h)
			continue
		}
		kept = append(kept, h)
	}
	r.sorted = kept
}

// Get returns the physical node owning `key` (first vnode clockwise).
func (r *Ring) Get(key string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.sorted) == 0 {
		return "", false
	}
	h := ringHash(key)
	// smallest index whose position >= h; wrap to 0 if none.
	i := sort.Search(len(r.sorted), func(i int) bool { return r.sorted[i] >= h })
	if i == len(r.sorted) {
		i = 0
	}
	return r.hashToNode[r.sorted[i]], true
}

func main() {
	r := NewRing(128)
	for _, n := range []string{"node-A", "node-B", "node-C"} {
		r.Add(n)
	}
	owner, _ := r.Get("user-42")
	fmt.Println("user-42 ->", owner)
}
```

The key correctness detail is the wrap-around in `Get`: if `sort.Search` returns `len(r.sorted)`, the key's hash is greater than every vnode position, so its clockwise successor is the *first* vnode (index 0), completing the circle. Forgetting this wrap is the single most common bug in hand-rolled consistent-hash implementations and produces a ring that silently drops the last arc's keys. With 128 vnodes per node and three nodes, the ring has 384 positions, giving smooth, even load — which we verify next.

A word on the locking discipline, since it embodies the project's concurrency rules. `Get` is on the hot path and must be cheap and highly concurrent, so it takes only the *read* lock (`RLock`), allowing an unbounded number of simultaneous lookups. `Add` and `Remove` mutate the sorted slice and the map, so they take the *write* lock, briefly excluding all readers — but these are rare topology events, so the exclusion is negligible in aggregate. Crucially, the sorted slice and the map are only ever mutated under the write lock and only ever read under the read lock, so there is no data race and no torn read of the slice header even as it is reallocated during `Add`. This is a textbook `sync.RWMutex` usage: cheap shared reads, exclusive rare writes, with every access to the shared state guarded. Running the program under `-race` confirms the discipline holds.

### 5.3 Counting keys moved when adding a node

This is the experiment that proves the minimal-movement property empirically, mirroring §5.1 but for the ring. We record every key's owner with three nodes, add a fourth node, record owners again, and count changes. Under consistent hashing the moved fraction should be near `1/4 = 25%` (the newcomer's fair share), in stark contrast to the ~80% that `hash % N` would move going from 3 to 4 nodes.

```go
package main

import "fmt"

// assumes Ring, NewRing from §5.2 in the same package

func fractionMoved() {
	const numKeys = 100_000
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
	}

	r := NewRing(128)
	for _, n := range []string{"n0", "n1", "n2"} {
		r.Add(n)
	}
	before := make(map[string]string, numKeys)
	for _, k := range keys {
		owner, _ := r.Get(k)
		before[k] = owner
	}

	r.Add("n3") // scale out from 3 to 4 nodes

	moved := 0
	for _, k := range keys {
		owner, _ := r.Get(k)
		if owner != before[k] {
			moved++
		}
	}
	fmt.Printf("consistent-hash 3->4 moved %.1f%% (ideal ~25%%; mod-N would be ~80%%)\n",
		float64(moved)/float64(numKeys)*100)
}
```

Typical output is around `consistent-hash 3->4 moved 24.9% (ideal ~25%; mod-N would be ~80%)`. The measured value sits right at the theoretical fair share, and — this is the crucial part — every moved key moved *to the new node* `n3`; no key bounced between two pre-existing nodes. That property, that additions only steal from the ring and never reshuffle among incumbents, is exactly the minimal-movement guarantee of §1.6 made concrete.

To make the monotonicity claim rigorous rather than assumed, you could extend this experiment to record not just *whether* a key moved but *where it moved from and to*, and assert that for every moved key the destination is exactly `n3`. That assertion holds because the only new ring positions belong to `n3`, so the only way a key's clockwise successor can change is if one of `n3`'s vnodes now sits between the key and its former owner — in which case the new owner is necessarily `n3`. Turning that reasoning into a test (as Exercise 5 suggests) converts a plausible-sounding property into a checked invariant, which is the project's preferred way to trust distributed logic. It is also the property that lets a real bootstrap be simple: the joining node pulls only its own new ranges, and no incumbent has to hand data to another incumbent.

### 5.4 Measuring load variance vs. vnode count (Python)

The vnode claim from §1.7 is that load imbalance shrinks like `1/√(vnodes)`. This Python snippet is a compact way to *see* that: it builds rings with increasing vnode counts, assigns keys, and reports the ratio of the busiest node's load to the average. As vnodes grow, that ratio should fall toward 1.0. Python is used here for brevity of the statistics; the algorithm is identical to the Go ring.

```python
from __future__ import annotations
import bisect, zlib

def h(s: str) -> int:
    return zlib.crc32(s.encode())

def build_ring(nodes: list[str], vnodes: int):
    ring = []  # (position, node)
    for n in nodes:
        for i in range(vnodes):
            ring.append((h(f"{n}#{i}"), n))
    ring.sort()
    return ring

def owner(ring, key: str) -> str:
    positions = [p for p, _ in ring]
    i = bisect.bisect_left(positions, h(key))
    if i == len(ring):
        i = 0
    return ring[i][1]

def imbalance(vnodes: int) -> float:
    nodes = [f"n{i}" for i in range(10)]
    ring = build_ring(nodes, vnodes)
    counts = {n: 0 for n in nodes}
    for k in range(100_000):
        counts[owner(ring, f"key-{k}")] += 1
    avg = sum(counts.values()) / len(counts)
    return max(counts.values()) / avg

for v in (1, 4, 16, 64, 256):
    print(f"vnodes={v:4d}  max/avg load = {imbalance(v):.3f}")
```

Running this shows a clear trend, roughly: `vnodes=1` gives a max/avg near 1.8–2.5 (large imbalance, and highly variable run-to-run), while `vnodes=256` gives a max/avg near 1.05 (a few percent). This is the `1/√(vnodes)` law in action: quadrupling the vnode count roughly halves the excess imbalance. It is the empirical justification for why production systems pick vnode counts in the hundreds rather than one.

Pay attention to the *run-to-run variability* at low vnode counts, not just the average imbalance. With one vnode per node, the max/avg ratio is not only high, it swings wildly depending on where the ten node hashes happen to land — one seeding might give 1.8, another 2.6. This variance-of-the-variance is itself a reason to distrust low vnode counts: your load balance becomes a lottery decided by the accident of node hash positions. High vnode counts not only lower the average imbalance but *stabilize* it, so you get predictable, boring, even load regardless of the particular hashes. Predictability is a feature — an operator wants "every node is within 3% of the mean, every time," not "usually balanced, but occasionally one node is 2.5× hot depending on luck."

### 5.5 Rendezvous (HRW) hashing (Go)

Rendezvous hashing needs no ring at all. `HRWGet` scores every node with `hash(key + "|" + node)` and returns the node with the maximum score. This is `O(N)` per lookup but requires zero shared mutable structure beyond the node list, and it is naturally balanced without vnodes. The tie-break on equal scores (by node id) keeps the result deterministic.

```go
package main

import (
	"fmt"
	"hash/fnv"
)

func hrwScore(key, node string) uint64 {
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	_, _ = h.Write([]byte("|"))
	_, _ = h.Write([]byte(node))
	return h.Sum64()
}

// HRWGet returns the node with the highest weight for key.
func HRWGet(key string, nodes []string) string {
	var best string
	var bestScore uint64
	for _, n := range nodes {
		s := hrwScore(key, n)
		if s > bestScore || (s == bestScore && n > best) {
			bestScore, best = s, n
		}
	}
	return best
}

func main() {
	nodes := []string{"a", "b", "c", "d"}
	fmt.Println("user-42 ->", HRWGet("user-42", nodes))
	// Remove "c": only keys whose top choice was "c" move; they fall to
	// their 2nd-highest node. All other keys are unchanged.
}
```

The removal behavior is what makes HRW attractive: dropping node `c` from the slice changes the answer *only* for keys whose maximum was `c`, and those keys deterministically fall to their second-highest node — no ring surgery, no vnode bookkeeping. To get a ranked replica set (top-3 owners for replication), you simply sort all nodes by score and take the first three, which is more natural than walking a ring clockwise while skipping already-chosen physical nodes.

Observe how little *state* this implementation carries: there is no ring, no sorted slice, no map — just the list of node ids, which every participant already knows from the topology. This statelessness is HRW's quiet superpower. Two independent processes that share the same node list will always agree on ownership without exchanging any ring structure, and adding or removing a node requires only updating the shared list, not rebuilding a data structure. The trade-off, again, is the `O(N)` scan per lookup, which for a fleet of tens or low hundreds of nodes is a handful of hash computations — utterly negligible next to the network round-trip the lookup precedes. For that scale, the simplicity of "no structure, just score-and-max" often makes HRW the pragmatic winner even though consistent hashing is the more famous answer.

### 5.6 Hot-key salting (Go)

When a single key is write-hot, we split it across `s` sub-keys so the writes fan out across `s` partitions. On write we pick a sub-key uniformly at random; on read we must gather from all `s` sub-keys and merge. This snippet shows the write-side salting and the read-side gather for a hot counter. The trade-off — cheap distributed writes, more expensive gathered reads — is exactly the one described in §1.9, and you apply it only to the handful of keys detected as hot.

```go
package main

import (
	"fmt"
	"math/rand"
)

const saltBuckets = 16

// saltedWriteKey spreads writes for a hot key across saltBuckets sub-keys.
func saltedWriteKey(hotKey string, rng *rand.Rand) string {
	return fmt.Sprintf("%s#%d", hotKey, rng.Intn(saltBuckets))
}

// saltedReadKeys returns all sub-keys a reader must gather and merge.
func saltedReadKeys(hotKey string) []string {
	keys := make([]string, saltBuckets)
	for i := range keys {
		keys[i] = fmt.Sprintf("%s#%d", hotKey, i)
	}
	return keys
}

func main() {
	rng := rand.New(rand.NewSource(1)) // deterministic for the example
	// writes spread across 16 partitions:
	for i := 0; i < 3; i++ {
		fmt.Println("write ->", saltedWriteKey("celebrity:123", rng))
	}
	// a read must fan out to all 16 sub-keys and sum them:
	fmt.Println("read gathers:", saltedReadKeys("celebrity:123"))
}
```

The essential insight is that salting *trades read cost for write throughput*, and it is only worth doing for keys whose write rate would otherwise overwhelm a single partition. If you salted *every* key, you would turn every read into a 16-way gather for no benefit — hence the reliance on hot-key detection to apply salting surgically. For a read-hot key, you would instead reach for caching or read replicas, since salting does nothing to reduce read load on a single logical value.

A subtle operational detail is *choosing the salt count* `s` and *knowing which keys are salted*. Too small an `s` and the hot key still overwhelms too few partitions; too large and reads pay an excessive gather cost. And because reads must know to gather sub-keys, the set of salted keys must be recorded somewhere the read path can consult — a small metadata table or a bit on the key's directory entry. This is why salting is usually applied dynamically by a control loop tied to hot-key detection: the loop decides *which* keys to salt, at *what* fan-out, and publishes that decision so readers gather correctly. Salting is thus not a static schema choice but a live, feedback-driven mitigation, which is both its power (it adapts to emergent hotness) and its complexity (it needs detection, a control loop, and read-side awareness).

### 5.7 A fixed-partition rebalancer (Go)

The fixed-partition strategy (§1.10) keeps `P` partitions constant and only changes which node hosts each partition. This function assigns `P` partitions across `N` nodes as evenly as possible, and — importantly — when re-run with a different node set it moves only whole partitions. Here we show the assignment plus a diff that reports how many partitions change owner when a node is added, illustrating that only ~`P/N` partitions move (one node's worth), never a wholesale reshuffle.

The example is intentionally simplified to expose a pitfall, so read it critically rather than as a template to copy. The `i % n` assignment it uses is the *wrong* way to place partitions on nodes — it merely demonstrates the assignment interface — because, as the following prose explains, modular assignment at the partition level inherits the same remapping flaw as `hash % N` at the key level. The point of the example is to make you ask "does moving *whole partitions* automatically give minimal movement?" and to answer firmly *no*: you also need the partition-to-node mapping itself to be stable. Seeing the naive version's flaw is more instructive than seeing a correct version whose stability you would take on faith.

```go
package main

import "fmt"

// assignPartitions maps partition ids [0,P) to nodes as evenly as possible.
func assignPartitions(p int, nodes []string) []string {
	owners := make([]string, p)
	n := len(nodes)
	for i := 0; i < p; i++ {
		owners[i] = nodes[i%n] // simple round-robin; real systems minimize moves
	}
	return owners
}

func countMoved(before, after []string) int {
	moved := 0
	for i := range before {
		if before[i] != after[i] {
			moved++
		}
	}
	return moved
}

func main() {
	const P = 256
	before := assignPartitions(P, []string{"n0", "n1", "n2", "n3"})
	after := assignPartitions(P, []string{"n0", "n1", "n2", "n3", "n4"})
	fmt.Printf("partitions moved on 4->5: %d/%d\n", countMoved(before, after), P)
}
```

A caveat this simple round-robin illustrates by *contrast*: naive `i % n` reassignment actually moves *more* than the minimum, because changing the modulus shifts many partitions — it has the same weakness as `hash % N` at the partition level. Production fixed-partition systems (Riak, Elasticsearch) therefore use a *stable* assignment (e.g., a consistent-hash or explicit placement map over the `P` partitions) so that adding a node steals only `P/N` whole partitions from existing nodes and leaves the rest in place. The lesson: fixing the partition count is necessary but not sufficient; the *assignment* of partitions to nodes must also be stable.

This example rewards a moment's reflection because it reveals that "fixed partitions" is really two ideas stacked. The first idea is the *intermediate partition layer* — keys map to a fixed set of `P` partitions, a mapping that never changes, so a key is always in the same partition. The second idea is a *stable partition-to-node assignment* — as nodes come and go, whole partitions migrate in a minimal-movement way. Getting only the first idea (fixed `P`) but using a `mod N`-style assignment for the second re-introduces the remapping catastrophe one level up. The correct construction applies a minimal-movement scheme (consistent hashing, or a carefully maintained placement map) *to the partitions*, which are far fewer and coarser than the keys — so you still get cheap rebalancing, but you move whole partitions rather than individual keys. This layering is exactly the logical-vs-physical distinction from §1.1 made concrete in code.

### 5.8 A routing lookup (pseudocode)

Finally, routing. Regardless of scheme, a client needs to turn a key into a target node using the *current* topology, and it must tolerate a stale map by handling redirects. The pseudocode below sketches a partition-aware client that consults a cached topology, computes the owner, sends the request, and — if the contacted node replies "not mine, try X" (a redirect, which happens during rebalancing) — refreshes its map and retries with bounded attempts.

```pseudocode
function route(key, request):
    topology = topologyCache.get()          // learned via gossip / watched in etcd
    for attempt in 1..MAX_ATTEMPTS:          // bounded retries, never infinite
        node = topology.owner(key)           // e.g., ring.Get(key) or HRWGet(key)
        resp = send(node, request, deadline) // context deadline on every RPC
        if resp is REDIRECT(newOwner):
            topology = topologyCache.refresh()  // our map was stale
            continue
        if resp is TIMEOUT or CONN_ERROR:
            topology = topologyCache.refresh()
            backoffWithJitter(attempt)          // exponential backoff + jitter
            continue
        return resp                          // success
    fail("could not route key after MAX_ATTEMPTS")
```

Two production-grade details are baked in. First, *every* RPC carries a deadline (a `context.Context` in Go), so a slow owner cannot hang the client forever. Second, retries are *bounded* and use exponential backoff with jitter, so a routing storm during a rebalance does not turn into a self-inflicted thundering herd. The redirect path is what makes client-side routing robust to staleness: the client is allowed to be briefly wrong about the map, because the contacted node will correct it. Authoritative topology lives in etcd/ZooKeeper (or config servers), which the client watches to refresh its cache.

This pseudocode is deliberately generic because the *routing loop* is identical regardless of which ownership scheme (`ring.Get`, `HRWGet`, or a partition-map lookup) computes the owner — the ownership function is a pluggable detail, and everything around it (cache, retry, redirect, backoff, deadline) is the same. That modularity is worth internalizing: the hard, universal parts of routing are the failure handling and staleness management, not the ownership math. A great many production routing bugs are not in the hash computation at all but in the surrounding loop — infinite retries, missing deadlines, failure to refresh a stale map, or mishandled redirects — which is why this final example spends its attention on the loop rather than on yet another ownership function.

---

## 6. Mental models / diagrams

### 6.1 The consistent-hashing ring with nodes and keys

The ring below shows three physical nodes (A, B, C) placed by their hashes, and four keys (k1–k4). Each key is owned by the first node encountered walking *clockwise*. This single picture captures the ownership rule: ownership is about *arcs*, and each node owns the arc ending at its own position.

```text
                 0 / M  (wrap point)
                    |
          k4 .......A............ k1
         .                         .
        .                           .
   C ..                             .. (clockwise ->)
        .                           .
         .                         .
          k3 ...........B........ k2

  Walking clockwise from each key to the next node:
    k1 -> B    (first node clockwise of k1)
    k2 -> C
    k3 -> C
    k4 -> A
  Node A owns the arc (C, A];  B owns (A, B];  C owns (B, C].
```

The mental model to lock in is "*a key rolls clockwise until it hits a node.*" Everything else — additions, removals, replication — is a consequence of this rule. Replication, for instance, is just "keep rolling clockwise to the next *distinct* physical node" to find the 2nd and 3rd replicas.

One caution about the diagram: real rings do not have three tidy points but hundreds or thousands (with vnodes), so the arcs are far more numerous and finer than any drawing can show. The picture is a *conceptual* aid — it captures the ownership rule and the clockwise walk — but do not let its simplicity mislead you into imagining that a physical node owns one big contiguous arc. In practice each physical node owns many tiny arcs scattered all around the circle, which is precisely what §6.3 depicts and what makes the load even. Keep the three-node diagram for reasoning about the *rule*, and the vnode diagram for reasoning about *balance*.

### 6.2 Adding a node reshuffles only one arc

When a new node D is inserted between C and B, it captures *only* the keys in the arc between its predecessor (C) and itself. Every other key keeps its owner. This is the visual proof of minimal movement: the disturbance is confined to a single slice of the ring.

```text
   Before:                          After inserting D between C and B:

        A                                   A
      /   \                               /   \
     C     B          ==>                C     B
      \   /                               \   /
       (k3 -> C)                           D
                                          (k3 now -> D, was C)

   Only keys in arc (C, D] move (from C to D).
   Keys owned by A and B: UNCHANGED.
   Contrast hash%N: nearly ALL keys would move.
```

The contrast panel is the whole point: consistent hashing perturbs one arc, `hash % N` perturbs the entire circle. Internalizing this asymmetry is internalizing why the scheme exists.

Notice also the *directionality* the diagram encodes: keys only ever move *onto* the newcomer D, never between the incumbents A, B, and C. This is the monotonicity property in visual form, and it is what makes the data-transfer step trivial to orchestrate — D knows exactly which range to pull (the arc from C to D) and from whom (C), while A and B do nothing. Contrast the chaos of `hash % N`, where a resize would have keys flying in every direction between every pair of nodes with no clean "who pulls what from whom" story. The tidiness of the transfer is not a lucky bonus; it is a direct consequence of the clockwise ownership rule, and it is a major reason the scheme is operationally pleasant, not merely economical.

### 6.3 Virtual nodes spread one physical node across the ring

Without vnodes, node A is one point and owns one big (possibly unlucky) arc. With vnodes, node A is many small points (A0, A1, A2, …) scattered around the ring, each owning a small arc; A's total load is the sum of many small arcs, which concentrates tightly around the fair share.

```text
   Naive (1 point per node):        With vnodes (many points per node):

        A                                A2   B1
      /   \                            /        \
     C     B                         C1          A0
      \   /                            \        /
       one big arc each                B2  A1  C0   ... interleaved

   Load(A) = 1 random arc              Load(A) = A0+A1+A2 (avg of many)
   -> high variance (O(log N))         -> low variance (~1/sqrt(vnodes))
   -> removal dumps on 1 neighbor      -> removal spreads across many neighbors
```

The diagram explains three benefits at once: even load (averaging many arcs), graceful removal (a departing node's many arcs go to many different successors), and heterogeneity (give a bigger machine more points).

The averaging intuition is worth stating precisely because it is the whole justification for vnodes. A single random arc has high variance — it might be tiny or huge — but the *sum* of many independent random arcs concentrates tightly around its mean by the law of large numbers, with relative spread shrinking like `1/√(count)`. So a node with 256 vnodes owns a total that is the sum of 256 small random arcs, which lands within a few percent of the fair share almost every time. This is the same statistical principle that makes a diversified portfolio less volatile than a single stock: aggregating many independent small bets damps the variance of the total. Vnodes are, in effect, diversification applied to ring ownership.

### 6.4 Range vs. hash key distribution

This side-by-side shows how the *same* sequential keys land under range vs. hash partitioning. Range keeps them contiguous (great for scans, terrible for sequential-write hot spots); hash scatters them (great for spread, terrible for scans).

```text
  Keys: t=100 t=101 t=102 t=103 t=104 t=105  (monotonic timestamps)

  RANGE partitioning (by value):        HASH partitioning (by hash(value)):
   P0:[t<102]  P1:[102<=t<104] P2:[t>=104]    P0        P1        P2
   t100 t101 | t102 t103     | t104 t105      t103      t100      t101
                                              t105      t104      t102
   ALL current writes -> newest partition     writes spread evenly
   (HOT SPOT on P2)                           (no hot spot; scans fan out)
```

The takeaway: order and spread are in tension. Range gives you order at the risk of hot spots; hash gives you spread at the cost of order. Compound keys (hash the prefix, sort within) are the pragmatic reconciliation.

Study the two panels side by side and notice *where the writes go*. Under range partitioning the arrow of "current time" always points at the same rightmost partition, so that partition is a perpetual write hot spot while the others cool into read-only history. Under hash partitioning there is no such arrow — each new write lands wherever its hash sends it, so the write load is spread across all partitions at every instant. This is the single most common reason teams abandon a naive range scheme for timestamp-keyed data, and it is also why, when they *need* time-range scans, they reach for the compound-key compromise rather than pure hashing. The diagram makes visible the otherwise-abstract claim that "monotonic keys hot-spot the newest range."

### 6.5 Request routing topologies

The three routing models differ in who holds the map and how many hops a request takes. Client-side is one direct hop; proxy and coordinator are two hops but keep clients simple.

```text
  CLIENT-SIDE (partition-aware client):
    Client --(computes owner)--> Data Node        [1 hop]
      \___ watches etcd/ZK for topology ___/

  PROXY / ROUTING TIER (mongos, Twemproxy):
    Client --> Proxy --(knows map)--> Data Node    [2 hops]
                  \__ config servers / etcd __/

  COORDINATOR / FORWARDING (Cassandra any-node):
    Client --> Any Node --(gossip map, forwards)--> Owner Node   [2 hops]
```

The unifying idea is that *somewhere* there must be an authoritative, consistent topology — usually a consensus store (etcd/ZooKeeper) or config servers — and the three models simply differ in who reads it and where the routing hop happens.

When you sketch one of these topologies on a whiteboard, the useful questions to annotate are: *where is the authoritative map, and how do the routing participants learn of changes to it?* In the client-side model the clients watch the store directly; in the proxy model the proxies watch it and the clients trust the proxies; in the coordinator model every data node participates in gossip so the map is diffused peer-to-peer. Each arrow in the diagram carries a latency and a failure mode, and each cache in it carries a staleness window. Reading the diagram as "data path plus metadata path plus caches" — rather than just "boxes and arrows" — is what turns it from a picture into a design you can reason about, including how it behaves during the inevitable window when the topology is changing and some caches are stale.

---

## 7. Code snippet

The complete program below is the culmination of §5: a consistent-hash ring with virtual nodes, plus a `main` that inserts 100,000 keys across three nodes, prints the per-node distribution to show even load, adds a fourth node, and reports the exact fraction of keys that moved. It is a single self-contained file — copy it into `main.go` and run `go run main.go` (or, per the project's standards, `go run -race main.go` to confirm it is race-clean). It uses only the standard library: `hash/crc32` for the ring hash, `sort` for `O(log V)` lookup, and `sync.RWMutex` to protect the shared ring so concurrent readers never race a topology change.

The program is deliberately structured so that the *demonstration* is the output, not a comment. When you run it you will see three nodes each owning close to 33.3% of keys (even load, thanks to 150 vnodes each), and then a report that adding the fourth node moved roughly 25% of keys — the fair share — with the note that `hash % N` would have moved about 80%. That contrast, printed by the code itself, is the entire chapter in one execution.

There is pedagogical intent behind making the program *print numbers* rather than merely *work*. A ring that silently returns owners could be subtly broken — dropping the last arc, imbalanced due to a bad hash, or moving too much on a resize — and you would never know. By forcing the program to report its distribution and its moved fraction, we make its correctness *observable*: a wrong distribution or a moved fraction near 80% would immediately reveal a bug. This is the same instinct that drives the project toward deterministic simulation and property tests — a distributed primitive should be built so that its key invariants are *visible and checkable*, not taken on trust. Treat the printed numbers as a lightweight, always-on assertion of the ring's health.

A note on concurrency correctness: `Get` takes the read lock, so thousands of goroutines could call it in parallel; `Add`/`Remove` take the write lock, briefly excluding readers during the rare topology change. There are no goroutines spawned here (the demo is single-threaded for determinism), but the locking makes the `Ring` safe to share across goroutines in a real service, satisfying the project's "every shared mutable variable must be synchronized" rule.

If you were to promote this from a demo to a library, a few production hardening steps would follow, all of which the current structure already accommodates. You would add a `GetN(key string, n int) []string` method that walks the ring collecting the first `n` *distinct physical* nodes for replica placement (skipping additional vnodes of an already-chosen node). You would make the hash function pluggable so callers can choose CRC (fast) or a stronger hash if adversarial inputs are a concern. You would expose the ring's current distribution as a metric so operators can watch for imbalance. And you would consider copy-on-write of the sorted slice so that `Get` never even takes a lock, trading a little memory for lock-free reads. None of these change the core algorithm; they are the difference between a teaching example and a battle-tested component, and they are left as natural extensions of the code above.

```go
package main

import (
	"fmt"
	"hash/crc32"
	"sort"
	"strconv"
	"sync"
)

// Ring is a thread-safe consistent-hash ring with virtual nodes.
type Ring struct {
	mu         sync.RWMutex
	replicas   int
	sorted     []uint32
	hashToNode map[uint32]string
}

func NewRing(replicas int) *Ring {
	return &Ring{replicas: replicas, hashToNode: make(map[uint32]string)}
}

func ringHash(s string) uint32 { return crc32.ChecksumIEEE([]byte(s)) }

func (r *Ring) Add(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for i := 0; i < r.replicas; i++ {
		h := ringHash(nodeID + "#" + strconv.Itoa(i))
		if _, ok := r.hashToNode[h]; ok {
			continue
		}
		r.hashToNode[h] = nodeID
		r.sorted = append(r.sorted, h)
	}
	sort.Slice(r.sorted, func(a, b int) bool { return r.sorted[a] < r.sorted[b] })
}

func (r *Ring) Remove(nodeID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	kept := r.sorted[:0]
	for _, h := range r.sorted {
		if r.hashToNode[h] == nodeID {
			delete(r.hashToNode, h)
			continue
		}
		kept = append(kept, h)
	}
	r.sorted = kept
}

func (r *Ring) Get(key string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.sorted) == 0 {
		return "", false
	}
	h := ringHash(key)
	i := sort.Search(len(r.sorted), func(i int) bool { return r.sorted[i] >= h })
	if i == len(r.sorted) {
		i = 0
	}
	return r.hashToNode[r.sorted[i]], true
}

func main() {
	const (
		numKeys  = 100_000
		vnodes   = 150
	)
	keys := make([]string, numKeys)
	for i := range keys {
		keys[i] = "key-" + strconv.Itoa(i)
	}

	r := NewRing(vnodes)
	for _, n := range []string{"node-A", "node-B", "node-C"} {
		r.Add(n)
	}

	// Record ownership and per-node distribution with 3 nodes.
	before := make(map[string]string, numKeys)
	dist := map[string]int{}
	for _, k := range keys {
		owner, _ := r.Get(k)
		before[k] = owner
		dist[owner]++
	}
	fmt.Println("Distribution with 3 nodes:")
	for _, n := range []string{"node-A", "node-B", "node-C"} {
		fmt.Printf("  %s: %d keys (%.1f%%)\n", n, dist[n],
			float64(dist[n])/float64(numKeys)*100)
	}

	// Scale out to 4 nodes and measure movement.
	r.Add("node-D")
	moved := 0
	for _, k := range keys {
		owner, _ := r.Get(k)
		if owner != before[k] {
			moved++
		}
	}
	fmt.Printf("\nAdded node-D. Keys moved: %d/%d = %.1f%%\n",
		moved, numKeys, float64(moved)/float64(numKeys)*100)
	fmt.Printf("(Ideal fair share ~25%%; hash%%N would move ~80%%.)\n")
}
```

Expected output resembles: node-A/B/C each near 33.3% (say 33.1%, 33.5%, 33.4%), then "Keys moved: ~24900/100000 = 24.9%". Run it a second time and the numbers are identical, because CRC32 and the fixed key set make the whole thing deterministic — a property the project values for reproducible learning. Change `vnodes` to `1` and re-run to *see* the imbalance from §5.4 emerge: the three percentages will scatter far from 33.3%.

Treat this program as a sandbox for the whole chapter, not just a demo. Add a `Remove("node-B")` and re-measure to confirm that only B's fair share moves and it goes to B's clockwise successors. Instrument which node each moved key went to and assert it is always `node-D`, verifying monotonicity. Wrap the `Get` calls in a pool of goroutines and run under `-race` to confirm the `RWMutex` discipline holds under real concurrency. Each of these small modifications turns a claim from earlier in the chapter into a checked, reproducible experiment — which is exactly how you should build confidence in any distributed primitive before trusting it in production. The value of a self-contained, deterministic program is that every assertion in the prose becomes a hypothesis you can test in seconds.

---

## 7b. Worked example (trace, step by step)

Let us hand-trace a tiny ring so the mechanics are unambiguous. We use a *toy* hash space `[0, 100)` (a ring numbered 0–99) and, for clarity, give each node just **two** vnodes (real systems use hundreds). Suppose hashing yields these positions (chosen for illustration):

**Step 1 — place three nodes (2 vnodes each) on the ring `[0,100)`:**

| Node | vnode | position |
| --- | --- | --- |
| A | A#0 | 10 |
| A | A#1 | 55 |
| B | B#0 | 30 |
| B | B#1 | 80 |
| C | C#0 | 45 |
| C | C#1 | 90 |

Sorted ring positions: `10(A) 30(B) 45(C) 55(A) 80(B) 90(C)` and then wrap back to `10(A)`.

**Step 2 — hash six keys and find each owner (first vnode clockwise ≥ key position, wrapping past 90 to 10):**

| Key | hash | clockwise successor | owner |
| --- | --- | --- | --- |
| k1 | 5 | 10 (A#0) | **A** |
| k2 | 22 | 30 (B#0) | **B** |
| k3 | 34 | 45 (C#0) | **C** |
| k4 | 60 | 80 (B#1) | **B** |
| k5 | 83 | 90 (C#1) | **C** |
| k6 | 95 | wraps to 10 (A#0) | **A** |

So before scaling: A owns {k1, k6}, B owns {k2, k4}, C owns {k3, k5} — two keys each, nicely balanced.

**Step 3 — add a fourth node D with two vnodes at positions 25 and 65:**

New sorted ring: `10(A) 25(D) 30(B) 45(C) 55(A) 65(D) 80(B) 90(C)` then wrap to `10(A)`.

**Step 4 — recompute owners and mark what changed:**

| Key | hash | new clockwise successor | new owner | changed? |
| --- | --- | --- | --- | --- |
| k1 | 5 | 10 (A#0) | A | no |
| k2 | 22 | 25 (D#0) | **D** | **YES (was B)** |
| k3 | 34 | 45 (C#0) | C | no |
| k4 | 60 | 65 (D#1) | **D** | **YES (was B)** |
| k5 | 83 | 90 (C#1) | C | no |
| k6 | 95 | wraps to 10 (A#0) | A | no |

Exactly **two of six keys moved** (k2 and k4), and both moved **onto the new node D** — never between pre-existing nodes. Keys k1, k3, k5, k6 kept their owners entirely. That is `2/6 ≈ 33%`, close to the fair share `1/4 = 25%` (small samples are noisy; the toy positions we chose happened to give D two keys).

Before moving on, notice a second lesson hidden in the toy: the *balance* here (two keys per node before, then A:2 B:0 C:2 D:2 after) is lumpy precisely because we used only two vnodes per node. This is the small-`v` imbalance from §1.7 in miniature — with hundreds of vnodes the post-addition distribution would be far smoother and the moved fraction would sit closer to the ideal 25%. The trace deliberately uses two vnodes so the arithmetic is hand-checkable, but do not mistake its lumpiness for a flaw in consistent hashing; it is a flaw in *using too few vnodes*, which the trace also usefully demonstrates. Real rings smooth this out by sheer number of positions.

**Step 5 — contrast with what `hash % N` would have done.** Under `hash % 3` the owners were `hash mod 3`; under `hash % 4` they become `hash mod 4`. Compute for the same hashes: `5,22,34,60,83,95 mod 3 = 2,1,1,0,2,2` and `mod 4 = 1,2,2,0,3,3`. Comparing: k1 `2→1` moved, k2 `1→2` moved, k3 `1→2` moved, k4 `0→0` stayed, k5 `2→3` moved, k6 `2→3` moved. **Five of six moved** under `hash % N` versus two under consistent hashing — and the moved keys scattered to arbitrary nodes rather than only to the newcomer. This tiny trace reproduces, in numbers you can verify by hand, the central result of the chapter: consistent hashing confines disruption to the new node's fair share, while `hash % N` reshuffles almost everything.

---

## 7c. Real-world case studies

### Case study 1 — Amazon Dynamo and Apache Cassandra (consistent hashing + vnodes)

Amazon's 2007 Dynamo paper crystallized consistent hashing for production storage: the key space is a ring, each storage node is assigned multiple positions (tokens/vnodes) on that ring, and a key's `N` replicas are the first `N` distinct physical nodes clockwise from the key's position (the "preference list"). Vnodes give Dynamo even load, smooth incremental scaling, and heterogeneity — a more powerful node simply gets more tokens. Apache Cassandra inherited this design directly: it uses a token ring with configurable vnodes per node (historically 256, now often lower), gossip to propagate the token map so any node can act as a coordinator, and clockwise replica placement across racks and datacenters. When operators add a Cassandra node, it bootstraps by claiming random token ranges and streaming only those ranges from their current owners — a textbook minimal-movement rebalance. This lineage is why "consistent hashing with virtual nodes" is the default mental model for eventually-consistent, horizontally-scaled stores.

The Dynamo/Cassandra lineage also illustrates how the partitioning choice ripples into the *consistency* design. Because the ring gives every participant the same deterministic preference list for a key, quorum reads and writes (`R + W > N`) can be computed by anyone without a coordinator election, and mechanisms like hinted handoff and read-repair operate over that same clockwise replica set. The ring is thus not merely a load-distribution device; it is the shared coordinate system that the entire availability-and-consistency protocol is built on. This tight integration — one ring driving ownership, replication, quorum membership, and recovery — is a big part of why the design has been so durable and so widely copied.

### Case study 2 — Google Bigtable and Apache HBase (range partitioning + tablet splitting)

Bigtable takes the opposite partitioning tack: it keeps rows in sorted order and splits the key space into contiguous *tablets* (HBase calls them *regions*). Ordering is a feature — clients scan ranges of row keys efficiently, which is essential for the web-index and time-series workloads these systems target. Tablets split *dynamically*: when a tablet grows past a size threshold it is divided at a midpoint into two tablets that can be served by different tablet servers, and the metadata for "which server owns which tablet range" is itself stored in a special metadata table (rooted in Chubby/ZooKeeper for the top level). The famous cost of this ordered design is the *sequential-write hot spot*: if row keys are monotonically increasing (e.g., timestamps), all writes land on the last tablet, so practitioners deliberately salt or field-swap keys to spread the write front — the exact mitigation from §1.2 and §1.9. Bigtable/HBase thus exemplify dynamic range partitioning and the operational discipline it demands.

The Bigtable metadata hierarchy is itself a nice illustration of the control-plane/data-plane split. Rather than one giant flat map of tablet ranges, Bigtable uses a three-level hierarchy — a root tablet points to metadata tablets, which point to user data tablets — so the mapping can scale to enormous numbers of tablets while the top level stays tiny and highly available in Chubby. Clients cache tablet locations and refresh on misses, exactly the "briefly stale map corrected by redirect" pattern from §1.11. This shows that even in a range-partitioned world the routing problem is solved with the same ingredients — an authoritative, consensus-anchored top level, a scalable middle tier, and cache-with-invalidation at the clients — just arranged for ranges rather than a ring.

### Case study 3 — MongoDB (range & hash sharding + mongos routing + config servers)

MongoDB offers *both* partitioning styles and lets you choose per collection: *ranged* sharding for locality-sensitive workloads and *hashed* sharding to avoid monotonic-key hot spots. Its architecture is a clean instance of the proxy routing model: clients talk to `mongos` routers, which know the shard map and forward each operation to the right shard (or scatter/gather across shards for queries that lack the shard key). The authoritative map — which chunk ranges live on which shard — lives in dedicated *config servers* (themselves a replica set for consistency and durability), exactly the "authoritative metadata in a consistent store" pattern of §1.11. MongoDB rebalances by moving *chunks* (contiguous ranges) between shards via a balancer, throttled to avoid saturating the cluster. It also illustrates the secondary-index trade-off: unless a query includes the shard key, `mongos` must scatter/gather, which is the local-index fan-out cost made visible at the query-routing layer.

MongoDB's dual offering of ranged and hashed sharding is instructive because it forces the schema designer to make the range-vs-hash decision explicitly and per-collection. Choosing hashed sharding on a monotonic `_id` avoids the newest-chunk write hot spot but sacrifices efficient range queries on that field; choosing ranged sharding preserves those scans but demands vigilance about hot chunks and the balancer's chunk migrations. MongoDB's requirement that the shard key be present for a targeted (non-scatter) query also teaches a hard lesson many teams learn late: the shard key must be chosen to appear in your most common and most latency-sensitive queries, or those queries silently degrade into cluster-wide fan-outs. It is a clean, real-world embodiment of the principle that the partition key is a query-design decision, not just a storage one.

### Case study 4 — Elasticsearch (fixed number of shards decided upfront)

Elasticsearch is the canonical fixed-partition system: when you create an index you choose the *number of primary shards*, and that number is **immutable** for the life of the index (changing it requires reindexing into a new index). Each shard is a self-contained Lucene index; documents are routed to a shard by `hash(routing_key) % number_of_primary_shards`, and shards are then distributed (and replicated) across nodes, moving as *whole shards* when the cluster grows or shrinks. This design makes rebalancing simple and predictable — you relocate entire shards, never individual documents — but it front-loads a hard capacity decision: too few shards and you cannot spread across many future nodes or parallelize queries; too many and each shard carries fixed overhead (memory, file handles, cluster-state bloat). Elasticsearch's "shard sizing" guidance and the pain of reindexing to change shard count are a direct, real-world consequence of the fixed-partition trade-off in §1.10 and the "choose `P` wisely" warning in §4.3.

Elasticsearch's evolution also shows the industry grappling with the "immutable `P`" pain and building escape hatches. Features like the split index API (to increase shard count by an integer factor via a rebuild), the shrink API (to decrease it), and rollover indices (create a fresh index periodically and search across them via an alias) all exist precisely because a fixed shard count is too rigid for real, growing workloads. These workarounds confirm the chapter's warning: fixing `P` buys operational simplicity in rebalancing but exacts a real cost when your capacity forecast turns out wrong, and much engineering goes into softening that cost after the fact. The prudent lesson is to over-provision `P` generously up front for anything you expect to grow, since raising it later — even with the split API — is far more disruptive than having chosen a larger number originally.

### Case study 5 — Discord's message store and hot-partition handling

Discord stores its enormous message history in Cassandra (later ScyllaDB), partitioned so that messages for a channel are grouped by a compound key of `(channel_id, bucket)` where `bucket` is a time window. This design keeps a channel's messages together for efficient range reads *and* bounds partition size by bucketing time, but it exposes a classic hot-partition problem: a single massive, extremely active channel (a huge community's general channel) concentrates a firehose of writes and reads onto the partition owning its current time bucket. Discord's public engineering writeups describe exactly the mitigations from this chapter — careful choice of the partition key to bound partition size, time-bucketing to spread a channel's history across many partitions instead of one unbounded partition, and moving to ScyllaDB partly to better absorb hot partitions. Their experience is a vivid reminder that even a well-partitioned system must actively manage *access skew*: uniform key distribution does not imply uniform load, and the busiest logical entity will always test the limits of a single partition.

Discord's evolution also illustrates the *bound-the-partition-size* discipline that time-bucketing provides. An unbounded partition (all messages for a channel forever) would grow without limit, eventually becoming both a storage and a performance hot spot no hash could fix, because it is one logical key. By making the partition key `(channel_id, time_bucket)`, they cap each partition's size at roughly one bucket's worth of messages and spread a busy channel's history across many partitions over time, so reads of recent history hit a bounded, cacheable partition. The general principle — never let a single partition key accumulate unbounded data or unbounded traffic; add a bucketing dimension to keep partitions bounded — is one of the most reliable ways to design a sharding key that stays healthy as individual entities grow arbitrarily large.

---

## 8. Common pitfalls & gotchas

1. **Using `hash(key) % N` in production.** The cardinal sin. It works until the first time `N` changes, then relocates ~`(N−1)/N` of keys, causing a cache stampede and possible outage. It hides in load-balancer configs, client libraries, and "temporary" code that lives forever. Replace with consistent hashing, rendezvous hashing, or fixed partitions.
2. **Choosing too few partitions upfront (fixed-partition systems).** If you pick `P = 8` because you have 4 nodes today, you can never spread across more than 8 nodes, and query parallelism is capped at 8. Pick `P` far larger than your maximum expected node count (e.g., hundreds to low thousands), accepting the per-partition overhead.
3. **No virtual nodes.** Naive one-point-per-node consistent hashing has `O(log N)` load imbalance — the busiest node can carry several times the average — and a node removal dumps all its load on one neighbor. Always use vnodes (hundreds per node) unless you have a specific reason not to.
4. **Ignoring hot keys / access skew.** Uniform *key* distribution does not give uniform *load*. A single celebrity key saturates its partition no matter how good your hash is. Detect hot keys (heavy-hitter sketches) and mitigate with salting, caching, replicas, or dedicated shards.
5. **Using a non-uniform "hash."** `id % 10`, `len(key)`, or the low bits of a sequential id are *not* uniform hashes; they cluster and destroy every balance guarantee. Use FNV, MurmurHash, xxHash, or CRC (for speed) — a function with good avalanche behavior.
6. **Rebalancing all at once, saturating the network.** Even a minimal-movement scheme can brown out the cluster if it streams all the moving data immediately, starving live traffic of bandwidth. Rate-limit / throttle rebalancing and prioritize foreground traffic.
7. **Fully-automatic rebalancing coupled to automatic failure detection.** A slow (not dead) node gets misdeclared failed, triggers a rebalance, the extra load slows neighbors, they get misdeclared failed — a cascading death spiral. Keep a human (or a very conservative controller) in the loop for rebalance commits.
8. **Secondary-index write amplification (global indexes).** A single document write may fan out to several term-partitioned index shards on different nodes. If you assumed a global index write is as cheap as a single-node write, you will be surprised by latency and by index lag under load.
9. **Scatter/gather blowup (local indexes).** Every non-primary-key query fans out to *all* shards, so latency is bounded by the slowest shard and failure probability rises with shard count. Design queries to include the partition key, or use global indexes for read-heavy attributes.
10. **Monotonic keys hot-spotting the newest partition.** Timestamps and auto-increment ids concentrate all current writes on one range partition. Salt them, prefix with a high-cardinality field, or use hash sharding for the write path.
11. **Forgetting the ring wrap-around in `Get`.** If `sort.Search` returns `len(sorted)` and you don't wrap to index 0, the last arc's keys are silently dropped or mis-owned. This is the most common bug in hand-rolled rings.
12. **Racing the ring on topology change.** If readers and the `Add`/`Remove` writer share the ring without a lock, you get data races and possibly torn reads of the sorted slice. Guard with `sync.RWMutex` (readers share, mutators exclude).
13. **Rehashing everything to change vnode count.** Increasing vnodes per node reshuffles the ring; doing it live under load causes a mini remapping storm. Change vnode counts during low-traffic windows and throttle the resulting movement.
14. **Assuming replication and partitioning are the same thing.** They are orthogonal. Replicating a hot partition doesn't shrink its write load (every replica takes every write); partitioning a rarely-changing tiny dataset adds complexity for no benefit. Reason about them separately.
15. **Stale routing maps without redirect handling.** A client with an out-of-date topology will contact the wrong node during a rebalance. If the contacted node can't redirect (or the client can't refresh and retry), requests fail. Always support redirect + bounded-retry + map refresh.
16. **Unbounded retries during routing storms.** When a rebalance is in progress, naive infinite retries turn every client into a thundering herd. Bound retries and use exponential backoff with jitter.
17. **Choosing the partition key without knowing the query patterns.** The partition key silently determines which queries stay on one shard and which fan out. Picking it before understanding access patterns often forces expensive scatter/gather on your most common query.
18. **Cross-shard transactions treated as free.** Once an operation spans shards, you are back to two-phase commit or sagas (file `02`), with their latency and failure complexity. Design keys so that transactional units live on one shard whenever possible.

---

## 9. Best practices & when to use vs. not

### 9.1 Use when...

Partition when your dataset or write throughput exceeds what a single (replicated) machine can hold or handle — this is the primary, non-negotiable trigger. Partition when you need *horizontal, incremental scalability*: the ability to grow capacity by adding commodity nodes rather than buying ever-bigger machines. Partition when you need *fault isolation* so that one node's failure degrades only `1/N` of the keyspace rather than everything. And partition when you want *parallelism* for large scans, imports, or analytics, since pre-divided data lets you fan work across nodes. In all these cases, pair partitioning with replication (each partition replicated for durability) and choose the partitioning strategy — range vs. hash — based on whether ordered scans or uniform load matters more.

A useful additional trigger is *anticipated* rather than current scale: if you can foresee that a system will cross the single-node ceiling within its design lifetime, it is far cheaper to design a partition key and a routing story *now* than to retrofit sharding onto a schema and query layer that assumed one node. This does not mean prematurely deploying a hundred-node cluster for a tiny app — it means choosing keys and access patterns that *will* shard cleanly when the time comes, so the eventual transition is a deployment change rather than a rewrite. Designing for shardability early, even while running on a single node, is one of the highest-leverage architectural decisions available to a growing system.

### 9.2 Avoid when...

Do *not* partition a dataset that comfortably fits on one machine with room to grow; a single well-replicated node is simpler, supports full transactions and joins trivially, and avoids all the routing and rebalancing machinery. Avoid partitioning when your workload is dominated by queries that inherently touch many keys across the whole space (heavy cross-key transactions or global aggregations), because those become expensive cross-shard operations — sometimes a single big machine or a specialized analytics store is better. Avoid *hash* partitioning when your bread-and-butter access is range scans (use range partitioning instead), and avoid *range* partitioning when your keys are monotonic and you cannot salt them (use hash instead). Above all, avoid `hash % N` and avoid picking a fixed partition count you'll regret.

Premature partitioning is a real and underappreciated failure mode. Sharding a small system adds routing hops, rebalancing machinery, cross-shard transaction complexity, and operational surface — all for a dataset that a single replicated node would serve faster and more simply. The complexity is not free: every join becomes a design question, every transaction a scope question, every query a fan-out question. If your data fits comfortably on one machine and will for the foreseeable future, the correct engineering decision is to *not* shard and to instead invest in a clean, shard-*able* schema so you can shard later if you must. "Scale when you need to, not before" is sound advice here, tempered only by the "design for shardability early" caveat above — the two together mean *prepare* to shard without prematurely *paying* for it.

### 9.3 Tips

Choose a genuinely uniform hash and test its distribution before trusting it. Use hundreds of vnodes per node for even load and smooth rebalancing; make vnode count configurable and capacity-weighted for heterogeneous fleets. Store authoritative topology in a consensus store (etcd/ZooKeeper) or config servers, and have clients/proxies *watch* it rather than poll. Throttle rebalancing and prioritize foreground traffic. Detect hot keys continuously and keep a toolbox of mitigations ready (salting, caching, dedicated shards). Design the partition key from the query patterns, so common queries stay on one shard and transactional units don't span shards. Always handle stale-map redirects with bounded, jittered retries. And instrument per-shard load, size, and latency so you can *see* imbalance before it becomes an outage.

Two further tips repay the effort disproportionately. First, *test your rebalance path before you need it*: run a scale-out and a node-failure in a staging cluster under realistic load, measure the fraction of data that moves and the impact on foreground latency, and tune your throttle accordingly — discovering your rebalance saturates the network during a real incident is the worst time to learn it. Second, *make the topology observable and auditable*: keep a clear, queryable record of which node owns which partition and replica, so that during an incident you can answer "where does this key live?" instantly rather than reverse-engineering it from hashes. These operational investments — rehearsed rebalancing and observable topology — separate teams who operate sharded systems calmly from those who firefight them.

A final architectural tip: keep the partition key *immutable* for a record once written. If a record's partition key can change, then the record must physically move partitions on every such change, which is expensive and races with concurrent access. Systems that allow mutable partition keys (some do, at a cost) implement it as a delete-plus-insert across partitions, often losing atomicity in the process. Choosing a stable, immutable attribute as the partition key — an id assigned at creation, not a mutable status or location — sidesteps this entire class of complexity and is a hallmark of a well-designed sharded schema.

### 9.4 Decision checklist

- **Does the data/write load exceed one machine?** If no, don't partition yet.
- **Do you need ordered range scans?** Yes → range partitioning; no → hash partitioning (or compound).
- **Are keys monotonic?** Yes → salt/prefix them, or use hash sharding for writes.
- **Will the node count change over time?** Yes → consistent hashing / rendezvous / fixed partitions; never `mod N`.
- **How many nodes might you ever have?** Set fixed `P` (or vnode count) well above that.
- **Do you have heterogeneous hardware?** Use weighted vnodes or weighted rendezvous.
- **What's your read/write ratio for secondary queries?** Read-heavy → global (term) indexes; write-heavy → local (document) indexes.
- **Who holds the routing map?** Client-side (fast), proxy (simple clients), or coordinator (no extra tier) — back it with etcd/ZK.
- **Is rebalancing throttled and (semi-)supervised?** It must be, to avoid saturation and feedback loops.
- **Are your transactional units within one shard?** Aim for yes to avoid cross-shard 2PC.

### 9.5 Operational maturity ladder

Teams tend to mature through predictable stages, and knowing the ladder helps you skip the painful rungs. *Stage 0* is a single node — fine until it isn't. *Stage 1* is naive sharding, often accidentally with `hash % N`, which works until the first scale-out disaster teaches the remapping lesson the hard way. *Stage 2* adopts consistent hashing or fixed partitions and gains safe scale-out, but often still with one point per node (imbalance) and no hot-key handling. *Stage 3* adds vnodes, capacity weighting, authoritative topology in a consensus store, and throttled rebalancing. *Stage 4* adds online hot-key detection and mitigation, replica-aware failure-domain placement, and supervised (not blindly automatic) rebalancing that resists feedback loops. The goal of this chapter is to let you *start* near Stage 3 and understand Stage 4, rather than rediscovering each rung through outages.

The most valuable thing the ladder offers is *permission to skip rungs*. There is no learning benefit to experiencing a Stage-1 remapping storm firsthand; the lesson is fully transferable from this chapter, and the outage is pure cost. Similarly, there is no reason to ship naive one-point-per-node consistent hashing (Stage 2) when vnodes (Stage 3) are a small additional effort that eliminates a whole class of imbalance incidents. The discipline of studying the failure modes *before* building — knowing that you will need vnodes, throttled rebalancing, authoritative metadata, and hot-key handling — lets a team design a Stage-3 system from day one and grow into Stage 4 deliberately, rather than being dragged up the ladder one production incident at a time. That is the entire practical payoff of reading a chapter like this one.

---

## 10. Glossary

| Term | Definition |
| --- | --- |
| Partition / Shard | A subset of the dataset stored and served by a node. |
| Partitioning key | The key attribute used to decide a record's partition. |
| Clustering key | A secondary key that orders records *within* a partition. |
| Range partitioning | Assigning contiguous sorted key ranges to partitions. |
| Hash partitioning | Assigning keys to partitions by a hash of the key. |
| Consistent hashing | Ring-based scheme where a key is owned by the next node clockwise. |
| Ring | The circular hash space onto which nodes and keys are mapped. |
| Virtual node (vnode) / Token | One of many ring positions a physical node owns, for balance. |
| Rendezvous / HRW hashing | Owner = node with max `hash(key,node)`; no ring needed. |
| Minimal-movement property | On a node change, only ~`K/N` keys move (the fair share). |
| Remapping storm | Mass key relocation (as under `hash % N`) causing cache stampede. |
| Hot spot / Hot key | A partition or key receiving disproportionate load. |
| Skew | Uneven distribution of data (key skew) or load (access skew). |
| Key salting / splitting | Fanning a hot key across sub-keys to spread its load. |
| Rebalancing | Moving partitions between nodes to restore even load. |
| Fixed partitions | A constant number `P` of partitions, moved whole between nodes. |
| Dynamic partitioning | Splitting/merging partitions based on size (HBase, Bigtable). |
| Proportional partitioning | Partition count scales with node count (Cassandra vnodes). |
| Request routing | Directing a request to the node owning its key. |
| Client-side routing | The client computes the owner and connects directly. |
| Proxy / routing tier | A middle layer (mongos, Twemproxy) that forwards to owners. |
| Coordinator forwarding | Any node accepts a request and forwards to the owner. |
| Config server | A store of authoritative shard-map metadata (MongoDB). |
| Preference list | The ordered set of nodes holding a key's replicas (Dynamo). |
| Local / document-partitioned index | Secondary index co-located with the data it describes. |
| Global / term-partitioned index | Secondary index partitioned by indexed term. |
| Scatter/gather | A query fanned out to all partitions and merged. |
| Tablet / Region | A range partition in Bigtable / HBase. |
| Preference / fair share | The `≈ 1/N` of load or data a node should own. |
| Balls-into-bins | The probability model for hashing keys into partitions. |

---

## 11. Further reading

- **Karger, Lehman, Leighton, Panigrahy, Levine, Lewin (1997), "Consistent Hashing and Random Trees: Distributed Caching Protocols for Relieving Hot Spots on the World Wide Web."** The founding paper. Introduces consistent hashing to bound cache remapping and proves the balance and monotonicity properties.
- **DeCandia et al. (2007), "Dynamo: Amazon's Highly Available Key-value Store."** The production blueprint for consistent hashing with virtual nodes, preference lists, quorums, and hinted handoff. Essential reading for how the theory becomes a real store.
- **Thaler & Ravishankar (1998), "Using Name-Based Mappings to Increase Hit Rates" (Rendezvous / HRW hashing).** The original highest-random-weight paper; shows minimal-disruption mapping without a ring and its natural weighting.
- **Chang et al. (2006), "Bigtable: A Distributed Storage System for Structured Data."** The canonical range-partitioning-with-dynamic-tablet-splitting design, including the metadata hierarchy and Chubby's role.
- **Kleppmann, *Designing Data-Intensive Applications*, Chapter 6 ("Partitioning").** The best textbook treatment tying range vs. hash, rebalancing strategies, routing, and secondary indexes together with production examples.
- **Lamport / consensus and coordination literature (ZooKeeper: Hunt et al. 2010; etcd/Raft: Ongaro & Ousterhout 2014).** For the authoritative-metadata substrate that routing depends on.

Read these in roughly this order: DDIA Ch.6 first for the map of the territory, then Karger for the core proof, Dynamo for the production shape, Bigtable for the range/ordered alternative, and the rendezvous paper for the elegant ring-free variant. The coordination papers explain the consensus store under the routing layer. Together they cover both the *why* (proofs, guarantees) and the *how* (real systems) of everything in this chapter, and they repeatedly reinforce the two lessons that matter most: never `mod N`, and uniform keys do not imply uniform load.

---

## 12. Test your understanding

**Conceptual**

<details>
<summary>Q1. Why does <code>hash(key) % N</code> relocate almost all keys when N changes, and roughly what fraction moves going from N to N+1?</summary>

Because the modulus itself changes, every key is re-divided against a different number, so `h mod N` and `h mod (N+1)` differ for almost all `h`. A key stays only when the two agree, which happens for roughly `1/(N+1)` of uniformly distributed hashes. Therefore about `N/(N+1) ≈ (N−1)/N` of keys move — e.g., ~90% going from 10 to 11 nodes. This is the remapping catastrophe that motivates consistent hashing.
</details>

<details>
<summary>Q2. What is the minimal-movement property, and why is consistent hashing asymptotically optimal?</summary>

When one node is added or removed, only about `K/N` keys change owner — the departing/arriving node's fair share — and every moved key involves only that one node. It is optimal because *any* balanced scheme must move at least the newcomer's fair share (`Θ(K/N)`) somewhere; consistent hashing hits that lower bound in expectation, versus `hash % N` which moves `N` times more.
</details>

**Applied**

<details>
<summary>Q3. Your consistent-hash cluster of 20 nodes has one node consistently 3x busier than the others. What is the likely cause and fix?</summary>

Almost certainly *naive consistent hashing without vnodes*: with only 20 random ring points, arc sizes vary widely (`O(log N)` imbalance), so one node landed owning a huge arc. The fix is virtual nodes — give each physical node hundreds of ring positions so its load averages over many small arcs (variance falls like `1/√vnodes`). If it persists even with vnodes, suspect a *hot key* (access skew) rather than key-count imbalance, and mitigate with salting/caching.
</details>

<details>
<summary>Q4. You must support "get all orders between two timestamps" efficiently, but timestamps are monotonic. How do you partition?</summary>

Range partitioning gives efficient timestamp scans but hot-spots all current writes on the newest partition. The standard resolution is a *compound key*: partition (hash) on a high-cardinality field like `customer_id` to spread writes, and use `timestamp` as the clustering key so scans are ordered *within* a partition. A global time-range query then fans out, but per-customer time ranges are efficient and writes are spread. If you truly need global time scans and can tolerate the write spread, pre-split the range and salt the timestamp prefix.
</details>

**Interview**

<details>
<summary>Q5. Compare consistent hashing and rendezvous hashing. When would you pick each?</summary>

Both give minimal movement (`≈ K/N` per node change). Consistent hashing uses a shared sorted ring: `O(log(N·V))` lookups, needs vnodes for balance, has deep production tooling — best at very large scale or where ring infrastructure exists. Rendezvous scores every node per key (max of `hash(key,node)`): `O(N)` lookup but naturally balanced without vnodes, cleanly weighted for heterogeneity, and yields a natural top-k replica ranking — best for dozens-to-hundreds of nodes and simpler code. Pick rendezvous for simplicity and balance-without-vnodes; pick consistent hashing for lookup speed at huge scale.
</details>

<details>
<summary>Q6. Walk through what happens, end to end, when you add a node to a Cassandra-style cluster.</summary>

The new node picks its vnode tokens (random ring positions). Via gossip, the cluster learns the new token map. Each new token claims an arc from the node currently owning that arc, so the newcomer's ranges are the union of many small slices stolen from many existing nodes. The new node *bootstraps* by streaming only those ranges from their current owners — a throttled transfer. Because vnodes scatter the newcomer across the ring, the streaming load is shared across many source nodes (fast, no single-neighbor hotspot). Clients/coordinators update their topology and begin routing the moved keys to the new node. Total data moved ≈ the newcomer's fair share (`K/(N+1)`), not the whole dataset.
</details>

**Advanced**

<details>
<summary>Q7. Why is fully-automatic rebalancing combined with automatic failure detection dangerous, and how do you make it safe?</summary>

It creates a positive feedback loop: a merely *slow* node is misdeclared *dead*; its data is auto-rebalanced onto neighbors; the extra load + transfer traffic slows those neighbors; they get misdeclared dead; cascading rebalances tear the cluster apart though nothing was actually broken. Safeguards: require a human (or a conservative, rate-limited controller) to *commit* rebalances; use robust failure detection (phi-accrual, quorum-based) that distinguishes slow from dead; throttle rebalance bandwidth and prioritize foreground traffic; add hysteresis/backoff so transient slowness doesn't trigger movement. Automation should *propose*; supervision should *dispose*.
</details>

<details>
<summary>Q8. You have a global (term-partitioned) secondary index and need it perfectly consistent with the base data. What are your options and their costs?</summary>

A document write may update several index partitions on different nodes, so perfect consistency requires *atomicity across those partitions* — i.e., a distributed transaction (two-phase commit), which adds latency, coordinator/blocking risk, and reduced availability (file `02`). The common alternative is *asynchronous* index updates: the base write commits immediately and index updates propagate shortly after, giving eventual consistency (the index can briefly lag, so read-your-writes on the index isn't guaranteed). A middle path is to make index updates idempotent and driven off a durable change log (CDC), so they can be retried to convergence. Choose 2PC only if you truly cannot tolerate index lag; most systems accept async and design around the staleness.
</details>

---

## 13. Hands-on exercises

### Exercise 1 — Implement a consistent-hash ring (starter)

Implement the `Ring` type from §5.2 from scratch: `Add`, `Remove`, and `Get`, with a sorted `[]uint32` and `sort.Search` lookup, guarded by a `sync.RWMutex`. Write a table-driven test that inserts three nodes and asserts a known key maps to a stable owner across repeated calls.

```go
// Stub:
type Ring struct { /* mu, replicas, sorted, hashToNode */ }
func NewRing(replicas int) *Ring { /* TODO */ }
func (r *Ring) Add(nodeID string)    { /* TODO */ }
func (r *Ring) Remove(nodeID string) { /* TODO */ }
func (r *Ring) Get(key string) (string, bool) { /* TODO: binary search + wrap */ }
```

**Why this matters:** The ring is the single most-asked distributed-systems implementation in interviews, and building it yourself — including the wrap-around bug everyone hits — cements the ownership rule and the `O(log V)` lookup.

### Exercise 2 — Add weighted virtual nodes (intermediate)

Extend `Add` to accept a per-node *weight*, so a node with weight 2 gets twice as many vnodes as a weight-1 node. Verify with a distribution test that a weight-2 node owns roughly twice the keys of a weight-1 node in a mixed cluster.

```go
func (r *Ring) AddWeighted(nodeID string, weight int) {
	// TODO: place weight * baseVnodes positions for this node
}
```

**Why this matters:** Real clusters are heterogeneous. Capacity-proportional load is what lets you mix old and new hardware and retire machines gracefully — a Stage-3 operational capability.

### Exercise 3 — Measure load variance vs. vnode count (intermediate)

Reproduce §5.4 in Go: build rings with vnode counts `{1, 4, 16, 64, 256}`, assign 100k keys across 10 nodes, and print `max/avg` load for each. Plot or tabulate the results and confirm the `1/√vnodes` trend.

```go
func imbalance(vnodes int) float64 {
	// TODO: build ring, count per-node keys, return max/avg
}
```

**Why this matters:** Turning the `1/√vnodes` law from a claim into a measured curve builds the intuition for *choosing* a vnode count, and shows viscerally why one point per node is unacceptable.

### Exercise 4 — Implement rendezvous (HRW) hashing (intermediate)

Implement `HRWGet(key, nodes)` returning the max-weight node, plus `HRWTopK(key, nodes, k)` returning the top-k owners (for replica placement). Test that removing a node changes owners *only* for keys whose top choice was that node, and that they fall to their former second choice.

```go
func HRWGet(key string, nodes []string) string { /* TODO */ }
func HRWTopK(key string, nodes []string, k int) []string { /* TODO: sort by score */ }
```

**Why this matters:** HRW is the elegant, ring-free alternative with free balance and natural replica ranking. Implementing it clarifies the difference between the two minimal-movement families and gives you a tool that's often simpler than a ring.

### Exercise 5 — Build a mini sharded KV store with routing (project)

Combine the pieces: run several in-process "shard" servers, each a `map[string]string` behind a mutex; put a `Ring` in front as the router; implement `Put`/`Get` that route to the owning shard. Then implement *rebalancing*: add a shard, move only the affected keys (query the ring before/after), and verify no key is lost and only ~`K/N` keys moved. Add redirect handling and bounded, jittered retries.

```go
type ShardedKV struct {
	ring   *Ring
	shards map[string]*Shard // nodeID -> shard
}
func (kv *ShardedKV) Put(key, val string) error { /* route + store */ }
func (kv *ShardedKV) Get(key string) (string, bool, error) { /* route + fetch */ }
func (kv *ShardedKV) AddShard(nodeID string) (movedKeys int) { /* rebalance minimally */ }
```

**Why this matters:** This is the whole chapter in miniature — partitioning, routing, and *online, minimal-movement rebalancing* — and it surfaces every real concern (locking, redirects, key loss, throttling) in a controlled setting you can test with the race detector.

---

## 14. Common misconceptions

### Misconception 1: "Consistent hashing means every node always has exactly equal load."

- ❌ **Wrong:** People assume the word "consistent" guarantees perfectly even load.
- ✅ **Right:** *Consistent* refers to *stability under topology change* (few keys move), not to perfect balance. Naive consistent hashing actually has `O(log N)` load imbalance; you need *virtual nodes* to get even load. And even then, *access skew* (hot keys) can make load uneven regardless of how evenly keys are distributed.

### Misconception 2: "Partitioning and replication are alternatives — pick one."

- ❌ **Wrong:** Teams treat "should we shard or replicate?" as an either/or decision.
- ✅ **Right:** They are orthogonal and almost always combined. Replication makes copies (durability, read scaling); partitioning splits the whole (capacity, write scaling). Production systems partition the data *and* replicate each partition. They solve different problems and you design them mostly independently.

### Misconception 3: "A good hash function eliminates hot spots."

- ❌ **Wrong:** "We use MurmurHash, so our load is perfectly even."
- ✅ **Right:** A uniform hash spreads *keys* evenly, but says nothing about *access frequency*. A single celebrity key hammers one partition no matter how good the hash is — hashing cannot subdivide the load of one key. Hot-key handling (salting, caching, dedicated shards) is a separate discipline on top of good hashing.

### Misconception 4: "More partitions is always better."

- ❌ **Wrong:** "Let's use 100,000 shards so we can scale forever."
- ✅ **Right:** Each partition carries fixed overhead — memory, file handles, metadata in cluster state, per-partition connections, and coordination cost. Too many partitions bloats the cluster and slows everything. You want *enough* partitions to spread across your maximum node count with headroom, not the maximum imaginable number.

### Misconception 5: "Rebalancing is instantaneous and free once you avoid `mod N`."

- ❌ **Wrong:** "Consistent hashing moves little data, so adding a node is instant and costless."
- ✅ **Right:** Minimal movement means *less* data moves, but that data still must be *streamed* between nodes, consuming disk and network bandwidth. Unthrottled, even a minimal rebalance can saturate the network and brown out live traffic. Rebalancing must be both minimal *and* rate-limited, and often supervised to avoid feedback loops with failure detection.

---

## 15. Summary and connections

Partitioning is how a dataset outgrows a single machine: split the key space into shards, each stored and served independently, so storage and write throughput scale horizontally with the number of nodes. The two base strategies — *range* (ordered, great for scans, prone to sequential-write hot spots) and *hash* (uniform, great for spread, hostile to range scans) — trade order against balance, and compound keys reconcile them. The chapter's central lesson is about *change*: the naive `hash % N` mapping relocates `≈ (N−1)/N` of all keys whenever the node count changes, a remapping catastrophe we proved and measured. *Consistent hashing* fixes this by mapping nodes and keys onto a ring and assigning each key to its clockwise successor, so a topology change disturbs only one arc and moves only the fair share `≈ K/N` — asymptotically optimal. *Virtual nodes* then cure consistent hashing's `O(log N)` load imbalance (variance falls like `1/√vnodes`), enable graceful removal and heterogeneous capacity, and speed rebalancing by spreading transfers across many peers. *Rendezvous (HRW) hashing* achieves the same minimal-movement guarantee ring-free, with natural balance and replica ranking, at `O(N)` lookup. Hot keys — access skew that survives any good hash — demand a separate toolbox: salting, caching, dedicated shards, randomized prefixes. Rebalancing must decouple partition count from node count (fixed, dynamic, or proportional schemes), be throttled, and be supervised to avoid feedback loops. Routing — client-side, proxy, or coordinator — turns a key into a node, backed by authoritative metadata in a consensus store. And secondary indexes force a read-vs-write trade-off between local (cheap writes, scatter/gather reads) and global (cheap reads, expensive distributed writes) designs.

Stepping back, the single most transferable idea in this chapter is a design principle you can apply far beyond partitioning: *make ownership a function of the item and the current set of participants, never of the count of participants.* Every good scheme here — consistent hashing, rendezvous hashing, stable partition placement — obeys it, and the one bad scheme, `hash % N`, violates it and is punished with the remapping catastrophe. The same principle recurs whenever you must assign work, data, or responsibility across a changing set of workers: derive the assignment from stable identities and relative comparisons, not from a modulus over a mutable count, and your assignment will change minimally as the set evolves. Carry that principle out of this chapter even if you forget every other detail.

A second transferable idea is the relentless separation of *policy from mechanism* and *control plane from data plane*. Ownership math is mechanism; when and how fast to rebalance is policy; the authoritative topology is the control plane; the sharded bytes are the data plane. Good systems keep these cleanly separated so each can be reasoned about, tuned, and made reliable independently — strong consistency for the tiny control plane, high throughput for the huge data plane, minimal-movement math for ownership, and conservative human-supervised policy for rebalancing. Muddling these layers is the source of a surprising fraction of production incidents, and keeping them apart is a hallmark of mature design.

These ideas connect tightly to the rest of this fault-tolerance chapter. **Replication and consistency** are the necessary partner to partitioning: every shard is itself replicated across failure domains, and the per-shard consistency model (quorums, `R + W > N`) is orthogonal to how keys are partitioned. **Failure models and resilience patterns (file `01`)** are what trigger — and can poison — rebalancing: robust failure detection is the difference between a healthy self-healing cluster and a cascading rebalance death spiral, which is why partitioning systems lean on phi-accrual detectors, hysteresis, and human-supervised rebalance commits. **Distributed transactions (file `02`)** are the direct consequence of splitting data: an operation that must be atomic across shards drags you into two-phase commit or sagas, so a core partitioning design goal is to keep transactional units *within a single shard* whenever possible — the partition key choice is, in part, a transaction-scope decision. **Checkpointing, logging, and recovery (file `03`)** apply *per shard*: each partition durably logs and checkpoints its own state and recovers independently, so recovery parallelizes across shards and a single shard's recovery does not block the cluster — but the routing/metadata layer must correctly re-point traffic as recovered shards come back and as ownership shifts during a rebalance. Seen together, partitioning is the load-and-capacity axis of scalability, replication is the durability-and-availability axis, transactions are the atomicity axis across shards, and recovery is the per-shard durability mechanism — four orthogonal concerns that a real system must compose coherently, with partitioning providing the addressing scheme that ties them all to physical nodes.

---

## 16. Notation / quick reference

| Concept | Formula / rule | Notes |
| --- | --- | --- |
| Keys moved, `hash % N`, N→N+1 | `≈ N/(N+1) ≈ (N−1)/N` | Almost all; the catastrophe |
| Keys moved, consistent hashing | `≈ K/(N+1)` | Newcomer's fair share only |
| Speedup vs. mod-N | `≈ N×` less data moved | e.g., 10× at N=10 |
| Ring ownership rule | first vnode with `pos ≥ hash(key)`, else wrap to index 0 | clockwise successor |
| Ring lookup cost | `O(log(N·V))` | `V` = vnodes per node |
| Naive ring imbalance | busiest node `Θ(log N)` × avg | why vnodes are needed |
| Vnode load std-dev | `∝ 1/√(vnodes)` | 256 vnodes → few % spread |
| Rendezvous owner | `argmax_n hash(key, n)` | `O(N)` lookup, no ring |
| Rendezvous top-k | sort nodes by `hash(key,n)`, take k | natural replica set |
| Weighted vnodes | vnodes ∝ node capacity | heterogeneous fleets |
| Fair share per node | `≈ 1/N` of keys/load | balance target |
| Fixed-partition move on rescale | `≈ P/N` whole partitions | move whole partitions |
| Vnode count guidance | hundreds per node (e.g., 128–256) | balance vs. metadata cost |
| Partition count guidance (fixed `P`) | `P` ≫ max node count | can't be changed cheaply |
| Routing options | client-side (1 hop) / proxy (2) / coordinator (2) | back with etcd/ZK |
| Secondary index trade-off | local: cheap write, scatter read / global: cheap read, distributed write | choose by read:write ratio |
| Hot-key mitigation | salt (write-hot) / cache (read-hot) / dedicated (celebrity) / prefix (monotonic) | needs detection first |
| Rebalance safety | minimal + throttled + supervised | avoid saturation & feedback loops |

This table is a whiteboard-and-pager cheat sheet: the top rows give the two numbers you must be able to derive on demand (`(N−1)/N` moved under `mod N`, `K/(N+1)` moved under consistent hashing), and the lower rows give the operational defaults you reach for when designing or debugging a sharded system. If you remember nothing else, remember the first two rows and the last row: `mod N` moves almost everything, consistent hashing moves a fair share, and any rebalance must be minimal, throttled, and supervised. Everything else in this chapter is elaboration and justification of those few load-bearing facts.

A closing synthesis: partitioning is the discipline of dividing an unbounded problem across bounded machines while keeping the division cheap to change. The mathematics — the `(N−1)/N` catastrophe, the `K/N` guarantee, the `1/√(vnodes)` variance law — exists to make one operation, adding or removing a node, safe and routine rather than rare and catastrophic. Master that one operation, layer replication and routing and hot-key handling around it, keep your control plane and data plane separate, and you have the foundation on which every internet-scale system is built. The rest is careful engineering; the core is this chapter.

To make the quick-reference genuinely portable, rehearse the three derivations until you can produce them cold: (1) under `mod N`, a key survives a resize only when `h mod N == h mod (N+1)`, which happens for a `≈ 1/(N+1)` fraction, so `≈ N/(N+1)` move; (2) under consistent hashing, a newcomer captures one uniformly-random arc containing `≈ K/(N+1)` keys and nothing else moves; (3) a node's load with `v` vnodes is a sum of `v` independent arcs whose relative deviation shrinks like `1/√v`. These three lines are the analytical backbone of everything above, and a reader who can reconstruct them from scratch has truly internalized the chapter rather than merely memorized its conclusions.

Finally, a note on how to *use* this reference in practice. When you approach a new sharded system — designing one or debugging one — walk the quick-reference top to bottom as a checklist: confirm the ownership scheme is not `mod N`; confirm vnodes (or an equivalent balance mechanism) are in place; confirm the authoritative topology lives in a consensus store and clients handle staleness; confirm rebalancing is throttled and supervised; confirm hot-key detection and mitigation exist; and confirm the secondary-index and cross-shard-transaction costs are understood. Each row of the table maps to a real failure mode documented earlier in this chapter, so a system that checks every row is a system whose known failure modes have all been considered. That disciplined, checklist-driven review — grounded in the derivations and the failure catalog above — is the most reliable way to turn the theory of this chapter into dependable, production-grade practice.

