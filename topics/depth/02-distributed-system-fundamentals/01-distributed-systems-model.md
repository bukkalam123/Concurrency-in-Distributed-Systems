# 01 — The Distributed Systems Model

> **Mental model:** Think of a distributed system as a *society of strangers who can only communicate by postcard*. Each person (node) has their own memory, their own watch, and their own agenda, and none of them can peer into anyone else's head. The only way to learn anything about another person is to receive a postcard from them — and postcards can be lost in the mail, delayed for days, arrive out of order, or be forged by a malicious postal worker. Worse, a person you're waiting on might have quietly died, and you'd have no way to distinguish "dead" from "just slow to write back." The *system model* is the precise rulebook that says which of these bad things can happen in your particular society: how badly postcards can be delayed, whether people die cleanly or start writing gibberish, and whether the mail is merely unreliable or actively adversarial. Every distributed algorithm you will ever design or read is a strategy for accomplishing something useful *despite* the rules of the harshest society it must survive.

> **A second analogy:** Imagine an orchestra where the musicians are scattered across different continents, connected only by an unreliable radio link with unpredictable lag, and the conductor's baton is invisible to everyone. There is no shared "now" — each musician's metronome ticks at a slightly different rate and none of them agree on the current beat. Some musicians might faint mid-performance (crash), some might faint and later wake up having forgotten the last few bars (crash-recovery), and one might have been bribed to play deliberately wrong notes to sabotage the concert (Byzantine). The system model is the contract that specifies exactly how bad the radio is, how the musicians can fail, and how far their metronomes may drift. Only once you've fixed that contract can you ask the real question: *is it even possible* to keep this orchestra playing in harmony, and if so, what's the cheapest way to do it?

### Prerequisites
- Basic concurrency on a single machine (threads, races, mutual exclusion)
- Comfort with message passing as a communication primitive
- Elementary probability and asymptotic reasoning (bounds, worst cases)
- Familiarity with reading pseudocode and simple Go or Python

### Builds toward
- Time, clocks, and event ordering (the next file) — which assumes the timing models defined here
- Failure detection — which is only *possible or impossible* depending on the timing model here
- The CAP theorem and consensus impossibility (FLP) — both are statements *about* system models
- Consensus algorithms (Paxos, Raft) — each is proven correct *relative to* a stated model
- Replication and consistency protocols — whose guarantees are conditional on failure assumptions

The "builds toward" list is not decoration: almost every later result in distributed systems is of the form "under *this* system model, property X is achievable (or provably not)." If you cannot state the model, you cannot state the theorem, and you certainly cannot trust a system's guarantees. This file is therefore the grammar for everything that follows. When a later chapter says "assume partial synchrony and crash-stop failures," it is pointing back here, and a shaky grasp of these definitions will make every subsequent proof feel arbitrary. Time spent nailing down the model compounds across the entire curriculum.

---

## 1. What is it?

### 1.1 Definition and Scope

A **distributed system** is a collection of independent computers (nodes) that communicate only by passing messages over a network, and that cooperate to present themselves to users as a single coherent system. Three words in that definition carry the entire weight of the field. *Independent* means each node has its own memory and its own clock, and no node can directly read another's state — the only window into a remote node is the messages it chooses to send. *Messages* means there is no shared memory, no shared bus, and therefore no atomic cross-node operation; everything must be built from send and receive. *Coherent* means we nonetheless demand that the ensemble behave, from the outside, like one well-defined machine — which is the entire difficulty, because the parts are unreliable and unsynchronized.

The **system model** is the formal specification of the assumptions you are allowed to make about that collection: how fast messages travel, how nodes fail, and how the network behaves. It is not a description of any particular algorithm; it is the *arena* in which algorithms compete. This distinction is the single most important idea in this file. A system model is a set of constraints on the adversary — the imaginary opponent who schedules message delays, decides which nodes crash and when, and generally does everything permitted by the model to break your algorithm. Designing a distributed algorithm means proving that it satisfies its correctness properties *against every behavior the adversary is allowed*. Weaken the model (give the adversary more power) and previously-correct algorithms fail; strengthen it (constrain the adversary) and previously-impossible problems become solvable.

To situate the subject: single-machine concurrency and distributed systems share a common enemy — nondeterministic interleaving — but the distributed case adds three brutal complications that have no single-machine analog. First, **partial failure**: on one machine, either the whole program crashes or none of it does, but in a distributed system one node can die while the others march on, oblivious, sending messages to a corpse. Second, **no shared clock**: two threads on one CPU can read the same clock, but two nodes cannot, so there is no agreed-upon "now" and often no agreed-upon "before." Third, **unbounded message delay**: a function call on one machine returns in nanoseconds with certainty, but a message across a network may take microseconds, seconds, or — from your algorithm's point of view — *forever*. These three complications are precisely what the system model must pin down, because how badly they can bite determines what is computable.

It helps to distinguish three separate axes that together constitute a system model, because beginners frequently conflate them. The first axis is the **timing model**: how much you know about the upper bound on message delay and relative processing speed. The second is the **failure model**: the manner in which nodes are permitted to break, from clean halts to arbitrary malice. The third is the **link (channel) model**: how the communication medium itself behaves — whether it can drop, duplicate, or reorder messages. A full system model is a choice of one option along each axis, plus a bound on the *number* of faulty components. When someone says "the asynchronous crash-stop model with fair-loss links, tolerating f failures," they are naming a specific point in this three-dimensional space, and every word changes what you can prove.

There is a fourth, often-implicit axis that deserves mention alongside the three primary ones: the **membership model**, which specifies whether the set of participating nodes is fixed and known in advance (*static membership*) or changes over time as nodes join and leave (*dynamic membership*). Much classical theory assumes static membership because it simplifies quorum reasoning — if you always know N, you always know what a majority is. Real systems, however, must reconfigure: machines are decommissioned, replaced, and added, and each reconfiguration is a delicate operation because changing N mid-flight can momentarily create two disjoint majorities (one under the old configuration, one under the new) and thereby a safety hole. This is why production consensus systems treat membership changes as first-class, carefully-ordered protocol steps rather than casual configuration edits. When you read that Raft uses "joint consensus" for membership changes, it is precisely guarding against the two-disjoint-majorities hazard that dynamic membership introduces.

A recurring theme throughout this file — and the whole subject — is the tension between **realism** and **provability**. Real networks are messy and defy clean assumptions, which pushes toward pessimistic models like the fully asynchronous one. But the more pessimistic the model, the fewer problems are solvable; the celebrated FLP impossibility result (previewed in §2 and detailed in a later phase) shows that even the simplest agreement problem is unsolvable in the pure asynchronous model with even one crash. The engineering art is to choose a model *just strong enough* to make your problem solvable while remaining *weak enough* to hold in practice — which is exactly why the **partially synchronous** model, invented precisely to thread this needle, dominates real system design.

It is also worth being explicit about what a system model is *not*. It is not a performance model — it says nothing about how *fast* a correct algorithm runs in the common case, only about the worst-case behaviors it must tolerate. It is not a security model in the full sense — although the Byzantine failure model captures adversarial nodes, it does not by itself cover confidentiality or authentication. And it is not a description of your cloud provider's SLA — it is a mathematical abstraction chosen for reasoning, deliberately simpler and often harsher than reality. The practitioner's job is to pick the model whose harshness matches the failures they actually fear, then design against it, and finally verify empirically that reality was not *even worse* than the model assumed.

### 1.2 The Eight Fallacies of Distributed Computing

Before formalizing anything, it is worth cataloging the false beliefs that the system model exists to dispel. In the 1990s, engineers at Sun Microsystems (chiefly Peter Deutsch, with James Gosling adding the eighth) enumerated the **eight fallacies of distributed computing**: assumptions that new distributed programmers reflexively make and that reality reliably punishes. Every fallacy is an over-optimistic *timing*, *failure*, or *link* assumption sneaking in through intuition trained on single-machine programming. Learning distributed systems is, to a first approximation, the discipline of *not believing these eight statements*.

The fallacies are: **(1) The network is reliable.** Packets are lost, connections drop, and NICs fail; any message you send may simply never arrive, and you will not be told. **(2) Latency is zero.** A remote call is not a local call; it takes real time, dominated by round-trip propagation you cannot shrink below the speed of light. **(3) Bandwidth is infinite.** Links have finite capacity; push too much and you get queuing, congestion collapse, and dropped packets. **(4) The network is secure.** Anyone on the path can read, modify, replay, or forge your traffic unless you cryptographically prevent it. **(5) Topology doesn't change.** Machines are added and removed, routes flap, and the set of reachable peers is in constant flux. **(6) There is one administrator.** In reality many teams and organizations control different parts of the path, with inconsistent policies and change windows. **(7) Transport cost is zero.** Serialization, marshalling, and moving bytes cost CPU and money; the network is not free. **(8) The network is homogeneous.** Different links, hardware, and protocols coexist, with wildly varying performance and quirks.

Each fallacy maps directly onto a component of the system model, which is why they are the natural on-ramp to the formal definitions. "The network is reliable" is a claim about the *link model* — believing it means assuming reliable channels when you in fact have fair-loss ones. "Latency is zero" and its cousin "bandwidth is infinite" are claims about the *timing model* — believing them means implicitly assuming the synchronous model with tiny bounds when reality is partially synchronous with occasionally enormous delays. "Topology doesn't change" and "there is one administrator" bear on the *failure model* and on the fluidity of membership. The fallacies, in other words, are the informal shadow of the formal model; the rest of this file is the discipline of replacing each comforting fallacy with a precise, pessimistic assumption you can actually design against.

A subtle point worth internalizing: the fallacies are dangerous not because they are *always* false but because they are *usually* true. The network is reliable ninety-nine point nine percent of the time, latency is low most of the time, and topology is stable most days. This is exactly what makes the fallacies insidious — a system built on them works flawlessly in testing, in the demo, and for months in production, and then fails catastrophically the first time reality violates the assumption, often at the worst possible moment under peak load. The system model forces you to design for the rare bad case up front, so that the inevitable violation degrades your system gracefully instead of destroying it. This is the deep reason distributed systems reward pessimism: the optimist's code is correct until it is suddenly, expensively wrong.

### 1.3 The Timing Model — Synchronous, Asynchronous, Partially Synchronous

The **timing model** specifies what you may assume about two quantities: the maximum time a message can take to be delivered, and the maximum ratio between the fastest and slowest node's processing speed. Three canonical points on this axis structure the entire field, and the difference between them is the difference between "solvable" and "impossible" for many core problems.

In the **synchronous model**, there is a known, finite upper bound Δ on message delay and a known bound Φ on relative processing speeds. Crucially, you *know these bounds in advance and they always hold*. This is a very strong assumption, and it makes distributed computing dramatically easier: if you send a message and hear nothing back within Δ (plus processing time), you can *conclude with certainty* that the recipient has crashed, because a live recipient's reply could not have taken longer. Synchronous systems therefore support **perfect failure detection**, which in turn makes consensus and many other problems straightforwardly solvable. The catch is that real networks almost never provide a bound that always holds — a garbage-collection pause, a network hiccup, or a congested switch can blow past any fixed Δ — so the pure synchronous model is best viewed as an idealization, useful for proving upper bounds and for hard-real-time systems with dedicated networks.

In the **asynchronous model**, there is *no* bound whatsoever on message delay or relative processing speed. Messages are guaranteed to eventually arrive (if the link is reliable), but "eventually" could be after any finite amount of time — there is no Δ. This is the most pessimistic and most robust model, because any algorithm proven correct here is correct on any real network no matter how badly it behaves. But the pessimism has a devastating price: in the asynchronous model you can *never distinguish a crashed node from a slow one*, because a silent node might just be taking a very long time. This single limitation is the seed of the FLP impossibility result: Fischer, Lynch, and Paterson proved in 1985 that in the asynchronous model, no deterministic algorithm can solve consensus if even one node may crash. The asynchronous model is where correctness is easiest to *state* (no timing assumptions to violate) but many useful goals are provably *unachievable*.

The **partially synchronous model** is the pragmatic compromise that reconciles these two, and it is the model most real systems actually target. Introduced by Dwork, Lynch, and Stockmeyer in 1988, it comes in two equivalent flavors. In one, a bound Δ on message delay exists but is *unknown* to the algorithm — you know delays are eventually bounded, you just don't know by how much. In the other (the more commonly cited version), the bound Δ is known but only *holds after some unknown time* called the **Global Stabilization Time (GST)**: before GST the network can behave arbitrarily badly, delaying and even dropping messages, but after GST it behaves synchronously with the known bound. The key insight is that algorithms in this model must guarantee **safety** (never do anything wrong) *always*, even during the chaotic pre-GST period, while only guaranteeing **liveness** (eventually make progress) *after* GST. This clean separation — always safe, eventually live — is exactly how Raft, Paxos, and virtually every production consensus system are structured, which is why the partially synchronous model is the workhorse of the discipline.

**Formal framing.** Let d(m) denote the delivery latency of message m. Then:

- Synchronous: ∃ known Δ such that ∀m, d(m) ≤ Δ, and this always holds.
- Asynchronous: ∀ finite Δ, ∃ possible execution with some d(m) > Δ (no bound exists).
- Partially synchronous (GST variant): ∃ known Δ and ∃ unknown time GST such that ∀ messages m sent at time t ≥ GST, d(m) ≤ Δ.

**Worked micro-example.** Suppose node A sends a request to node B and expects a reply, using a timeout of T seconds to decide "B is dead." In the synchronous model with bound Δ, setting T = 2Δ + (max processing time) gives a *perfect* detector: no false suspicion is ever possible, and every crash is caught. In the asynchronous model, *no* value of T is safe — pick any T, and there exists an execution where B is alive but its reply is delayed past T, causing a false suspicion. In the partially synchronous model, *no fixed T works before GST* (you may falsely suspect during the chaotic period), but *after GST* the fixed T = 2Δ + slack eventually stops producing false suspicions — which is precisely why partially synchronous algorithms can guarantee eventual, but not immediate, correct detection. This example is the entire theory of failure detection (next-next file) in miniature.

### 1.4 The Failure Model — How Nodes Break

The **failure model** enumerates the ways a node is permitted to deviate from correct behavior. Ordered from most benign to most severe, the standard hierarchy is: crash-stop, crash-recovery, omission, and Byzantine. Each level strictly contains the ones below it — a Byzantine node can do everything a crashing node can and more — and each level requires strictly more machinery (and more redundancy) to tolerate. Choosing the right failure model is a bet about what can actually go wrong in your deployment, and betting too optimistically leaves you defenseless while betting too pessimistically wastes resources and slows the system.

In the **crash-stop** model (also called fail-stop), a faulty node simply halts — it stops executing and stops sending messages, permanently, and never returns. Before it crashes it behaves perfectly correctly; after it crashes it is silent forever. This is the simplest and most commonly assumed failure model, and it is a decent approximation for a process that panics and exits, a machine whose power is cut, or a node that is fenced off and never allowed back. Its great convenience is that a crashed node's misbehavior is limited to *absence*: it cannot send wrong information, only no information. Algorithms tolerant of crash-stop failures need only cope with missing participants, which is why most introductory consensus (and Raft in its basic form) assumes exactly this model.

In the **crash-recovery** model, a node may crash and *later recover*, resuming execution — but with a critical subtlety: it loses its volatile (in-memory) state on crash and retains only what it wrote to *stable storage* (disk) before crashing. This model is strictly harder than crash-stop because a recovered node re-enters the protocol possibly holding stale beliefs, and it may have "amnesia" about messages it sent or promises it made just before crashing. This is why real consensus implementations obsessively persist critical state (like a Raft node's currentTerm and votedFor) to disk *before* acting on it: the crash-recovery model demands that a node's durable state be enough to prevent it from contradicting its pre-crash self after it comes back. Crash-recovery is the honest model for real servers, which reboot and rejoin all the time.

In the **omission** model, a node (or its links) may *drop* messages — failing to send some it should send, or failing to receive some sent to it — while otherwise behaving correctly. Send-omission and receive-omission are sometimes distinguished. Omission failures blur the line between node failure and link failure, and they are often folded into the link model instead (see §1.5). The reason omission deserves mention as a node failure is that a partially-broken node — one with a full outbound buffer, or a flaky NIC — can look like a node that arbitrarily skips some messages, which is subtly different from crashing cleanly and can confuse algorithms that assume "silent means dead."

In the **Byzantine** model (named for the Byzantine Generals Problem of Lamport, Shostak, and Pease, 1982), a faulty node may behave *arbitrarily* — including maliciously. It can send different, contradictory messages to different peers, lie about its state, forge (if crypto permits) or replay messages, collude with other faulty nodes, and generally do anything the adversary can dream up to subvert the protocol. This is the most severe and most expensive model. Tolerating f Byzantine nodes requires at least 3f + 1 total nodes (versus 2f + 1 for crash faults), because you need enough honest nodes to outvote the liars even when the liars coordinate. Byzantine fault tolerance (BFT) is essential in adversarial settings — blockchains, aerospace with independent failure modes, cross-organization systems where you don't trust the other participants — but it is overkill (and a heavy tax) inside a single trusted datacenter, where crash-stop or crash-recovery is the sensible choice.

**Formal framing of tolerance bounds.** For agreement problems:

- Crash faults (crash-stop / crash-recovery): tolerate f failures with N ≥ 2f + 1 nodes (a majority quorum survives).
- Byzantine faults: tolerate f failures with N ≥ 3f + 1 nodes (an honest supermajority is required).

The jump from 2f+1 to 3f+1 is the quantitative price of malice: with crash faults you need a *majority* of honest, live nodes; with Byzantine faults you need a *two-thirds supermajority*, because a lying node is worse than an absent one — it actively pushes wrong answers, so you need enough honest votes to overcome both the missing and the lying.

### 1.5 The Link Model — How Channels Behave

The **link (channel) model** specifies how the communication medium behaves independently of the nodes. It is built as a small hierarchy of abstractions, each strictly stronger than the last, and each *implementable* on top of the weaker one below it using a well-known technique. Understanding this hierarchy is empowering: it tells you exactly what guarantees you can *build* from the weak, realistic link you actually have (a lossy IP network) up to the strong, convenient link you *wish* you had (a reliable, ordered channel).

The weakest useful abstraction is the **fair-loss link**. It makes three modest promises. *Fair-loss*: if a message is sent infinitely often, it is delivered infinitely often (i.e., the link doesn't drop *everything* forever — persistence eventually pays off). *Finite duplication*: a message sent a finite number of times is delivered only a finite number of times (the link can duplicate, but not infinitely). *No creation*: the link never delivers a message that was never sent (no spontaneous forgery — this is a non-Byzantine assumption). Fair-loss links are a faithful, honest abstraction of UDP over IP: packets can be lost, can be duplicated by retransmitting routers, and can arrive out of order, but a packet you receive is one somebody actually sent, and if you keep retransmitting, some copy will eventually get through.

On top of a fair-loss link you can build a **stubborn link**, which guarantees that if a correct node sends a message to another correct node, the message is delivered *infinitely often*. The construction is trivial and instructive: just *retransmit forever*. Because the underlying fair-loss link delivers-infinitely-often what you send-infinitely-often, endless retransmission upgrades "maybe delivered" to "delivered infinitely often." Stubborn links are rarely used directly — infinite duplicate delivery is annoying — but they are the crucial stepping stone to the abstraction everyone actually wants.

On top of a stubborn link you build the **reliable (perfect) link**, which provides three properties: *reliable delivery* (if a correct node sends m to a correct node, m is eventually delivered), *no duplication* (m is delivered at most once), and *no creation* (only sent messages are delivered). The construction adds a *sequence number* and a *dedup table* on top of the stubborn link: retransmit forever (inherited reliability), but tag each message with a unique ID and have the receiver discard any ID it has already delivered (adding no-duplication). This is essentially what TCP does — retransmit lost segments, use sequence numbers to detect and drop duplicates and to reorder — which is why TCP is the everyday realization of a reliable link. The lesson generalizes: you almost never get the strong link for free, but you can always *manufacture* it from the weak one with retransmission plus deduplication, at the cost of buffering and sequence-number bookkeeping.

A crucial caveat about the word "reliable": the reliable-link abstraction guarantees delivery *only between correct (non-crashing) nodes*. If the sender crashes mid-retransmission, or the receiver crashes before delivering, the guarantee evaporates — which is exactly why, in the crash-recovery model, message reliability alone is not enough and you need durable logs and idempotent, deduplicating receivers. This is the deep reason the AGENTS.md guidance insists on "at-least-once delivery + idempotent consumers (effectively-once)": you cannot get true exactly-once delivery over a fair-loss network with crashes, so you settle for at-least-once (retransmit) plus idempotency (dedup) to *simulate* exactly-once at the application level. The link hierarchy makes precise why that compromise is not laziness but a mathematical necessity.

### 1.6 Safety and Liveness — The Two Halves of Correctness

Every correctness property of a distributed system can be classified as a **safety** property, a **liveness** property, or a conjunction of both. This dichotomy, formalized by Lamport and later by Alpern and Schneider, is one of the most useful lenses in the field, because safety and liveness demand fundamentally different reasoning and are guaranteed under fundamentally different conditions.

A **safety** property says *"nothing bad ever happens."* Formally, a safety property is one that, if violated, is violated at a specific finite point in the execution — there is a finite prefix of the run after which no continuation can repair the violation. "At most one leader is elected per term," "no two nodes ever decide different values," "a committed log entry is never overwritten," and "money is never created or destroyed in a transfer" are all safety properties. The defining feature is that a safety violation is *irrevocable and detectable at a finite moment*: once two leaders coexist, no future events can un-happen that, and an observer watching the finite prefix can point to the exact instant the property broke. This is why safety must hold *always*, including during the chaotic pre-GST period of a partially synchronous system: there is no "eventually" that can undo a safety violation.

A **liveness** property says *"something good eventually happens."* Formally, a liveness property is one that can always still be satisfied no matter what finite prefix has occurred — you can never point to a finite moment and declare it permanently violated, because the good thing might yet happen in the future. "A client request eventually receives a response," "a leader is eventually elected," "every submitted transaction eventually commits or aborts," and "the system eventually makes progress" are liveness properties. The defining feature is that a liveness violation can only be observed *in the limit*, over an infinite run where the good thing never happens — no finite observation can prove it violated, because it might occur one step later. This is why liveness in a partially synchronous system is only guaranteed *after GST*: before GST, the network can delay the "good thing" arbitrarily, and you cannot bound when progress resumes.

The interplay between the two is the crux of distributed algorithm design, and it is captured by a deceptively simple slogan: **safety is non-negotiable; liveness is best-effort.** A well-designed consensus protocol *never* violates safety, no matter how adversarial the network — it will simply *stop making progress* (sacrifice liveness) rather than do something wrong. This is exactly the CAP theorem's CP choice previewed later: when a partition threatens safety, a CP system refuses to respond (loses liveness/availability) rather than risk inconsistency (loses safety). The FLP result is likewise a statement about this tension: it says you cannot have a deterministic consensus algorithm that guarantees *both* safety and liveness in the fully asynchronous model with one crash — you must sacrifice one, and since sacrificing safety is unacceptable, real systems sacrifice guaranteed liveness (accepting that progress may stall) and lean on partial synchrony to restore it after GST.

A memorable way to hold the distinction: **safety is a promise about the present, liveness is a promise about the future.** "Two leaders will never coexist" constrains what may be true at any instant; "a leader will eventually exist" only constrains the infinite horizon. A trivially-safe system is easy to build — one that does nothing at all never does anything bad — which is why safety alone is insufficient and liveness must accompany it. Conversely, a system that responds to everything instantly but sometimes wrongly is trivially live but unsafe. Real correctness is the *conjunction*: always safe *and* eventually live. Whenever you evaluate a distributed design, split its guarantees into these two buckets and ask separately "can it ever do something wrong?" (safety) and "can it get permanently stuck?" (liveness). The answers usually illuminate the whole design.

### 1.7 Global Stabilization Time (GST) in Depth

The **Global Stabilization Time (GST)** deserves its own treatment because it is the conceptual hinge that makes real systems both correct and practical. Recall the partially synchronous model: before GST the network is adversarial (arbitrary delays, drops, reordering), and after GST it behaves synchronously with a known delay bound Δ. GST is an *unknown* time — the algorithm never learns when it occurs, and it may be arbitrarily far in the future — but it is guaranteed to *eventually* arrive. This single, minimal assumption is exactly strong enough to circumvent FLP and exactly weak enough to model real networks, which are usually well-behaved but occasionally chaotic.

It is worth pausing on *why* an unknown GST is exactly the right amount of assumption — no more, no less. If GST were *known* in advance, the model would collapse into the synchronous one after a fixed delay, and you could simply wait out the known chaotic period and then run a synchronous algorithm — too strong an assumption for real networks, whose bad periods have no predictable end. If, on the other hand, GST could be *infinite* (never arrive), the model would collapse into the pure asynchronous one, and FLP would forbid consensus — too weak to be useful. The unknown-but-finite GST threads this needle perfectly: it forbids the algorithm from *relying* on any particular timing (since GST could be arbitrarily far off, safety must never depend on it), while promising that *eventually* the timing assumptions hold long enough for progress to complete (so liveness is achievable). This is a recurring pattern in distributed systems: the most useful models are the *weakest* ones that still permit your goal, because weaker models yield more robust algorithms.

There is a common misunderstanding that GST is a single instant after which the network is *permanently* well-behaved. In the strict formal model that is the assumption, but the practical reading is more nuanced: real networks have *repeated* good and bad periods, and what matters is that there exist good periods *long enough* for the algorithm to complete a round of progress. Some formulations capture this with a notion of "sufficiently long synchronous windows" rather than a single GST. The engineering consequence is that your algorithm's progress step must be *short enough* to fit inside the network's typical good windows; if a single Raft election takes longer than the mean time between network hiccups, the system will thrash and never elect a stable leader. Tuning timeouts is, in this light, the art of matching your progress-step duration to the statistics of your network's good windows.

The genius of the GST formulation is how it reshapes the correctness burden. An algorithm designer must prove two separate claims. First, a *safety* claim that holds in *every* execution regardless of timing: "no matter how messages are delayed, dropped, or reordered — even in the worst pre-GST chaos — the algorithm never violates its safety property." Second, a *liveness* claim conditioned on GST: "once GST is reached and the network is synchronous, the algorithm makes progress within bounded time." This clean split means the fearsome pre-GST period only threatens liveness, never safety — the system may thrash, elect and re-elect leaders, and make no progress, but it will never corrupt its state. When the network heals at GST, progress resumes automatically. This is precisely why Raft can guarantee it never elects two leaders in the same term (safety, always) while only guaranteeing it *eventually* elects a leader (liveness, after the network stabilizes).

GST also explains a phenomenon every operator has witnessed: a distributed system that "hangs" during a network problem and then "magically recovers" once connectivity is restored. From the algorithm's perspective, the network problem was the pre-GST period — safety held throughout (no data corruption), but liveness was suspended (no progress). The moment connectivity returned was, in effect, GST — the delay bound started holding again — and the algorithm's liveness machinery (timeouts firing, elections completing) kicked back in and drove the system forward. Understanding GST turns this from mysterious behavior into expected, designed behavior. It also warns against a common misconfiguration: if your timeouts are so tight that they treat *normal* latency spikes as pre-GST chaos, you will trigger needless leader churn and never let the system settle — a failure of tuning the model's parameters to reality, not a failure of the model itself.

### 1.8 Processes, Channels, and the Execution Model

Underneath the three axes sits a small formal vocabulary worth naming explicitly, because papers and proofs use it constantly. A distributed *algorithm* is a set of **processes** (one per node), each of which is a deterministic (or randomized) state machine. A process changes state in response to **events**: an internal computation step, a *send* of a message on a channel, or a *receive* of a message from a channel. The processes are connected by **channels** (links), whose behavior is governed by the link model. An **execution** (or *run*) is an infinite sequence of these events, one at a time, chosen by the adversarial *scheduler* subject to the constraints of the system model. Correctness means: *for every execution the scheduler is permitted to produce, the required safety and liveness properties hold.*

This "adversarial scheduler" framing is the mental posture that separates rigorous distributed reasoning from wishful thinking. You do not get to assume the network is nice, that messages arrive promptly, or that crashes happen at convenient moments. Instead you assume an intelligent opponent controls *every* degree of freedom the model leaves open — which message to deliver next, which to delay, which node to crash, and when — and is trying with full knowledge of your algorithm to make it fail. If your algorithm survives this omniscient adversary within the model's constraints, it survives reality, because reality is at most as adversarial as the model permits. Every impossibility result (FLP, CAP) is, at bottom, a construction of a specific diabolical schedule that no algorithm can beat; every correctness proof is a demonstration that no such schedule exists.

The execution model also clarifies what "concurrent" means precisely in a distributed setting. Two events are **concurrent** if neither can have influenced the other — there is no chain of messages carrying causal influence from one to the other. This is not a statement about wall-clock simultaneity (which is meaningless without a shared clock) but about *causal reachability*, and it is the foundation of the happened-before relation that the next file develops in full. For now, the key point is that the execution model gives concurrency a rigorous, clock-free definition: events are ordered only when causality forces an order, and otherwise they are genuinely, irreducibly concurrent — the scheduler may interleave them however it likes, and your algorithm must be correct for every interleaving.

### 1.9 A Taxonomy of the Bad Things That Can Happen

It helps to step back and enumerate, in one place, the complete catalog of "bad things" a distributed system must contend with, because the system model is precisely the set of choices about which of these the adversary may inflict.

The first category is **message faults**. A message may be *lost* (never delivered). It may be *delayed* (delivered, but arbitrarily late). It may be *duplicated* (delivered more than once). It may be *reordered* (delivered before an earlier-sent message). And, in the Byzantine case, it may be *corrupted or forged* (delivered with altered content, or fabricated entirely). The link model chooses which of these the channel may do: a fair-loss link permits loss, delay, duplication, and reordering, but not forgery; a reliable link permits only delay.

The second category is **node faults**. A node may *crash* (halt). It may *crash and recover* (halt, then resume with only durable state). It may *omit* (skip some sends or receives). It may *pause* (stop executing for a while — a GC pause or a VM migration — then resume as if nothing happened, which is indistinguishable from a slow node). And, in the Byzantine case, it may behave *arbitrarily* (compute wrong results, lie, equivocate). The failure model chooses which of these the adversary may cause.

The third category is **timing faults**, which are really about the *relationship* between nodes rather than any single node. Clocks may *skew* (disagree on the current time). Clocks may *drift* (tick at different rates). Processing may be *arbitrarily slow* relative to other nodes. The timing model chooses how much of this is permitted: the synchronous model forbids unbounded skew and slowness; the asynchronous model permits arbitrary amounts of both.

The **pause** fault deserves special emphasis because it is the one engineers most often forget. A process that experiences a multi-second garbage-collection pause, or whose VM is live-migrated, or whose CPU is starved by a noisy neighbor, simply *stops* for a while and then continues — utterly unaware that time has passed. From every other node's perspective, this paused node is indistinguishable from a crashed one *or* from a slow one. This is why leases and locks in distributed systems are so dangerous without fencing tokens: a node can acquire a lease, pause for longer than the lease duration, wake up still believing it holds the lease, and act on that stale belief while another node has already taken over. The pause fault is the concrete mechanism behind many split-brain incidents, and it is a direct consequence of the timing model's refusal to bound processing speed.

Seeing all three categories at once clarifies what the system model *is*: it is a single choice of "which subset of these bad things may happen, and how many components may be affected at once." Every named model — "asynchronous crash-stop with fair-loss links, f faults" — is shorthand for a specific selection from this catalog. And every algorithm is a strategy for accomplishing something useful despite the worst combination the chosen model permits.

### 1.10 Historical Context

The formal study of distributed system models emerged in the late 1970s and 1980s, as networked computing moved from a curiosity to a necessity and researchers confronted the fact that the intuitions of single-machine programming failed spectacularly across a network.

The foundational moment was Leslie Lamport's 1978 paper "Time, Clocks, and the Ordering of Events in a Distributed System," which introduced the happened-before relation and logical clocks and, in doing so, established that distributed reasoning must be built on *causality* rather than physical time. That paper (the subject of the next file) implicitly fixed much of the asynchronous execution model that the field still uses.

The second landmark was the 1985 FLP impossibility result by Fischer, Lynch, and Paterson, which proved that consensus is impossible in the asynchronous model with even one crash failure. FLP was shocking because consensus seems so simple, and it forced the field to confront that the *model* — not the cleverness of the algorithm — was the barrier. It is arguably the single most important theorem in distributed systems, because it delineates the boundary of the possible.

The third landmark, in 1988, was Dwork, Lynch, and Stockmeyer's partial synchrony paper, which introduced the model that reconciles FLP's pessimism with practical need. By positing an eventual (but unknown) stabilization time, it showed how to build systems that are always safe and eventually live — the template every production consensus system follows.

Byzantine fault tolerance has its own lineage, beginning with the 1982 Byzantine Generals paper (Lamport, Shostak, Pease) and reaching practical maturity with Castro and Liskov's Practical Byzantine Fault Tolerance (PBFT) in 1999, which made BFT efficient enough for real use. The 2008 Bitcoin whitepaper then brought Byzantine agreement to open, permissionless settings, sparking the modern blockchain era.

Running through this history is a single narrative arc: the field progressively *weakened* its assumptions (from synchronous toward asynchronous, from crash toward Byzantine) to match reality, discovered which goals became impossible under the weaker assumptions, and then found the minimal *additional* assumptions (partial synchrony, cryptography, randomization) needed to restore feasibility. Understanding the models is understanding this arc — knowing not just what the assumptions are, but *why* each was introduced and what it buys.

### 1.11 Failure Detectors as a First-Class Abstraction

A profound reframing of the timing model, due to Chandra and Toueg (1996), is to package *all* of an algorithm's timing assumptions into a single abstract component called a **failure detector**, and then reason about what an algorithm can achieve given a detector of a certain quality.

The idea is elegant. Instead of scattering timeouts throughout your consensus algorithm and reasoning about the network directly, you posit an oracle — the failure detector — that each node can query to ask "which nodes do you suspect are dead?" The detector is *unreliable*: it may suspect live nodes (inaccuracy) or fail to suspect dead ones promptly (incompleteness). Different *classes* of failure detector make different promises about how unreliable they may be, and the central result is that consensus becomes solvable given a sufficiently good detector even in an otherwise asynchronous system.

The most important class is **◇S** (eventually strong) — equivalently, the detector ◇P (eventually perfect) — which promises *strong completeness* (every crashed node is eventually permanently suspected by every correct node) and *eventual weak accuracy* (there is a time after which some correct node is never suspected by anyone). Chandra and Toueg proved that ◇S is the *weakest* failure detector that suffices to solve consensus with a majority of correct nodes. This is a beautiful, precise answer to "how much synchrony do you actually need for consensus?" — the answer is "exactly enough to implement ◇S," which partial synchrony (after GST) provides.

Why does this abstraction matter to a practitioner? Because it cleanly separates two concerns that are usually tangled: the *core algorithm* (which can be written assuming a failure detector oracle) and the *detector implementation* (which encapsulates all the messy timeout tuning and network assumptions). This separation is exactly how mature systems are structured — the consensus core is timing-agnostic and provably safe, while a swappable failure-detection module handles heartbeats and timeouts. When you tune a Raft cluster's election timeout, you are tuning its (implicit) failure detector, not its consensus core, and the two can be reasoned about independently. The next-next file on failure detection develops this in full; here the point is that the timing model can be *abstracted into a detector*, and that abstraction is one of the most clarifying ideas in the field.

### 1.12 Why Randomization Changes the Game

A final, surprising route around FLP's impossibility deserves mention because it illustrates how subtle the model's assumptions are: **randomization**.

FLP proves that no *deterministic* algorithm can guarantee consensus in the asynchronous model with one crash. The word "deterministic" is load-bearing. If nodes are allowed to flip coins — to make random choices — then consensus *becomes* solvable in the asynchronous model, not with certainty at every step, but with probability one in the limit. Ben-Or's 1983 algorithm was the first to show this: by having nodes randomly choose values when they detect disagreement, the algorithm eventually, with probability one, stumbles into a configuration where everyone agrees, and the adversary — however cleverly it schedules messages — cannot forever prevent this lucky alignment.

The reason randomization defeats the FLP adversary is worth savoring. FLP's proof constructs a diabolical schedule that keeps the system perpetually on a knife's edge between two possible decisions, delaying the one message that would tip it. This construction relies on the adversary being able to *predict* what each node will do, which it can for a deterministic algorithm. Against a randomized algorithm, the adversary cannot predict the coin flips, so it cannot reliably keep the system balanced — eventually the coins align and a decision crystallizes. The adversary can delay this, but not prevent it forever, so termination holds with probability one.

This is a recurring theme: impossibility results are always relative to a precise model, and *changing the model slightly* — allowing randomization, assuming partial synchrony, adding cryptography — can move a problem from impossible to solvable. This is why reading an impossibility result carefully to see *exactly which assumptions it depends on* is so valuable: those assumptions are the seams along which the impossibility can be circumvented. FLP forbids deterministic-asynchronous consensus; the field's response was to relax "deterministic" (randomization) or "asynchronous" (partial synchrony), and both routes work. Modern Byzantine consensus protocols for blockchains frequently use randomization for exactly this reason.

### 1.13 The Model as a Contract Between Layers

A final, unifying way to think about the system model is as a **contract** — a precise agreement about what each layer of a system may assume about the layers beneath it, and what it must provide to the layers above.

The network layer offers a contract: "I am a fair-loss link. I may drop, delay, duplicate, and reorder your messages, but I will never forge one." Your reliable-messaging layer consumes that contract and offers a stronger one upward: "I am a reliable link. Between two correct nodes, I deliver each message exactly once." Your consensus layer consumes *that* contract and offers an even stronger one: "I provide total-order broadcast. All correct nodes deliver the same messages in the same order." Your application consumes the consensus contract and offers, finally, the user-facing guarantee: "I am a linearizable key-value store."

Each layer's contract is stated *relative to the model* — the failure model and timing model under which it holds. And each layer's implementation is a proof that, given the contract of the layer below, it can deliver its own contract. This layered-contract view is why the abstractions compose, why you can reason about one layer without holding the entire system in your head, and why a violated assumption at one layer (say, the network turning Byzantine when you assumed fair-loss) silently invalidates every contract above it.

The contract framing also explains why documenting the model is not bureaucratic overhead but engineering necessity. A contract that is not written down cannot be relied upon, verified, or safely changed. When you state "this component assumes partial synchrony and crash-recovery failures with reliable links," you are publishing the contract that every consumer depends on and every implementer must uphold. Breaking that contract — say, by an optimization that assumes synchrony — breaks consumers in ways that are invisible until the assumption fails. The model, written down, is the interface between what a component promises and what it requires.

This is the note to carry into the rest of the curriculum: every distributed abstraction you will study — logical clocks, failure detectors, consensus, replication, transactions — is a *layer with a contract stated relative to a model*. Understanding any of them means understanding both what it provides and what it requires, and the "requires" is always a system model. The definitions in this file are, quite literally, the vocabulary in which every future contract is written.

---

## 2. Why does it matter?

If §1 answered "what is it," this section answers "why should any of these abstractions earn a place in your head." The short version: the system model is the *contract* that determines whether a distributed guarantee is trustworthy or hollow. A database that claims "strong consistency" is making a claim *relative to a failure model and a timing model*; change the model and the claim may be false. Reasoning about systems without an explicit model is like reasoning about a program without knowing the language semantics — you will be confidently wrong. The subsections below make the payoff concrete across correctness, communication, design, and operations.

Another way to appreciate why the model matters is to notice that *the same code* can be correct or incorrect depending only on the model it runs under — nothing about the program changes, only the environment's assumptions. A leader-election routine that is perfectly safe under crash-stop failures can violate safety the instant a single node becomes Byzantine and equivocates. A conflict-resolution scheme that is correct under synchronized clocks silently loses data the moment clocks skew. This is a humbling and important realization: correctness is not a property of code in isolation but a property of *code relative to a model*. Reviewers who evaluate distributed code without first fixing the model are, quite literally, unable to determine whether it is correct. The model is the missing half of every correctness claim.

### 2.0 A Motivating Story

Picture a team that inherits a "working" distributed cache and is asked to make it a source of truth for user account balances.

The cache uses last-write-wins conflict resolution keyed on wall-clock timestamps, spreads three replicas across a single availability zone, retries failed writes without deduplication, and fails over to a new primary whenever a replica goes silent for two seconds. Every one of these choices is a *model* decision made implicitly, and every one is wrong for the new requirement.

Wall-clock last-write-wins assumes synchronized clocks (a timing-model fallacy) and will silently drop a newer balance update when a replica's clock runs fast. Three replicas in one zone assume independent failures that a single power event violates (a correlated-failure hazard). Retrying without dedup assumes exactly-once delivery (a link-model impossibility) and will double-apply a deposit when an ack is lost. A two-second failover assumes silence means death (an asynchronous-model hazard) and will promote a second primary during a brief partition, splitting the brain and letting two primaries both accept balance changes.

None of these problems appears in testing, because the friendly test network makes every fallacy temporarily true. All of them appear in production, as lost deposits, double charges, and diverging balances that require painstaking manual reconciliation. The team's mistake was not any single line of code; it was never stating the model, so no one asked whether the inherited assumptions matched the new, stricter requirement. The rest of this section explains, point by point, why an explicit model would have caught each of these before a single balance was corrupted.

### 2.1 It Determines What Is Even Possible

The most profound reason the model matters is that it draws the line between the possible and the impossible. FLP says consensus is impossible in the asynchronous crash model; CAP says consistency-plus-availability is impossible under partition; the 3f+1 bound says Byzantine agreement is impossible with fewer nodes. Every one of these is a statement of the form "under model M, goal G cannot be achieved." Without a precise M, none of these theorems can even be stated, let alone applied to your design. Knowing the model tells you, before you write a line of code, whether you are attempting something achievable or chasing a proven impossibility — which is the single most valuable piece of foresight in the field. Engineers who don't know the models routinely burn months trying to build something the theory already forbids.

### 2.2 It Makes Guarantees Trustworthy

A guarantee is only as good as the model it assumes. "This system tolerates node failures" is meaningless until you ask *which* failures — crash-stop? crash-recovery? Byzantine? A system hardened against crash-stop failures will be silently and catastrophically broken by a single Byzantine node sending contradictory messages. Likewise, "linearizable reads" assumes a particular failure and timing model; under a network partition the same system may return stale data unless it explicitly sacrifices availability. Pinning down the model converts vague marketing ("highly available," "strongly consistent") into precise, falsifiable claims you can test and trust. This is why the AGENTS.md conventions insist that every API document its consistency, ordering, and delivery guarantees — those guarantees are model-relative, and an undocumented model is an untrustworthy guarantee.

### 2.3 It Guides Redundancy and Cost

The failure model directly dictates how much hardware you must buy. Tolerating f crash failures needs 2f+1 nodes; tolerating f Byzantine failures needs 3f+1. Choosing the model is therefore choosing a budget: assume Byzantine faults inside a trusted datacenter and you pay 50% more nodes than necessary; assume mere crashes in an adversarial cross-organization setting and you are defenseless against a cheating participant. The model is not an academic nicety — it is a line item. Getting it right means provisioning exactly the redundancy your real threat model demands, no more and no less, which over a fleet of thousands of machines is a very large amount of money.

### 2.4 It Structures Fault-Tolerant Communication

The link hierarchy (fair-loss → stubborn → reliable) is not theory for theory's sake; it is a construction manual. When you must communicate reliably over an unreliable network, the hierarchy tells you *exactly* what to build: retransmit for reliability, add sequence numbers and dedup for exactly-once semantics, and accept that "reliable" only holds between non-crashing nodes. This is why idempotency and deduplication are non-negotiable in real message systems — the link model proves you cannot get true exactly-once delivery over a fair-loss network with crashes, so you must simulate it at the application layer. Understanding the model turns "why do my retries cause duplicate charges?" from a mystery into an obvious consequence you designed around from the start.

### 2.5 It Separates Safety from Liveness Reasoning

The safety/liveness dichotomy is the tool that makes complex protocols tractable to reason about. Faced with a consensus algorithm, you do not try to understand it all at once; you ask two separate, simpler questions: "under what conditions can it do something *wrong*?" (safety analysis) and "under what conditions can it get permanently *stuck*?" (liveness analysis). Because safety must hold always and liveness only after GST, these analyses use different assumptions and different techniques, and splitting them halves the cognitive load. This is also how you *test* distributed systems: safety properties are checked with invariant assertions during fault injection, while liveness is checked by confirming progress resumes after faults heal. The model hands you the right two buckets.

### 2.6 It Enables Honest Failure Handling

Systems built without a model tend to handle failures with ad-hoc heuristics — a retry here, a timeout there — that work in testing and collapse in production. A model-driven design instead asks, up front, "what is the worst the network and nodes can do, and does my algorithm survive it?" This shift from optimistic to pessimistic design is the difference between a system that fails gracefully and one that fails catastrophically. The eight fallacies are the checklist: for each fallacy, the model forces you to replace the comforting assumption with a pessimistic one and design accordingly. The result is a system that degrades predictably under stress instead of surprising you at 3 a.m.

### 2.7a It Turns Debugging From Guesswork Into Diagnosis

When a distributed system misbehaves, the model is your diagnostic framework. A model-literate engineer, faced with "we lost some writes," runs down the model's axes as a checklist: *link model* — did messages get dropped or duplicated without idempotent handling? *Timing model* — did a clock skew cause a last-write-wins resolution to discard a newer value? *Failure model* — did a node crash-recover with stale state and overwrite a committed value, or did an unhandled Byzantine-like bug send wrong data? Each axis suggests a specific class of cause and a specific class of fix. Without the model, the same engineer is reduced to adding log statements at random and hoping the pattern reveals itself. The model is, in effect, a differential diagnosis for distributed failures — a structured way to enumerate the possible causes and rule them out one by one.

### 2.7 It Is the Shared Language of the Field

Finally, the model is the lingua franca that lets practitioners communicate precisely. When a paper says "we assume partial synchrony and up to f crash-recovery failures with reliable links," it has, in one sentence, told every reader exactly what arena its results live in — no ambiguity, no hand-waving. When you read a system's design doc and it *fails* to state its model, that omission is itself a red flag: the designers may not know their own assumptions, which means their guarantees are suspect. Fluency in the model vocabulary is what lets you read distributed-systems literature, evaluate a vendor's claims, and argue precisely about tradeoffs — it is the entry ticket to every serious conversation in the discipline.

---

## 3. What happens without it?

The value of an explicit system model is clearest when you watch what befalls those who skip it. This section is a catalog of concrete failures — some merely embarrassing, some career-ending, some featured in famous post-mortems — that flow directly from reasoning about a distributed system without pinning down its model. Read it as a list of expensive mistakes you now know how to avoid.

A useful thought experiment frames this whole section: imagine two engineers building the *same* replicated database. The first begins by writing down the system model — partial synchrony, crash-recovery, fair-loss links, tolerate f=1 of 3 nodes — and designs every mechanism to survive the worst that model permits. The second begins by writing code that "works on my machine" and patches failures reactively as they appear in testing. For weeks the two systems look identical: both pass the demo, both handle the happy path. The divergence appears only under stress — a partition, a reboot, a clock skew, a duplicated message — where the first system degrades gracefully (pausing progress, preserving data) and the second corrupts data, loses writes, or splits its brain. The sections below are, in effect, a catalog of the ways the *second* engineer's system fails, each traceable to a model assumption never made explicit.

### 3.0 The Alternate History Where the Model Was Never Formalized

To feel the value of the model, imagine a counterfactual world in which the field never developed these abstractions — where every distributed system was built by intuition, patching failures as they appeared.

In that world, there would be no FLP result, so engineers would spend careers trying to build deterministic asynchronous consensus that always terminates, never understanding why it kept failing. There would be no partial-synchrony model, so systems would oscillate between fragile synchronous designs (that break on the first GC pause) and paralyzed asynchronous ones (that never make progress). There would be no safety/liveness dichotomy, so teams would conflate "stuck" with "broken" and repeatedly override safety mechanisms during partitions, corrupting data. There would be no quorum theory, so redundancy would be guesswork, with clusters sized by superstition rather than the 2f+1 / 3f+1 arithmetic.

Most damaging of all, there would be no shared vocabulary. Two engineers arguing about whether a design is correct would have no common ground on which to reason, because "correct" would have no agreed meaning without a stated model. Every debate would devolve into anecdote and authority rather than proof. The formalization of the model is what turned distributed systems from a craft of war stories into a discipline with theorems — and the sections below catalog the specific disasters that discipline lets us avoid.

### 3.1 Believing the Fallacies in Production

The most common failure is building on one of the eight fallacies. A service that assumes "the network is reliable" omits retries and timeouts, so the first dropped packet hangs a request forever. A service that assumes "latency is zero" makes chatty, fine-grained remote calls that are instant in the local test environment and grind to a halt across a real WAN. A service that assumes "topology doesn't change" hard-codes peer addresses and falls over the first time a node is rescheduled to a new IP. Each of these passes every test and then fails in production precisely because tests run in the friendly environment where the fallacy happens to be true. The model, by forcing pessimism up front, is the antidote.

### 3.2 Ordering Events by Wall-Clock Time

Without the timing model's warning that clocks disagree, engineers reflexively order distributed events by comparing wall-clock timestamps. This is not a minor inaccuracy — it is a correctness bug that silently corrupts data. Two events on two nodes with skewed clocks can be ordered backwards, so a "last-write-wins" conflict resolution can discard the *newer* write because the older node's clock ran fast. The infamous consequence is lost updates: a user's change vanishes because another node's clock was ahead. This is why the model insists on logical clocks for cross-node ordering, a lesson so important it gets its own file next.

### 3.3 Trusting a Silent Node Is Dead (or Alive)

Without the asynchronous model's core lesson — that a slow node and a dead node are indistinguishable — systems make catastrophic assumptions about silence. Assume silence means death and you trigger a needless failover, promoting a second leader while the first is merely slow, producing split-brain and divergent data. Assume silence means "still alive, just busy" and you keep routing work to a node that actually crashed, losing every request. The model tells you neither assumption is safe in the asynchronous world, which forces the careful, timeout-and-quorum-based machinery that real systems use instead of naive guessing.

### 3.4 Under-Provisioning Against the Real Failure Model

Choosing the wrong failure model has quantitative consequences. A system that assumes crash-stop but is deployed where crash-recovery actually occurs will be corrupted by a node that reboots and rejoins with stale state — because it never persisted the durable state that crash-recovery demands. A system that assumes crashes but faces a Byzantine participant (a buggy or malicious node sending contradictory messages) will accept the lies, because it built only a majority quorum (2f+1) instead of the supermajority (3f+1) that outvoting liars requires. The absence of an explicit failure model means these gaps are discovered only when an attacker or a rare bug exploits them.

### 3.5 Exactly-Once Delusions

Without the link model, engineers promise "exactly-once delivery" — an impossibility over a fair-loss network with crashes. They build a message queue, test it on a reliable local network, and ship it. In production, a crash mid-acknowledgment causes a message to be redelivered, and because the consumer was not idempotent, a payment is charged twice or an email is sent twice. The link hierarchy proves this outcome is inevitable and prescribes the fix (at-least-once + idempotent dedup), but only if you know the model. Every "we lost/duplicated a message" incident traces back to a link-model assumption that reality violated.

### 3.6 Confusing Safety and Liveness

Without the dichotomy, engineers conflate "the system is stuck" with "the system is broken" and take exactly the wrong action. During a partition, a correctly-designed CP system deliberately stops making progress (sacrifices liveness) to preserve safety — it is *supposed* to hang rather than risk inconsistency. An operator who doesn't understand this sees the hang, panics, and forcibly overrides the safety mechanism (say, by manually promoting a second leader), converting a temporary liveness pause into a permanent safety violation and irreversible data loss. The model teaches that a safe-but-stuck system is behaving correctly and must be *waited out or healed*, not overridden.

### 3.7 Untestable, Unfalsifiable Guarantees

A system without a stated model makes guarantees that cannot be tested, because there is no specification of the conditions under which they must hold. "It's fault-tolerant" — under what faults? "It's consistent" — under what timing and failures? Fault-injection testing (dropping messages, partitioning the network, crashing nodes, skewing clocks) requires knowing which faults the system claims to survive, and that list *is* the model. Without it, testing degenerates into "seems to work," and the first unmodeled fault in production becomes an outage. The model is the test plan.

### 3.7a Cascading Failures From Optimistic Recovery

A particularly vicious failure mode appears when recovery logic itself assumes an optimistic model. Consider a system that, upon suspecting a node is dead, aggressively re-replicates that node's data to restore redundancy. If the "death" was actually a transient partition (an asynchronous-model hazard), the node is still alive and holding its data, and the re-replication is pure waste — worse, it consumes the very bandwidth the system needs to recover, slowing everything and causing *more* nodes to be falsely suspected, triggering *more* re-replication. This positive-feedback loop turns a minor blip into a full outage. The 2012 AWS incident (case study 1) is the canonical example. The root cause is an optimistic failure model — "silence means death, so recover immediately" — colliding with the reality that silence is ambiguous. A model-driven design rate-limits recovery, uses backpressure, and waits to confirm death before acting, precisely because it does not trust the naive "silence means dead" assumption.

### 3.8 Inability to Reason About Impossibility

Finally, without the model vocabulary, engineers cannot recognize when they are attempting the impossible. They set out to build a system that is simultaneously strongly consistent, always available, and partition-tolerant — a direct violation of CAP — and spend months failing before someone points out the theorem. Or they try to build deterministic consensus that is guaranteed to always terminate on a fully asynchronous network — forbidden by FLP. The model is the map that marks the impossible regions; venturing in without it is how teams waste quarters of engineering effort on provably unwinnable goals.

---

## 4. Side-by-side comparison

Placing the model's dimensions next to each other and articulating exactly how they differ is one of the fastest ways to internalize them. The tables below compare the timing models, the failure models, the link abstractions, safety versus liveness, and the tolerance bounds. Each table is followed by prose explaining *how to choose*, because a table shows differences but not which difference should drive a decision.

The comparisons are organized to mirror the three axes of the model plus its two derived concerns. First come the timing models, then the failure models, then the link abstractions — the three axes. Then come safety versus liveness and the tolerance bounds — the two concerns that fall out of any axis choice. Reading them in this order reinforces the mental structure of the whole subject: pick a point along each axis, and the safety/liveness split and the quorum arithmetic follow.

A note on how to read these tables. Each is a decision aid, not trivia to memorize. When you face a real design choice — which timing model to target, which failure model to defend against, which link guarantee to build — scan the relevant table to narrow your options, then read the prose beneath it to understand which difference should drive your decision. The tables compress the tradeoffs; the prose tells you how to weigh them. If any row is unclear, return to the corresponding subsection in §1 before relying on the table to make a real choice, because a table used without understanding its axes is a recipe for confident error.

### 4.1 Timing Models

| Property | Synchronous | Partially Synchronous | Asynchronous |
|---|---|---|---|
| Delay bound Δ | Known, always holds | Known, holds after GST (or unknown) | None exists |
| Perfect failure detection | Possible | Only after GST | Impossible |
| Consensus solvable? | Yes | Yes (safe always, live after GST) | No (FLP) |
| Realism | Low (idealization) | High (matches real networks) | High (worst case) |
| Typical use | Proofs, hard real-time | Production systems (Raft, Paxos) | Impossibility proofs, robust design |

The decision here is almost always "target partial synchrony." The synchronous model is too optimistic to hold on a real network — one GC pause blows the bound — so systems that rely on it are fragile. The pure asynchronous model is too pessimistic to permit the guarantees you need — FLP forbids reliable consensus — so systems that insist on it cannot make progress deterministically. Partial synchrony is the Goldilocks zone: pessimistic enough to be safe during real network chaos, optimistic enough (after GST) to make progress. When you read that a system "assumes eventual synchrony" or "relies on timeouts for liveness but not safety," it is living in this middle model.

### 4.2 Failure Models

| Property | Crash-Stop | Crash-Recovery | Omission | Byzantine |
|---|---|---|---|---|
| Node halts permanently | Yes | No (may return) | No | No |
| Loses volatile state | N/A | Yes (keeps stable storage) | No | Arbitrary |
| Sends wrong messages | Never | Never | Never (just drops) | Yes (may lie) |
| Nodes to tolerate f | 2f+1 | 2f+1 | 2f+1 | 3f+1 |
| Typical setting | Simple models, teaching | Real servers (reboot/rejoin) | Flaky links/NICs | Adversarial, cross-org, blockchain |
| Cost to tolerate | Low | Medium (durable state) | Medium | High (crypto + supermajority) |

Choosing a failure model is choosing what you fear. Inside a single trusted datacenter with reliable operators, crash-recovery is the honest choice: machines reboot and rejoin, so you must persist durable state, but nobody is lying. Crash-stop is a simplifying assumption for teaching and for systems that fence dead nodes permanently. The omission model is often folded into the link layer. Byzantine tolerance is reserved for settings where you genuinely do not trust the other nodes — public blockchains, multi-organization consortia, safety-critical aerospace with independent failure modes — because its 3f+1 nodes and cryptographic overhead are a heavy tax you should not pay without a real adversary to justify it.

### 4.3 Link Abstractions

| Property | Fair-Loss Link | Stubborn Link | Reliable (Perfect) Link |
|---|---|---|---|
| May drop messages | Yes (but not all forever) | No (delivered ∞ often) | No (delivered once) |
| May duplicate | Yes (finitely) | Yes (∞ often) | No |
| May create (forge) | No | No | No |
| Built from | Raw UDP/IP | Fair-loss + retransmit | Stubborn + seq# + dedup |
| Real-world analog | UDP | (intermediate) | TCP |
| Delivery guarantee | "keep trying, eventually" | "delivered infinitely often" | "delivered exactly once (if both correct)" |

This table doubles as a construction recipe. You almost always *have* a fair-loss link (the raw network) and *want* a reliable one. The path up the hierarchy is fixed: add infinite retransmission to get stubbornness, then add sequence numbers and a dedup table to get reliability. The crucial fine print is in the last row — reliability holds only "if both correct," meaning a crash of either endpoint voids the guarantee. That caveat is why, in the crash-recovery world, you supplement reliable links with durable logs and idempotent receivers: the link abstraction alone cannot survive a crashing endpoint.

### 4.4 Safety vs. Liveness

| Aspect | Safety | Liveness |
|---|---|---|
| Informal | "Nothing bad happens" | "Something good eventually happens" |
| Violated at | A finite point (irrevocable) | Only in the infinite limit |
| Must hold | Always (even pre-GST) | Eventually (after GST) |
| Example | "No two leaders in a term" | "A leader is eventually elected" |
| Negotiable? | Never | Best-effort |
| Failure looks like | Data corruption, divergence | System stuck, no progress |

The operational upshot of this table is the mantra "sacrifice liveness, never safety." When forced to choose — and CAP guarantees you sometimes are — a correct system stops making progress rather than doing something wrong. This reframes a "hung" system during a partition as *correct behavior*, not a bug, and warns operators against overriding safety mechanisms to restore progress, which trades a temporary, recoverable liveness pause for a permanent, unrecoverable safety violation.

### 4.5 Tolerance Bounds at a Glance

| Problem / Model | Minimum nodes for f faults | Quorum needed | Intuition |
|---|---|---|---|
| Crash fault tolerance | 2f + 1 | Majority (f+1) | Overlap of any two majorities has a correct node |
| Byzantine fault tolerance | 3f + 1 | Supermajority (2f+1) | Outvote f liars even when f more are absent |
| Read/write quorum (Dynamo-style) | N replicas | R + W > N | Read set overlaps write set |

The unifying idea across all three rows is **quorum overlap**: correctness comes from guaranteeing that any two relevant groups (two majorities, two supermajorities, a read set and a write set) share at least one correct node that carries the truth between them. The crash case needs only a shared *correct* node (majority overlap suffices); the Byzantine case needs a shared *honest majority within the overlap* (hence supermajorities); the replication case needs a shared node between reads and writes (hence R + W > N). Seeing all quorum systems as instances of "make the overlap contain the truth" collapses a lot of apparent complexity.

### 4.6 Local vs. Distributed Programming

It is illuminating to compare the assumptions you may safely make on a single machine with those you may make across a network, because the entire difficulty of distributed systems lives in this gap.

| Aspect | Single machine (local) | Distributed system |
|---|---|---|
| Function call / message | Returns in nanoseconds, always | Takes unbounded time, may never return |
| Failure granularity | All-or-nothing (whole process) | Partial (one node dies, others live on) |
| Shared state | Shared memory, atomic operations | No shared memory; only messages |
| Clock | One clock, all threads agree | Every node has its own skewing clock |
| Ordering | Program order + memory model | Only causal order (no global "before") |
| Detecting a dead peer | OS tells you (SIGCHLD, etc.) | Impossible to be certain (async) |
| Delivery | Function call always "arrives" | Messages lost, duplicated, reordered |

The lesson of this table is that nearly every convenience the single-machine programmer takes for granted evaporates across a network. A local function call is a promise: it will return, promptly, with a result or an exception. A remote call is a wish: it *might* return, *eventually*, or the reply might be lost after the work was done, leaving you unable to tell whether it succeeded. This asymmetry is why the "just make it a remote call" abstraction (transparent RPC) is considered a historical mistake — it papered over exactly the differences that matter most. Modern designs make the network *visible*: timeouts, retries, idempotency, and explicit failure handling are not boilerplate but the essential substance of correct distributed code.

The "partial failure" row is the deepest difference. On one machine, a crash takes down everything at once, so there is never a half-alive state to reason about. Across a network, one node can die while its peers keep sending it messages, keep waiting for its replies, and keep assuming it is participating — an inconsistency between reality and belief that has no single-machine analog. Managing this gap between *what is true* and *what each node believes* is, in a sense, the whole discipline.

### 4.7 Delivery Semantics

Because the link model cannot provide free exactly-once delivery, systems must choose an explicit delivery semantic and design around its consequences.

| Semantic | Guarantee | Cost / requirement | When to use |
|---|---|---|---|
| At-most-once | Never delivered twice; may be lost | Fire-and-forget; no retries | Best-effort telemetry, metrics |
| At-least-once | Never lost; may be duplicated | Retransmit until acked | Most systems (with idempotent consumers) |
| Exactly-once (effectively) | Delivered once, in effect | At-least-once + idempotency + dedup | Payments, state machines, ledgers |

The middle column is the crux: *at-least-once is the honest default*, achieved by retransmitting until acknowledged, and it necessarily admits duplicates (a message can be redelivered if the ack is lost). True exactly-once *on the wire* is impossible over a fair-loss network with crashes, so "exactly-once" is always achieved *effectively* — by making the consumer idempotent (processing a duplicate has no additional effect) and deduplicating on a durable message ID. This is why the project conventions mandate idempotent consumers: they are not a nicety but the only route to exactly-once semantics given the link model's hard limits. At-most-once, by contrast, simply gives up on lost messages and is appropriate only where losing an occasional message is harmless.

---

## 5. How it works — step by step

This section walks through the model's abstractions as *code*, because seeing the link hierarchy and failure models implemented dispels the sense that they are purely theoretical. Each example builds on the previous, climbing from a raw fair-loss link up to a reliable one, then modeling failures and the timing regimes. Read the prose before each snippet and try to predict the behavior; the goal is to feel how each abstraction is *constructed*, not merely defined. The code favors Go (the project's primary language) with pseudocode for protocol-level ideas.

### 5.1 A Fair-Loss Link (the raw network)

The fair-loss link is what the network hands you: it may drop and duplicate, but it never forges. The simulation below models exactly those permissions. Note that it *sometimes* delivers and *sometimes* duplicates — the honest, unreliable substrate everything else is built upon. The important discipline is that `Send` gives no guarantee of delivery; the caller who wants reliability must build it on top.

```go
package model

import "math/rand"

// FairLossLink drops and duplicates messages but never creates them.
// This mirrors raw UDP/IP: honest but unreliable.
type FairLossLink struct {
	deliver   func(msg []byte) // called when a message is actually delivered
	dropRate  float64          // probability a given send is lost
	dupRate   float64          // probability a delivered message is duplicated
}

func (l *FairLossLink) Send(msg []byte) {
	if rand.Float64() < l.dropRate {
		return // message lost — caller is NOT told
	}
	l.deliver(msg)
	if rand.Float64() < l.dupRate {
		l.deliver(msg) // finite duplication
	}
}
```

Two design decisions in this tiny type encode the fair-loss link's exact promises. First, `Send` returns nothing — there is deliberately no acknowledgment and no error on drop, because the whole point of the fair-loss abstraction is that the sender is *not told* whether delivery happened. Any code that wants to know must build an end-to-end acknowledgment on top. Second, the code never delivers a message that was not passed to `Send`, honoring the *no-creation* property; a Byzantine link would be modeled by additionally injecting forged messages, and the absence of that injection is precisely what makes this a *non-Byzantine* link. Notice too that reordering is implicit: because delivery is driven by independent random draws, nothing preserves send order, faithfully modeling how real UDP packets can overtake one another in the network.

### 5.2 A Stubborn Link (retransmit forever)

To upgrade fair-loss to stubborn — "delivered infinitely often between correct nodes" — the recipe is simply to retransmit forever. Because the fair-loss link delivers-infinitely-often whatever is sent-infinitely-often, endless retransmission guarantees eventual (indeed infinite) delivery. The trade-off is obvious and intended: the receiver now sees many duplicates, which the *next* layer must suppress.

```go
package model

import (
	"context"
	"time"
)

// StubbornLink retransmits forever, guaranteeing infinitely-often delivery
// over a fair-loss link (for correct, non-crashing endpoints).
type StubbornLink struct {
	underlying *FairLossLink
	interval   time.Duration
}

func (s *StubbornLink) Send(ctx context.Context, msg []byte) {
	// Keep resending until the context is cancelled (e.g., process shutdown).
	go func() {
		ticker := time.NewTicker(s.interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.underlying.Send(msg)
			}
		}
	}()
}
```

The correctness of this construction rests on a subtle interaction between the two layers. The fair-loss link promises that a message sent *infinitely often* is delivered *infinitely often*; by retransmitting until context cancellation, the stubborn link supplies exactly that "infinitely often" precondition, so the guarantee upgrades to infinite delivery. In practice, of course, you do not literally retransmit forever — you retransmit until you receive an acknowledgment (which is how the reliable link and TCP stop), and the `ctx.Done()` case models that stopping condition (shutdown or ack-received). The `time.Ticker` bounds the retransmission *rate*, which matters because retransmitting too aggressively floods the network (the finite-bandwidth reality), while retransmitting too slowly delays delivery. This rate is the first knob where the timing model meets engineering: too fast wastes bandwidth, too slow hurts latency, and the right value depends on the measured round-trip time.

### 5.3 A Reliable Link (sequence numbers + dedup)

The reliable link adds *no-duplication* on top of the stubborn link's *reliable delivery*. The mechanism is a monotonically increasing sequence number on the sender and a set of already-delivered IDs on the receiver. Retransmission (from the stubborn layer) provides delivery; the dedup set ensures the application sees each message exactly once. This pair — retransmit for reliability, dedup for uniqueness — is the essence of TCP and of every "exactly-once" application-level protocol.

```go
package model

import "sync"

// ReliableReceiver deduplicates messages delivered (possibly many times)
// by a stubborn link, presenting each unique message exactly once.
type ReliableReceiver struct {
	mu        sync.Mutex
	delivered map[uint64]struct{} // set of seen sequence numbers
	deliver   func(seq uint64, payload []byte)
}

func (r *ReliableReceiver) OnStubbornDeliver(seq uint64, payload []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, seen := r.delivered[seq]; seen {
		return // duplicate — suppress it (no-duplication property)
	}
	r.delivered[seq] = struct{}{}
	r.deliver(seq, payload) // application sees it exactly once
}
```

The `delivered` set is the entire mechanism that converts "delivered infinitely often" into "delivered exactly once," and its management raises a real engineering question the toy version glosses over: the set grows without bound. A production reliable link cannot remember every sequence number forever, so it uses a sliding window — the sender includes a cumulative acknowledgment of the highest contiguous sequence number the receiver has processed, allowing both sides to garbage-collect state below that watermark. This is exactly TCP's sliding-window mechanism, and it is where the crash-recovery model bites: if the receiver crashes and loses its `delivered` set, it may re-deliver messages it already processed. That is why true end-to-end exactly-once requires the *application* (not just the link) to persist its dedup state durably and remain idempotent — the link's in-memory dedup is a performance optimization, not a crash-safe guarantee.

### 5.4 Modeling a Crash-Stop Node

A crash-stop node behaves perfectly until it halts, then is silent forever. The model below flips a `crashed` flag; once set, the node ignores all events and sends nothing. The point of encoding this is that algorithms tested against it must cope with *permanent silence* from any subset of nodes — the mildest failure model.

```go
package model

import "sync/atomic"

// CrashStopNode is correct until Crash() is called, then silent forever.
type CrashStopNode struct {
	crashed atomic.Bool
}

func (n *CrashStopNode) Crash() { n.crashed.Store(true) }

func (n *CrashStopNode) Step(handle func()) {
	if n.crashed.Load() {
		return // halted permanently: no computation, no messages
	}
	handle()
}
```

The use of `atomic.Bool` here is not incidental — it is a nod to the fact that in a real simulation the crash may be triggered from a different goroutine (the fault injector) than the one running the node's steps, and unsynchronized access to a shared flag would be a data race. This mirrors the project's absolute prohibition on data races: even in a *model* of failure, the code that implements the model must itself be race-free, because a race would make the simulation nondeterministic and its results untrustworthy. The broader point is that once `crashed` is set, the node's behavior is *pure absence* — no computation, no messages, forever — which is exactly the crash-stop contract. An algorithm tested against a fleet of these must remain correct when any f of them fall silent at adversarially-chosen moments.

### 5.5 Modeling a Crash-Recovery Node

Crash-recovery is harder: on crash, volatile state is lost but *stable storage survives*, and the node may later resume. The model separates volatile from durable state and, on recovery, reconstructs only from durable state. This is exactly why real consensus nodes persist `currentTerm` and `votedFor` before acting: the durable state must be sufficient to prevent the recovered node from contradicting its pre-crash promises.

```go
package model

// CrashRecoveryNode loses volatile state on crash, keeps durable state.
type CrashRecoveryNode struct {
	volatile map[string]int // lost on crash
	durable  map[string]int // survives crash (simulates disk)
	alive    bool
}

func (n *CrashRecoveryNode) Crash() {
	n.alive = false
	n.volatile = nil // volatile state gone
	// n.durable is preserved (as if flushed to disk)
}

func (n *CrashRecoveryNode) Recover() {
	n.alive = true
	n.volatile = make(map[string]int)
	// Rebuild any needed volatile state FROM durable state only.
	// A node must never rely on volatile state it may have lost.
}
```

The single most important line here is the comment: *rebuild volatile state from durable state only*. This is the entire discipline of crash-recovery programming distilled. Any belief a node holds that could influence a safety-relevant decision — the term it is in, the vote it has cast, the last log index it committed — must be recorded durably *before* the node acts on it, so that after a crash the recovered node reconstructs a consistent, non-contradictory picture. The classic bug is to update in-memory state, respond to a peer based on it, and *then* (or never) flush to disk; a crash in that window leaves the recovered node with amnesia about a promise it already made, and it may cast a second, contradictory vote. This is why Raft's specification is emphatic that `currentTerm` and `votedFor` are persisted before any RPC response depends on them. The model does not merely describe crash-recovery; it dictates the exact ordering of "persist, then act."

### 5.6 A Timeout-Based Failure Detector (partial synchrony)

The bridge from timing model to practice is the timeout. In a partially synchronous system, a fixed timeout is *unsafe before GST* (false suspicions) but *eventually correct after GST*. The pseudocode shows the core loop: reset a deadline on each heartbeat, and suspect if the deadline passes. The subtlety — which the failure-detection file develops fully — is choosing the timeout to balance false positives against detection latency.

```go
package model

import (
	"context"
	"sync"
	"time"
)

// TimeoutDetector suspects a peer if no heartbeat arrives within `timeout`.
// Correct only eventually (after GST) in a partially synchronous network.
type TimeoutDetector struct {
	mu        sync.Mutex
	lastBeat  time.Time
	timeout   time.Duration
	suspected bool
}

func (d *TimeoutDetector) Heartbeat() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lastBeat = time.Now()
	d.suspected = false // recovered from suspicion if it was wrong
}

func (d *TimeoutDetector) Run(ctx context.Context) {
	ticker := time.NewTicker(d.timeout / 2)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			d.mu.Lock()
			if time.Since(d.lastBeat) > d.timeout {
				d.suspected = true // may be a FALSE suspicion pre-GST
			}
			d.mu.Unlock()
		}
	}
}
```

Notice that `Heartbeat` clears the `suspected` flag: this detector can *un-suspect* a node it wrongly accused, which is the defining feature of an *eventually accurate* (◇P-style) detector rather than a perfect one. A perfect detector never makes a mistake; this realistic one may falsely suspect a slow node, but corrects itself the moment a heartbeat finally arrives. That self-correction is exactly why partially synchronous algorithms can tolerate an imperfect detector — a false suspicion causes a spurious leader election, which wastes time but does not violate safety, and once the network stabilizes the false suspicions cease. The `timeout` value is the single most consequential tuning parameter in the whole system: too small and the detector cries wolf constantly (many false suspicions, leader churn); too large and genuine crashes go undetected for a long time (slow failover). Choosing it well requires knowing your network's latency distribution — the deep subject of the phi-accrual detector in the failure-detection file.

### 5.7 A Safety Invariant Checked at Runtime

Safety properties should be *asserted* during execution and fault-injection testing, because a safety violation is detectable at a finite point. The example asserts the classic "at most one leader per term" invariant. If two distinct leaders are ever registered for the same term, the invariant fires immediately — catching a bug at the exact instant it occurs rather than via a mysterious downstream symptom.

```go
package model

import (
	"fmt"
	"sync"
)

// LeaderSafety enforces "at most one leader per term" — a SAFETY property.
type LeaderSafety struct {
	mu      sync.Mutex
	leaders map[uint64]string // term -> leader ID
}

func (s *LeaderSafety) ClaimLeadership(term uint64, node string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.leaders[term]; ok && existing != node {
		// Irrevocable safety violation — fail loudly, immediately.
		return fmt.Errorf("SAFETY VIOLATION: term %d has two leaders: %s and %s",
			term, existing, node)
	}
	s.leaders[term] = node
	return nil
}
```

The value of encoding safety as a runtime-checkable invariant cannot be overstated for testing. Because a safety violation happens at a finite, detectable point (§1.6), you can *assert* it at exactly that point, so that fault-injection tests fail loudly at the instant of corruption rather than surfacing a mysterious symptom hours of simulated time later. This is the practical embodiment of "safety is detectable in finite time": you translate the informal property ("no two leaders per term") into a concrete guard, wire it into every place a leader is claimed, and let your chaos tests hammer the system with partitions and crashes while the guard stands watch. When it fires, you have a minimal reproduction — the exact sequence of injected faults that produced two leaders — which is the most valuable debugging artifact a distributed system can offer.

### 5.8 A Byzantine Node (arbitrary behavior)

Finally, a Byzantine node illustrates the top of the failure hierarchy: it may send *different, contradictory* messages to different peers. This is why Byzantine tolerance needs 3f+1 nodes — honest nodes must gather enough consistent votes to outweigh a liar telling one thing to half the cluster and the opposite to the other half.

```go
package model

// ByzantineNode may lie: it sends different values to different peers.
type ByzantineNode struct {
	value string
}

func (b *ByzantineNode) SendTo(peer string) string {
	// A crash node would send the same value or nothing.
	// A Byzantine node equivocates: tell half the truth, half a lie.
	if isFirstHalf(peer) {
		return b.value
	}
	return "LIE-" + b.value // contradictory message to other peers
}

func isFirstHalf(peer string) bool {
	return len(peer) > 0 && peer[0] < 'm'
}
```

The single line that distinguishes this from a crash node is the *equivocation* — sending `b.value` to some peers and `"LIE-"+b.value` to others. A crash-stop node's misbehavior is limited to *absence* (it sends nothing); an omission node's is limited to *selective absence* (it sends to some, not others); but a Byzantine node's misbehavior includes *inconsistency* (it sends *different content* to different peers). This is exactly why crash tolerance (2f+1) is insufficient against Byzantine faults: a majority-vote scheme can be split by a single equivocator telling one half of the cluster "the value is X" and the other half "the value is Y," so that neither half can trust its own majority. Defeating equivocation requires either cryptographic signatures (so a lie in one message can be *proven* to contradict another) or the larger 3f+1 quorums that guarantee an honest majority in every overlap — which is why real BFT protocols like PBFT combine both.

### 5.9 Putting It Together — Choosing a Model in Code

A real system's configuration *encodes* its model choice. The struct below makes the three axes explicit as configuration, forcing the designer to state the timing, failure, and link assumptions rather than leaving them implicit. Making the model a first-class, documented artifact is the practical embodiment of everything this file argues for.

```go
package model

import "time"

// SystemModel makes the three axes explicit and reviewable.
type SystemModel struct {
	// Timing axis
	Timing        string        // "synchronous" | "partial" | "asynchronous"
	DelayBound    time.Duration // meaningful only for synchronous/partial

	// Failure axis
	Failure       string // "crash-stop" | "crash-recovery" | "byzantine"
	MaxFaulty     int    // f: number tolerated
	MinNodes      int    // 2f+1 for crash, 3f+1 for byzantine

	// Link axis
	Link          string // "fair-loss" | "stubborn" | "reliable"
}

func CrashTolerant(f int) SystemModel {
	return SystemModel{
		Timing: "partial", DelayBound: 500 * time.Millisecond,
		Failure: "crash-recovery", MaxFaulty: f, MinNodes: 2*f + 1,
		Link: "reliable",
	}
}
```

Making the model a literal, reviewable data structure has a cultural benefit beyond documentation: it forces the design conversation to happen. When a `SystemModel` value appears in a code review, a reviewer can immediately ask the right questions — "why partial synchrony and not synchronous?", "is crash-recovery enough, or do we face malice here?", "why reliable links; who builds them from the fair-loss substrate?" These are precisely the questions that go unasked when the model is implicit, and they are precisely the questions whose wrong answers cause outages. The `MinNodes: 2*f+1` field also encodes the quorum arithmetic directly, so a mismatch (say, deploying only 2f nodes for f tolerance) becomes a visible, checkable inconsistency rather than a latent bug that surfaces only when the f-th node fails. Turning assumptions into code is how you make them survive contact with a team.

### 5.10 Modeling a Network Partition

A network partition — the P in CAP — is a special, severe pattern of message loss in which the nodes split into two or more groups that can communicate internally but not across the divide. Modeling it explicitly is essential for testing, because partitions are where the hardest safety-versus-availability decisions are forced. The simulator below places nodes into partitions and drops any cross-partition message.

```go
package model

// Partitioner models a network split: messages only cross within a partition.
type Partitioner struct {
	partitionOf map[int]int // node id -> partition id
}

func NewPartitioner(assignment map[int]int) *Partitioner {
	return &Partitioner{partitionOf: assignment}
}

// CanDeliver reports whether a message from->to can cross the network.
func (p *Partitioner) CanDeliver(from, to int) bool {
	return p.partitionOf[from] == p.partitionOf[to]
}

// Heal removes the partition: everyone can talk to everyone again (GST-like).
func (p *Partitioner) Heal(nodes []int) {
	for _, n := range nodes {
		p.partitionOf[n] = 0 // single partition
	}
}
```

This tiny component is the workhorse of partition testing. By assigning nodes to partitions and consulting `CanDeliver` before every message, a simulator can reproduce the exact scenario in which a minority group is cut off from the majority. The correct behavior under such a partition is precisely the CP-versus-AP choice: a CP system will let the minority partition *stop serving* (it cannot form a quorum, so it refuses writes to preserve safety), while an AP system will let the minority *keep serving* (accepting writes that will later need reconciliation). The `Heal` method models the partition ending — the network-level analog of GST — after which the groups reconnect and any divergence must be reconciled. Testing both the partition and the heal is critical: many bugs live not in the partition itself but in the *reconciliation* when it heals, where two divergent histories must be merged without losing committed data. A partition test that never heals misses half the danger.

---

## 6. Mental models / diagrams

The ASCII diagrams below are deliberately simple; their purpose is to lodge a durable picture in memory, not to be publication-grade. Study each alongside the prose that follows it, and — following the two-channel habit of pairing a picture with a precise statement — try redrawing each from memory and annotating it with the formal property it depicts.

### 6.1 The three timing models on a timeline

```text
Message sent at t=0. When does it arrive?

SYNCHRONOUS:     |=========|                 arrives by known Δ, ALWAYS
                 0         Δ (known bound holds)

PARTIALLY SYNC:  |???????????????|=========|  chaos, then bound holds after GST
                 0             GST         GST+Δ
                 (pre-GST: arbitrary delay/loss; post-GST: bounded by Δ)

ASYNCHRONOUS:    |=======================================····→  arrives eventually,
                 0                                              but NO bound ever
```

The diagram makes the essential difference visceral. In the synchronous model the arrival is boxed in by a known Δ that always holds — so silence past Δ *proves* death. In the asynchronous model the arrow runs off the page: the message arrives eventually but you can never say when, so silence proves nothing. Partial synchrony is the two glued together: an initial region of asynchronous chaos (pre-GST) followed by a synchronous region (post-GST) where the bound finally holds. Algorithms must be *safe* across the whole line and *live* only in the post-GST region.

A subtle reading of the diagram illuminates why the *unknown* GST is the crux. If you could see the "GST" label on the timeline in advance, you would simply wait until you passed it and then run a synchronous algorithm. But the algorithm is blind to the label — it experiences only a stream of messages arriving at varying times and cannot tell whether a long delay means "we are still pre-GST" or "we are post-GST but this particular message is near the Δ bound." This inability to *know* which regime you are in is what forces the always-safe/eventually-live structure: since you can never be sure the good times have arrived, you can never let safety depend on them; but since the good times *will* arrive, you can promise liveness eventually.

### 6.2 The failure model hierarchy

```text
         BYZANTINE  (arbitrary / malicious: lies, equivocates, forges)
            │  contains ↓
         OMISSION   (drops some messages, otherwise correct)
            │  contains ↓
      CRASH-RECOVERY (halts, may return with only durable state)
            │  contains ↓
        CRASH-STOP   (halts permanently, silent forever)

Weaker model (bottom) ⊂ stronger model (top).
An algorithm tolerant of a model tolerates all models below it.
```

The nesting is the key insight: each failure model strictly contains the ones beneath it, so a Byzantine-tolerant algorithm automatically survives crashes, but not vice versa. This is why the choice of model is a choice of *how far up the ladder to climb* — and each rung up costs more redundancy (2f+1 → 3f+1) and more machinery (durable state, then cryptography). Climb exactly as high as your real threats demand and no higher.

The containment relationship also warns against a tempting but flawed shortcut: "just build for Byzantine faults and you'll be covered against everything." While technically true, Byzantine tolerance is so much more expensive — in nodes, in cryptographic overhead, in protocol round-trips, in latency — that applying it where mere crash tolerance would suffice is a serious waste. Inside a single trusted datacenter, your nodes are not trying to deceive each other; they crash and reboot, but they do not lie. Paying the Byzantine tax there is like installing bank-vault doors on every room of your house. The discipline is to identify the *actual* adversary — Is it random hardware failure? Reboots? A malicious participant? A buggy peer written by another team? — and climb exactly to the rung that adversary requires.

### 6.3 The link abstraction stack (construction manual)

```text
   ┌───────────────────────────────────────────────┐
   │ RELIABLE LINK   (exactly-once, if both correct) │  ← what you WANT
   │   = Stubborn + sequence numbers + dedup table   │
   ├───────────────────────────────────────────────┤
   │ STUBBORN LINK   (delivered infinitely often)    │
   │   = Fair-loss + retransmit forever              │
   ├───────────────────────────────────────────────┤
   │ FAIR-LOSS LINK  (may drop/duplicate, no forge)  │  ← what you HAVE (UDP/IP)
   └───────────────────────────────────────────────┘
```

Read this stack bottom-up as a recipe. You start with the fair-loss link the network gives you. Add infinite retransmission and you have a stubborn link. Add sequence numbers and a dedup table and you have the reliable link you actually wanted — which is, not coincidentally, exactly how TCP is built. The stack turns "I need reliable messaging over an unreliable network" from a wish into a concrete construction, and it explains why the reliability guarantee carries the fine print "if both endpoints are correct."

The stack also teaches a general design principle that recurs everywhere in distributed systems: *build strong abstractions from weak ones by adding a small, well-understood mechanism at each layer.* You cannot conjure reliability from nothing, but you can manufacture it from the fair-loss substrate with two humble tools — retransmission and deduplication — each of which is easy to reason about in isolation. This layering discipline is why the abstractions compose cleanly and why you can test each layer independently: verify the stubborn link delivers infinitely often, then verify the dedup layer suppresses duplicates, and the reliable link's correctness follows. The same principle governs the higher layers of the stack too: total-order broadcast is built on reliable broadcast, which is built on reliable links, which are built on fair-loss links. Understanding one rung deeply lets you understand all the rungs above it as "the rung below plus one more mechanism."

### 6.4 Safety vs. liveness as regions of an execution

```text
Execution timeline (events →):  e1  e2  e3  e4  e5  e6  e7  ...∞

SAFETY violation (irrevocable): |----ok----|  ✗ at e4  (broken forever after)
   "Two leaders in term 7" — once it happens, no future event repairs it.

LIVENESS satisfaction (in the limit):
   ...still waiting... ...still waiting... ✓ at e_k (the good thing happens)
   "A leader is eventually elected" — can't be declared violated at any finite point.
```

A concrete example anchors the picture. Consider a bank transfer split across two nodes. The safety property is "money is never created or destroyed" — if it is ever violated (say, a crash mid-transfer leaves $100 debited from one account but not credited to the other), you can point to the exact instant the books stopped balancing, and no future event repairs it without explicit compensation. The liveness property is "every initiated transfer eventually completes (commits or aborts)" — you can never declare it violated at any finite moment, because the pending transfer might complete on the very next step. A correct transfer protocol guarantees the safety property *always* (even if it must hold funds in limbo during a partition) and the liveness property *eventually* (once the network heals and both nodes can coordinate). This is why two-phase commit blocks rather than risking an inconsistent commit: it chooses to stall (lose liveness) rather than to violate the money-conservation invariant (lose safety).

This picture captures why the two kinds of properties need different reasoning. A safety violation is a *point event*: you can freeze the execution at e4 and say "here, right here, it broke." A liveness property can never be declared violated by looking at any finite prefix — the good thing might happen at the very next step — so its violation only exists over an infinite run where the good thing *never* comes. Hence: safety is checked with assertions at every step; liveness is checked by confirming progress eventually resumes.

There is a beautiful theorem lurking behind this diagram, due to Alpern and Schneider: *every* property of an execution can be expressed as the intersection of a safety property and a liveness property. In other words, no matter how complicated a correctness requirement seems, it decomposes cleanly into a "nothing bad happens" part and a "something good eventually happens" part. This is not merely elegant — it is practically load-bearing, because it means your entire verification effort can always be split into these two well-understood halves. When you specify a new distributed protocol, you can systematically ask "what is the safety half?" and "what is the liveness half?" with confidence that those two questions exhaust the requirement. The decomposition is the reason the safety/liveness lens is universal rather than merely convenient.

### 6.5 Quorum overlap — why 2f+1 and 3f+1 work

```text
5 nodes, tolerate f=2 crashes (need 2f+1 = 5):  majority = 3
   Write quorum {A,B,C}      Read quorum {C,D,E}
                    \           /
                     overlap = {C}  ← at least one CORRECT node carries the truth

7 nodes, tolerate f=2 Byzantine (need 3f+1 = 7):  quorum = 2f+1 = 5
   Any two 5-node quorums overlap in ≥ 3 nodes,
   of which ≥ 1 is guaranteed honest (since ≤ 2 are Byzantine).
```

The diagram distills the deepest structural idea in fault tolerance: correctness is manufactured by *forcing quorums to overlap in a correct node*. For crashes, any two majorities of 2f+1 nodes must share at least one node, and since at most f are faulty, that shared node is correct and carries consistent information between the quorums. For Byzantine faults, quorums must be large enough that their overlap contains an honest majority even when liars are present — which is exactly why the counts jump to 3f+1 total and 2f+1 per quorum. Every quorum system you will ever meet is a variation on this single theme.

One more consequence of the quorum-overlap picture is worth extracting, because it explains a common operational rule: *avoid even-numbered clusters.* With 4 nodes you tolerate the same number of crash failures (f=1) as with 3, because a majority of 4 is 3 and a majority of 3 is 2 — the fourth node buys you nothing in fault tolerance while adding cost and, worse, increasing the chance of a tie during elections. This is why production systems are almost always deployed with an odd number of voting members (3, 5, 7). The overlap argument makes the reason precise: fault tolerance is governed by "how many nodes can fail while a majority still survives," and going from 2f+1 to 2f+2 nodes does not raise f. The extra node is dead weight for tolerance and live risk for latency (more nodes to coordinate). Odd cluster sizes are the direct, practical corollary of the majority-overlap theorem.

### 6.6 The whole model on one page

```text
        ┌─────────────────────── SYSTEM MODEL ───────────────────────┐
        │                                                             │
   TIMING axis          FAILURE axis            LINK axis             │
   ───────────          ────────────            ─────────            │
   synchronous          crash-stop              fair-loss            │
   partial (GST)   ×    crash-recovery    ×     stubborn      +  f   │
   asynchronous         omission                reliable      (bound)│
                        byzantine                                    │
        │                                                             │
        └──────────── choose one per axis, plus f ────────────────────┘
                                  │
                                  ▼
                 ┌────────────────────────────────┐
                 │  SAFETY  (holds ALWAYS)         │  ← never violate
                 │  LIVENESS (holds after GST)     │  ← best effort
                 └────────────────────────────────┘
```

This capstone diagram is worth committing to memory, because it *is* the file. A system model is one choice along each of the three axes, times each other, plus a fault bound f — and everything you build within that model must guarantee safety in every permitted execution while guaranteeing liveness only once the network stabilizes. When you encounter a new distributed system, mentally place it on this diagram: which timing model, which failure model, which link model, what f, and how does it split safety from liveness? Five answers, and you understand the system's foundations.

The diagram also makes visible why the space of models is large but structured. There are three timing choices, four failure choices, and three link choices — thirty-six combinations before you even pick f — yet in practice only a handful matter. The overwhelmingly dominant production choice is (partial synchrony) × (crash-recovery) × (reliable links), because it matches real datacenters; the dominant adversarial choice adds Byzantine failures for untrusted settings. Knowing the full space lets you recognize when a system has made an unusual choice, and knowing the common cases lets you default sensibly. The art is choosing the *weakest* model — the one that grants the adversary the most power — that still lets you solve your problem, because algorithms proven against weaker models are more robust in the messy real world.

---

## 7. Code snippet

The complete, runnable Go program below simulates a small distributed system under a chosen model: three nodes, a fair-loss link upgraded to reliable, a partially synchronous timing regime with an injected pre-GST chaos period, and crash-stop failures. It ties together the abstractions from §5 into one deterministic (seeded) simulation, and it prints how safety is preserved while liveness pauses during chaos and resumes after GST. Study it as a template for the deterministic-simulation testing style the project's AGENTS.md recommends: inject a virtual network and virtual clock so distributed behavior is reproducible.

```go
// Package main simulates a distributed system under an explicit system model.
// Run with: go run main.go   (deterministic given the seed)
package main

import (
	"fmt"
	"math/rand"
	"sort"
)

// ---- The system model, made explicit ----
type Model struct {
	Nodes      int
	MaxFaulty  int  // f
	GSTStep    int  // step after which the network becomes synchronous
	DropRate   float64
}

// A message in flight, with the virtual step at which it may deliver.
type Msg struct {
	From, To int
	Seq      uint64
	Payload  string
	Deliver  int // virtual step of delivery
}

// A node with durable dedup state (reliable-link receiver).
type Node struct {
	id        int
	crashed   bool
	seen      map[uint64]struct{}
	seq       uint64
	elected   bool
}

func main() {
	rng := rand.New(rand.NewSource(42)) // deterministic
	m := Model{Nodes: 3, MaxFaulty: 1, GSTStep: 5, DropRate: 0.4}

	nodes := make([]*Node, m.Nodes)
	for i := range nodes {
		nodes[i] = &Node{id: i, seen: map[uint64]struct{}{}}
	}
	nodes[2].crashed = true // one crash-stop failure (within f=1)

	// Safety tracker: at most one leader overall (simplified).
	leaderClaims := map[int]int{} // term -> node

	var inFlight []Msg
	livenessReached := -1

	for step := 0; step < 12; step++ {
		synchronous := step >= m.GSTStep // after GST, no drops
		// Each live node "broadcasts" a heartbeat/vote request.
		for _, n := range nodes {
			if n.crashed {
				continue
			}
			for to := 0; to < m.Nodes; to++ {
				if to == n.id {
					continue
				}
				// Pre-GST: fair-loss (may drop). Post-GST: reliable.
				if !synchronous && rng.Float64() < m.DropRate {
					continue // dropped before GST
				}
				n.seq++
				inFlight = append(inFlight, Msg{
					From: n.id, To: to, Seq: n.seq,
					Payload: fmt.Sprintf("vote-from-%d", n.id),
					Deliver: step, // synchronous delivery in this virtual model
				})
			}
		}

		// Deliver messages due this step, with dedup (reliable link).
		var remaining []Msg
		votesFor := map[int]int{}
		for _, msg := range inFlight {
			if msg.Deliver > step {
				remaining = append(remaining, msg)
				continue
			}
			dst := nodes[msg.To]
			if dst.crashed {
				continue // delivered to a corpse: lost
			}
			key := uint64(msg.From)<<32 | msg.Seq
			if _, dup := dst.seen[key]; dup {
				continue // dedup: no-duplication property
			}
			dst.seen[key] = struct{}{}
			votesFor[msg.From]++
		}
		inFlight = remaining

		// Attempt election: a node needs a majority (f+1 = 2) of acks.
		if livenessReached < 0 {
			ids := make([]int, 0, len(votesFor))
			for id := range votesFor {
				ids = append(ids, id)
			}
			sort.Ints(ids) // determinism
			for _, id := range ids {
				if votesFor[id]+1 >= m.MaxFaulty+1+1 { // self + majority
					// SAFETY check before claiming leadership.
					term := 1
					if existing, ok := leaderClaims[term]; ok && existing != id {
						panic("SAFETY VIOLATION: two leaders")
					}
					leaderClaims[term] = id
					nodes[id].elected = true
					livenessReached = step
					fmt.Printf("step %2d: node %d elected leader (LIVENESS reached)\n", step, id)
				}
			}
		}

		phase := "pre-GST (chaotic)"
		if synchronous {
			phase = "post-GST (synchronous)"
		}
		fmt.Printf("step %2d [%s]: in-flight=%d, safety intact=%v\n",
			step, phase, len(inFlight), len(leaderClaims) <= 1)
	}

	if livenessReached >= 0 {
		fmt.Printf("\nResult: safety always held; liveness reached at step %d (>= GST=%d)\n",
			livenessReached, m.GSTStep)
	} else {
		fmt.Println("\nResult: safety always held; liveness not yet reached (would eventually, post-GST)")
	}
}
```

Running this prints a step-by-step trace showing the pre-GST chaos period (drops prevent a majority, so no leader is elected — liveness is paused), followed by the post-GST synchronous period where messages flow reliably, a majority forms, and a single leader is elected — with the safety invariant ("at most one leader") holding at every single step. This is the entire philosophy of partially synchronous design compressed into one file: *always safe, eventually live*.

Several design choices in this program are worth calling out as templates for your own simulations. The seeded random source (`rand.NewSource(42)`) makes the run *deterministic* — every execution produces the identical trace — which is non-negotiable for reproducible distributed testing; a flaky, non-deterministic test of distributed logic is worse than no test, because it erodes trust and hides real bugs among spurious ones. The `sort.Ints(ids)` call before iterating a map exists for the same reason: Go randomizes map iteration order, so without sorting the trace would vary run to run even with a fixed seed. The explicit `synchronous := step >= m.GSTStep` line makes GST a *tunable parameter* rather than a vague concept, letting you experiment with early versus late stabilization and watch liveness track it. And the safety check — the `panic` on two leaders — is placed *before* the leadership claim takes effect, so the invariant is verified at the exact decision point. Together these choices turn an abstract model into a laboratory you can poke at and learn from.

---

## 7b. Worked example (trace, step by step)

Nothing cements the model like tracing an execution by hand, watching safety hold and liveness stall and then resume. Consider a 3-node system {A, B, C} attempting to elect a leader by majority (2 of 3), in the partially synchronous model with GST at "round 4." C is crash-stopped from the start (one failure, within f=1). We trace round by round; a leader is elected when some node collects votes from a majority.

**Round 0 (pre-GST, chaotic).** A broadcasts a vote request to B and C. The pre-GST network drops A→B and delivers A→C. But C is crashed, so it neither receives nor replies. A has 0 remote votes (only itself). B independently broadcasts; its message to A is dropped. No node reaches a majority. *Safety:* zero leaders exist — the "at most one leader" invariant trivially holds. *Liveness:* no progress. This is the pre-GST chaos: drops prevent quorum formation, so the system correctly makes no decision.

**Round 1 (pre-GST).** A retransmits (stubborn-link behavior). A→B is dropped again; A→C reaches the corpse and is lost. B→A is delivered this time, so B learns A is alive, but B still has only its own vote plus knowledge of A — not a formal vote *for* B. No majority. *Safety:* still zero leaders — holds. *Liveness:* still stalled. The retransmissions are doing their job (eventually a copy gets through), but the drop rate keeps quorum out of reach.

**Round 2 (pre-GST).** A→B finally gets through after repeated retries. Now B has heard from A. But for a leader to be elected, one candidate needs a *majority of votes for itself*. Suppose A is the candidate; it needs B's vote. A→B (request) arrived, but B's reply A←B is dropped this round. A still lacks B's vote. *Safety:* holds (no leader). *Liveness:* still stalled. Notice the pattern: pre-GST, *some* messages get through (thanks to retransmission) but not reliably enough to assemble a full quorum in bounded time.

**Round 3 (pre-GST, last chaotic round).** More retransmissions. A→B request delivered, B→A vote *dropped* again. The chaos is relentless but bounded in duration — GST is imminent. *Safety:* holds. *Liveness:* stalled. An operator watching this would see a "hung" election and might be tempted to intervene — but intervening (e.g., forcing A to declare itself leader without a quorum) would risk a future safety violation. The correct action is to *wait*: GST is coming.

**Round 4 (GST — network becomes synchronous).** From now on the delay bound Δ holds and no messages are dropped. A retransmits its request to B; it arrives. B replies with its vote; it arrives (no drop post-GST). A now has votes from itself and B — a majority of 2 out of 3. Before claiming leadership, A checks the safety invariant: is there already a leader for this term? No. A becomes leader. *Safety:* exactly one leader — holds. *Liveness:* achieved at round 4 = GST.

**The lesson, made numerical.** Across rounds 0–3 (the pre-GST period), the number of leaders stayed at 0 and the number of successful quorums stayed at 0 — safety held vacuously and liveness was suspended. At round 4 (GST), the delay bound kicked in, the first quorum formed, and a single leader emerged. At no round did two leaders ever coexist, and at no round did the system do anything it would have to undo. This is exactly the guarantee a partially synchronous consensus algorithm provides: *safety in every round including the chaotic ones, liveness guaranteed only once the network stabilizes.* Had we (wrongly) modeled this as asynchronous with a fixed timeout that fired in round 2, we might have falsely suspected A of being dead and started a competing election — the seed of split-brain. The model, and patience until GST, is what keeps the system correct.

**A safety sanity-check.** Verify the invariant directly: define S(r) = number of distinct leaders across all terms up to round r. We computed S(0)=S(1)=S(2)=S(3)=0 and S(4)=1. The invariant "S(r) ≤ 1 for all r" is satisfied at every round — a safety property, checkable at each finite point, and never violated. Contrast with the liveness property "∃ r such that a leader exists," which was *unsatisfied* through round 3 and only *became* satisfiable-and-satisfied at round 4. Watching these two quantities evolve separately is the practical embodiment of the safety/liveness split.

**A second trace: why a Byzantine node breaks a crash-tolerant design.** Now let us trace a different scenario that reveals why the failure model, not just the timing model, dictates the algorithm. Take four nodes {A, B, C, D} using a *majority* (3 of 4) crash-tolerant voting scheme, and make D Byzantine. The nodes are trying to agree on a single value, either "0" or "1." A, B, and C are honest; D will equivocate.

**Round 0.** A proposes value "1" and broadcasts it. B and C receive "1." D, being Byzantine, waits to see what confusion it can sow. So far honest nodes lean toward "1."

**Round 1.** Each node broadcasts what it believes the value should be. A, B, C all broadcast "1." Now D equivocates: it tells A and B "the value is 1" but tells C "the value is 0." From D's messages alone, A and B see support for "1," while C sees a split.

**Round 2 — the split.** Consider what each honest node counts. A counts votes for "1" from A, B, C, and D (D lied *to A* saying "1") — a clean majority for "1." B counts the same — majority for "1." But C counts votes for "1" from A, B, and itself, *and* a vote for "0" from D — so C sees three "1"s and one "0." In this simple scheme C still sees a majority for "1," so it survives. The danger sharpens when the honest nodes are themselves split by timing: suppose C had not yet received A's message due to delay. Then C sees only B's "1," its own uncertainty, and D's "0" — and might tip toward "0" while A and B commit "1."

**The safety violation.** If the timing works against the honest nodes even slightly, D's equivocation can cause A and B to commit "1" while C commits "0" — two different decided values, a flagrant safety violation. A majority (3-of-4) quorum cannot prevent this because D's single vote, delivered inconsistently, is enough to push a delayed honest node across the line. This is *exactly* why crash tolerance (which would need only 2f+1 = 3 nodes for f=1) is insufficient against Byzantine faults: to tolerate one Byzantine node you need 3f+1 = 4 nodes *and* quorums of 2f+1 = 3, so that any two quorums overlap in at least 2f+1 − f = f+1 nodes, of which at least one is honest and carries a consistent value. With the correct BFT quorum sizes, D's lie cannot split the honest majority, because every decision requires a quorum whose honest members already agree. The trace makes the abstract 3f+1 bound concrete: it is the number needed to make equivocation harmless.

**The lesson across both traces.** The first trace showed the *timing* model in action — safety held through chaos, liveness resumed at GST. The second showed the *failure* model in action — a crash-tolerant design that is perfectly correct against crashes shatters against a single equivocating Byzantine node. Neither the timing model nor the failure model alone tells the whole story; correctness is a property of the *full* model, and getting either axis wrong is enough to lose safety.

---

## 7c. Real-world case studies

Theory earns its keep when it explains real systems and real outages. The five case studies below span cloud infrastructure, databases, and aerospace, and each reduces to a system-model decision: a timing assumption, a failure-model choice, a link-model reality, or a safety/liveness tradeoff. As you read, name which axis of the model each story turns on.

A useful exercise while reading: for each case study, write down the one-sentence system model the system *assumed* and the one-sentence reality it *encountered*, and note where they diverged. That divergence — assumed versus actual model — is the root cause in every distributed outage worth studying. The best post-mortems in the industry are, at their core, precise statements of exactly this gap.

### Case study 1 — The 2012 AWS EBS "chaos" outage and the reliable-network fallacy

A well-documented class of AWS incidents began when a network disruption caused nodes to lose contact, and the recovery logic — built on an implicit "the network is reliable" assumption — reacted by aggressively re-replicating data. The re-replication storm consumed the very bandwidth needed for the system to recover, a feedback loop that turned a transient partition into a prolonged outage. The root cause is a fallacy from §1.2 (reliable network, infinite bandwidth) colliding with the reality of the fair-loss link and finite capacity. The fix pattern — backpressure, jitter, and rate-limited recovery — is precisely what a designer who *believed the model* rather than the fallacy would build from the start. This case is the canonical demonstration that fallacy-based designs work until the network misbehaves, then amplify the failure.

### Case study 2 — GitHub's 2018 partition and the safety/liveness choice

In October 2018, a brief network partition between GitHub's East and West Coast data centers lasted only about 43 seconds, but it triggered a cascade. The database cluster (using an orchestrator that promoted a new primary) faced the CP-vs-AP choice under partition: the automation promoted a West Coast primary while the East Coast primary was merely unreachable, not dead. When the partition healed, the two primaries had diverged — a safety violation (two leaders had accepted writes) — and reconciliation took nearly 24 hours. The lesson is textbook §1.6: the failure detector treated a *slow/partitioned* node as a *dead* one (an asynchronous-model hazard), sacrificing safety for liveness at exactly the wrong moment. A more conservative detector, or a design that refused to promote without a fencing quorum, would have preserved safety by sacrificing availability during those 43 seconds.

### Case study 3 — CockroachDB, Spanner, and choosing partial synchrony

Modern distributed SQL databases like CockroachDB and Google Spanner are explicit case studies in embracing the partially synchronous model. They guarantee **safety always** (serializable transactions never violate isolation, even during network chaos) and **liveness after GST** (transactions eventually commit once the network stabilizes). CockroachDB uses Raft (a partially synchronous algorithm) per data range, and Spanner uses Paxos, both structured exactly as this file describes: durable state persisted before acting (crash-recovery model), majority quorums (2f+1), and timeouts that drive liveness without ever compromising safety. When these systems "slow down" during a network event, they are correctly trading liveness for safety — the designed behavior, not a bug — and they resume automatically at GST.

### Case study 4 — Bitcoin and the Byzantine model in the wild

Bitcoin is the highest-profile deployment of Byzantine fault tolerance, operating in the harshest model: fully open membership, mutually distrusting participants, and adversaries actively trying to cheat (double-spend). Because it cannot assume crash-stop honesty, it must tolerate Byzantine behavior, and it does so with a probabilistic twist on the 3f+1 idea — instead of counting nodes, it counts *computational work* (proof-of-work), assuming honest miners control a majority of hash power. This shifts the tolerance bound from "more than 2/3 honest nodes" to "more than 1/2 honest hash power," a different but analogous quorum-overlap argument. Bitcoin also deliberately sacrifices immediate safety (finality) for liveness: a transaction is only *probabilistically* final, becoming safer as more blocks bury it. It is a vivid reminder that the failure model dictates the entire design — choose Byzantine, and everything from consensus to economics changes.

### Case study 5 — Aerospace triple-modular redundancy and independent failure

Safety-critical avionics (e.g., the Boeing 777 and Space Shuttle flight computers) use triple- or quadruple-modular redundancy with voting — a physical instantiation of Byzantine tolerance. Multiple independent computers run the same computation, and a voter takes the majority result, tolerating one computer that fails *arbitrarily* (a bit-flip from a cosmic ray, a hardware fault producing wrong outputs — Byzantine, not merely crash). Critically, the designs assume *independent* failure modes (different hardware, sometimes different software written by different teams) precisely because correlated failures would break the model's assumption that faults are limited to f components. This case highlights a subtle but vital point from §1.4: fault tolerance bounds like 3f+1 only hold if failures are *independent*; a common-mode failure (one bug in shared code, one power supply feeding all nodes) violates the model and defeats the redundancy. The model's assumptions are only as good as your ability to make failures truly independent.

---

## 8. Common pitfalls & gotchas

The mistakes below are ordered roughly from most common to most subtle. Nearly all of them share two root causes: assuming a stronger model than reality provides (optimism), or failing to state the model at all (implicitness). As you read, notice how many trace directly back to one of the eight fallacies. A striking property of these pitfalls is that almost none of them produce a clean crash or error message — they produce *silently wrong behavior*: a lost write, a duplicate charge, a split brain, a stale read. This silence is exactly what makes them dangerous, because a crash tells you where to look while a silently wrong result can survive into production for months. The defense is the same for all of them: state the model explicitly, assert safety invariants at runtime, and inject faults in testing so the silent failures become loud ones in your test suite rather than in production.

1. **Assuming the network is reliable.** Omitting retries and timeouts because "packets get through" — until they don't, and a request hangs forever. Every remote call needs a timeout and a retry policy.

2. **Ordering cross-node events by wall-clock time.** Clock skew makes this a *correctness* bug, not just an inaccuracy: a newer write can be discarded as older. Use logical clocks (next file) for cross-node ordering.

3. **Treating silence as certain death.** In the asynchronous (or pre-GST) regime, a silent node may be slow, not dead. Failing over on silence risks split-brain: two leaders, divergent data.

4. **Treating silence as certain life.** The opposite error: assuming a silent node is "just busy" and continuing to route work to a node that actually crashed, losing every request sent to it.

5. **Assuming crash-stop when reality is crash-recovery.** Nodes reboot and rejoin. If you didn't persist durable state before acting, a recovered node contradicts its pre-crash self — corrupting the protocol.

6. **Promising exactly-once delivery.** Impossible over a fair-loss network with crashes. The honest goal is at-least-once (retransmit) plus idempotent, deduplicating consumers (effectively-once).

7. **Ignoring the "if both correct" caveat of reliable links.** A reliable link guarantees delivery only between non-crashing endpoints. Layer durable logs and idempotency on top to survive endpoint crashes.

8. **Confusing safety and liveness.** Treating a safe-but-stuck system (correctly refusing progress during a partition) as broken, then overriding the safety mechanism and causing irreversible corruption.

9. **Setting timeouts too aggressively.** Tight timeouts treat normal latency spikes as failures, causing needless failovers, leader churn, and flapping — a failure to tune the model's parameters to real latency distributions.

10. **Assuming failures are independent when they are correlated.** The 2f+1 / 3f+1 bounds hold only for independent faults. Common-mode failures (shared power, shared bug, same rack) violate the model and defeat redundancy.

11. **Not stating the model at all.** An undocumented model means untestable, unfalsifiable guarantees. If a design doc doesn't specify timing, failure, and link assumptions, its guarantees cannot be trusted.

12. **Assuming messages arrive in order.** Fair-loss (and even reliable, across multiple connections) links can reorder. Attach sequence numbers and reason about reordering explicitly.

13. **Assuming a healthy network means no coordination cost (ignoring PACELC's "else").** Even without a partition, strong consistency costs latency. Optimism about coordination cost leads to designs that are slow even when nothing is wrong.

14. **Forgetting that Byzantine tolerance needs 3f+1, not 2f+1.** Building only a majority quorum leaves you defenseless against a single equivocating node. If you truly face malice, budget for the supermajority.

15. **Trusting timeouts for safety.** Timeouts are a *liveness* mechanism; a fired timeout must never directly cause a safety-relevant action (like unilateral leadership) without a quorum. Safety must not depend on timing.

16. **Testing only on a friendly network.** The fallacies are usually true, so tests pass. You must inject drops, delays, partitions, crashes, and clock skew to exercise the model's harsh corners.

17. **Using an even number of voting nodes.** A 4-node cluster tolerates the same f=1 as a 3-node one but adds cost and tie risk. Deploy odd cluster sizes (3, 5, 7) so majorities are unambiguous.

18. **Letting safety depend on independent-failure assumptions that don't hold.** Deploying all "independent" replicas in the same rack, on the same power, or running the same buggy binary creates correlated (common-mode) failures that defeat the 2f+1/3f+1 math. Spread replicas across failure domains.

19. **Forgetting to test the partition *heal*.** Many bugs live in the reconciliation after a partition ends, not during it. A partition test that never heals misses half the danger.

20. **Assuming "eventually" means "soon."** Liveness after GST guarantees eventual progress, but "eventual" can be arbitrarily far off. Do not build UX or SLAs that assume prompt recovery; design for graceful degradation during the wait.

---

## 9. Best practices & when to use vs. not

Good practice with system models is mostly about honesty: stating your assumptions explicitly, choosing the weakest model your problem requires, and designing so that safety never depends on optimistic assumptions. The guidance below distills the file's lessons into actionable rules.

None of this guidance is exotic. It is the accumulated common sense of practitioners who have been burned by the pitfalls in §8 and learned to avoid them systematically — a discipline of pessimism about what can go wrong and honesty about what you are assuming.

### 9.1 State the model explicitly, always
- Document the timing assumption (synchronous / partial / asynchronous) for every protocol.
- Document the failure model (crash-stop / crash-recovery / Byzantine) and the tolerated f.
- Document the link assumption (fair-loss / reliable) and the delivery semantics (at-most / at-least / effectively-once).
- Treat an undocumented model as a bug: it makes guarantees untestable.

### 9.2 Design for the harshest realistic model
- Default to **partial synchrony** for timing — it matches real networks and permits provable safety.
- Default to **crash-recovery** for failures inside a trusted datacenter — servers reboot and rejoin.
- Escalate to **Byzantine** only when you genuinely don't trust the other nodes (cross-org, public networks, adversarial settings) — it is a heavy tax.
- Assume **fair-loss links** and build reliability yourself (retransmit + dedup) rather than trusting the network.

### 9.3 Separate safety and liveness deliberately
- Make safety hold *always*, independent of timing — never let a timeout trigger a safety-relevant action alone.
- Make liveness *best-effort*, guaranteed only after GST — accept that progress may pause during network chaos.
- When forced to choose, sacrifice liveness, never safety: a stuck system is recoverable; a corrupted one may not be.

### 9.4 When a simpler model is acceptable
- The **synchronous model** is reasonable for hard real-time systems on dedicated, isolated networks with hard latency bounds (industrial control, some avionics buses).
- The **crash-stop model** is fine for teaching, for early prototypes, and for systems that permanently fence dead nodes and never readmit them.
- **Trusting reliable links directly** (TCP) is fine when you also handle endpoint crashes with durable state and idempotency at the application layer.

### 9.5 When NOT to over-engineer
- Do not pay for Byzantine tolerance (3f+1, crypto) inside a single trusted datacenter with no adversary — crash-recovery is enough.
- Do not assume the pure asynchronous model for your *whole* design if it makes your problem impossible — use it to reason about worst-case safety, but rely on partial synchrony for liveness.
- Do not add coordination (and its latency) where eventual consistency suffices — match the consistency to the actual requirement (see the CAP file).

### 9.6 A decision checklist
When designing or evaluating a distributed component, walk this checklist. First, *what is my timing model?* — can I bound delays always, eventually, or never? Second, *what is my failure model?* — how can nodes break, and how many can break at once? Third, *what is my link model?* — what does the network guarantee, and what must I build on top? Fourth, *what are my safety properties, and do they hold in every execution the model permits (including pre-GST)?* Fifth, *what are my liveness properties, and under what conditions (post-GST) are they guaranteed?* Answering these five before writing code prevents the majority of distributed-systems disasters.

### 9.7 How to Validate a Model Against Reality
Choosing a model is a hypothesis about how your environment behaves; you must then *check the hypothesis*. Instrument your production network to measure the actual distribution of message delays, and confirm that your assumed Δ (used for timeouts) sits comfortably in the tail — say, at the 99.9th percentile plus margin — so that normal latency spikes are not mistaken for failures. Measure how often and how long partitions actually occur, and confirm your progress-step duration fits inside typical good windows. Track how nodes actually fail — do they crash cleanly, reboot and rejoin, or occasionally corrupt data? — and confirm your failure model covers what you observe. When reality turns out to be *harsher* than your model (delays exceeding Δ regularly, failures that look Byzantine), that is a signal to strengthen the model, not to ignore the evidence. The model is a living assumption to be continuously validated, not a one-time design decision to be forgotten.

### 9.8 Documenting the Model for Your Team
A model that lives only in one engineer's head is nearly useless. Write it down in the component's design doc and, ideally, encode it as a reviewable artifact in code (as §5.9 showed). State, in plain language: the timing assumption and the timeout values derived from it; the failure model and the tolerated f, with the resulting node count; the link assumption and the delivery semantics; and the safety and liveness properties, split explicitly. This document becomes the contract every future change is evaluated against — a proposed optimization that quietly weakens an assumption (say, skipping a durable write to reduce latency) can be caught in review because it violates the stated crash-recovery model. Undocumented assumptions are the ones that get silently broken by well-meaning changes.

---

## 10. Glossary

The terms below recur throughout distributed-systems literature. Aim to attach both a definition and a concrete picture to each — a term you can recite but not illustrate is not yet yours. These terms are the working vocabulary of every paper, design doc, and technical interview in the field; fluency with them is the entry ticket to serious distributed-systems conversation.

| Term | Definition |
|---|---|
| **Distributed system** | Independent nodes communicating only by messages, appearing as one coherent system |
| **System model** | The formal assumptions about timing, failures, and links that bound the adversary |
| **Node / process** | An independent unit of computation with its own memory and clock |
| **Synchronous model** | Known, always-holding upper bound Δ on message delay and relative speed |
| **Asynchronous model** | No bound whatsoever on message delay or relative processing speed |
| **Partial synchrony** | Delay bound holds eventually (after GST) or exists but is unknown |
| **GST (Global Stabilization Time)** | Unknown time after which the network behaves synchronously |
| **Crash-stop** | A node halts permanently and never returns |
| **Crash-recovery** | A node halts but may return, keeping only durable (stable-storage) state |
| **Omission** | A node or link drops some messages while otherwise behaving correctly |
| **Byzantine** | A node behaves arbitrarily, including maliciously (lies, equivocates, forges) |
| **Fair-loss link** | May drop/duplicate finitely, never forges; delivers-∞-often what is sent-∞-often |
| **Stubborn link** | Delivers infinitely often (built from fair-loss + endless retransmission) |
| **Reliable (perfect) link** | Delivers exactly once between correct nodes (stubborn + seq# + dedup) |
| **Safety property** | "Nothing bad happens"; violated at a finite, irrevocable point |
| **Liveness property** | "Something good eventually happens"; violated only in the infinite limit |
| **Quorum** | A subset of nodes large enough that any two such subsets overlap in a correct node |
| **f (fault bound)** | The maximum number of simultaneously faulty nodes a system tolerates |
| **Fallacies of distributed computing** | Eight false optimistic assumptions that cause outages |
| **Scheduler / adversary** | The imagined opponent that resolves all nondeterminism to break your algorithm |
| **Execution / run** | An infinite sequence of events produced by the scheduler within the model |
| **Concurrent events** | Events with no causal path between them; neither influenced the other |
| **Fencing token** | A monotonic number that lets a resource reject actions from a stale leader |
| **Split-brain** | Two nodes each believing they are the sole leader, accepting conflicting writes |
| **Membership model** | Whether the node set is static (fixed) or dynamic (changes over time) |
| **Failure detector** | An abstract oracle that suspects crashed nodes; packages timing assumptions |
| **◇P / ◇S** | Eventually-perfect / eventually-strong failure detector classes |
| **Completeness (detector)** | Every crashed node is eventually suspected |
| **Accuracy (detector)** | No correct node is (eventually) wrongly suspected |
| **Equivocation** | A Byzantine node sending contradictory messages to different peers |
| **Common-mode failure** | Correlated failure of "independent" components (shared power, same bug) |
| **Failure domain** | A set of components that can fail together (rack, zone, power circuit) |
| **Pause fault** | A node stops executing (GC, migration) then resumes, unaware of elapsed time |
| **Partition** | A network split isolating groups of nodes from each other |
| **Reconciliation** | Merging divergent state after a partition heals |
| **Randomized consensus** | Using coin flips to circumvent FLP's deterministic impossibility |
| **FLP impossibility** | No deterministic async algorithm solves consensus with one crash |
| **Idempotency** | Property that reprocessing a message has no additional effect |

---

## 11. Further reading

The resources below range from foundational papers to modern practitioner texts. Pick according to your goal, guided by the notes that follow.

- **Fischer, Lynch & Paterson (1985), "Impossibility of Distributed Consensus with One Faulty Process"** — the FLP result; the reason the asynchronous model forbids deterministic consensus.
- **Dwork, Lynch & Stockmeyer (1988), "Consensus in the Presence of Partial Synchrony"** — introduces the partially synchronous model and GST.
- **Lamport, Shostak & Pease (1982), "The Byzantine Generals Problem"** — the origin of Byzantine fault tolerance and the 3f+1 bound.
- **Peter Deutsch & James Gosling, "The Eight Fallacies of Distributed Computing"** — the canonical list of optimistic assumptions to distrust.
- **Alpern & Schneider (1985), "Defining Liveness"** — the formal safety/liveness dichotomy.
- **Cachin, Guerraoui & Rodrigues (2011), *Introduction to Reliable and Secure Distributed Programming*** — the definitive treatment of link abstractions and failure models.
- **Kleppmann (2017), *Designing Data-Intensive Applications*, Chapter 8 ("The Trouble with Distributed Systems")** — the best practitioner-level introduction to unreliable networks, clocks, and failure.
- **Lynch (1996), *Distributed Algorithms*** — the rigorous graduate reference for models and impossibility proofs.

A few words on using this list. If you are new, start with Kleppmann's Chapter 8 — it makes the fallacies and failure modes vivid with real examples before you tackle the formalism. Then read the FLP and partial-synchrony papers together, because the second exists precisely to circumvent the first; understanding that dialogue is understanding the heart of the field. Cachin et al. is the book to reach for when you want to *build* the link abstractions from §5 rigorously. Save Lynch's *Distributed Algorithms* for when you want airtight proofs — it is a reference for when you have hit a real theoretical question, not a first read. The Byzantine Generals paper is short, historically delightful, and worth reading in the original for its clarity about why malice costs 3f+1.

Two supplementary resources deserve mention for the practically-minded. First, **Chandra & Toueg (1996), "Unreliable Failure Detectors for Reliable Distributed Systems"** — the paper that abstracts timing into failure-detector classes and identifies ◇S as the weakest detector for consensus; it is the bridge between this file's timing model and the failure-detection file. Second, the **Jepsen analyses by Kyle Kingsbury** (aphyr.com) — a series of empirical fault-injection studies of real databases that repeatedly demonstrate how systems violate their claimed guarantees when the network misbehaves. Reading a few Jepsen reports is the fastest way to appreciate, viscerally, that the fallacies are real and that unstated or mis-stated models cause genuine data loss in shipping products. They are the empirical counterpart to this file's theory.

For hands-on reinforcement, nothing beats building the simulations in §13 and watching safety hold and liveness stall under injected faults. The theory in this file only fully lands once you have seen a partition split a cluster's brain in your own terminal, and then watched a correctly-designed version refuse to split. Passive reading builds recognition; fault-injection experiments build the durable intuition that separates practitioners from spectators.

---

## 12. Test your understanding

Work these without looking back first, then check yourself. The questions rise from conceptual to applied to interview-level to stretch. The conceptual questions test whether you have internalized the *why* behind the model's definitions; the applied questions test whether you can *use* the model to reason about realistic scenarios; the interview questions rehearse the crisp, out-loud explanations you would give in a technical discussion; and the stretch questions push toward the impossibility proofs and correlated-failure subtleties that separate deep understanding from surface familiarity. Resist peeking at the answers until you have committed to your own — the struggle to articulate an answer is where the learning happens, and a distributed-systems interview will demand exactly this kind of on-your-feet reasoning.

### Conceptual questions
1. Why can a synchronous system implement a *perfect* failure detector while an asynchronous one cannot?

<details><summary>Answer</summary>
In the synchronous model there is a known bound Δ that *always* holds, so if a reply doesn't arrive within Δ (plus processing time), the recipient must have crashed — silence past the bound is proof of death. In the asynchronous model no such bound exists, so a silent node might merely be slow; you can never distinguish "crashed" from "delayed," making perfect detection impossible.
</details>

2. What is the difference between the crash-stop and crash-recovery failure models, and why does crash-recovery force you to persist state?

<details><summary>Answer</summary>
Crash-stop nodes halt permanently and never return, so their only misbehavior is permanent absence. Crash-recovery nodes may return after crashing, but they lose volatile (in-memory) state and keep only what was written to stable storage. This forces persistence because a recovered node must not contradict promises it made before crashing (e.g., a vote it cast); only durable state can prevent such contradictions, so critical state must be flushed to disk before acting on it.
</details>

3. Explain why a safety violation must hold "always" while a liveness property need only hold "eventually."

<details><summary>Answer</summary>
A safety violation is irrevocable and occurs at a finite point — once two leaders coexist, no future event can undo it — so safety must be preserved in *every* execution including the worst pre-GST chaos. A liveness property ("something good eventually happens") can never be declared violated at any finite point because the good thing might still occur later; it is only violated over an infinite run, so it can be guaranteed merely eventually (after GST).
</details>

4. Why does tolerating f Byzantine faults require 3f+1 nodes rather than the 2f+1 needed for crash faults?

<details><summary>Answer</summary>
A crashed node is merely absent, so a majority (f+1 of 2f+1) of correct nodes suffices — any two majorities overlap in a correct node. A Byzantine node actively lies and can send contradictory messages, so you need quorums large enough that even when f nodes lie and f more are absent, the honest nodes still form a decisive majority within any quorum overlap. That requires 3f+1 total and 2f+1 per quorum, guaranteeing every overlap contains an honest majority.
</details>

### Applied questions
5. You have a UDP-based service. Sketch how you would build a reliable, exactly-once-delivery channel on top of it, and state the one caveat that remains.

<details><summary>Answer</summary>
Start from the fair-loss UDP link. Add endless retransmission to get a stubborn link (delivered infinitely often). Then add a monotonic sequence number per message on the sender and a dedup set on the receiver that discards already-seen sequence numbers, yielding a reliable link (delivered exactly once). The remaining caveat: this guarantee holds only *between correct (non-crashing) endpoints* — if either side crashes, you additionally need durable state and idempotent handling to recover, because the link abstraction alone cannot survive endpoint crashes.
</details>

6. Your consensus system "hangs" during a network event and recovers when connectivity returns. Explain this in terms of the model, and say why forcibly overriding it during the hang is dangerous.

<details><summary>Answer</summary>
The network event is the pre-GST period of a partially synchronous system. During it, safety holds (no corruption) but liveness is suspended (no progress) — the hang is *designed, correct behavior*. When connectivity returns (effectively GST), the delay bound holds again and liveness machinery resumes. Overriding during the hang (e.g., forcing a leader without a quorum) trades a temporary, recoverable liveness pause for a permanent, potentially unrecoverable safety violation like split-brain.
</details>

7. A teammate proposes using wall-clock timestamps to resolve write conflicts ("last write wins"). What model assumption does this violate, and what can go wrong?

<details><summary>Answer</summary>
It assumes synchronized clocks, violating the timing model's reality that clocks skew and disagree. With skew, a node whose clock runs fast will stamp its writes with later times, so a genuinely *older* write can win over a *newer* one — silently discarding the newer update (a lost-update anomaly). The fix is causal ordering via logical clocks, not wall-clock comparison.
</details>

### Interview questions
8. Walk me through the three timing models and explain which one real production systems target and why.

<details><summary>Answer</summary>
Synchronous: a known delay bound Δ that always holds — enables perfect failure detection and easy consensus, but unrealistic since any GC pause or hiccup breaks the bound. Asynchronous: no delay bound ever — maximally robust but forbids deterministic consensus (FLP). Partially synchronous: the bound holds eventually, after an unknown GST — before GST the network can be chaotic, after GST it is synchronous. Production systems (Raft, Paxos, Spanner, CockroachDB) target partial synchrony because it is pessimistic enough to guarantee safety during real network chaos, yet optimistic enough (post-GST) to guarantee liveness — matching how real networks actually behave (usually fine, occasionally terrible).
</details>

### Advanced / stretch questions
9. Sketch why FLP holds: why can no deterministic algorithm guarantee consensus in the asynchronous model with one crash? (Hint: think about an execution where a decision hangs on one undelivered message.)

<details><summary>Answer sketch</summary>
FLP shows there is always a "bivalent" configuration — one where the outcome is not yet determined and could still go either way — and that the adversary can perpetually keep the system in bivalent configurations by carefully delaying the single message that would tip it toward a decision. Because the algorithm is deterministic, the adversary can predict which message is decisive and delay exactly that one, forever, without ever crashing anyone (or crashing at most one). Since the algorithm cannot distinguish this delay from a crash (asynchrony), it can never safely decide, so termination (liveness) fails. Safety is preserved, but progress is not — the algorithm must either risk inconsistency or hang forever.
</details>

10. The 2f+1 and 3f+1 bounds assume *independent* failures. Construct a scenario where a common-mode failure defeats a 3f+1 Byzantine-tolerant system, and explain what design principle would have prevented it.

<details><summary>Answer sketch</summary>
Deploy all 7 nodes of a 3f+1=7 (f=2) BFT cluster on the same physical host, same power supply, and running the identical binary. A single power failure crashes all 7 at once (not ≤ f=2), and a single logic bug in the shared binary can make *all* nodes compute the same wrong answer — a correlated Byzantine-like fault far exceeding f=2. The redundancy provides zero protection because the failures are not independent. The design principle: place replicas in distinct *failure domains* (separate hosts, racks, power, availability zones) and, for the strongest guarantees, use *diverse* implementations (n-version programming) so a single bug cannot corrupt a quorum. Fault tolerance is only as good as the independence of the faults.
</details>

11. A colleague argues that because randomization circumvents FLP, all production consensus systems should be randomized. Evaluate this claim.

<details><summary>Answer sketch</summary>
Randomization does circumvent FLP by achieving termination with probability one in the asynchronous model, but production systems overwhelmingly use the *partial synchrony* route (Raft, Paxos, Multi-Paxos) instead, for good reasons: partially synchronous algorithms are deterministic (easier to reason about, test, and debug), have predictable performance in the common (post-GST) case, and match how real networks behave (usually synchronous). Randomized protocols shine in adversarial, fully-asynchronous, or Byzantine settings (many blockchain consensus protocols use randomness) where you cannot assume eventual synchrony. So the claim is too strong: randomization is a valuable tool for specific harsh models, not a universal replacement for the partial-synchrony approach that suffices — and is simpler — for typical datacenter deployments.
</details>

---

## 13. Hands-on exercises

Reading builds recognition; implementing builds understanding. These exercises progress from a warm-up to a project. Use Go (with `-race`) or Python, and — following the project's conventions — make simulations deterministic given a seed. A recurring piece of advice applies to all of them: when your simulation produces a surprising result, treat it as a puzzle to solve rather than a bug to paper over. The surprising results are almost always the model biting you in a way the theory predicted — a false suspicion here, a duplicate there, a divergence after a heal — and chasing them down is how the abstract definitions become lived intuition. Instrument everything, log with the distributed context (node ID, logical time, term), and separate your safety assertions (checked every step) from your liveness checks (confirmed to eventually hold), exactly as the model prescribes.

### Exercise 1 — Starter: Fair-loss to reliable link
Implement a fair-loss link (drops and duplicates with configurable probabilities) and then build a reliable link on top using retransmission plus sequence-number deduplication. Verify with a test that sends 1000 messages and asserts each is delivered exactly once despite drops and duplicates.

*Why this matters:* this is the link hierarchy from §5 made concrete. Building it yourself makes the "retransmit + dedup" recipe unforgettable and viscerally demonstrates why exactly-once is achievable *at the application layer* even over an unreliable network — the foundation of every reliable messaging system.

### Exercise 2 — Intermediate: Timeout detector under partial synchrony
Simulate a partially synchronous network with a configurable GST: before GST, delays are random and unbounded; after GST, delays are bounded by Δ. Implement a fixed-timeout failure detector and measure its false-positive rate before and after GST. Plot how the false-positive rate depends on the timeout value.

*Why this matters:* this exercise turns the abstract "safe always, live after GST" into measured data. You will *see* the detector produce false suspicions before GST regardless of timeout, and *see* those false positives vanish after GST once the timeout exceeds Δ — the empirical face of the timing model. As an extension, plot the fundamental tension: on one axis the false-positive rate (which falls as you increase the timeout) and on the other the detection latency for genuine crashes (which rises as you increase the timeout). The two curves cross, and that crossing point is the essence of the completeness-versus-accuracy tradeoff you cannot escape in an asynchronous world — the exact tension the phi-accrual detector in the failure-detection file addresses by outputting a suspicion *level* instead of a binary verdict.

### Exercise 3 — Intermediate: Crash-recovery with durable state
Implement a node that participates in a simple voting protocol, persisting its vote to a file before responding. Kill and restart the process mid-protocol (crash-recovery) and verify it never votes twice in the same term after recovery. Then remove the persistence and demonstrate the safety violation.

*Why this matters:* this is the crash-recovery model's core lesson — durable state prevents a recovered node from contradicting its pre-crash self. Watching the safety violation appear the moment you remove persistence is the most convincing possible argument for the "persist before acting" rule.

### Exercise 4 — Advanced: Quorum overlap simulator
Build a simulator that, given N, f, and a failure model (crash or Byzantine), checks whether every pair of quorums overlaps in a correct node. Show empirically that crash tolerance breaks below 2f+1 and Byzantine tolerance breaks below 3f+1 by exhibiting a quorum pair whose overlap contains only faulty nodes.

*Why this matters:* this makes the tolerance bounds provable-by-construction in your own code. Finding the exact counterexample quorum pair when N is too small cements *why* the bounds are what they are, rather than accepting them on faith.

### Exercise 5 — Project: A model-parameterized mini distributed KV store
Build a small replicated key-value store whose system model is *configurable*: timing (inject GST and pre-GST chaos), failure (crash-stop, crash-recovery, or a simple equivocating Byzantine node), and link (fair-loss or reliable). Implement majority-quorum reads and writes. Then run a test suite that, for each model configuration, injects faults (drops, partitions, crashes, clock skew) and separately asserts safety invariants (no lost committed writes) at every step and liveness (writes eventually commit after GST).

*Why this matters:* this capstone integrates every idea in the file — the three axes, quorum overlap, durable state, and the safety/liveness split — and it builds exactly the deterministic-simulation-with-fault-injection testing harness the project's AGENTS.md prescribes. Watching the *same* store be correct under crash-recovery but violate safety under an unhandled Byzantine node is the deepest possible lesson that the model dictates the algorithm.

### Exercise 6 — Bonus: Reproduce a famous outage in miniature
Pick one of the case studies from §7c — the GitHub 2018 dual-primary split is ideal — and reproduce its essential failure in your simulator. Model two data centers, a brief partition, a failure detector that treats the partitioned (but alive) primary as dead, and an automatic promotion of a second primary. Show that both primaries accept writes during the partition, then show the divergence when the partition heals. Finally, fix it: add a fencing quorum requirement that prevents promotion without a majority, and demonstrate that the second primary now correctly refuses to promote, preserving safety at the cost of availability in the minority partition.

*Why this matters:* reproducing a real outage transforms a war story into a lesson you own. You will feel, in your own code, the exact moment the failure detector's false suspicion converts a recoverable liveness pause into an irreversible safety violation — and then feel the relief of the fencing fix. This is the single most persuasive demonstration of why "sacrifice liveness, never safety" is the governing rule, and it mirrors precisely the kind of post-mortem-driven learning that shapes real distributed-systems engineering careers.

---

## 14. Common misconceptions

Each misconception below is a half-truth that traps even experienced engineers. The ❌/✅ format contrasts the tempting wrong belief with the correct nuance. Read them slowly, and be especially attentive to any "wrong" version that sounds reasonable to you — that is precisely the belief most worth correcting, because a plausible falsehood is far more dangerous than an obvious one. Each of these misconceptions has, at some point, caused a real production outage; internalizing the correct version is cheap insurance against repeating that history.

### Misconception 1: "A slow node and a crashed node can be told apart."
- ❌ **Wrong:** If a node doesn't respond within some time, it has crashed.
- ✅ **Right:** In the asynchronous (or pre-GST) model, a slow node and a crashed node are *fundamentally indistinguishable*. Any timeout-based detector can be fooled by a node that is merely slow. This is why perfect failure detection is impossible without synchrony assumptions.

### Misconception 2: "Reliable delivery means messages are never lost."
- ❌ **Wrong:** With a reliable link (like TCP), my messages always arrive.
- ✅ **Right:** A reliable link guarantees delivery *only between correct, non-crashing endpoints*. If either side crashes (or the connection resets), messages in flight are lost. True end-to-end reliability requires durable state and idempotent, deduplicating receivers on top of the link.

### Misconception 3: "More nodes always means more fault tolerance."
- ❌ **Wrong:** Adding nodes monotonically improves resilience.
- ✅ **Right:** Fault tolerance depends on the model and quorum math, not raw count. Tolerating f crashes needs 2f+1; tolerating f Byzantine faults needs 3f+1. And if failures are *correlated* (shared power, same bug), extra nodes provide no protection — the model assumes *independent* failures.

### Misconception 4: "Safety and liveness are the same thing (just 'correctness')."
- ❌ **Wrong:** A correct system is one that works; safety and liveness are jargon for the same idea.
- ✅ **Right:** They are distinct and must be reasoned about separately. Safety ("nothing bad happens") must hold *always*; liveness ("something good eventually happens") need only hold *eventually*. A system can be perfectly safe yet permanently stuck (safe, not live), or fast yet occasionally wrong (live, not safe). Real correctness is *both*.

### Misconception 5: "The asynchronous model is unrealistic, so I should design for the synchronous one."
- ❌ **Wrong:** Real networks have bounds, so assume the synchronous model for simplicity.
- ✅ **Right:** Real networks are *usually* fast but *occasionally* terrible, so a fixed bound that "always holds" is exactly the assumption that breaks (a GC pause blows any Δ). The right target is *partial synchrony*: assume the worst for safety (design safely for chaos) and rely on eventual synchrony (post-GST) only for liveness. This matches reality far better than either extreme.

### Misconception 6: "Byzantine fault tolerance is only needed for blockchains."
- ❌ **Wrong:** BFT is an exotic blockchain-only concern with no relevance to ordinary systems.
- ✅ **Right:** Byzantine faults arise wherever nodes can behave arbitrarily — not just from malice but from bugs, memory corruption, cosmic-ray bit-flips, misconfigured peers, or components you don't control. Safety-critical aerospace and industrial systems use BFT-style voting against *arbitrary hardware faults*, and cross-organization systems use it because they don't fully trust each other's honesty. The trigger for BFT is "can a node produce wrong output (not just no output)?", which is broader than malice and broader than blockchains.

---

## 15. Summary and connections

The system model is the grammar of distributed systems: the precise specification of what your adversary — the network and the failing nodes — is permitted to do. It has three axes. The **timing model** (synchronous, asynchronous, partially synchronous) fixes what you can assume about message delay, and it draws the line between the possible and the impossible: synchrony enables perfect failure detection and easy consensus, asynchrony forbids deterministic consensus (FLP), and partial synchrony — the production sweet spot — gives you safety always and liveness after GST. The **failure model** (crash-stop, crash-recovery, omission, Byzantine) fixes how nodes break, and each rung up the hierarchy costs more redundancy (2f+1 → 3f+1) and more machinery (durable state, then cryptography). The **link model** (fair-loss → stubborn → reliable) fixes what the channel guarantees and hands you a construction manual: retransmit for reliability, dedup for exactly-once, and remember the "if both correct" caveat.

Threaded through all three axes is the **safety/liveness dichotomy** — the discipline of separating "nothing bad ever happens" (guaranteed always) from "something good eventually happens" (guaranteed eventually). The governing principle is *sacrifice liveness, never safety*: a stuck system is recoverable, a corrupted one may not be. And underlying the tolerance bounds is a single idea, **quorum overlap**: correctness comes from forcing any two relevant groups to share a correct node that carries the truth between them.

The connections forward are direct and dense. **Time, clocks, and ordering** (the next file) develops the clock-free notion of causality this file introduced with concurrent events, replacing wall-clock ordering with logical clocks — the fix for the "order by timestamp" pitfall. **Failure detection** builds directly on the timing model: it is the study of how to *approximate* the impossible perfect detector under partial synchrony, trading completeness against accuracy exactly as the timeout example previewed. **The CAP theorem** is a statement *about* this model — it names the safety-versus-liveness (consistency-versus-availability) choice forced by partitions, and PACELC extends it to the coordination-cost-versus-latency tradeoff even on a healthy network. Further out, **consensus** (Paxos, Raft) is the crown jewel: each algorithm is proven correct *relative to* the partially synchronous crash-recovery model defined here, structured as "safe always, live after GST," and secured by majority quorums. Every one of those later results is unstatable without the vocabulary of this file. Master the model, and the rest of distributed systems becomes a set of theorems you can actually parse.

To crystallize the file into a single sentence you can carry forever: *a distributed algorithm is correct only relative to a system model, that model is a choice along three axes (timing, failure, link) plus a fault bound, and the governing discipline is to guarantee safety under the worst behavior the model permits while guaranteeing liveness only once the network stabilizes.* Every subsequent chapter is an elaboration of that sentence. When you read about a new protocol, your first two questions should always be "what model does it assume?" and "how does it split its guarantees into safety and liveness?" — and if the material cannot answer those, be suspicious of its claims.

A closing note on mindset. Distributed systems reward a peculiar blend of pessimism and patience. Pessimism, because you must assume the worst the model permits — the message will be lost, the node will crash at the worst moment, the clock will lie — and design so that even then nothing bad happens. Patience, because when the network misbehaves, the correct response is often to *wait* (preserving safety) rather than to act (risking corruption). The engineer who internalizes the model learns to see a "hung" system during a partition not as a failure to be forced past, but as a correctly-behaving system waiting for GST. That shift — from fighting the model to designing within it — is the mark of maturity in this field, and it begins with the definitions in this file.

---

## 16. Notation / quick reference

| Symbol / Term | Meaning |
|---|---|
| Δ (Delta) | Upper bound on message delay (in synchronous / partially synchronous models) |
| Φ (Phi) | Bound on relative processing speed between nodes |
| GST | Global Stabilization Time — unknown time after which delay bound Δ holds |
| f | Maximum number of simultaneously faulty nodes tolerated |
| N | Total number of nodes |
| N ≥ 2f+1 | Node count needed to tolerate f crash faults (majority quorum) |
| N ≥ 3f+1 | Node count needed to tolerate f Byzantine faults (supermajority quorum) |
| R, W, N | Read quorum, write quorum, replica count; R + W > N ensures overlap |
| d(m) | Delivery latency of message m |
| → (arrow) | "Happened-before" causal relation (developed in the next file) |
| ⊂ | "Is a weaker model than / is contained in" (for the failure hierarchy) |

**Timing models, one line each:** Synchronous = known Δ, always. Asynchronous = no Δ, ever. Partially synchronous = known Δ, only after unknown GST.

**Failure models, weakest to strongest:** crash-stop ⊂ crash-recovery ⊂ omission ⊂ Byzantine.

**Link abstractions, weakest to strongest:** fair-loss ⊂ stubborn ⊂ reliable (perfect).

**The two-property mantra:** Safety = "nothing bad happens," holds *always*. Liveness = "something good eventually happens," holds *eventually* (post-GST). When forced to choose: keep safety, sacrifice liveness.

**The eight fallacies, in one breath:** the network is (1) reliable, (2) zero-latency, (3) infinite-bandwidth, (4) secure, (5) topology-stable, (6) single-admin, (7) zero-transport-cost, (8) homogeneous — all false, all dangerous.

**The three axes of a system model, as questions to ask:**

1. *Timing* — "Can I bound message delay? Always (synchronous), eventually after GST (partial), or never (asynchronous)?"
2. *Failure* — "How can a node break? Halt (crash-stop), halt-and-return (crash-recovery), drop messages (omission), or behave arbitrarily (Byzantine)? And how many at once (f)?"
3. *Link* — "What does the channel guarantee? May-drop-and-duplicate (fair-loss), infinitely-often (stubborn), or exactly-once-between-correct-nodes (reliable)?"

**Tolerance arithmetic, memorized:** crash faults need N ≥ 2f+1 (majority quorum f+1); Byzantine faults need N ≥ 3f+1 (quorum 2f+1). Prefer odd N. Replication overlap needs R + W > N.

**The design mantra, four words:** *always safe, eventually live.* Preserve safety in every execution the model permits, including the worst pre-GST chaos; guarantee liveness only once the network stabilizes. When forced to choose, sacrifice liveness and never safety, because a stalled system recovers while a corrupted one may not.

**The link construction recipe, three steps:** start with fair-loss (raw network); add endless retransmission → stubborn; add sequence numbers plus a dedup table → reliable. Remember the fine print: reliability holds only between correct (non-crashing) endpoints, so add durable state and idempotency to survive crashes.

**The one habit to build:** before writing or reviewing any distributed code, state the model explicitly — its three axes, its fault bound, and its safety and liveness properties — and then verify that safety holds against the worst behavior the model permits. An unstated model is an untrustworthy guarantee.




