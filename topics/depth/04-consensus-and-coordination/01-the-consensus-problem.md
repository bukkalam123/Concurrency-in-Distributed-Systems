# 01 — The Consensus Problem

> **Mental model:** Think of consensus as a committee of stubborn diplomats locked in separate soundproof rooms, connected only by a temperamental pneumatic-tube system that sometimes swallows messages, sometimes delivers them years late, and never tells you which. Each diplomat must, by the end of the meeting, write one final word on a card — and *every* card that gets written must show the *same* word, even though some diplomats fainted partway through and never woke up. Consensus is the astonishing claim that such a committee can still reach unanimous, irreversible agreement — and the FLP impossibility result is the equally astonishing fine print that says: not always, not if the tubes are truly unbounded in delay, not with a fully deterministic rulebook, not if even one diplomat might faint. The whole subject is the art of stacking just enough extra assumptions (a clock here, a coin flip there) to slip past that impossibility in practice.

> **A second analogy:** Picture air-traffic control for a single runway shared by many towers that cannot fully trust each other's clocks or radios. Only one plane may be cleared to land at a time, and a catastrophic collision (two planes on the runway) must *never* happen — that is the *safety* property, and it is non-negotiable. But it is also useless if no plane is ever cleared to land — that is the *liveness* property. Consensus is exactly this tension: safety says "never decide two different things," liveness says "eventually decide *something*," and the deep result of the field is that when the network is fully asynchronous, you can guarantee safety absolutely but you can only guarantee liveness *conditionally* — when the radios happen to behave. Everything else in Phase 4 is machinery for making that condition hold often enough that planes actually land.

### Prerequisites
- Concurrency foundations: happens-before, logical clocks, message ordering
- The failure models of distributed systems (crash-stop, crash-recovery, omission, Byzantine)
- Basic asynchrony: why there is no global clock and messages have unbounded delay
- Consistency models (linearizability, sequential consistency) at an intuitive level
- Comfort reading pseudocode and simple Go/Python for message-passing systems

### Builds toward
- **Paxos** — the first proven-correct solution to the consensus problem
- **Raft** — the same guarantees, repackaged for human understandability
- **Leader election & coordination services** — consensus productized (ZooKeeper, etcd)
- **Distributed locks & fencing** — coordination that *depends* on consensus underneath
- **Atomic commit / two-phase & three-phase commit** — a cousin problem with its own impossibility
- **Replicated state machines** — the master application that turns consensus into a fault-tolerant service

The "builds toward" list is not a loose association — it is a dependency graph. Almost every reliability guarantee a distributed system offers, from "there is exactly one leader" to "this write will never be lost" to "these two clients cannot both hold the lock," reduces, when you dig far enough, to an instance of the consensus problem. That is why this file comes first in Phase 4: if you understand precisely *what* consensus demands and precisely *why* it is impossible to guarantee unconditionally, then Paxos and Raft stop looking like arbitrary bags of rules and start looking like the *forced moves* of a system trying to thread the needle between safety and liveness. Time spent here compounds more than time spent almost anywhere else in the distributed-systems curriculum, because it is the load-bearing wall the rest of the building rests on.

---

## 1. What is it?

### 1.1 Definition and scope

**Consensus** is the problem of getting a set of processes in a distributed system to *agree on a single value*, despite the possibility that some of those processes fail and despite the fact that they communicate over an unreliable, asynchronous network. That one-sentence definition hides a surprising amount of depth, and unpacking it is the work of this entire file. The "single value" can be almost anything meaningful to the system: which node should be the leader, whether a transaction should commit or abort, what the next entry in a replicated log should be, or which of several conflicting configuration changes should take effect. The universality of the problem is precisely what makes it so central — solve consensus once, correctly, and you have a reusable engine for building nearly every fault-tolerant coordination primitive that exists.

To situate the subject: distributed systems face three great adversaries — **failure** (nodes crash), **asynchrony** (there is no shared clock and no bound on message delay), and **concurrency** (events happen simultaneously with no natural global order). Consensus is where all three adversaries meet at once. It is not merely "voting"; a simple majority vote works fine if everyone is awake and the network is instant, but consensus must produce a *single, irrevocable* decision even when votes arrive late, voters disappear mid-ballot, and no one can tell the difference between a crashed voter and a merely slow one. That last point — the fundamental indistinguishability of "crashed" and "slow" in an asynchronous system — is the seed from which the entire theory grows.

It helps to distinguish consensus from three neighbors that beginners often blur together. **Atomic commit** (as in database transactions) requires *all* participants to agree to commit and permits any single participant to force an abort — a stricter unanimity requirement than consensus, which only needs agreement on *some* proposed value. **Leader election** is a special case of consensus where the value being agreed upon is an identity. **Mutual exclusion** wants at most one process in a critical section at a time, which sounds unrelated but reduces to consensus the moment you demand it survive failures. Seeing consensus as the common core beneath all of these is the single most useful reframing in this file.

A recurring theme is the tension between two kinds of correctness properties, and internalizing this dichotomy early pays off everywhere. **Safety** properties say "nothing bad ever happens" — for consensus, *no two correct processes decide different values*. Safety violations are catastrophic and often silent: two nodes each believe they are the sole leader, two clients each believe they hold the lock, a committed transaction is later un-committed. **Liveness** properties say "something good eventually happens" — for consensus, *every correct process eventually decides*. Liveness violations are frustrating but recoverable: the system stalls, throughput drops to zero, an operator gets paged. The deepest single fact in this field, which we will state precisely as the FLP result, is that in a fully asynchronous system you can have one of these guaranteed but not both.

It is also worth being explicit about what consensus is *not*. It is not a way to make failures disappear — failed nodes stay failed. It is not a way to make the network reliable — messages can still be lost and reordered. It is not a way to achieve agreement *instantly* — decisions can take arbitrarily long when conditions are bad. What consensus *is* is a contract: *if* enough of the system survives and *if* the network eventually behaves for long enough, *then* the surviving processes will agree on exactly one value, and that agreement, once reached, can never be contradicted. The art of building real systems is arranging for those "ifs" to hold in practice while never, ever compromising the "then."

One more framing helps before we dive into properties. There is a natural instinct, when first meeting consensus, to imagine it as a kind of *election* or *poll* — everyone votes, the votes are counted, and the winner is announced. That mental image is actively harmful, because it smuggles in three false assumptions: that there is a moment when "all votes are in" (there never is, because you cannot distinguish a missing vote from a slow one), that there is a central authority to count (there is not, or if there is, it too can fail), and that the tally reflects popularity (it need not — consensus is about *agreement*, not *representation*). A better first image is the one in the mental-model blockquotes: diplomats in soundproof rooms who must write the *same* word on a card despite never being certain the others are even still conscious. The whole difficulty — and the whole beauty — of consensus is producing unanimous, irrevocable agreement without any of the comforts (shared clock, reliable messenger, guaranteed-alive participants) that make ordinary agreement easy.

Finally, note the *irrevocability* that runs through everything. Consensus decisions are not tentative; they are commitments the whole cluster stands behind forever. This is what makes consensus so powerful — once "p₃ is the leader for term 7" is decided, every node can build on it without fear of reversal — and simultaneously what makes it so hard. A tentative, revisable "decision" would be easy (just gossip your current best guess); the difficulty comes entirely from the requirement that once a value is *decided*, it can *never* be un-decided or contradicted, even across crashes, restarts, partitions, and leader changes. Every mechanism in Paxos and Raft exists to protect that irrevocability. Keep it front of mind: consensus is agreement you can *build on permanently*.

### 1.2 The three (or four) correctness properties

Consensus is usually specified by three properties that together form its correctness contract. Every correct consensus algorithm must satisfy all three; every impossibility result is a proof that *some* combination cannot be satisfied under some conditions.

Before the formal definitions, a word on *why* consensus is specified as a set of properties rather than an algorithm. Specifying by properties (rather than by mechanism) is what lets us prove things about *all possible* algorithms at once — including ones no one has invented yet. FLP does not attack Paxos or Raft specifically; it attacks *any* deterministic algorithm that would satisfy the three properties, which is why it is an impossibility result rather than a bug report. This property-based style of specification is standard throughout distributed systems and formal methods: you state *what* correct behavior means (the properties) independently of *how* any particular algorithm achieves it, and then you can reason about the space of all implementations. Learning to think this way — separating specification from implementation — is a transferable skill that this file exercises repeatedly.

**Agreement:** No two correct processes decide on different values. This is the heart of the safety guarantee — it is what prevents split-brain, double-commit, and every other "two truths" catastrophe. Note the phrase "correct processes": a process that has crashed is not bound by agreement (it has decided nothing), but any two processes that *do* decide must decide identically.

**Validity (also called non-triviality or integrity):** The value decided upon must have been *proposed* by some process. This rules out degenerate "solutions" that always decide a fixed constant (say, always decide 0) — technically such an algorithm satisfies agreement and termination, but it is useless because the decision bears no relation to the inputs. Validity is what makes the decision *meaningful*. Different formulations strengthen validity in different ways: some require that if all processes propose the same value *v*, then *v* must be decided; others require the decided value be the proposal of some process that had not yet crashed.

**Termination:** Every correct process eventually decides some value. This is the liveness guarantee. Without it, an algorithm that simply never decides anything would trivially satisfy agreement and validity. Termination is precisely the property that FLP proves cannot be *guaranteed* in an asynchronous system with even one crash-fault.

Some treatments add a fourth property, **Integrity** (distinct from the integrity sometimes folded into validity): each correct process decides *at most once*, and the decision is final. This captures the *irrevocability* of consensus — you cannot decide *v*, change your mind, and decide *w*. Irrevocability is what makes consensus so powerful and so hard: the decision is a permanent, cluster-wide commitment.

It is worth dwelling on how these properties interact, because their tension is the whole story. Agreement and validity are trivially satisfiable *alone*: an algorithm that never decides anything vacuously satisfies both (no two processes ever decide differently if no one decides; the decision is vacuously a proposed value). Termination is trivially satisfiable *alone*: an algorithm that instantly decides a hardcoded constant always terminates. The difficulty is satisfying *all three simultaneously* — and FLP proves that in the asynchronous model, no deterministic algorithm can, in the worst case. This is why you must always keep all the properties in view at once: any "solution" that looks simple is almost certainly quietly dropping one of them. A useful discipline when evaluating any proposed consensus scheme is to check each property in turn and ask "which execution breaks this?" — the answer usually reveals the flaw in seconds.

There is also a subtle point about *validity* worth internalizing, because it varies between textbooks and it matters for what your algorithm is allowed to do. The *weak* form ("the decided value was proposed by *someone*") is the most common and is what basic Paxos provides — a leader may impose its own value, and as long as that value was one it genuinely proposed, validity holds. A *stronger* form requires that if *all* correct processes propose the *same* value, that value must be decided; this rules out a leader ignoring unanimous input. An even stronger form (common in atomic-commit settings) requires the decided value be the proposal of a process that had not yet crashed. When you read a paper's correctness claims, always check *which* validity it proves, because "our algorithm satisfies validity" can mean quite different things and can materially affect whether it behaves the way your application needs.

Note how the four properties partition cleanly into the two categories introduced in §1.1: agreement, validity, and integrity are *safety* (they forbid bad outcomes and can always be preserved), while termination alone is *liveness* (it demands a good outcome eventually and is the one FLP proves cannot be unconditionally guaranteed). This clean split — three safety, one liveness — is the reason the field's entire strategy is "hold the three safety properties absolutely, and recover the one liveness property whenever the network cooperates." Keep this three-to-one structure in mind; it is the skeleton on which every algorithm in Phase 4 hangs its flesh.

**Formal statement.** Let *P* = {p₁, …, pₙ} be a set of processes, each with an input value *vᵢ* drawn from some value set *V*. A consensus protocol assigns to each process a (possibly undefined) decision *dᵢ* ∈ *V*. The protocol is correct if, in every admissible execution:

```
Agreement:    ∀ correct pᵢ, pⱼ : dᵢ defined ∧ dⱼ defined  ⇒  dᵢ = dⱼ
Validity:     ∀ correct pᵢ : dᵢ defined  ⇒  ∃ pₖ : dᵢ = vₖ
Termination:  ∀ correct pᵢ : eventually dᵢ is defined
Integrity:    ∀ pᵢ : dᵢ is assigned at most once
```

The `Integrity` clause "assigned at most once" is deceptively important. It is what makes a consensus decision a *commitment* rather than a *current opinion*. Systems that gossip their "current best guess" and update it over time are *not* solving consensus, even if the guesses eventually converge — because a downstream action taken on an early guess could be invalidated by a later one. Consensus's once-and-final decision is precisely what lets other components build on it without fear of retraction. Whenever you evaluate whether a mechanism "does consensus," check integrity: does it produce a *final* decision, or merely a *revisable* one? The difference determines whether you can safely build irreversible actions on top of it.

**Worked example.** Suppose five processes propose the values {red, red, blue, red, blue}. A correct consensus protocol must have *all* deciding processes choose the *same* color (agreement), that color must be either red or blue since those are the only proposals (validity), every non-crashed process must eventually pick one (termination), and no process may first pick red then later switch to blue (integrity). Notice what is *not* required: the protocol need not pick the *majority* color, need not pick "fairly," need not even pick the same value across different runs on the same inputs. It must only pick *one legitimate value consistently within a single run*. This freedom is important — it means consensus does not promise a "good" decision, only a *unanimous* one.

### 1.3 The system model: why asynchrony is the villain

The difficulty of consensus is entirely a function of the *system model* — the set of assumptions about timing, failures, and communication. Change the model and the problem swings from trivial to impossible. Getting crisp about the model is therefore not academic pedantry; it is the difference between a proof that applies to your system and one that does not.

The **timing model** is the most consequential axis. In a **synchronous** system, there is a known upper bound Δ on message delay and a known bound Φ on relative process speeds. Synchrony is a superpower: if I send you a message and do not hear back within Δ + Δ + (processing), I can *safely conclude you have crashed*, because a live process would have answered in time. This ability to reliably detect failures via timeout makes consensus straightforward. In an **asynchronous** system, there are *no* timing bounds whatsoever — a message may take a nanosecond or a century, a process may execute a step instantly or after an arbitrary pause. Crucially, this means *you can never distinguish a crashed process from a slow one*, because no amount of waiting proves a silent process is dead rather than merely delayed. This single indistinguishability is the villain behind FLP.

Between these two extremes lies the **partially synchronous** model (Dwork, Lynch, Stockmeyer, 1988), which is where nearly all real systems actually live. In partial synchrony, the system is asynchronous for an unknown initial period but *eventually* becomes synchronous — there exists a "Global Stabilization Time" (GST) after which timing bounds hold, though you never know when GST arrives or what the bounds are. This model is the theoretical justification for using **timeouts** in practice: timeouts may cause spurious failure suspicions during the asynchronous period (hurting liveness temporarily) but never cause safety violations, and once GST arrives the timeouts become accurate and progress resumes.

The **failure model** is the second axis. In the **crash-stop** model, a faulty process simply halts and never restarts — the simplest and most common assumption. In **crash-recovery**, a process may crash and later restart, possibly losing volatile state but retaining anything written to stable storage (this is why Raft insists on persisting currentTerm, votedFor, and the log before responding). In the **omission** model, processes are correct but the network may drop messages. In the **Byzantine** model — the harshest — faulty processes may behave *arbitrarily*, including maliciously lying, sending conflicting messages to different peers, and colluding. Consensus is possible under crash faults with a simple majority (2f+1 nodes tolerate f failures) but requires 3f+1 nodes and cryptographic machinery under Byzantine faults.

The **communication model** rounds things out: whether the network guarantees eventual delivery of messages between correct processes (fair-loss or reliable links), whether messages can be reordered or duplicated, and whether the process set is fixed and known (a *static* membership) or can change (*dynamic* membership / reconfiguration). Throughout this file, unless stated otherwise, we assume crash-stop failures, reliable-but-asynchronous point-to-point links, and static membership — the model under which FLP is proved and under which basic Paxos operates.

The reason the model matters so much is that *the same algorithm can be correct in one model and catastrophically wrong in another*, and the mismatch is usually invisible until production. An algorithm designed for the synchronous model may rely on "if I don't hear back in Δ, the node crashed" — a perfectly valid deduction *in that model* — which becomes a split-brain generator the moment it runs on a real network that occasionally exceeds Δ. An algorithm assuming crash-stop may lose data under crash-recovery if it fails to persist state before replying. An algorithm assuming reliable links may deadlock under message loss. This is why the first question to ask about *any* distributed protocol — including your own designs — is "what model does it assume, and does my real environment actually satisfy that model?" A shocking fraction of production incidents trace to a protocol correct under its assumed model being deployed into an environment that violates those assumptions.

A concrete way to see the model's power: consensus is *trivial* in the fully synchronous model and *impossible to guarantee* in the fully asynchronous model, with *nothing changed but the timing assumption*. In the synchronous model, you can run in lock-step rounds; each round, every live process broadcasts, and by the end of the round (bounded by Δ) you *know* exactly who is alive because the dead ones failed to respond in time. A simple "flood and take the minimum after f+1 rounds" algorithm solves it. Remove the timing bound and that same algorithm can never be sure a round is "complete," because a missing message might still arrive — and consensus collapses into the FLP impossibility. The lesson is stark: *the timing model is not a detail; it is the single most consequential design assumption in a distributed system.* Everything else in this file follows from taking asynchrony seriously.

### 1.4 Why a majority quorum is the key device

Almost every consensus algorithm is built on **quorums**, and one property of majority quorums does nearly all the safety work: **any two majorities of a set must intersect in at least one member.** If you have five acceptors and a value is accepted by three of them (a majority), then *any other* set of three acceptors must share at least one member with the first set — because 3 + 3 = 6 > 5, pigeonhole forces an overlap. That shared member remembers the earlier decision and can prevent a conflicting one. Quorum intersection is the mathematical bedrock beneath Paxos, Raft, and every majority-based replication scheme; it converts the fuzzy goal "don't forget decisions" into the crisp, checkable invariant "always talk to a majority."

The choice of *odd* cluster sizes (3, 5, 7) follows directly. With N nodes, a majority is ⌊N/2⌋ + 1, and the system tolerates ⌊(N−1)/2⌋ failures. A 3-node cluster tolerates 1 failure; a 5-node cluster tolerates 2. Crucially, going from an odd size to the next even size (say 3 → 4) *does not increase fault tolerance* — a 4-node cluster still only tolerates 1 failure, because a majority of 4 is 3, and losing 2 leaves only 2, which is not a majority. So the even node buys you no extra resilience while adding cost and, worse, making ties more likely during elections. This is why practitioners reflexively choose odd cluster sizes, and it is a direct, practical consequence of the quorum-intersection principle.

Generalized quorum systems relax "majority" to any collection of sets where every two sets intersect — the *quorum intersection property*. Flexible Paxos (2016) sharpened this insight: the *only* intersection that safety requires is between the Phase-1 (prepare) quorums and the Phase-2 (accept) quorums, not between two accept quorums. This means you can, for example, use a large prepare quorum and a small accept quorum, trading election cost for steady-state throughput — a refinement we revisit under Paxos. For now, hold the core idea: quorums make safety *local and checkable* by guaranteeing overlap.

Why is "local and checkable" such a big deal? Because it means an individual acceptor can enforce safety *by itself*, using only information it holds locally, without any global coordination. When an acceptor is asked to accept a value, it does not need to poll the whole cluster to ask "has a conflicting value already been decided somewhere?" — a question that would itself require consensus to answer reliably. Instead, the protocol arranges (via the prepare phase) that any proposer *must have already contacted a quorum*, and quorum overlap guarantees that if a conflicting value were decided, the proposer would have *seen* it and adopted it. The acceptor's local check ("is this ballot ≥ the highest I promised?") is sufficient. This decomposition of a global safety property into local, checkable invariants is one of the deepest design patterns in all of distributed systems, and quorum intersection is the mechanism that makes it possible. Whenever you see a distributed algorithm enforce a global guarantee through purely local checks, look for the quorum overlap doing the heavy lifting underneath.

There is also a availability consequence of quorums that catches people out. Because progress requires a quorum, the *unavailability* of a quorum halts progress — and a quorum becomes unavailable not only when nodes crash but when they are *partitioned away* or merely *slow*. This means write availability is bounded by your ability to *reach* a majority, not merely by a majority being alive. A cluster spread across three datacenters, where one datacenter holds a majority, will lose write availability entirely if that datacenter is isolated — even though a majority of nodes is still running. Quorum placement (how you distribute voters across failure domains) is therefore a first-class design concern: put your quorum where you can most reliably reach it, and understand that adding voters in a far-off region can *lower* availability by making the quorum harder to assemble. This is the practical, sharp edge of the otherwise elegant quorum idea.

### 1.5 The equivalence hierarchy: consensus, atomic broadcast, and replicated state machines

One of the most beautiful results in the field is that several problems that *look* different are, formally, the *same* problem — each can be transformed into the others. Understanding this equivalence tells you that once you have solved consensus, you have implicitly solved a whole family of coordination problems, and vice versa.

**Consensus ⇔ Atomic Broadcast (Total-Order Broadcast).** Atomic broadcast is the problem of delivering a stream of messages to all correct processes in the *same total order*. It has its own properties — validity, integrity, agreement (all correct processes deliver the same set), and total order (all deliver in the same sequence). Chandra and Toueg (1996) proved that atomic broadcast and consensus are *equivalent*: you can build one from the other. To get atomic broadcast from consensus, run one consensus instance per "slot" in the delivery sequence, deciding which message occupies slot 1, slot 2, and so on. To get consensus from atomic broadcast, have every process broadcast its proposal and decide on the *first* message delivered. This equivalence is why "consensus on a log" and "total-order message delivery" are two descriptions of the same machine.

**Atomic Broadcast ⇒ Replicated State Machine (RSM).** The **replicated state machine** approach (Lamport 1978, Schneider 1990) is the master application of consensus. The idea: model your service as a deterministic state machine — it has some state, and it processes a sequence of commands, each command deterministically transforming the state and producing an output. If you run identical copies of this state machine on multiple nodes and feed *every copy the exact same sequence of commands in the exact same order*, then every copy passes through the exact same sequence of states and produces the exact same outputs. The replicas stay perfectly in sync not by copying state, but by copying the *input log* and replaying it deterministically. Getting all replicas to agree on that single ordered input log is *exactly* atomic broadcast, which is *exactly* consensus.

```
Replicated State Machine (the master application of consensus)

  clients ──cmds──▶  ┌─────────── CONSENSUS ───────────┐
                     │  agree on log[0], log[1], log[2] │
                     └──────────────┬──────────────────┘
                                    │  (same order to all)
             ┌──────────────────────┼──────────────────────┐
             ▼                      ▼                      ▼
        Replica A              Replica B              Replica C
        apply log in order     apply log in order     apply log in order
        state: S0→S1→S2        state: S0→S1→S2        state: S0→S1→S2
             │                      │                      │
             └────── identical state on every replica ─────┘

  Determinism requirement: no clocks, no randomness, no non-deterministic
  iteration order in command handlers — or replicas diverge silently.
```

The determinism requirement is a subtle, real-world trap worth flagging now. If a command handler reads the wall clock, generates a random number, iterates a hash map in non-deterministic order, or calls out to an external service, then two replicas fed the identical command can produce *different* states — silently breaking the whole scheme. Production RSMs go to great lengths to make command execution deterministic: they thread timestamps and random seeds *through the log* so all replicas see the same values, and they forbid non-deterministic operations in handlers. This is why "just replicate the log" is easy to say and subtle to do correctly.

### 1.6 Uniform versus non-uniform consensus

A refinement that matters for correctness proofs and for crash-recovery systems is the distinction between **uniform** and **non-uniform** consensus. Ordinary (non-uniform) agreement constrains only *correct* processes: no two *correct* processes decide differently, but a process that is about to crash is permitted to decide a "wrong" value on its way out, as long as no correct process ever sees that value. **Uniform agreement** is stronger: *no two processes* — correct or faulty — decide differently, even a process that decides and then immediately crashes.

Why does this matter? Consider a crash-recovery system where a process decides a value, writes it to disk, replies to a client, and *then* crashes. Under non-uniform agreement, that process was "faulty," so its decision need not match the eventual cluster decision — but the client already saw the reply! If the process recovers and finds a different cluster-wide decision, it has effectively lied to the client. Uniform consensus forbids this: any decision, even by a soon-to-crash process, must be consistent with all others. Real systems that acknowledge to clients before/around deciding generally need uniform-style guarantees, which is one reason algorithms insist on *durable* recording of a decision on a *quorum* before it is treated as final — a decision known to a quorum survives any minority of crashes.

### 1.7 A first taste of the difficulty

The Two Generals Problem is the gateway drug to distributed-systems impossibility results, and it is worth sitting with before the heavier FLP machinery. Its lesson — that you cannot achieve *certain* mutual knowledge over an unreliable channel with a finite protocol — recurs in disguised form throughout the field, from TCP's inability to guarantee the other side received your FIN to the impossibility of true exactly-once delivery. Once you have felt the infinite-regress of acknowledgments in the Two Generals, the flavor of FLP ("you can never be *certain* the silent process is dead") lands as a variation on a theme you already understand rather than a bolt from the blue.

Before the formal FLP treatment in §3, it is worth building intuition for *why* asynchronous consensus is hard using a tiny thought experiment. Two generals, Alice and Bob, must agree to attack at dawn; they can only communicate by messenger across enemy territory where messengers may be captured (messages lost). Alice sends "attack at dawn." But she cannot attack unless she knows Bob received it — so Bob must acknowledge. But Bob cannot attack unless he knows Alice received *his* acknowledgment — so Alice must acknowledge the acknowledgment. This regress never terminates: no finite protocol of messages can make both certain, because the *last* message sent might always be the one that was lost, and neither party can act without confirmation that it arrived. This is the **Two Generals Problem**, and it proves that *reliable agreement is impossible over a lossy channel* even with just two participants and no crashes.

Consensus lives in a slightly gentler world than the Two Generals — we typically assume messages between correct processes are *eventually* delivered (not lost forever), and we have more than two processes so majorities exist. But the flavor of the difficulty carries over: in an asynchronous world you can never be sure whether silence means "crashed" or "slow," and that uncertainty is enough to prevent any deterministic algorithm from guaranteeing it will *always* terminate. FLP is the rigorous, general form of this intuition, and the rest of this file is about understanding it precisely and then escaping it in practice.

### 1.8 Single-decree versus multi-decree consensus

A distinction that clarifies the transition from theory to practice is *single-decree* versus *multi-decree* consensus. **Single-decree** consensus is the pure problem as stated: agree on *one* value, once. This is what FLP is about and what basic Paxos solves. But real systems rarely need to decide a single value — they need to decide an *endless stream* of values: the first log entry, the second, the third, forever. This is **multi-decree** consensus, and it is what Multi-Paxos and Raft actually implement.

The naive way to do multi-decree consensus is to run an independent single-decree instance for each slot: instance 0 decides log[0], instance 1 decides log[1], and so on. This works and is correct, but it is wasteful, because each instance pays the full cost of establishing a leader/proposer (the prepare phase in Paxos, an election in Raft). The key optimization — and the reason Multi-Paxos and Raft are efficient — is to *amortize leadership across many decrees*: elect a stable leader *once*, and then let it drive a long run of decrees with a single round-trip each, only re-running the expensive leader-establishment step when the leader changes. This is why "stable leadership" is such a recurring theme: it converts a sequence of expensive single-decree consensus instances into a cheap streaming protocol. Understanding that multi-decree consensus is "single-decree, optimized by keeping a leader" demystifies most of what Paxos and Raft add beyond the core.

### 1.11 Determinism, the hidden requirement

A requirement that is easy to state and easy to violate deserves its own subsection: for consensus to yield a useful *replicated state machine* (its master application, §1.5), the state machine's command handlers must be **deterministic** — a pure function of (current state, command), with no dependence on anything outside the log. This is not a property of the consensus algorithm itself but of *how you use it*, and it is where many otherwise-correct systems quietly corrupt themselves.

The failure mode is subtle because it produces *divergence without any error*. Suppose two replicas apply the identical, agreed-upon command `AppendTimestampedEvent(x)`, and the handler internally calls `time.Now()`. Replica A applies it at 12:00:00.100 and stores that timestamp; replica B, a few milliseconds behind in applying the log, applies it at 12:00:00.130 and stores a *different* timestamp. The consensus layer did its job perfectly — both replicas received the identical command in the identical order — yet the replicas now hold *different state*, and no one is alerted. The same trap awaits any handler that uses randomness, iterates a map in Go's deliberately-randomized order, depends on floating-point rounding that differs across CPUs, or calls an external service whose response varies. The cure is to make handlers deterministic by *threading all nondeterministic inputs through the log*: the leader captures the timestamp/seed/external-response *once*, writes it into the log entry, and every replica reads the *logged* value rather than generating its own. Determinism is the bridge from "everyone has the same log" to "everyone has the same state," and forgetting it silently breaks the whole scheme.

### 1.9 The role of stable storage

An easily-overlooked but load-bearing element of practical consensus is **stable storage** — durable state that survives a crash and restart. In the pure crash-stop model, a crashed node never returns, so there is nothing to persist. But real nodes *restart*, which is the crash-recovery model, and there a node's *promises* and *acceptances* must be remembered across restarts or safety breaks. If an acceptor promises not to accept ballots below 5, then crashes, restarts with amnesia, and accepts a ballot-3 value, it has violated its promise and can cause disagreement. Therefore practical consensus algorithms insist: **persist your critical state to stable storage *before* you send the reply that depends on it.**

In Paxos, the critical persistent state is the highest ballot promised and the highest-ballot value accepted. In Raft, it is currentTerm, votedFor, and the log entries. The ordering discipline — *write to disk, then reply* — is non-negotiable, because a reply that outlives the durable record of the decision it depends on is a lie waiting to cause corruption. This is a place where the elegant theory meets grubby reality: the correctness proofs assume perfect memory, and stable storage is how you *manufacture* perfect memory out of forgetful, restartable machines. Skimping here (replying before the disk write completes, or keeping critical state only in RAM) is one of the most common and most catastrophic implementation bugs, precisely because it only manifests under the rare timing of "crash between reply and durability."

---

## 2. Why does it matter?

### 2.1 Consensus is the substrate of reliability

Having defined the problem and its impossibility, we now turn to *why anyone should care* — because the difficulty of consensus is precisely proportional to its importance. A problem this hard would be an academic curiosity if it were rare; consensus commands attention because it is simultaneously *ubiquitous* and *hard*, and that combination is what makes it the defining challenge of the field.

The reason consensus deserves an entire phase — and the reason it has attracted decades of the field's best minds — is that it is the *irreducible core* of fault tolerance. Any time a distributed system must make a decision that (a) must be the same across nodes and (b) must survive failures, it is solving consensus, whether the engineers realize it or not. Reframing your architecture in terms of "where are the hidden consensus problems?" is one of the most clarifying exercises in distributed systems design, because it reveals exactly where the hard parts are and lets you route them through a proven algorithm rather than reinventing (and mis-inventing) one.

Consider the sheer breadth of tasks that are consensus in disguise. **Leader election** is agreeing on the identity of the leader. **Configuration management** is agreeing on the current cluster membership and settings. **Distributed locking** is agreeing on who holds the lock. **Atomic commit** is agreeing on commit-or-abort. **Sequence-number allocation** is agreeing on who gets which number. **Sharding and partition assignment** is agreeing on which node owns which data range. **Failover** is agreeing that the primary is dead and the standby is now primary. Each of these, done naively, has a subtle failure mode where two nodes disagree — and each is made safe by routing the decision through consensus.

The "consensus in disguise" framing is not merely a taxonomy exercise; it is a *design heuristic* with immediate practical payoff. When you sketch a new distributed component and reach a point where you write "and then the nodes coordinate to decide X," stop and ask: *is X something that must be agreed identically across nodes and survive failures?* If yes, you have found a consensus problem, and the correct move is to route it through an existing consensus service rather than inventing coordination out of timeouts and shared state. The engineers who repeatedly ship robust systems have trained themselves to *smell* the hidden consensus in a design — the moment where two nodes might disagree and cause corruption — and to route it through the proven path before it becomes a production incident. Developing that nose is one of the concrete skills this file aims to build.

### 2.2 It converts unreliable parts into a reliable whole

The deepest payoff of consensus is *composition*: it lets you build a system more reliable than any of its components. Individual machines crash with some probability *p* per unit time; disks fail; power supplies die; someone trips over a network cable. If your service runs on one machine, its availability is capped by that machine's reliability. But a consensus-backed replicated state machine on 2f+1 nodes keeps working as long as any f+1 survive — the probability that a *majority* fails simultaneously is astronomically smaller than the probability that *one* node fails. Consensus is the mathematical lever that turns "several unreliable machines" into "one reliable service," and that lever is what makes always-on internet infrastructure possible at all.

This is why the crown-jewel systems of the industry are built on consensus. Google's **Chubby** lock service and **Spanner** database use Paxos. **etcd** (the brain of Kubernetes) and **Consul** use Raft. Apache **ZooKeeper** (behind Kafka, HBase, and countless others) uses Zab, a Paxos-family protocol. **CockroachDB**, **TiDB**, and **YugabyteDB** shard data across many Raft groups. When you use any of these, you are standing on a consensus algorithm, and its correctness is what lets you trust that your configuration change took effect exactly once, your leader is unique, and your committed data is durable.

The compounding-reliability argument deserves a concrete number, because the intuition is genuinely surprising. Suppose each machine has a 99% chance of being up in any given hour (a 1% hourly failure probability — quite unreliable). A single-machine service inherits that 99% availability. Now put a 3-node consensus cluster in place, which stays up as long as *any 2 of 3* are up. The probability that 2 or more fail simultaneously is roughly 3 × (0.01)² ≈ 0.0003, so the cluster is available about 99.97% of the time — a tenfold reduction in downtime from combining *worse-than-typical* machines. Scale to 5 nodes tolerating 2 failures and the improvement is dramatic. This is the quiet magic of consensus: it does not make any single machine better; it *arranges unreliable machines so their failures must coincide to matter*, and coincidental failure of a majority is vanishingly unlikely (assuming independent failures — which is exactly why you spread nodes across failure domains, so a single power or network event cannot down a majority at once).

There is a corresponding cost that honesty demands we state alongside the benefit: consensus is *not free*, and its price is *latency* and *throughput*. Every decision requires at least one round-trip to a quorum, so a geographically-distributed consensus group pays the speed of light on every write — tens or hundreds of milliseconds if voters span continents. This is why high-performance systems are careful to route *only what must be strongly consistent* through consensus (leadership, configuration, small metadata, sequence allocation) and keep bulk, high-volume data on cheaper paths, fenced by consensus-managed epochs. Understanding this cost is what separates architects who sprinkle consensus everywhere (and then wonder why the system is slow) from those who use it surgically, as the expensive-but-essential coordination primitive it is.

### 2.3 The impossibility result matters *because* it shapes design

It might seem paradoxical that an *impossibility* result is one of the most useful things to know, but FLP's value is exactly that it tells you where *not* to waste effort. Once you internalize that no asynchronous algorithm can guarantee both safety and liveness, you stop searching for the mythical protocol that "always terminates no matter what" and instead ask the productive question: *which guarantee do I sacrifice, and under what conditions?* The universal, non-negotiable answer in practice is: **never sacrifice safety; sacrifice liveness only during bad network conditions.** Every production consensus system is safe *always* and live *when the network cooperates*. Knowing FLP is what lets you recognize that this is not a bug or a limitation to be engineered away — it is the fundamental shape of the possible.

FLP also inoculates you against a class of dangerous vendor claims and design proposals. If someone tells you their system "guarantees consensus with no timeouts and no possibility of stalling," they are either using a synchronous model (and you should ask what happens when their timing assumption is violated), using randomization (ask about expected vs. worst-case termination), or simply wrong. The ability to hear such a claim and immediately know which assumption is doing the work — or that the claim is impossible — is a direct, practical dividend of understanding the theory.

More broadly, impossibility results are among the most *empowering* things you can learn, precisely because they redirect finite effort away from dead ends. In the same way that knowing "you cannot build a perpetual motion machine" saves engineers from wasting their careers on one, knowing FLP (and its cousins — the CAP theorem, the impossibility of guaranteeing exactly-once delivery over an unreliable network) tells you where the *irreducible* tradeoffs lie. You stop asking "how do I get a system that is always consistent, always available, and partition-tolerant?" (impossible, per CAP) and start asking the productive question "*which* of consistency and availability do I give up *during a partition*, and is that the right choice for this data?" Impossibility results convert unbounded, hopeless searches into bounded, tractable design decisions. That reframing is, arguably, the single most valuable intellectual tool the theory of distributed systems offers.

It is also worth appreciating that FLP is *robust* — it is not an artifact of one narrow model but keeps reappearing in stronger and weaker forms across the field. The Two Generals Problem is FLP's spirit for lossy channels. The CAP theorem is a close relative for the consistency/availability tradeoff under partition. The impossibility of a perfect failure detector in an asynchronous system is essentially FLP restated. This robustness is a sign that FLP has touched something *fundamental* about coordinating independent agents who cannot share a clock or trust that silence means death. Learning to recognize the FLP-shaped obstacle in a new problem — "ah, this needs to distinguish crashed from slow, so there's a hidden impossibility here" — is a skill that pays dividends far beyond consensus itself.

### 2.4 It defines the vocabulary of correctness

Finally, the consensus problem gives the field its precise vocabulary for reasoning about correctness: *safety vs. liveness*, *agreement/validity/termination*, *quorum*, *split-brain*, *fencing*, *linearizability*. These are not jargon for its own sake — they are the load-bearing concepts that let engineers communicate unambiguously about extremely subtle behaviors. When a postmortem says "we had a split-brain because the fencing token wasn't checked," everyone who knows the consensus vocabulary understands *exactly* what went wrong and why. Learning consensus is, in large part, learning to think and speak in terms of safety and liveness properties — a skill that transfers to reasoning about any concurrent or distributed correctness question, far beyond consensus itself.

### 2.5 It is the enabler of *elasticity* and *self-healing*

A less-obvious but increasingly important reason consensus matters is that it is what makes modern *elastic, self-healing* infrastructure possible. Kubernetes can reschedule a crashed pod onto a healthy node, add and remove nodes from a cluster, and roll out configuration changes safely — and every one of those actions requires the cluster to *agree* on the new state of the world. etcd (a Raft-based consensus store) is the single source of truth that makes this agreement reliable: when a node dies, the controllers agree (via etcd) on where to reschedule its workloads; when you scale up, they agree on the new membership; when you change a deployment, they agree on the new desired state. Without a consensus-backed source of truth, these operations would be prone to the exact split-brain and lost-update failures described in §3 — two controllers each scheduling the same pod, or a config change that half the cluster missed. Consensus is the quiet foundation beneath the "it just heals itself" magic of cloud-native systems.

### 2.6 It clarifies where *not* to spend coordination

Paradoxically, one of the most valuable things understanding consensus gives you is the confidence to *avoid* it where it is not needed. Because consensus is expensive (latency, throughput, operational complexity), a mature architecture uses it *surgically*: only the small, must-be-consistent core (leadership, membership, configuration, sequence allocation) goes through consensus, while everything else uses cheaper mechanisms (eventual consistency, gossip, CRDTs, local caches) fenced by consensus-managed epochs. Engineers who *don't* understand consensus tend to either avoid it entirely (and suffer split-brain) or over-apply it (and suffer poor performance). Those who understand it deeply can draw the line precisely — routing exactly the decisions that need strong agreement through the expensive path and keeping the bulk of the work on fast paths. This judgment — *what must be consistent versus what may be eventual* — is one of the highest-leverage design skills in distributed systems, and it flows directly from understanding what consensus provides and what it costs.

---

## 3. What happens without it?

### 3.1 The FLP impossibility result

This section is structured differently from a typical "what happens without it" section, because consensus is not an optional feature you can simply omit — it is a *problem* that exists whether or not you address it. So "what happens without it" here means two things: what happens when you *ignore the theory* (you collide with FLP and split-brain), and what the *impossibility results* tell you about the limits of any solution. Both are essential: the theory tells you what is achievable, and the failure modes tell you what goes wrong when you pretend the theory does not apply. Understanding both is what separates engineers who design robust systems from those who ship split-brains.

The single most important thing that "happens without" a proper understanding of consensus is that you collide with the **FLP impossibility result** — named for Fischer, Lynch, and Paterson, whose 1985 paper *"Impossibility of Distributed Consensus with One Faulty Process"* won the Dijkstra Prize for its lasting influence. Its statement is deceptively short:

> **In an asynchronous distributed system, there is no deterministic protocol that solves consensus (satisfying agreement, validity, and termination) in the presence of even a single crash failure.**

Read that carefully, because every word is load-bearing. *Asynchronous* — no bounds on message delay or process speed. *Deterministic* — no randomness; each process's next step is a function of its state and received messages. *Single crash failure* — not Byzantine, not many failures, just *one* process that might halt. Even under these minimal assumptions, no algorithm can *guarantee* all three consensus properties. The result does not say consensus *never* works asynchronously — algorithms terminate all the time in practice. It says no algorithm can guarantee termination in *every* execution; there is always at least one (possibly pathological, infinitely delayed) execution in which the algorithm runs forever without deciding.

### 3.2 What FLP does and does not claim

It is critical to state precisely what FLP does *not* say, because the result is widely misquoted. FLP does **not** say:

- "Consensus is impossible." (False — Paxos and Raft solve it constantly.)
- "Consensus usually fails." (False — non-termination requires an adversarial, infinitely-precise scheduling of messages that essentially never occurs naturally.)
- "You cannot build reliable distributed systems." (False — the whole industry does.)

What FLP *does* say is a statement about *worst-case guarantees under the purely asynchronous model with deterministic algorithms*. It is an existence proof: it constructs, for any proposed algorithm, at least one infinite execution that never decides. The catch is that this execution requires an adversary with god-like control over message timing, able to delay exactly the right message at exactly the right moment forever. Real networks are not adversarial in this precise way, and even a tiny amount of real synchrony (a working timeout) breaks the construction. FLP is best understood as marking the *boundary* of what deterministic asynchronous algorithms can promise — not as a practical prophecy of doom.

An analogy clarifies the "existence proof" nature of the result. FLP is like proving "there exists a shuffle of this deck that puts all the aces on the bottom" — it demonstrates a *possible* bad arrangement, not that shuffles *usually* produce it. The bad arrangement (the non-terminating execution) exists in the space of all possible message schedules, but a *random* schedule almost never realizes it, just as a random shuffle almost never stacks the aces. What makes FLP profound rather than a curiosity is the word "guarantee": if you *promise* clients "consensus always terminates," you are promising something false, because the bad schedule exists and an adversary (or a spectacularly unlucky network) could realize it. So FLP does not stop you from *building* terminating systems; it stops you from *guaranteeing* termination unconditionally — and it tells you the guarantee you *can* make is conditional on synchrony or probabilistic via randomization. This is why every honest consensus system's documentation carefully qualifies its liveness ("makes progress when a majority is reachable and the network is stable") rather than promising unconditional termination.

There is a common and dangerous over-correction to be aware of, too. Having learned that FLP is "usually not a problem in practice," some engineers conclude the theory is irrelevant and revert to ignoring timing entirely. This is a mistake in the opposite direction. FLP being rarely *realized* does not mean timing can be ignored — it means timing must be *managed*: timeouts must be tuned to real network delays, backpressure must keep the system in its synchronous regime under load, and the design must *stall safely* (not corrupt) when synchrony does lapse. The correct takeaway is neither "FLP dooms us" nor "FLP is irrelevant" but "FLP tells us liveness is conditional, so we engineer to keep the condition satisfied and to fail safely when it isn't." That balanced reading is the hallmark of an engineer who has genuinely absorbed the result rather than merely memorized its statement.

A last point on §3.2 that prevents a subtle misreading: FLP is about *this crash-stop model*, and stronger negative results exist for harsher models while the *positive* escape results exist for gentler ones. In the *synchronous* model, consensus is not only possible but achievable deterministically with no tricks, because timeouts are reliable — so FLP does *not* apply there. In the *Byzantine asynchronous* model, the situation is even worse than FLP (you need 3f+1 nodes and cryptography even to have a hope). FLP occupies the important middle: the crash-tolerant, asynchronous model that most closely resembles a real datacenter with honest-but-crashable machines and an unreliable network. Its enduring relevance comes from that realism — it is the impossibility result for the model we actually deploy into, which is why it, rather than the many other impossibility results in the literature, is the one every practitioner must know.

### 3.3 The bivalence argument — how the proof works

The FLP proof is a masterpiece of reasoning, and understanding its structure — even without every formal detail — sharpens your intuition immensely. It hinges on a concept called **valence**, which classifies the *configurations* (global states) of a running consensus protocol.

A **configuration** captures the entire state of the system at a moment: every process's local state plus the set of messages in transit (the "message buffer"). Because the protocol must eventually decide a value, we can ask, of any configuration: what decisions are still *reachable* from here? A configuration is:

- **0-valent** if every execution from it eventually decides 0 (the outcome is already locked to 0);
- **1-valent** if every execution from it eventually decides 1 (locked to 1);
- **bivalent** if *both* 0 and 1 are still reachable (the outcome is genuinely undecided).

The proof proceeds in three moves. **Move 1: an initial bivalent configuration exists.** By a clever argument over the space of possible initial input assignments (using validity — if all inputs are 0 the result must be 0, if all are 1 it must be 1), one can always find two initial configurations differing in exactly one process's input that lead to different decisions; by continuity there must be a bivalent one "between" them. So the protocol *starts* genuinely undecided.

**Move 2: from any bivalent configuration, there is a step that keeps it bivalent.** This is the technical heart. The adversary (the message scheduler) can always find a pending message to deliver such that the resulting configuration is *still bivalent* — the decision is *still* not forced. The proof shows that if every step from a bivalent configuration led to a univalent one, you could derive a contradiction using the *commutativity* of steps on different processes (delivering a message to process A and a message to process B can be done in either order, and if the two orders led to different valences you could construct a "critical" configuration whose valence a single crash could flip — contradicting agreement). This is where the "even one crash" assumption bites: the adversary uses the *possibility* that the one deciding step comes from a process that might have crashed to keep the system perpetually undecided.

**Move 3: the adversary stitches these steps into an infinite non-deciding run.** Since from every bivalent configuration there is a next step preserving bivalence, the adversary can repeat forever, delaying the "deciding" message indefinitely while still delivering *every* message *eventually* (satisfying the fairness of the async model — no message is lost, just arbitrarily delayed). The result is an admissible infinite execution in which the protocol never decides. Termination is violated. QED.

```
The FLP bivalence argument, sketched:

  START:  bivalent config (both 0 and 1 still reachable)   [Move 1]
             │
             ▼
   ┌──▶ bivalent config
   │         │  adversary picks a message to deliver
   │         │  such that the result is STILL bivalent      [Move 2]
   │         ▼
   └──── bivalent config  ── ... ──▶ (repeat forever)       [Move 3]

  Every message is eventually delivered (fair), yet the
  "deciding" step is delayed indefinitely ⇒ never decides.
  The lever: a single possibly-crashed process makes the
  decisive step unsafe to force ⇒ bivalence can be preserved.
```

The moral of the bivalence argument is subtle and worth stating plainly: the impossibility comes not from *malice* or *loss* but from *timing uncertainty combined with the indistinguishability of crash and slowness*. Because the scheduler can always delay the one message that would resolve the vote — and because you cannot tell whether the silent process crashed or is just slow — the system can be held in perpetual limbo. Everything we do to "escape FLP" is, at bottom, a way to *break this indistinguishability*: timeouts assume slowness has a bound, failure detectors provide (imperfect) crash information, and randomization removes the adversary's ability to predict and target the decisive step.

A helpful way to internalize Move 2 (the bivalence-preservation step) is through the notion of a *critical* or *decision* step. Suppose, contrary to the theorem, that from some bivalent configuration *every* pending message delivery led to a univalent configuration. Then there must exist a single message *m* whose delivery is "critical" — delivering it steers toward deciding 0, while delivering some *other* message first (and *m* later) steers toward deciding 1. Now the argument uses the *commutativity* of steps at different processes: if *m* is destined for process *p*, and there is another message *m′* for a *different* process *q*, then delivering *m then m′* and *m′ then m* must reach the same configuration (they touch different processes' states). But if one order is 0-valent and the other 1-valent, we have a contradiction — the *same* configuration cannot be both. The only escape is if *m* and the critical alternative are *both* destined for the *same* process *p*; but then the adversary simply *crashes p* (it is allowed one crash!) right before that step. With *p* silent, the remaining processes cannot tell whether *p* crashed or is slow, so they cannot force the decision — and bivalence is preserved. This is the precise role of "even one crash": the single permitted crash is exactly the lever that lets the adversary neutralize the one process whose step would have decided things.

Once you see *that* — that the whole impossibility hinges on the adversary's ability to crash the single process whose action would break the tie, combined with the survivors' inability to distinguish that crash from slowness — the escape routes become obvious in retrospect. If you had a *perfect* failure detector, the survivors would *know* *p* crashed and could proceed without it. If you had *synchrony*, the survivors would *time out* and correctly conclude *p* is gone. If you used *randomization*, the adversary could not predict *which* process's step would be critical, because that would depend on unpredictable coin flips. Each escape route is precisely aimed at the mechanism the proof exploits. This is why understanding *how* the proof works, not just *that* it is true, is so valuable: it tells you exactly what extra ingredient any real system must add, and why.

### 3.4 Split-brain: the safety catastrophe

If FLP is the liveness catastrophe you cannot fully avoid, **split-brain** is the *safety* catastrophe you must *never* allow. Split-brain occurs when a network partition (or a botched failover, or a naive "just pick a new leader on timeout" scheme) causes two subsets of nodes to *each* believe they are the authoritative group. Each side elects its own leader, each accepts writes, each believes it is the one true source of truth — and when the partition heals, you have two divergent histories that cannot be reconciled without data loss.

The consequences of split-brain range from bad to ruinous: duplicated order processing (a customer charged twice), lost writes (one side's updates silently overwritten by the other's), corrupted invariants (two nodes both allocate "the last seat" on a flight), and unresolvable conflicts requiring manual, error-prone reconciliation. Split-brain is the reason "just add a heartbeat and fail over on timeout" is *not* a valid high-availability design — during a partition, both sides time out on each other and both fail over. The consensus answer is majority quorums: a partition can have *at most one* side with a majority, so at most one side can make progress, and the minority side, unable to form a quorum, correctly refuses to act. This is precisely how consensus *prevents* split-brain, and it is why systems that need a unique leader route that decision through a quorum-based algorithm rather than through unilateral timeouts.

The deceptive thing about split-brain is that it usually *does not manifest during the partition itself* — during the partition, each side is happily (and locally consistently) serving its own clients. The catastrophe arrives at *heal time*, when the two divergent histories collide and there is no correct way to merge them. Client A on the left side reserved seat 14C; client B on the right side reserved seat 14C; both got confirmations; now the partition heals and the system must somehow reconcile two confirmed reservations for one seat. There is no algorithm that can un-break this, because both confirmations were "correct" given what each side knew — the damage was done the moment two sides were allowed to decide independently. This delayed-manifestation property is exactly why split-brain is so dangerous: the naive timeout-failover design *passes testing* (tests rarely partition-then-heal-then-reconcile) and *appears to work in production* right up until the first real partition heals, at which point the corruption is already irreversible. Quorums prevent it by construction — there is never a second authoritative side to reconcile with.

It is also worth naming the *near-misses* that masquerade as split-brain and confuse debugging. A *stale read* (a client reads old data from a node that has fallen behind) looks alarming but is not split-brain — there is still one authoritative history, just a lagging observer. A *dueling-leaders livelock* (two candidates repeatedly interrupting each other's elections) hurts liveness but not safety — no two leaders are simultaneously *authoritative*, they just prevent each other from *becoming* authoritative. True split-brain specifically means *two sides each making authoritative, conflicting decisions*, and only that requires the quorum defense. Distinguishing genuine split-brain from these look-alikes is important because the fixes differ: split-brain needs quorum discipline and fencing, stale reads need read-from-leader or quorum reads, and livelock needs randomized timeouts.

### 3.5 The cost of rolling your own

A recurring, expensive failure mode is engineers who, unaware of or dismissive of the theory, build ad-hoc "consensus" out of timeouts, retries, and shared databases. These home-grown protocols work in testing (where the network is fast and nothing crashes at the wrong moment) and fail catastrophically in production (where a GC pause, a partition, or a slow disk creates exactly the timing the naive protocol never considered). The history of the field is littered with such incidents: dual leaders after a partition, committed data vanishing after a crash-recovery, locks held by two clients at once. The lesson, encoded in the AGENTS.md guidance "*Do not implement a bespoke consensus protocol when Raft/Paxos fits*," is that consensus is one of the very few places in software where you should *not* trust your own cleverness — the subtleties are too numerous and the failure modes too silent. Use a proven algorithm, ideally via a battle-tested library.

### 3.6 The relationship to CAP

It is illuminating to connect FLP to its more famous cousin, the **CAP theorem** (Brewer's conjecture, proved by Gilbert and Lynch in 2002). CAP states that a distributed system cannot simultaneously provide **C**onsistency (linearizability), **A**vailability (every request to a non-failed node gets a response), and **P**artition tolerance (the system keeps working despite network partitions) — you can have at most two of the three. Since partitions are a fact of life you cannot opt out of, the real choice is between C and A *during a partition*: a **CP** system (like a consensus-backed store) sacrifices availability on the minority side to preserve consistency, while an **AP** system (like a Dynamo-style store) stays available everywhere but allows temporary inconsistency.

Consensus systems are firmly in the **CP** camp, and understanding *why* ties CAP back to everything in this file. When a partition splits the cluster, the minority side cannot form a quorum, so it *refuses to serve writes* — that is the "sacrifice availability" choice, made deliberately to preserve consistency (no split-brain). The FLP-derived rule "safety always, liveness conditionally" is essentially the same rule CAP describes: during a partition (loss of synchrony), a consensus system *stalls* the minority (loses liveness/availability) rather than risk a safety/consistency violation. FLP and CAP are two lenses on the same fundamental limit — you cannot have unconditional agreement *and* unconditional progress in an unreliable, asynchronous world. Seeing them as facets of one truth, rather than two separate theorems to memorize, is a mark of real understanding.

The refinement **PACELC** (Abadi, 2012) completes the picture: *if* there is a **P**artition, choose **A** or **C**; **E**lse (normal operation), choose between **L**atency and **C**onsistency. Consensus systems are typically **PC/EC** — they choose consistency during partitions *and* pay latency for consistency during normal operation (the quorum round-trip). This honestly names the everyday cost of consensus (§2.2): even when nothing is failing, you pay extra latency for the strong consistency consensus provides. If that latency is unacceptable for some data, that data should not go through consensus — the PACELC framing makes the tradeoff explicit and helps you decide, per data type, whether the consistency is worth the latency.

---

## 4. Side-by-side comparison

The tables below place the concepts that structure this topic next to each other. Read them not as trivia but as decision aids: the axes they compare — timing model, failure model, escape route from FLP — are exactly the choices that determine whether your system is safe, live, both, or neither.

A note on how to *use* these comparisons: the most valuable skill they build is the ability to *locate your own system* within each table. Ask, for your actual deployment: which timing model does my network really satisfy (almost certainly partial synchrony)? Which failure model do I face (almost certainly crash-recovery, unless adversarial)? Which escape route am I using (almost certainly partial synchrony via my consensus library's timeouts)? Placing yourself precisely in each table tells you which guarantees you have earned and which you have merely assumed. A common source of production surprises is a mismatch — assuming synchrony you don't have, or crash-stop when your nodes actually restart — and the discipline of locating yourself in these tables surfaces such mismatches before they bite.

### 4.1 System (timing) models

| Model | Delay bound | Failure detection | Consensus solvable? | Where it appears |
|---|---|---|---|---|
| **Synchronous** | Known Δ | Perfect (via timeout) | Yes, easily | Tightly-coupled clusters, some HPC |
| **Partially synchronous** | Unknown, holds after GST | Eventually accurate | Yes (Paxos/Raft) | Virtually all real systems |
| **Asynchronous** | None | Impossible | **No (FLP)** deterministically | The theoretical worst case |

The middle row is where you actually live. The genius of Paxos and Raft is that they are *safe under the asynchronous model* (they never violate agreement no matter how bad timing gets) but *live under partial synchrony* (they make progress once GST arrives). This split — safety unconditional, liveness conditional — is the practical resolution of FLP, and it is the single most important row in this table.

### 4.2 Failure models

| Model | Faulty node behavior | Nodes to tolerate f faults | Difficulty |
|---|---|---|---|
| **Crash-stop** | Halts, never returns | 2f + 1 | Moderate (Paxos/Raft) |
| **Crash-recovery** | Halts, may restart with disk state | 2f + 1 (+ stable storage) | Moderate+ (durability rules) |
| **Omission** | Correct, but drops messages | 2f + 1 | Moderate |
| **Byzantine** | Arbitrary / malicious / lying | 3f + 1 | Hard (PBFT, cryptography) |

The jump from crash to Byzantine faults is a jump from 2f+1 to 3f+1 nodes and from simple message-counting to cryptographic authentication. Most internal datacenter systems assume crash faults (nodes you own don't lie); Byzantine tolerance is reserved for adversarial settings like blockchains and multi-organization systems where participants may be malicious.

The failure-model table repays careful study because the node-count formulas (2f+1 for crash, 3f+1 for Byzantine) encode deep results, not arbitrary constants. The 2f+1 for crash faults comes directly from quorum intersection: to tolerate f crashes you need f+1 nodes to still form a majority, and f+1 is a majority of 2f+1. The 3f+1 for Byzantine faults is subtler — you need quorums to intersect in enough *honest* nodes that lies cannot outvote truth, which requires quorums of size 2f+1 out of 3f+1 (so any two quorums share at least f+1 nodes, of which at least one is honest). The jump from "count messages" to "authenticate and outvote liars" is why Byzantine consensus is a different, harder engineering discipline, usually reserved for adversarial multi-party settings.

### 4.3 Consensus versus its neighbors

| Problem | Goal | Relation to consensus |
|---|---|---|
| **Consensus** | Agree on one proposed value | The base problem |
| **Atomic broadcast** | Deliver messages in one total order | *Equivalent* to consensus |
| **Atomic commit (2PC/3PC)** | Unanimous commit-or-abort | Stronger unanimity; any node can veto |
| **Leader election** | Agree on one leader identity | Special case of consensus |
| **Mutual exclusion** | ≤1 holder of a lock | Reduces to consensus when fault-tolerant |
| **Replicated state machine** | Identical replicas via a shared log | *Built on* atomic broadcast/consensus |

The "neighbors" table is worth internalizing because it prevents a common category error: using the wrong tool for a coordination problem. Atomic commit's *any-node-can-veto* unanimity is what you want for a transaction spanning shards (any shard can refuse), but it is *not* what you want for leader election (you do not want a single sulking node to veto the whole election). Conversely, consensus's *majority-suffices* model is perfect for election but *wrong* for atomic commit (you cannot commit a transaction that a minority of shards rejected). Matching the coordination problem's *unanimity requirement* to the right primitive is a design skill this table trains: ask "does any single participant have veto power?" — if yes, you are in atomic-commit territory; if no (majority rules), you are in consensus territory.

### 4.4 Safety versus liveness

| Aspect | Safety | Liveness |
|---|---|---|
| Informal statement | "Nothing bad ever happens" | "Something good eventually happens" |
| Consensus instance | Agreement, validity, integrity | Termination |
| Violation is... | Catastrophic, often silent, irreversible | Frustrating, visible, recoverable |
| Example failure | Split-brain, double-commit | Stall, no progress, throughput = 0 |
| FLP verdict (async) | Can be guaranteed always | *Cannot* be guaranteed always |
| Design rule | Never sacrifice | Sacrifice only during bad conditions |

### 4.5 Ways to escape FLP

| Escape route | Mechanism | Cost / caveat | Example |
|---|---|---|---|
| **Partial synchrony** | Timeouts assume eventual timing bounds | Spurious timeouts hurt liveness temporarily | Paxos, Raft, ZooKeeper |
| **Failure detectors** | An oracle (⋄S) that eventually suspects crashes accurately | The detector itself is unimplementable in pure async | Chandra–Toueg protocols |
| **Randomization** | Coin flips break the adversary's targeting | Terminates with probability 1, not guaranteed by a deadline | Ben-Or, blockchain lotteries |
| **Strengthen the model** | Assume synchrony outright | Fragile if the timing assumption is violated | Some HPC / real-time systems |

The three practical escape routes are not mutually exclusive — production systems often blend them. Raft uses partial synchrony (randomized election timeouts) which also injects a dash of randomization to break election ties. The key insight uniting all four rows is that each one *reintroduces some information the pure asynchronous model denied you*: a timing bound, a crash oracle, or unpredictability the adversary cannot exploit. FLP forbids solving consensus with *nothing extra*; every escape adds *something*.

It is worth noting that the escape routes differ in *what kind of guarantee* they buy and therefore *which applications they suit*. Partial synchrony buys *bounded-time* liveness after GST, which clients and SLAs like ("commits complete within X ms when healthy"), which is why it dominates datacenter systems. Failure detectors are more of a theoretical tool — they cleanly *separate* the timing assumption into a reusable module (the detector) so the consensus algorithm can be stated abstractly, but in practice the detector is *implemented* via timeouts, so it reduces to partial synchrony under the hood. Randomization buys *timing-independent* liveness (probability-1 termination with no synchrony assumption), which is essential when you genuinely cannot trust timeouts — adversarial, open-membership, or Byzantine settings like public blockchains. Choosing an escape route is thus really choosing which *kind* of liveness guarantee your application needs and which *assumptions* you can afford to make about your environment. Most engineers will use partial synchrony (via Paxos/Raft/etcd) without ever explicitly thinking about it; understanding that this is a *choice* among alternatives, with specific tradeoffs, is what lets you recognize when a different escape is warranted.

### 4.6 Failure-detector classes (Chandra–Toueg)

| Class | Completeness | Accuracy | Solves consensus? |
|---|---|---|---|
| **P** (Perfect) | Strong | Strong | Yes (trivially) |
| **⋄P** (Eventually Perfect) | Strong | Eventually strong | Yes |
| **S** (Strong) | Strong | Weak | Yes |
| **⋄S** (Eventually Strong) | Strong | Eventually weak | **Yes — the weakest that does** |
| **⋄W** (Eventually Weak) | Weak | Eventually weak | Yes (equivalent to ⋄S) |

Chandra, Hadzilacos, and Toueg's 1996 result identified **⋄W** (equivalently ⋄S) as the *weakest failure detector* that makes consensus solvable — a beautiful "exact price of consensus" theorem. It says: to solve consensus you need *at least* an oracle that eventually stops suspecting one correct process while eventually suspecting all crashed ones. Timeouts in a partially-synchronous system implement exactly such a (best-effort) detector after GST.

The word "weakest" here has a precise, remarkable meaning: any failure detector that can solve consensus can be used to *construct* ⋄W, and ⋄W itself suffices to solve consensus — so ⋄W is the exact boundary, the minimum information about failures you must have. This is the kind of tight, two-sided result (necessary *and* sufficient) that theorists prize, because it does not just give *a* solution but characterizes *the exact price*. For practitioners, the takeaway is humbler but useful: your timeout-based detection is a best-effort implementation of this minimum, which is why consensus works in practice (after GST your timeouts approximate ⋄S) and why it can stall before GST (your timeouts are not yet accurate).

---

## 5. How it works — step by step

This section walks through the mechanics of consensus and its impossibility with a sequence of pseudocode and Go/Python examples. They build from the abstract specification, through a naive (broken) attempt, into the FLP-defeating techniques, and finally to a runnable randomized consensus (Ben-Or) that demonstrates escape via coin-flipping. For each, predict the failure mode before reading the explanation.

A meta-point before diving in: notice how *little* the algorithms themselves are, and how much of the difficulty lives in the *edge cases* rather than the happy path. The happy path of consensus — propose, get a quorum, decide — is a handful of lines. The complexity that makes consensus famous lives in what happens when a leader crashes mid-decision, a message is duplicated, a node restarts with stale state, or a partition splits the cluster. This is the inverse of most programming, where the happy path is the bulk of the code; in consensus, the happy path is trivial and the *failure* paths are the whole game. As you read each snippet, train your attention on the guards and the "what if this crashes here?" questions — that is where consensus is won or lost, and it is why reading the code is never enough; you must also reason about every interleaving and failure the code must survive.

### 5.1 The consensus interface

Every consensus algorithm implements essentially the same tiny interface: a process *proposes* a value and eventually learns the *decided* value. Everything else is internal. This uniformity is worth pausing on: whether the guts are Paxos, Raft, or Zab, the *shape* of the contract a caller sees is identical, which is exactly why systems can treat "the consensus layer" as a swappable component. The interface is the stable abstraction; the algorithm behind it is an implementation detail.

```go
// Consensus is the abstract interface every algorithm implements.
type Consensus interface {
    // Propose submits this process's candidate value. It blocks (or the
    // channel fires) once a value has been decided cluster-wide. The
    // returned value is guaranteed identical across all correct processes.
    Propose(ctx context.Context, value []byte) (decided []byte, err error)
}
```

The interface is deliberately minimal, and that minimalism is the point: the caller does not care *how* agreement is reached, only that `Propose` returns the *same* `decided` value everywhere. This is the abstraction boundary that lets you swap Paxos for Raft without changing application code.

Two subtle contract details are worth flagging. First, `Propose` may return a value *different from the one you proposed* — if another process's proposal was decided first, you learn *its* value, not yours. Callers must be prepared for this; it is the reason application code often loops ("propose my command; if a different command was decided for this slot, retry with the next slot"). Second, the `context.Context` deadline is how a caller expresses "I can only wait so long" — but a timeout returning an error does *not* mean no decision was made; it means *this caller gave up waiting*. A decision may still occur later. This distinction (timeout ≠ failure to decide) is a frequent source of bugs, because a caller that treats a timeout as "definitely not decided" and retries elsewhere can cause duplicate effects. Idempotency and fencing (later chapters) exist precisely to make such retries safe.

### 5.2 A naive (and broken) attempt: first-proposer-wins

A tempting first attempt: let each proposer broadcast its value; every process adopts the *first* value it hears. Surely everyone hears the same "first" message? This is wrong, and seeing *why* builds intuition for what real algorithms must do.

Studying broken algorithms is a genuinely valuable exercise, not a detour. The gap between "this looks correct" and "this is correct" is where all the difficulty of consensus lives, and the fastest way to develop a nose for that gap is to examine plausible-looking failures and pinpoint exactly which property each violates and under which interleaving. The naive first-proposer-wins below violates *agreement*; later we will see attempts that violate *validity* or *termination*. Building a mental catalog of "which shortcut breaks which property" is one of the most transferable skills in the field.

```python
# BROKEN naive consensus — do NOT use. Demonstrates a failure mode.
def naive_propose(self, value):
    self.broadcast(("PROPOSE", value))          # tell everyone my value
    first = self.wait_for_first_propose()        # adopt the first I receive
    self.decided = first                         # "decide" it
    return first
```

The flaw: in an asynchronous network with no total order, *different processes receive different messages first*. Process A hears its own PROPOSE(red) before B's PROPOSE(blue); process B hears its own PROPOSE(blue) first. A decides red, B decides blue — **agreement violated**. There is no shared notion of "first" without exactly the total-order machinery (atomic broadcast) that is itself equivalent to consensus. This is the trap the naive engineer falls into, and it is why real algorithms need quorums and multiple rounds.

The reason this failure is so instructive is that the naive algorithm is *not obviously wrong* — it has a superficial plausibility ("everyone adopts the first thing they hear; surely that's consistent?") that survives casual inspection and even light testing. On a fast local network with no contention, PROPOSE messages often *do* arrive in a consistent-enough order that the algorithm appears to work, which is exactly what lulls engineers into shipping it. The bug only surfaces when two proposals race under real network jitter — precisely the conditions integration tests rarely reproduce. This is a microcosm of why consensus is dangerous to home-roll: the broken version *looks* fine, passes the tests you think to write, and fails only under the adversarial timing that production eventually supplies. The fix is not a patch to this approach but a fundamentally different structure — quorums and multiple rounds — which is what Paxos and Raft provide and what the naive engineer, unaware of the theory, does not know to reach for.

### 5.3 The quorum device in code

The fix begins with quorums. Here is the quorum-intersection check that underlies safety — the reason a majority can never "forget" a decision. Read this as the formal counterpart to the §6.2 diagram: what the picture shows visually (two majorities of five must share a node), the code checks programmatically. In real systems the check is rarely written out, because the protocol structure guarantees the overlap automatically, but seeing it as code makes the otherwise-abstract "quorum intersection property" tangible.

```go
// majoritySize returns the smallest quorum for n nodes: any two such
// quorums are guaranteed to overlap in at least one node.
func majoritySize(n int) int { return n/2 + 1 }

// intersects reports whether two node sets share a member. For majority
// quorums this ALWAYS returns true — the mathematical basis of safety.
func intersects(a, b map[NodeID]bool) bool {
    for id := range a {
        if b[id] {
            return true
        }
    }
    return false
}
```

The `majoritySize` function encodes the odd-cluster wisdom: for n=5 it returns 3, and any two 3-node subsets of a 5-node cluster must share a node. That shared node is the memory that prevents conflicting decisions. Every subsequent algorithm — Paxos's prepare/accept, Raft's vote/replicate — is an elaboration of "always talk to a majority, and rely on the overlap."

The `intersects` helper looks almost too trivial to write down — of course you check for a shared member — but its *guaranteed truth for majority quorums* is what the whole edifice rests on. In production code you rarely call an `intersects` function explicitly; instead, the intersection is *implicit* in the protocol structure (a proposer contacts a majority to prepare, then a majority to accept, and the overlap is automatic). Writing it out here makes the mechanism visible. A good habit when reviewing any quorum-based design is to mentally instantiate this check: "the operation that *establishes* the value touches quorum Q1; the operation that *could contradict* it touches quorum Q2; do Q1 and Q2 provably intersect?" If yes, safety; if you cannot prove intersection (as in some flexible-quorum or sharded designs), you have found the exact spot to scrutinize.

### 5.4 Timeout-based failure suspicion (escaping FLP, part 1)

Partial synchrony gives us timeouts, which implement an imperfect failure detector. Here is the essence: suspect a peer if it has been silent longer than a deadline, and *increase* the deadline each time you were wrong. This is the concrete embodiment of the first FLP escape route: timeouts *assume* that slowness has a bound (eventually), converting the fatal crash-versus-slow indistinguishability into a workable, if imperfect, distinction. Note the `sync.Mutex` guarding the shared maps — even the failure detector is concurrent state that must be race-free, a reminder that consensus code is concurrent code and every shared variable needs synchronization.

```go
// FailureDetector implements an eventually-perfect (⋄P-style) detector
// using adaptive timeouts. It may wrongly suspect a slow node early, but
// after the network stabilizes (GST) its timeout grows past the true
// message delay and suspicions become accurate — enough to reach ⋄S.
type FailureDetector struct {
    mu        sync.Mutex
    lastHeard map[NodeID]time.Time
    timeout   map[NodeID]time.Duration
}

func (fd *FailureDetector) Heartbeat(from NodeID) {
    fd.mu.Lock()
    defer fd.mu.Unlock()
    if suspected := time.Since(fd.lastHeard[from]) > fd.timeout[from]; suspected {
        // We wrongly suspected a live node: back off (grow the timeout).
        fd.timeout[from] += fd.timeout[from] / 2
    }
    fd.lastHeard[from] = time.Now()
}

func (fd *FailureDetector) Suspected(id NodeID) bool {
    fd.mu.Lock()
    defer fd.mu.Unlock()
    return time.Since(fd.lastHeard[id]) > fd.timeout[id]
}
```

The self-correcting timeout is the crux. During the asynchronous period, delays exceed the timeout and we suspect live nodes (false positives), which only costs liveness (we might start an unnecessary election). But each false positive grows the timeout, so after GST the timeout eventually exceeds the true maximum delay, false positives stop, and the detector becomes accurate — exactly the ⋄S behavior that makes consensus solvable. Safety is *never* at risk from a wrong suspicion; only liveness is temporarily affected.

The design choice embodied here — *make the detector adaptive and self-correcting rather than fixed* — is worth generalizing. A fixed timeout embeds a hardcoded assumption about network delay that will be wrong in some environment (too aggressive across regions, too lax on a fast LAN). An adaptive timeout *learns* the environment's actual behavior and converges on a value that is just barely larger than the real delay, minimizing both false positives (which hurt liveness) and detection latency (which prolongs stalls after real crashes). Production systems often go further with the **phi-accrual** failure detector (used in Cassandra and Akka), which outputs not a boolean "suspected/not" but a *continuous suspicion level* φ derived from the statistical distribution of past heartbeat inter-arrival times; the application picks a threshold appropriate to its own tolerance for false positives. The theme is that failure detection is inherently a *statistical estimation* problem layered on top of the impossibility of *certain* detection — you cannot know a node is dead, so you estimate the probability and act on a threshold, accepting that you will sometimes be wrong and designing so that being wrong costs only liveness, never safety.

A crucial invariant threads through all of this and is worth stating as a rule: **the failure detector may only be trusted for liveness, never for safety.** No consensus algorithm should ever do something *unsafe* on the strength of a suspicion — for example, "I suspect the leader is dead, so I'll unilaterally serve writes." A suspicion can be wrong (the leader is merely slow), so acting unsafely on it produces split-brain. Correct algorithms use suspicions only to *trigger* safe procedures (start an election, whose outcome is protected by quorum) that would be correct even if the suspicion were false. This separation — detectors drive liveness, quorums guarantee safety — is the architectural pattern that lets systems use inherently-unreliable failure detection without ever compromising correctness.

### 5.5 Rotating coordinator (leader-based termination)

Given a (best-effort) failure detector, a common pattern is a **rotating coordinator**: process 0 tries to drive a decision; if it is suspected, process 1 takes over; and so on. Because after GST some correct process is *not* suspected long enough to finish, termination is achieved.

This pattern is the conceptual bridge between the abstract escape routes and the concrete algorithms of the next two files. A "coordinator" is what Paxos calls the distinguished proposer and Raft calls the leader; "rotating" past a suspected one is what Paxos does with a new higher ballot and Raft does with a new election. Recognizing the rotating-coordinator skeleton here means that when you meet Paxos's leader and Raft's leader, you will see them as instances of a pattern you already understand, rather than as new inventions to learn from scratch.

```go
// runRound has the current coordinator (chosen by round mod n) attempt to
// impose a decision. If the coordinator is suspected, the round advances
// and the next process becomes coordinator. After GST, some correct
// coordinator survives long enough to decide — giving termination.
func (p *Process) runRound(round int) (value []byte, decided bool) {
    coord := NodeID(round % p.n)
    if p.id == coord {
        p.broadcast(Propose{Round: round, Value: p.estimate})
    }
    v, ok := p.awaitCoordinatorOrSuspect(coord, round)
    if !ok {
        return nil, false // coordinator suspected; caller advances round
    }
    p.estimate = v // adopt coordinator's value for future rounds (safety)
    if p.gotQuorumAck(round) {
        return v, true
    }
    return nil, false
}
```

Notice how safety and liveness are cleanly separated. Safety comes from *adopting the coordinator's value* and requiring a *quorum ack* before deciding — even a wrongly-suspected coordinator cannot cause disagreement, because the quorum overlap preserves any prior decision. Liveness comes from *rotating* past suspected coordinators until a live one drives a full round after GST. This is, in essence, how Paxos-with-a-leader and Raft achieve progress.

The rotating-coordinator pattern also exposes a real tension you will meet again in Raft's election design: the *aggressiveness* of the rotation. If coordinators are suspected too eagerly (short timeouts), the system spends its time rotating and re-adopting rather than making progress — a *dueling-coordinators* livelock where each new coordinator interrupts the previous one before it can finish. If they are suspected too lazily (long timeouts), a genuinely crashed coordinator stalls the system for a long time before anyone takes over. The sweet spot is timeouts comfortably larger than the real round-trip time (so live coordinators are not falsely suspected) but not so large that crash recovery drags. Raft's answer — *randomized* election timeouts — directly addresses the livelock horn of this dilemma: randomization makes it unlikely that two would-be coordinators fire at the same instant, so one usually gets far enough ahead to win before the other times out. Seeing the tension *here*, in the abstract rotating-coordinator pattern, makes Raft's randomized-timeout design feel inevitable rather than arbitrary.

### 5.6 Randomized consensus: Ben-Or (escaping FLP, part 2)

Ben-Or is the algorithm to study if you want to *feel*, viscerally, that determinism is the crux of FLP. Nothing else changes — same async model, same crash faults, same reliable-but-slow links — yet adding a single coin flip converts an impossible problem into a solvable one. Few results in computer science so cleanly isolate the exact ingredient responsible for a difficulty.

The other escape route is randomization. Ben-Or's 1983 algorithm solves binary consensus in a *fully asynchronous* system (no failure detector, no timeouts) by having processes flip coins to break the symmetry the FLP adversary exploits. It terminates with probability 1 — not by a deadline, but *eventually almost surely*. Here is the core round structure.

Ben-Or is remarkable precisely because it needs *nothing* from the timing model — no synchrony, no GST, no failure detector. It works in the *purely asynchronous* setting where FLP says deterministic algorithms cannot. This is the cleanest possible demonstration that the FLP obstacle is specifically about *determinism*: remove determinism (add coin flips) and the impossibility evaporates, even with the timing model left as adversarial as possible. The catch, restated, is the *kind* of liveness you get — probabilistic eventual termination rather than bounded-time termination — but it is genuine consensus, satisfying agreement and validity absolutely and terminating with probability 1. For applications that can tolerate an unbounded (but usually small) number of rounds and value not depending on any timing assumption, randomized consensus is the theoretically cleanest escape from FLP.

```python
# Ben-Or randomized binary consensus (crash-tolerant, f < n/2).
# Runs in asynchronous rounds; terminates with probability 1.
def ben_or_round(self, r, v):
    # --- Phase 1: report your current preference, collect a majority ---
    self.broadcast(("R1", r, v))
    reports = self.collect("R1", r, count=self.n - self.f)  # wait n-f
    if reports.count(0) > self.n // 2:
        proposal = 0
    elif reports.count(1) > self.n // 2:
        proposal = 1
    else:
        proposal = "?"                       # no majority yet this round

    # --- Phase 2: try to ratify a proposal; else flip a coin ---
    self.broadcast(("R2", r, proposal))
    votes = self.collect("R2", r, count=self.n - self.f)
    definite = [x for x in votes if x != "?"]
    if definite and all(x == definite[0] for x in definite) and len(definite) > self.f:
        return definite[0], True             # DECIDE: enough agreed
    elif definite:
        return definite[0], False            # adopt it, but not decided yet
    else:
        return random.randint(0, 1), False   # COIN FLIP breaks symmetry
```

The coin flip in the final `else` is the whole trick. The FLP adversary defeats *deterministic* algorithms by predicting each process's next move and delaying the decisive message. Against a *random* move, the adversary cannot predict which way processes will lean, so it cannot reliably keep the system bivalent — with positive probability each round, enough processes flip the same way and the round decides. Over infinitely many rounds this happens with probability 1. The price: the *number* of rounds is unbounded (expected constant under good conditions, but no worst-case deadline), which is precisely the liveness weakening FLP guarantees you must accept somewhere.

It is worth being precise about the *type* of liveness guarantee randomization provides, because it differs fundamentally from the partial-synchrony guarantee. Partial synchrony gives you "*after* GST, decisions happen within a bounded time" — a guarantee tied to a (future, unknown) moment when timing behaves. Randomization gives you "decisions happen *with probability 1* as the number of rounds grows without bound" — a guarantee with *no* time bound at all, only a probabilistic eventual-certainty. In practice, Ben-Or terminates in a small expected number of rounds when conditions are decent, but an adversary can, in principle, string together many "unlucky" rounds, so there is no deadline you can promise a client. This is why classical systems (Paxos, Raft) prefer partial synchrony (bounded post-GST latency, which clients like) and randomization shows up more in Byzantine and open-membership settings where you cannot trust timeouts. The deep point stands: FLP guarantees you sacrifice *some* form of liveness guarantee; randomization and partial synchrony just sacrifice *different* forms of it.

Ben-Or is also a wonderful illustration of *why* the coin must be genuinely unpredictable to the adversary. If the "coin" were a deterministic function the adversary could compute in advance (say, "flip = round number mod 2"), the adversary would simply schedule messages to exploit the known outcome, and the algorithm would degrade back to the deterministic case FLP forbids. Some sophisticated protocols use a *shared* coin (all processes derive the same random bit from a common source) to accelerate convergence, but even a *local, independent* coin per process suffices for termination with probability 1 — it just converges more slowly. The essential requirement is unpredictability to the scheduler, which is exactly the ingredient the deterministic model lacked.

### 5.7 Why validity forbids the trivial "always decide 0"

It is instructive to see, in code, why the validity property is essential — without it, consensus is trivially "solvable" by a useless algorithm. This is the "trivial cheat" that specification-by-properties must exclude, and seeing it in a single line of code makes the abstract discussion of §1.2 concrete.

```go
// "Solves" agreement and termination but VIOLATES validity: the decision
// ignores all proposals. This is why validity is a required property.
func trivialBrokenConsensus(proposal []byte) []byte {
    return []byte("0") // always decides 0, regardless of input
}
```

This satisfies agreement (everyone "decides" 0 — they never disagree) and termination (it returns immediately). But it is worthless: the decision has nothing to do with anyone's proposal. Validity closes this loophole by *requiring the decision to be a proposed value*, forcing the algorithm to actually engage with the inputs. Whenever you see a proposed "simple consensus solution," check validity first — trivial non-solutions almost always violate it.

This tiny example carries a general lesson about *specification design* that transcends consensus: correctness properties must be chosen so that the *only* way to satisfy all of them is to actually solve the problem. Agreement and termination alone under-specify the problem, admitting the useless constant. Validity is the property that "ties the decision to reality." The art of specifying any distributed abstraction (a lock, a queue, a store) is finding the minimal set of properties that together *pin down* the intended behavior and exclude the degenerate cheats. When you design your own abstractions, adopt the consensus mindset: write down the safety and liveness properties, then actively search for the trivial cheat that satisfies all-but-one, and add the property that rules it out. If you cannot find a cheat, your specification is probably tight; if you can, you are missing a property.

### 5.8 Consensus → atomic broadcast (the equivalence in code)

To make the §1.5 equivalence concrete: here is how one builds total-order broadcast from a sequence of consensus instances, one per log slot. This is the single most important reduction in the file for understanding real systems, because it is *literally* how Multi-Paxos and Raft turn a consensus primitive into a replicated log — the log is nothing but a sequence of per-slot consensus decisions, delivered in slot order.

```go
// TotalOrderBroadcast delivers messages in the SAME order on every node
// by running one consensus instance per sequence slot. Slot i decides
// which message is delivered i-th. This is consensus → atomic broadcast.
func (n *Node) Broadcast(msg Message) {
    n.pending = append(n.pending, msg)
    for {
        slot := n.nextUndecidedSlot
        // Propose our oldest pending message for this slot; consensus
        // decides SOME proposed message (maybe another node's).
        decided, _ := n.consensus[slot].Propose(n.ctx, n.pending[0])
        n.deliver(decided)          // deliver in slot order → total order
        n.removePending(decided)    // our msg may still be pending
        n.nextUndecidedSlot++
        if len(n.pending) == 0 {
            return
        }
    }
}
```

Because slot *i* decides a *single* message via consensus, and every node processes slots in the same numeric order, every node delivers the identical message sequence — total order achieved. This is exactly the Multi-Paxos / Raft structure: a log is a sequence of consensus instances, and "commit entry *i*" means "consensus decided slot *i*."

There is a subtlety hidden in this reduction that connects back to §1.8. Running a *separate* consensus instance per slot is correct but slow, because each instance must independently establish a proposer/leader. The reverse direction — building single-decree consensus *from* atomic broadcast — is trivial (broadcast your proposal, decide the first message delivered), which is why the two problems are *equivalent* rather than one being merely reducible to the other. This equivalence is not just theoretically pretty; it is *practically load-bearing*, because it means all the engineering effort poured into making atomic broadcast fast (batching, pipelining, stable leadership) directly benefits consensus, and vice versa. When you read that Raft "batches multiple client commands into one AppendEntries," you are watching the atomic-broadcast optimization of amortizing consensus cost across many decrees — the concrete payoff of the equivalence.

### 5.9 Detecting split-brain with epochs

Finally, a defensive pattern that recurs throughout Phase 4: tag every leader-authored action with a monotonically increasing **epoch** (term/ballot), and have followers reject anything from a stale epoch. This is the safety net that prevents a deposed leader from causing split-brain.

Of all the patterns in this section, the epoch/fencing mechanism is the one you will reach for most often in your own designs, because it is the general antidote to the "I thought I was still the leader" class of bug — a class that arises far beyond consensus proper (in distributed locks, in primary/replica failover, in any leased authority). Master it here in its purest form and you will recognize it, and know how to apply it, everywhere it is needed. The final chapter of this phase, on distributed locks and fencing, is essentially an extended meditation on this one pattern.

```go
// AppendFromLeader rejects any request from a leader whose epoch is older
// than the highest we have seen — the core split-brain defense. A leader
// deposed during a partition carries a stale epoch and is refused.
func (f *Follower) AppendFromLeader(req AppendReq) AppendResp {
    if req.Epoch < f.highestEpoch {
        return AppendResp{OK: false, Epoch: f.highestEpoch} // stale leader
    }
    f.highestEpoch = req.Epoch  // adopt the newer epoch
    f.applyEntries(req.Entries)
    return AppendResp{OK: true, Epoch: f.highestEpoch}
}
```

The epoch is a logical clock for leadership. Because it only ever increases and every follower tracks the highest it has seen, a leader from a previous epoch — perhaps one that was partitioned away and did not notice a new leader was elected — is automatically fenced out. This same idea appears as Paxos ballot numbers, Raft terms, and (in the locking chapter) fencing tokens. It is the single most reused safety mechanism in the entire phase.

Two properties make the epoch mechanism work, and both must hold. First, epochs must be **monotonic and globally comparable** — every new leadership term gets a strictly higher number than any before it, so "newer" is unambiguous. Consensus itself is what guarantees this: the cluster agrees, via a quorum, on each new epoch, so two leaders can never legitimately share one. Second, every follower must **remember the highest epoch it has seen** and reject anything lower, *durably* (across restarts) if the model is crash-recovery. If a follower forgot the highest epoch on restart, a stale leader could sneak back in. The combination — cluster-agreed monotonic epochs plus durable per-follower high-water marks — is what makes the fencing airtight. When we reach distributed locks in the final chapter, you will see this exact pattern reappear as the *fencing token*: a monotonic number issued with each lock grant, checked and remembered by the protected resource. It is genuinely the same idea, and recognizing it across contexts (Paxos ballots, Raft terms, Zab epochs, lock fencing tokens) is a sign you have grasped the deep structure rather than the surface syntax.

### 5.10 Durable state before reply (the crash-recovery discipline)

The final essential pattern, foreshadowed in §1.9, is the *write-before-reply* discipline that makes consensus safe under crash-recovery. The rule is simple to state and easy to get subtly wrong: never send a reply whose correctness depends on some state until that state is durably on disk.

```go
// vote records a vote durably BEFORE replying, so a crash-restart never
// "forgets" the vote and votes again for a different candidate in the
// same term — which would break Election Safety (one leader per term).
func (a *Acceptor) vote(candidate NodeID, term uint64) (granted bool, err error) {
    a.mu.Lock()
    defer a.mu.Unlock()
    if term < a.currentTerm || (a.votedFor[term] != "" && a.votedFor[term] != candidate) {
        return false, nil // already voted for someone else this term
    }
    a.currentTerm = term
    a.votedFor[term] = candidate
    // CRITICAL: persist BEFORE returning. A reply that outlives the
    // durable record of the vote is a lie waiting to cause a double vote.
    if err := a.stableStore.Save(term, candidate); err != nil {
        return false, fmt.Errorf("persist vote: %w", err)
    }
    return true, nil // safe to reply only now
}
```

The bug this prevents is insidious because it only fires under a precise timing: the acceptor grants a vote, replies, and *then* crashes before the disk write completes; on restart it has no record of the vote, so it happily votes *again* for a *different* candidate in the same term — and now two candidates can each collect a majority (one including the pre-crash vote, one including the post-restart vote), electing two leaders for one term. That is a split-brain born entirely from replying before durability. The `stableStore.Save` call *before* the `return true` is the entire fix, and its placement is not stylistic — moving it after the return, or making it asynchronous, reintroduces the bug. This is why AGENTS.md states flatly: "*Persist durable state (currentTerm, votedFor, log) before responding to RPCs.*" It is one of the few absolute rules in the field, and this snippet is the reason.

Notice also the *idempotency* baked into the vote logic: if the same candidate asks for a vote it already received (a retransmission), the acceptor re-grants it (the `a.votedFor[term] == candidate` case), rather than refusing. This matters because messages can be duplicated, and a naive "I already voted, refuse" would wrongly deny a legitimate retry from the *same* candidate. Distinguishing "duplicate request from the one I voted for" (grant again) from "new request from someone else" (refuse) is a small but crucial detail that appears throughout consensus implementations — retries must be safe, which means requests must be idempotent with respect to the durable state.

---

## 6. Mental models / diagrams

Diagrams turn the abstract properties of consensus into something you can *see*. The five below build from the problem statement, through the FLP obstruction, to the escape mechanisms. Trace each with your finger; the goal is to make "bivalence," "quorum overlap," and "safety vs. liveness" into visual intuitions you can recall instantly.

The single most valuable outcome of this section is to be able to *reproduce* two of these diagrams from memory: the quorum-intersection picture (§6.2) and the partition safety/liveness sequence (§6.4). If you can sketch those two on a whiteboard and narrate them, you can explain why majority-based consensus is safe and why it stalls (rather than corrupts) under partition — which covers the overwhelming majority of consensus questions that arise in design reviews and interviews. The other diagrams deepen the intuition, but those two are the load-bearing pictures.

### 6.1 The consensus black box

The cleanest mental model is a black box that takes proposals and emits one agreed decision to all, tolerating some crashed inputs.

```
                    ┌──────────────────────────────────┐
   p1 propose(red) ─▶│                                  │─▶ p1 decide(red)
   p2 propose(blue)─▶│         C O N S E N S U S        │─▶ p2 decide(red)
   p3 propose(red) ─▶│  agreement · validity · term.    │─▶ p3 decide(red)
   p4  ✗ (crashed)   │                                  │   p4  (silent)
   p5 propose(blue)─▶│                                  │─▶ p5 decide(red)
                    └──────────────────────────────────┘
   Contract: all deciding processes emit the SAME value (agreement),
   that value was proposed by SOMEONE (validity, here red or blue),
   and every LIVE process eventually emits one (termination).
   Note: the box need not pick the majority — only ONE legal value.
```

The black-box picture is deceptively simple, and that simplicity is a feature — it is the interface every user of consensus programs against, and it hides an enormous amount of internal machinery. The next two files (Paxos and Raft) are almost entirely about what happens *inside* this box; this diagram is what the box looks like from *outside*, which is the view that matters when you are designing a system that *uses* consensus rather than *implements* it.

The black-box view is the right level of abstraction for *using* consensus and for reasoning about *what* it guarantees, deliberately hiding *how*. When you design a system, start here: draw the box, label its inputs and outputs, and confirm the contract (agreement, validity, termination) is what your application needs — *before* worrying about Paxos versus Raft. Many designs go wrong because engineers jump straight to the internals ("we'll use Raft") without first checking whether the black-box contract even matches the requirement (perhaps eventual consistency would do, and consensus is overkill). The box is also the right mental model for the *failure* semantics: notice that a crashed input (p4) simply produces no output, and the box still delivers agreement to everyone else — that graceful degradation is the entire value proposition.

### 6.2 Quorum intersection — why majorities can't forget

The single most important picture in majority-based consensus: two majorities of five *must* share a node.

```
  5 acceptors:   A   B   C   D   E

  Quorum Q1 (accepted "red"):   [A][B][C]
  Quorum Q2 (later prepare):        [C][D][E]
                                     ▲
                        C is in BOTH quorums (3+3 > 5).
  Any later proposer that talks to Q2 hears "red" from C,
  and MUST adopt it — so "red" can never be forgotten.
  This overlap is the entire safety argument, in one node.
```

Commit this picture to memory, because it is the atom of every safety argument you will make in Phase 4. Whenever you find yourself wondering "could this design forget a decision / elect two leaders / lose a committed write?", the answer is almost always "no, *if* every decision touches a quorum and every quorum overlaps." Conversely, whenever a design *does* have a safety bug, you can usually find it by looking for the place where an operation proceeds *without* a quorum, or where two operations use quorums that fail to intersect (the classic mistake in flexible-quorum schemes). Quorum overlap is both the shield and the diagnostic: build with it, and debug by looking for where it is missing.

### 6.3 The FLP bivalence lattice

A state-machine view of how the adversary keeps the system perpetually undecided.

```
                     [ BIVALENT ]  (both 0 and 1 reachable)
                    /            \
       deliver m_a /              \ deliver m_b
                  ▼                ▼
            [ BIVALENT ]      [ BIVALENT ]   ← adversary ALWAYS
                  │                │            steers back to bivalent
                  ▼                ▼            (Move 2 of the proof)
            [ BIVALENT ] ...  [ BIVALENT ]
                  │
                  ▼   (only if adversary "gives up")
        [ 0-VALENT ] or [ 1-VALENT ]  ── decided ──▶ DONE

  The proof shows a path staying in BIVALENT forever exists.
  Escapes (timeout/coin) remove the adversary's power to keep steering.
```

This lattice is the visual heart of FLP. The key feature to absorb is that the adversary's power is the *choice of which pending message to deliver next* — it is a scheduler, not a saboteur. It never drops a message (all are eventually delivered, satisfying fairness), never corrupts one, never crashes more than the one permitted process. Its *only* weapon is *ordering and timing*, and the theorem proves that weapon alone suffices to keep the system perpetually bivalent. When you look at this diagram, resist the temptation to think "surely the algorithm can just wait until things settle" — the whole point is that in the asynchronous model, "settled" never definitively arrives, because the next message might always still be in flight. The escapes work by giving processes a way to *stop waiting* safely (a timeout) or to *break the adversary's predictions* (a coin), collapsing the infinite bivalent path into a finite one that reaches a decision.

### 6.4 Safety vs. liveness under partition (message sequence)

How a majority-quorum algorithm keeps *safety* during a partition by sacrificing *liveness* on the minority side.

```
  Nodes: A B C | D E     ( '|' = network partition )

  MAJORITY SIDE {A,B,C}          MINORITY SIDE {D,E}
  ─────────────────────          ───────────────────
  A: propose x                    D: propose y
  A→B propose x        (ok)       D→E propose y      (ok)
  A→C propose x        (ok)       D needs 3 acks... only 2 nodes
  quorum 3/5 reached              CANNOT form quorum
  DECIDE x   ✓ (live + safe)      STALL  (safe, not live)

  Result: exactly ONE side makes progress ⇒ no split-brain.
  The minority is correctly stuck, not wrongly deciding y.
```

This partition diagram is the one to show a skeptical colleague who thinks "high availability means always accepting writes." Point at the minority side: it is *deliberately* refusing writes, and that refusal is *the feature*, not a bug. The alternative — letting {D,E} accept writes to value *y* — would produce two divergent histories that cannot be merged when the partition heals, silently corrupting data. Note also the *symmetry* the design must handle: each side sees the *same* thing — "I can't reach the others" — yet only one side (the majority) is allowed to proceed. What distinguishes them is not who can talk to whom, but *how many* each can assemble: only the majority can form a quorum. This is why quorum-based designs are robust to partitions in a way that timeout-based failover is not — the *count*, not the *observation*, decides who proceeds.

### 6.5 The three escape routes from FLP

A compact map of how each escape reintroduces the information the async model denied.

```
                    FLP: async + deterministic + 1 crash ⇒ no guaranteed consensus
                                        │
         ┌──────────────────────────────┼──────────────────────────────┐
         ▼                              ▼                               ▼
  PARTIAL SYNCHRONY              FAILURE DETECTORS               RANDOMIZATION
  add: timing bound             add: crash oracle (⋄S)          add: unpredictability
  (timeouts after GST)          (eventually accurate)           (coin flips)
         │                              │                               │
  Paxos, Raft, ZooKeeper        Chandra–Toueg protocols         Ben-Or, blockchains
         └──────────────────────────────┴───────────────────────────────┘
                    All: safety ALWAYS, liveness under the added assumption.
```

---

## 7. Code snippet

The complete, runnable example below is a **deterministic simulation of consensus under an adversarial scheduler** — a tiny Go program that lets you *observe FLP-style non-termination* and then *fix it* with a timeout. It follows the AGENTS.md guidance to prefer deterministic simulation with an injected clock and controllable network, so the behavior is reproducible.

This is deliberately *not* a production consensus implementation — it is a *teaching instrument*. Real consensus (which you will build in the Paxos and Raft files) needs the full machinery of ballots/terms, durable state, log replication, and reconfiguration. What this example isolates is the single most important phenomenon of the whole file: the *decoupling of safety and liveness*, made visible by running the identical algorithm under two different schedulers. If you internalize nothing else from the code sections, internalize this: you can hold the *algorithm* fixed and vary only the *scheduler*, and safety never budges while liveness flips on and off. That is the experimental essence of FLP, and it is something you can run, modify, and watch on your own machine in under a minute.

```go
package main

import (
	"fmt"
	"math/rand"
)

// A minimal, deterministic simulation of majority-based consensus with a
// pluggable message scheduler. With an ADVERSARIAL scheduler that always
// delays the decisive message, it never terminates (FLP). With a FAIR
// scheduler (models partial synchrony), it decides. Run to compare.

type Msg struct {
	From, To int
	Round    int
	Value    int
}

type Node struct {
	id       int
	estimate int
	decided  bool
	value    int
}

type Sim struct {
	nodes     []*Node
	inflight  []Msg
	n         int
	adversary bool // true = FLP-style delay of decisive messages
}

func newSim(n int, adversary bool, seed int64) *Sim {
	rng := rand.New(rand.NewSource(seed))
	nodes := make([]*Node, n)
	for i := range nodes {
		nodes[i] = &Node{id: i, estimate: rng.Intn(2)} // random 0/1 input
	}
	return &Sim{nodes: nodes, n: n, adversary: adversary}
}

func (s *Sim) majority() int { return s.n/2 + 1 }

// step: the current coordinator broadcasts its estimate; nodes adopt it;
// once a majority has adopted the same value, they decide it.
func (s *Sim) round(r int) bool {
	coord := s.nodes[r%s.n]
	// Broadcast coordinator's estimate to all (queue messages).
	for _, dst := range s.nodes {
		s.inflight = append(s.inflight, Msg{coord.id, dst.id, r, coord.estimate})
	}
	// Deliver messages. The adversary reorders to delay the decisive one.
	if s.adversary {
		// Drop the LAST needed delivery to prevent quorum — models the
		// FLP adversary holding back the deciding message forever.
		if len(s.inflight) >= s.majority() {
			s.inflight = s.inflight[:s.majority()-1] // never reach quorum
		}
	}
	adopted := 0
	for _, m := range s.inflight {
		s.nodes[m.To].estimate = m.Value
		adopted++
	}
	s.inflight = nil
	if adopted >= s.majority() && !s.adversary {
		for _, nd := range s.nodes {
			nd.decided, nd.value = true, coord.estimate
		}
		return true
	}
	return false
}

func (s *Sim) run(maxRounds int) {
	for r := 0; r < maxRounds; r++ {
		if s.round(r) {
			fmt.Printf("DECIDED value=%d in round %d\n", s.nodes[0].value, r)
			return
		}
	}
	fmt.Printf("NO DECISION after %d rounds (FLP-style stall)\n", maxRounds)
}

func main() {
	fmt.Println("== Fair scheduler (partial synchrony) ==")
	newSim(5, false, 42).run(10) // decides quickly

	fmt.Println("== Adversarial scheduler (pure async, FLP) ==")
	newSim(5, true, 42).run(10) // never decides
}
```

Running this prints a decision under the fair scheduler and a stall under the adversarial one — a hands-on demonstration that the *same algorithm* is safe in both cases but only *live* when the network cooperates. The adversarial branch literally implements "delay the decisive message," which is the essence of the FLP construction. This is the most direct way to *feel* the theorem rather than merely read it: safety is preserved (nobody decides two different things) in both runs, but termination is only achieved when the scheduler stops being adversarial.

A few design notes about the simulation itself, because they reflect the AGENTS.md testing philosophy. First, it is *deterministic* given the seed — the same seed always produces the same run — which is essential for reproducing and debugging distributed logic (a nondeterministic test that fails intermittently is nearly useless). Second, the network is *explicit and controllable*: messages live in an `inflight` slice that the scheduler manipulates, rather than being hidden inside real sockets, so you can inject exactly the pathological orderings you want to test. Third, the adversary is a *first-class, pluggable component*, which lets you build a whole library of schedulers (fair, adversarial, random, partition-inducing) and run the same algorithm against each. This is precisely how serious consensus implementations are tested: not against a real network (too slow, too nondeterministic to reproduce bugs) but against a *simulated* one under a deterministic scheduler that can be steered into every corner case. If you take one engineering practice from this file, let it be this: *test distributed algorithms in a deterministic simulator with an adversarial, controllable network* — it is the single highest-leverage habit for catching the subtle timing bugs that consensus is riddled with.

---

## 7b. Worked example (trace, step by step)

Let us hand-trace a small consensus run to make the properties concrete. We have five processes p₁…p₅ with input values [1, 0, 1, 0, 1], using a leader-driven, majority-quorum protocol (a stripped-down Paxos/Raft). We will follow the messages step by step and check each property as we go.

Tracing by hand is the single most effective way to build consensus intuition, and it is worth doing deliberately rather than skimming the result. As you follow along, keep a running mental (or literal) table with a column per process showing each one's *estimate*, *decided value*, and *known epoch* at every step. The bugs in consensus implementations almost always hide in the *transitions* between these states under adverse timing — a crash between two steps, a message arriving out of order — so the discipline of tracking every process's state at every step is exactly the discipline that catches those bugs. Professional consensus developers do this constantly, often with TLA+ model checkers automating the enumeration of interleavings; the hand-trace below is the manual version of that same activity, and learning to do it fluently is a core skill.

**Setup.** n = 5, so a majority is 3. p₁ is the initial coordinator (leader). The value set is {0, 1}. Inputs: p₁=1, p₂=0, p₃=1, p₄=0, p₅=1.

Observe up front that the inputs are *not* unanimous — three processes want 1 and two want 0 — yet consensus will produce a single agreed value (which happens to be 1 here, because p₁ leads). This is a deliberate reminder that consensus does not "count votes" or "respect the majority preference"; the leader imposes a value, and the machinery only ensures everyone agrees on it. If your application needs the *majority-preferred* value specifically, consensus alone does not give you that — you would need an additional layer that first agrees on the tally and then decides based on it.

**Step 1 — Coordinator proposes.** p₁, as coordinator, chooses its own estimate (1) and broadcasts `PROPOSE(round=1, value=1)` to all five processes. Note: the protocol does *not* count inputs to pick a majority color; the coordinator simply imposes its value, and safety machinery ensures this is legal. In flight: 5 PROPOSE messages.

**Step 2 — First acks arrive.** p₁ (itself), p₂, and p₃ receive the PROPOSE. Each adopts estimate=1 and replies `ACK(round=1, value=1)`. p₄ and p₅ are momentarily slow (their messages delayed). p₁ now begins collecting ACKs.

**Step 3 — Quorum forms.** p₁ receives ACKs from itself, p₂, and p₃ — that is 3 of 5, a majority. The quorum condition is met. Crucially, because *any* future coordinator's quorum of 3 must overlap this set of {p₁,p₂,p₃}, the value 1 is now "locked": nobody can later decide 0 without contradicting a member of this quorum. This is the exact moment agreement becomes guaranteed.

**Step 4 — Decision broadcast.** p₁ broadcasts `DECIDE(value=1)`. As each process receives it, it sets decided=1. Check the properties so far: **validity** ✓ (1 was proposed, by p₁, p₃, p₅), **agreement** ✓ (everyone who decides, decides 1), **integrity** ✓ (each decides once).

**Step 5 — A crash and a delayed message.** Suppose p₁ crashes *right after* sending DECIDE to p₂ and p₃ but *before* reaching p₄ and p₅. Now p₂, p₃ have decided 1; p₄, p₅ have not yet decided and have not even seen the original PROPOSE (their messages were delayed and then lost when... no — recall reliable links deliver eventually). Let's say p₄, p₅ now time out on the silent p₁ and suspect it crashed.

**Step 6 — New coordinator, safety preserved.** p₂ becomes the new coordinator (next in rotation). Before proposing anything new, the protocol requires p₂ to *learn any value that might already be decided* — it queries a quorum. p₂ contacts {p₂, p₃, p₄}: p₂ and p₃ report "I have estimate/decided = 1." Because at least one member of *any* quorum p₂ contacts must have participated in the earlier quorum (overlap!), p₂ *sees* the value 1 and is *forced to adopt it*. p₂ re-broadcasts `DECIDE(value=1)` to p₄ and p₅.

**Step 7 — Termination.** p₄ and p₅ receive DECIDE(1) and decide 1. Now *all correct processes* (p₂, p₃, p₄, p₅ — p₁ is crashed) have decided, and all decided the *same* value. **Termination** ✓, and agreement held *through a leader change and a crash* — precisely because the new leader adopted the possibly-decided value via quorum overlap.

**The counterfactual that shows why the rules matter.** Imagine p₂ had *skipped* the "learn existing value" step and simply imposed its own input (p₂=0). It would broadcast DECIDE(0) to p₄, p₅ — and now p₂,p₃ think the answer is 1 while p₄,p₅ think it is 0. **Agreement violated — split-brain.** This is *exactly* what the prepare phase of Paxos (and the up-to-date-log rule of Raft) exists to prevent. The hand-trace makes vivid that the non-obvious "learn before you propose" step is not bureaucratic overhead — it is the load-bearing safety mechanism, and quorum overlap is what makes it work.

**A second counterfactual: what if the quorum had been smaller than a majority?** Suppose the protocol had (mistakenly) allowed a decision on just *2* of 5 acks instead of 3. Then p₁ could decide value 1 based on {p₁, p₂}, and *independently* p₄ (as a rival coordinator) could decide value 0 based on {p₄, p₅} — because {p₁,p₂} and {p₄,p₅} *do not intersect*. Two non-overlapping "quorums" means two conflicting decisions, and safety collapses. This is the concrete demonstration of why the quorum must be a *majority*: only then does every pair of quorums share a member. The hand-trace thus reveals both halves of the safety argument — "learn before you decide" (the protocol step) and "majority quorums" (the sizing) — and shows they are inseparable: the learning step only works because the quorums overlap, and the quorums only overlap because they are majorities.

**What the trace teaches about liveness.** Notice that agreement never wavered through the crash and leader change — that is *safety*, and it held unconditionally. Liveness, by contrast, depended on p₄ and p₅ eventually *timing out* on the silent p₁ and triggering p₂ to take over (step 6). Had the network been adversarially asynchronous, that timeout could have been delayed forever, and p₄/p₅ would have waited indefinitely — a liveness stall, exactly as FLP permits. The trace therefore embodies the file's central lesson in miniature: the safety machinery (learn-before-decide, majority quorums, adopt-existing-value) operates *always*, while progress depends on the *partial-synchrony* assumption (timeouts eventually fire accurately) that lets a new coordinator take over from a failed one.

```
Trace summary (time flows downward):

  t1  p1 ─PROPOSE(1)──▶ all
  t2  p1,p2,p3 ─ACK(1)─▶ p1                (p4,p5 delayed)
  t3  p1 sees quorum {p1,p2,p3}=3/5 → value 1 LOCKED
  t4  p1 ─DECIDE(1)──▶ p2,p3   ✓ decided
  t5  p1 ✗ crashes before reaching p4,p5
  t6  p4,p5 timeout → suspect p1 → p2 becomes coordinator
  t7  p2 queries quorum {p2,p3,p4}; p2,p3 report "1" → p2 ADOPTS 1
  t8  p2 ─DECIDE(1)──▶ p4,p5   ✓ all decide 1  (agreement held!)
```

---

## 7c. Real-world case studies

### 7c.1 Google Chubby and the "consensus you can rent"

The case studies below ground the abstract theory in systems you may actually use. Each is chosen to illuminate a specific concept: Chubby for centralized consensus, the AWS incident for conditional liveness, Kafka/ZooKeeper for consensus-as-a-dependency, blockchains for randomized/Byzantine consensus, MongoDB for uniform agreement, and Spanner for engineering the synchrony assumption. Read them as evidence that the concepts in this file are not academic — they are the difference between systems that stay correct under failure and systems that make the news for losing data.

Google's **Chubby** (Burrows, 2006) is a lock service built on Paxos, and its design story is a case study in the value of *centralizing* consensus. Google engineers observed that most teams did not actually want a consensus *library* — they wanted the *results* of consensus (a leader elected, a small config stored consistently) without implementing or operating a Paxos deployment. Chubby packaged consensus behind a simple lock-and-tiny-file API, and it became so central that an outage of Chubby would take down large swaths of Google. The lesson for the consensus problem: because *everything* reduces to consensus, a single well-run consensus service becomes an irresistible dependency — which is both its power (write it once, correctly) and its risk (a single point of coordination whose availability everything depends on). Chubby's designers also documented that most usage was *coarse-grained* (leader election, held for hours) rather than fine-grained locking, validating the RSM-as-coordination view.

### 7c.2 The 2015 AWS DynamoDB / metadata storm

A widely-studied incident illustrates the *liveness* face of FLP in production. A large-scale event caused the metadata service underlying part of AWS to experience a storm of requests; the coordination subsystem could not converge quickly enough, and the resulting retries amplified the load, creating a feedback loop where the system was *safe* (no data corruption) but *not live* (unable to make timely progress) for an extended window. The postmortem's fixes — admission control, backoff, capacity headroom for the metadata/consensus layer — are all, in FLP terms, ways to keep the system in its "synchronous enough" regime so that termination actually happens. The incident is a reminder that the FLP escape (partial synchrony) is *conditional*: when load or failures push the system away from timing bounds, the conditional liveness guarantee lapses, exactly as theory predicts.

### 7c.3 ZooKeeper, Kafka, and consensus-as-a-dependency

Apache **Kafka** historically relied on **ZooKeeper** (a consensus/coordination service using the Zab protocol) for controller election, topic/partition metadata, and membership — a textbook example of "route the hidden consensus problems through a proven service." The subtlety that motivated Kafka's later **KRaft** (Kafka Raft) project is instructive: ZooKeeper is *itself* a consensus system, so Kafka was running two consensus systems (Zab inside ZooKeeper, plus Kafka's own replication) and paying the operational and latency cost of the split. KRaft folds metadata consensus into Kafka's own Raft-based log, unifying the two. The case study underscores a theme from §2: because consensus is so pervasive, architects must consciously decide *where* consensus lives, how many consensus systems they operate, and how those systems' failure modes compose — treating consensus as a first-class architectural resource, not an incidental detail.

### 7c.4 Blockchains as randomized/large-scale consensus

Public blockchains (Bitcoin, Ethereum) are a fascinating real-world escape from FLP via *randomization at scale* under a *Byzantine* failure model. Bitcoin's proof-of-work is effectively a randomized leader election (a lottery where the winner proposes the next block), sidestepping the FLP adversary by making the decisive step unpredictable and expensive to influence. The tradeoff is stark and illuminates the theory: Bitcoin achieves only *probabilistic* finality (a block is "decided" only with increasing probability as more blocks pile on top), which is precisely the "terminates with probability 1, not by a deadline" character of randomized consensus (§5.6). Comparing classical crash-tolerant consensus (deterministic safety, conditional liveness, small trusted clusters) with Nakamoto consensus (probabilistic safety/finality, open membership, Byzantine tolerance) is one of the clearest ways to appreciate that "consensus" names a family of tradeoffs, all constrained by the same underlying impossibility.

### 7c.5 The MongoDB rollback and the cost of unfenced acknowledgment

Early versions of MongoDB's replication defaulted to acknowledging a write once it reached the *primary* alone, before it had been replicated to a majority of the replica set. This is a textbook illustration of the §1.6 uniform-consensus subtlety and the §8 pitfall "treating acknowledged-to-client as decided." Consider the failure: the primary accepts a write, acknowledges it to the client, and then crashes or is partitioned away *before* replicating it. A new primary is elected from the surviving majority, which never saw the write. When the old primary rejoins, it discovers its unreplicated write conflicts with the new primary's history — and MongoDB *rolls it back* (moving it to a rollback file), silently un-doing a write the client was told had succeeded. The lesson is exactly uniform agreement: a decision (acknowledgment) that is not durable on a *quorum* can be contradicted by the cluster, and if you told the client before quorum durability, you lied. The fix, adopted as the modern default, is `w: "majority"` write concern — acknowledge only after a majority has the write, so it survives any minority failure. This case study is the most common real-world way engineers first *feel* why "durable on a quorum" is the true definition of "decided."

### 7c.6 Paxos in Spanner: consensus under a special clock

Google's **Spanner** is a globally-distributed database that runs Paxos groups for replication *and* provides external consistency (linearizability) across the entire globe — a combination CAP suggests should be painful. Spanner's trick, **TrueTime**, is relevant to our theme because it is essentially a *bounded-uncertainty clock*: GPS and atomic clocks in each datacenter give every node a timestamp *with an explicit error bound* (`[earliest, latest]`), and Spanner *waits out* the uncertainty (the "commit wait") to guarantee ordering. In FLP/partial-synchrony terms, Spanner does not escape the impossibility — it still uses Paxos (partial synchrony) for the actual consensus — but it *tightens the synchrony assumption* with expensive hardware, buying a stronger, cheaper-to-reason-about consistency guarantee. The case study is a beautiful reminder that the theoretical models (synchronous, partial, asynchronous) are not just abstractions: real engineering effort and real hardware budgets go into *moving a system along that spectrum*, closer to synchrony, because a more synchronous system is easier to make both safe and live. It also underscores that the "escape routes" of §4.5 can be *combined and engineered*, not just chosen off a menu.

---

## 8. Common pitfalls & gotchas

The mistakes below are ordered roughly from most common to most subtle. Almost every one produces a *silent safety violation or an unexpected stall* rather than a clean error, which is exactly what makes consensus so treacherous. Notice how many trace back to two root causes: misunderstanding the timing/failure model, and skipping the "learn before you decide" safety step.

The reason this list is worth reading carefully — even if you plan to use a library and never implement consensus yourself — is that most of these gotchas apply to *using* consensus correctly, not just implementing it. Choosing an even cluster size, placing a quorum in one failure domain, treating a `Propose` timeout as a definite non-decision, acknowledging to a client before quorum durability — these are *operator and integrator* mistakes, made by people who correctly use a proven consensus library but wire it into their system incorrectly. The library guarantees consensus among its nodes; it cannot guarantee you deployed those nodes across failure domains, sized the cluster sensibly, or interpreted its acknowledgments correctly. So read these as a checklist for *operating and integrating* consensus, which is the role most engineers actually play.

1. **Confusing FLP's "cannot guarantee" with "cannot do."** FLP does not forbid consensus; it forbids a deterministic *guarantee* of termination under pure asynchrony. Systems terminate constantly in practice. Quoting FLP as "consensus is impossible" is the single most common error and leads to either paralysis or dismissing the theory entirely.

2. **Building failover on unilateral timeouts (split-brain).** "If I don't hear from the leader in 5s, I become leader" is a split-brain generator: during a partition, both sides time out and both promote. Leadership must be decided by a *quorum*, so at most one side can win.

3. **Using even-sized clusters.** A 4-node cluster tolerates the same 1 failure as a 3-node cluster but is more prone to election ties and costs more. Always prefer odd sizes (3, 5, 7) so majorities are unambiguous.

4. **Skipping the "adopt any possibly-decided value" step.** A new leader that imposes its own value without first learning what a quorum may already have accepted can contradict a prior decision. This is the #1 correctness bug in home-grown consensus; Paxos's prepare phase and Raft's up-to-date-log rule exist solely to prevent it.

5. **Not persisting durable state before replying.** In crash-recovery, a node that acknowledges a vote or an accept and then crashes *must* remember it after restart, or it can vote twice / accept conflicting values. Persist currentTerm/votedFor/log (or ballot/accepted) *before* responding.

6. **Assuming reliable, ordered, exactly-once delivery.** Consensus algorithms are designed assuming messages can be lost, duplicated, delayed, and reordered. Code that "works" only because the test network is perfect will fail in production. Design and test with fault injection.

7. **Treating "acknowledged to client" as "decided."** If you reply to a client before the value is durable on a quorum, a crash can un-decide it — violating uniform agreement from the client's perspective. Only treat a value as decided once a quorum has durably recorded it.

8. **Ignoring the determinism requirement in state machines.** RSM replicas that read the wall clock, use randomness, or iterate maps in nondeterministic order will silently diverge despite receiving the identical log. Thread nondeterministic inputs *through* the log.

9. **Confusing liveness stalls with safety bugs during incidents.** During a partition or overload, a *correctly* implemented consensus system *stalls* (minority can't progress). Operators unfamiliar with the theory sometimes "fix" this by forcing the minority to act — turning a benign liveness stall into a catastrophic safety violation.

10. **Expecting consensus to pick the "best" or "majority" value.** Consensus only guarantees *one legal* value, not a fair or majority one. Designs that assume "the majority preference wins" are relying on a property consensus does not provide.

11. **Forgetting that failure detectors are imperfect.** Timeout-based detection has false positives (suspecting live nodes) and false negatives (not yet suspecting dead ones). Algorithms must remain *safe* under any detector behavior and only rely on the detector for *liveness*.

12. **Running consensus on the hot path for high-throughput data.** Consensus adds at least one round-trip of latency and quorum coordination. Using it for every high-volume write (rather than for metadata, leadership, and low-rate coordination) creates a bottleneck; batch and pipeline, or keep bulk data out of the consensus path.

13. **Assuming a larger cluster is more available.** More voters means *higher* quorum size and thus *more* nodes required to make progress; a 7-node cluster needs 4 up, versus 2 for a 3-node cluster. Bigger clusters tolerate more failures but can have *lower* write availability and higher latency. Size for your actual fault and latency requirements.

14. **Placing a quorum in a single failure domain.** If a majority of voters sit in one rack, datacenter, or availability zone, then losing that domain loses the quorum and halts the cluster — even though a "majority of machines" arithmetic looked fine. Spread voters across independent failure domains so no single event can down a majority. This is where the independence assumption behind the compounding-reliability math (§2.2) actually gets earned or lost.

15. **Confusing a timeout on `Propose` with a definite non-decision.** A client timeout means *this caller stopped waiting*, not that no value was decided — the decision may land moments later. Treating a timeout as "definitely failed" and retrying elsewhere can cause duplicate effects. Make downstream operations idempotent and fenced so late-landing decisions and retries are both safe.

16. **Relying on the failure detector for safety.** Doing something unsafe on a mere *suspicion* (e.g., "I suspect the leader died, so I'll serve writes") produces split-brain when the suspicion is wrong. Suspicions may only *trigger* safe, quorum-protected procedures (start an election); they may never authorize an unsafe action directly.

---

## 9. Best practices & when to use vs. not

Good practice around consensus is mostly about two disciplines: *route every hidden agreement problem through a proven algorithm*, and *never trade away safety for liveness*. The guidance below distills the file into actionable rules.

The single most important best practice deserves stating up front and in bold, because it overrides all the nuance that follows: **do not implement consensus yourself for production.** This is not a lack of faith in your ability — it is the accumulated, hard-won consensus (pun intended) of the entire field, encoded in the AGENTS.md rule and in the scar tissue of a thousand postmortems. Consensus implementations are subtle enough that even expert teams ship bugs in them; the reference implementations (etcd, ZooKeeper, and mature libraries) have absorbed years of production stress, fuzzing, model-checking, and fixes that your fresh implementation has not. Use them. The place for a from-scratch implementation is *learning* (the exercises in §13, the Paxos and Raft files) — never a system real users depend on. If you remember one sentence from this section, remember that one.

### 9.1 Use consensus when...
- You need a *unique* leader/primary that survives failures without split-brain
- You need a replicated, totally-ordered log (replicated state machine)
- You need cluster membership / configuration to be agreed and durable
- You need atomic, cluster-wide decisions (commit/abort, sequence allocation)
- You need distributed locks or leases that are *safe* under crashes and partitions
- Correctness under partition and failure matters more than raw throughput

### 9.2 Do *not* reach for full consensus when...
- Eventual consistency is acceptable (use CRDTs, gossip, or last-writer-wins) — consensus is overkill and adds latency
- The data is high-volume and does not need total order (keep it off the consensus path; consensus only the metadata)
- A single, trusted, non-replicated component is acceptable for the use case (don't pay coordination cost for something that need not be fault-tolerant)
- You can decompose the problem so that only a tiny amount of state needs strong agreement (agree on a pointer/epoch, store bulk data elsewhere)

### 9.3 Tips
- **Never build your own consensus** for production; use etcd, ZooKeeper, Consul, or a well-tested Raft/Paxos library. The subtleties are too many and the failure modes too silent.
- **Choose odd cluster sizes** (3 for tolerating 1 failure, 5 for 2). Match size to your fault-tolerance *and* latency needs.
- **Persist durable state before replying** to any consensus RPC — this is non-negotiable for crash-recovery safety.
- **Keep bulk data off the consensus hot path.** Use consensus for leadership, config, and small metadata; replicate large data via cheaper mechanisms fenced by consensus-managed epochs.
- **Design for conditional liveness.** Expect stalls during partitions/overload; add backoff, jitter, admission control, and capacity headroom so the system stays in its "synchronous enough" regime.
- **Test with fault injection and a deterministic simulator.** Drop, duplicate, delay, and reorder messages; inject partitions, crashes, and clock skew; run under the race detector.
- **Instrument the escape conditions.** Alert on election churn, leadership changes, and quorum-loss — these are the observable symptoms of drifting out of partial synchrony.
- **Prefer idempotent, fenced operations** downstream so that at-least-once delivery around consensus decisions is safe.
- **Spread voters across failure domains** (racks, zones, regions) so no single event can down a majority; this is what earns the independence assumption behind consensus's reliability math.
- **Acknowledge to clients only after quorum durability** (e.g., `w: "majority"`), never after a single node, or a crash can un-decide an acknowledged write.
- **Separate detectors from safety:** suspicions may trigger safe quorum-protected procedures but must never authorize an unsafe action directly.

### 9.4 A decision checklist
When you face a coordination task, ask: (1) *Does this decision need to be the same on every node?* If no, you may not need consensus at all. (2) *Must it survive failures?* If no, a single component may suffice. (3) *Can I minimize the state under consensus* to just an epoch/pointer, keeping bulk data elsewhere? (4) *Which proven system fits* (etcd/ZooKeeper/library), rather than building my own? (5) *What happens during a partition* — does my design stall safely (good) or split-brain (fatal)? Walking this checklist routinely converts a vague "we need coordination" into a concrete, safe design.

### 9.5 Reading the numbers back

After deploying a consensus-backed system, a handful of metrics tell you whether it is living in its healthy (partially-synchronous) regime or drifting toward the asynchronous regime where liveness lapses. *Leadership changes per hour*: a stable system changes leaders rarely (only on genuine failures or deploys); frequent churn signals timeouts firing spuriously — your election timeout is too tight relative to real network delay, or the cluster is overloaded. *Quorum-loss events*: any period where a majority could not be assembled is a liveness outage; correlate with partitions and node failures. *Commit latency distribution*: the tail (p99) reveals when the quorum round-trip is slow, often due to a lagging follower or cross-region traffic. *Log-replication lag per follower*: a follower falling far behind is a future election risk (it cannot win, and if it becomes the only survivor, data is at risk). Reading these numbers turns your consensus layer from a black box into an observable system whose health you can reason about — and it lets you catch the drift out of partial synchrony *before* it becomes an outage.

### 9.6 When to reach for Byzantine tolerance

A specific "when to use vs. not" worth calling out: **do not pay for Byzantine fault tolerance unless you actually face Byzantine faults.** BFT protocols (PBFT, Tendermint, HotStuff) require more nodes (3f+1), more messages (often O(n²) per decision), cryptographic signatures, and far more implementation complexity than crash-tolerant consensus. That cost is justified when participants may be *malicious or mutually distrusting* — cross-organization systems, public blockchains, systems facing untrusted operators. It is *not* justified for a cluster of machines you own and administer, where the realistic failure modes are crashes, partitions, and slowness, not lying. Reaching for BFT "to be safe" when crash tolerance suffices is a common over-engineering mistake that multiplies cost and latency for a threat that is not present. Match the failure model to your actual adversary.

---

## 10. Glossary

The terms below recur constantly in distributed-systems papers, documentation, incident postmortems, and design discussions. Aim not merely to recognize each definition but to attach a picture and a concrete example to it — a term you can recite but not *use* in a design conversation is not yet yours. Many of these terms will reappear, unchanged, in every subsequent Phase 4 file.

| Term | Definition |
|---|---|
| **Consensus** | Agreement by a set of processes on a single value despite failures and asynchrony |
| **Agreement** | Safety property: no two correct processes decide different values |
| **Validity** | Safety property: the decided value was proposed by some process |
| **Termination** | Liveness property: every correct process eventually decides |
| **Integrity** | Each process decides at most once; the decision is irrevocable |
| **Safety** | "Nothing bad ever happens" — violations are catastrophic and often silent |
| **Liveness** | "Something good eventually happens" — violations are stalls, recoverable |
| **FLP impossibility** | No deterministic async algorithm guarantees consensus with even one crash fault |
| **Bivalent configuration** | A global state from which both decision outcomes are still reachable |
| **Univalent (0/1-valent)** | A configuration whose outcome is already locked to one value |
| **Synchronous model** | Known bounds on message delay and process speed; perfect failure detection |
| **Asynchronous model** | No timing bounds; crash and slowness are indistinguishable |
| **Partial synchrony** | Async until an unknown GST, after which timing bounds hold |
| **GST (Global Stabilization Time)** | The unknown time after which a partially-synchronous system behaves synchronously |
| **Quorum** | A set of nodes (usually a majority) required to make a decision |
| **Quorum intersection** | The property that any two quorums share at least one member |
| **Crash-stop / crash-recovery** | Failure models: halt forever vs. halt-and-possibly-restart |
| **Byzantine fault** | Arbitrary, possibly malicious, faulty behavior |
| **Failure detector** | An oracle that (imperfectly) reports which processes have crashed |
| **⋄S / ⋄W** | Eventually-strong/weak failure detectors; the weakest that solve consensus |
| **Atomic (total-order) broadcast** | Deliver messages to all in the same order; equivalent to consensus |
| **Replicated state machine (RSM)** | Identical replicas kept in sync by applying the same ordered log |
| **Split-brain** | Two subsets each believe they are authoritative; a safety catastrophe |
| **Epoch / term / ballot** | A monotonic logical clock for leadership, used to fence stale leaders |
| **Uniform consensus** | Even faulty (soon-to-crash) processes must not decide inconsistently |
| **Two Generals Problem** | Proof that reliable agreement is impossible over a lossy channel |
| **Ben-Or** | A randomized asynchronous consensus algorithm terminating with probability 1 |
| **Single-decree consensus** | Agreeing on one value once (the pure problem; basic Paxos) |
| **Multi-decree consensus** | Agreeing on a stream of values (a log); Multi-Paxos, Raft |
| **Stable storage** | Durable state surviving crash-restart; required for crash-recovery safety |
| **Phi-accrual detector** | A failure detector outputting a continuous suspicion level from heartbeat statistics |
| **CAP theorem** | Under partition, choose consistency or availability, not both |
| **PACELC** | If Partition: A or C; Else: Latency or Consistency |
| **TrueTime** | Spanner's bounded-uncertainty clock enabling global external consistency |
| **Determinism (RSM)** | Handlers must be pure functions of (state, command) or replicas diverge |
| **Write concern** | How many replicas must acknowledge before a write is "done" (e.g., majority) |
| **Livelock** | Repeated interference (e.g., dueling coordinators) preventing progress without any crash |

---

## 11. Further reading

- **Fischer, Lynch & Paterson (1985), *Impossibility of Distributed Consensus with One Faulty Process*** — The FLP paper. Short, rigorous, essential; the source of the bivalence argument.
- **Lamport (1998), *The Part-Time Parliament*** and **(2001) *Paxos Made Simple*** — The consensus solution; read Simple first.
- **Dwork, Lynch & Stockmeyer (1988), *Consensus in the Presence of Partial Synchrony*** — Formalizes the model that real systems use to escape FLP.
- **Chandra & Toueg (1996), *Unreliable Failure Detectors for Reliable Distributed Systems*** — Failure-detector classes and the consensus↔atomic-broadcast equivalence.
- **Chandra, Hadzilacos & Toueg (1996), *The Weakest Failure Detector for Solving Consensus*** — Proves ⋄W is the exact price of consensus.
- **Ben-Or (1983), *Another Advantage of Free Choice*** — The randomized escape from FLP.
- **Schneider (1990), *Implementing Fault-Tolerant Services Using the State Machine Approach*** — The RSM survey; the master application of consensus.
- **Lamport (1978), *Time, Clocks, and the Ordering of Events in a Distributed System*** — Foundational ordering; the RSM idea's origin.
- **Kleppmann, *Designing Data-Intensive Applications*, Chapter 9** — The best modern, practitioner-oriented treatment of consensus and its impossibility.
- **Cachin, Guerraoui & Rodrigues, *Introduction to Reliable and Secure Distributed Programming*** — Rigorous textbook covering abstractions, detectors, and consensus variants.

Read *Paxos Made Simple* and Kleppmann's Chapter 9 first for intuition; then FLP for the impossibility; then Dwork–Lynch–Stockmeyer and Chandra–Toueg to understand precisely how real systems escape. Save the Cachin textbook for when you want the full formal treatment of the abstraction hierarchy.

A note on how to read the FLP paper itself, since it intimidates many first-time readers. The paper is short (roughly ten pages) but dense, and the payoff is entirely in the bivalence lemmas of §3. On a first pass, read the introduction and the *statement* of the main theorem, skim the model formalization, and focus your energy on understanding Lemma 1 (an initial bivalent configuration exists) and Lemma 2 (bivalence can be preserved) at the level of the intuition given in *this* file's §3.3 — do not get lost in the notation. On a second pass, work through the commutativity argument in Lemma 2 carefully, ideally with pencil and paper, drawing the small "diamond" of two commuting steps and seeing why one process being crashable breaks it. Very few people absorb FLP in one reading; treat it as a paper to revisit, and use the informal account here as scaffolding for the formal one. The effort is worth it: FLP is one of a small handful of results whose *proof technique* (bivalence, indistinguishability, adversarial scheduling) recurs throughout the theory of distributed computing, so learning it deeply pays dividends far beyond this one theorem.

---

## 12. Test your understanding

Work these before peeking. The conceptual questions test the *why*, the applied questions the *how*, and the interview questions rehearse crisp out-loud explanations. Resist the urge to peek at answers before committing to your own — the struggle to articulate an answer is where the understanding solidifies, and consensus in particular rewards the discipline of reasoning through failure cases yourself before checking.

### Conceptual questions
1. State the three core consensus properties and classify each as safety or liveness.

<details><summary>Answer</summary>
Agreement (no two correct processes decide differently) and validity (the decision was proposed) are safety properties. Termination (every correct process eventually decides) is a liveness property. Integrity (decide at most once) is also a safety property. FLP says termination cannot be *guaranteed* asynchronously; safety can always be preserved.
</details>

2. Exactly what does the FLP result claim, and what does it *not* claim?

<details><summary>Answer</summary>
It claims that no *deterministic* algorithm in a *fully asynchronous* system can *guarantee* consensus (all three properties) in *every* execution when even *one* process may crash. It does *not* claim consensus is impossible in practice, that it usually fails, or that reliable systems can't be built — algorithms terminate routinely; non-termination requires an adversarial infinite scheduling that essentially never occurs naturally.
</details>

3. Why can a majority quorum never "forget" a decided value?

<details><summary>Answer</summary>
Because any two majorities of the same set must intersect in at least one node (m + m > n forces overlap). A value accepted by one majority is remembered by that overlap node, which any later majority-based operation must contact, forcing later proposers to learn and preserve the earlier value. Quorum intersection is the entire safety basis.
</details>

4. Explain the indistinguishability at the heart of asynchronous consensus.

<details><summary>Answer</summary>
In an asynchronous system there is no bound on message delay, so a silent process might have crashed or might merely be slow — and no amount of waiting can tell you which. This indistinguishability lets the FLP adversary keep the system undecided by delaying the decisive message, and every escape route (timeouts, detectors, randomization) works by partially breaking this indistinguishability.
</details>

### Applied questions
5. You have a 6-node cluster. How many failures does it tolerate, and why is 5 or 7 better?

<details><summary>Answer</summary>
A 6-node cluster has majority = 4 and tolerates ⌊(6−1)/2⌋... actually it tolerates 2 failures (losing 2 leaves 4 = majority; losing 3 leaves 3, not a majority). A 5-node cluster *also* tolerates 2 but with a smaller quorum (3) — cheaper and faster — and 7 tolerates 3. The even 6 costs more than 5 without added tolerance and increases tie risk; prefer odd sizes.
</details>

6. During a network partition, one side of your quorum-based system stops accepting writes. Is this a bug?

<details><summary>Answer</summary>
No — it is correct behavior. Only the side with a majority can form a quorum and make progress; the minority side *must* refuse writes to avoid split-brain. This is the system sacrificing liveness on the minority to preserve safety everywhere. "Fixing" it by letting the minority proceed would cause a split-brain safety violation.
</details>

7. How would you build total-order broadcast from a consensus primitive?

<details><summary>Answer</summary>
Run one consensus instance per sequence slot: instance i decides which message is delivered i-th. Every node processes slots in numeric order, so all nodes deliver the identical sequence — total order. This is exactly the Multi-Paxos/Raft log structure, and it demonstrates the consensus ⇔ atomic-broadcast equivalence.
</details>

### Interview questions
8. A candidate says "we'll use heartbeats and promote a standby if the primary is silent for 10 seconds." What's wrong, and how do you fix it?

<details><summary>Answer</summary>
This is a split-brain generator: during a partition both the primary and standby lose contact and both consider themselves active — two primaries accepting writes. The fix is to make promotion require a *quorum* (route leadership through consensus, e.g., a lease granted by an etcd/ZooKeeper majority) so at most one side can win, and to add *fencing tokens* so a deposed primary's late writes are rejected downstream.
</details>

Additional applied question:

9. Your service reads the wall clock inside its command handler. Why might two replicas of a replicated state machine diverge, and how do you fix it?

<details><summary>Answer</summary>
Two replicas apply the same log entry at slightly different real times, so `time.Now()` returns different values, producing different state transitions — silent divergence despite an identical log. The fix is determinism: the leader captures the timestamp (and any random seeds) *once* and writes it *into the log entry*, so every replica applies the exact same value. Generally, RSM handlers must be pure functions of (state, logged command); no wall clock, no randomness, no nondeterministic iteration order, no external calls.
</details>

### Interview questions (continued)

10. Explain the difference between safety and liveness to a colleague, using a distributed lock as the example.

<details><summary>Answer</summary>
Safety for a lock: at most one client ever holds it (mutual exclusion) — "nothing bad happens." Liveness: a client that wants the lock eventually gets it — "something good eventually happens." A partition can force you to sacrifice liveness (a client waits, blocked) to preserve safety (never grant two holders). The unforgivable failure is the reverse — granting two holders to keep things "moving." Safety is absolute; liveness bends under bad conditions.
</details>

### Advanced / stretch
11. Sketch why every step from a bivalent configuration can be made to preserve bivalence (the crux of FLP's Move 2), including the role of commutativity and the single permitted crash.
12. Explain why ⋄W is the *weakest* failure detector that solves consensus, and what "weakest" means precisely (hint: reducibility between detectors).
13. Contrast uniform and non-uniform consensus and give a concrete scenario where the difference is observable to a client.
14. Prove that with n = 2f nodes (an even split), a partition can leave two halves each unable to distinguish itself from the surviving majority — and explain why odd sizes avoid this.

---

## 13. Hands-on exercises

Reading about consensus builds recognition; implementing it builds understanding. Do these in Go (preferred) or Python, with a deterministic simulator and fault injection, and run concurrency code under `-race`. The exercises progress from a single verification function to a full partition-aware playground; each includes a "why this matters" note tying it to real practice. Treat any disagreement between your implementation and your expectations as a puzzle to solve, not a nuisance — in consensus, those disagreements are almost always where the subtle safety lessons live.

### Exercise 1 — Starter: The consensus property checker
Write a function that, given a log of `(process, decided_value)` events and the set of proposed values, verifies agreement, validity, and integrity. Feed it both valid and deliberately-broken traces.

*Why this matters:* Encoding the properties as executable checks forces you to state them precisely and gives you a reusable oracle for testing any consensus implementation you build later. Extend it to check *uniform* agreement (include soon-to-crash processes) and observe how the check tightens.

### Exercise 2 — Intermediate: Simulate the FLP adversary
Take the §7 simulation and generalize the scheduler into a pluggable interface. Implement a *fair* scheduler (every message eventually delivered), an *adversarial* scheduler (always delays the message that would form a quorum), and a *random* scheduler. Measure decision rates over many seeds.

*Why this matters:* Building the adversary yourself converts FLP from an abstract theorem into something you can watch happen. Extend it to add a timeout that lets a stalled process advance the round, and observe how a tiny bit of synchrony restores termination — a hands-on demonstration of escaping FLP via partial synchrony.

### Exercise 3 — Intermediate: Ben-Or randomized consensus
Implement Ben-Or (§5.6) for binary consensus with n=5, f=2, in a fully asynchronous simulator (no timeouts). Verify it decides with probability 1 across many random seeds and never violates agreement.

*Why this matters:* Ben-Or is the cleanest illustration that randomization defeats the FLP adversary. Instrument the number of rounds to termination and plot its distribution — you will see the "expected constant, unbounded worst case" character that distinguishes randomized from deadline-based liveness.

### Exercise 4 — Advanced: Consensus → replicated key-value store
Build a tiny replicated state machine: a key-value store where every `SET`/`DELETE` goes through a per-slot consensus instance (use a simplified single-decree Paxos or a leader+quorum protocol). Show that all replicas reach identical state after applying the agreed log, even with injected crashes and message reordering.

*Why this matters:* This is the master application of consensus — turning agreement on a log into a fault-tolerant service. Pay special attention to the *determinism* requirement: try adding a handler that reads the wall clock and watch replicas diverge, then fix it by threading the timestamp through the log.

### Exercise 5 — Project: A partition-aware consensus playground
Build an interactive simulator with a controllable network (drop/delay/partition), crash/restart of nodes, and a visualization of each node's decided value and current epoch/term. Demonstrate: (a) safe stall under partition, (b) recovery after heal, (c) a *deliberately broken* variant (skip the "adopt existing value" step) that split-brains — and prove your correct version does not.

*Why this matters:* Seeing safety preserved through partitions and leader changes — and seeing the broken variant split-brain on the same schedule — cements the single most important lesson of the file: safety is never negotiable, and the "learn before you decide" step plus quorum overlap are what buy it. This playground doubles as a test harness for the Paxos and Raft files that follow.

### Exercise 6 — Bonus: Model-check a consensus invariant
Write a small model of single-decree consensus (in a model checker like TLA+, or a hand-rolled state-space explorer in Go/Python) and have it exhaustively verify *agreement* across all interleavings of message deliveries and one crash. Then deliberately break the "adopt existing value" step and watch the checker find a counterexample.

*Why this matters:* Model checking is how the correctness of real consensus protocols is established (Raft, Paxos, and many production systems have TLA+ specs). Building even a tiny checker teaches you to think in terms of the *state space* of executions rather than a single happy path, and finding a machine-generated counterexample to a *broken* variant is a visceral lesson in how a subtle omission produces a safety violation under a specific, non-obvious interleaving you would never have found by hand. This exercise connects the informal reasoning of this file to the formal-methods practice that keeps production consensus honest.

---

## 14. Common misconceptions

The misconceptions below trip up even experienced practitioners, usually because each is a *half-truth* — plausible enough to survive casual scrutiny, wrong enough to cause outages. The ❌/✅ format contrasts the tempting wrong belief with the correct nuance. Read them slowly; if any "wrong" version sounds reasonable to you, that is precisely the belief most worth correcting, because it is the one likeliest to lead you into a split-brain or a data-loss incident.

### Misconception 1: FLP means consensus is impossible
- ❌ **Wrong:** The FLP result proves you cannot solve consensus in a distributed system.
- ✅ **Right:** FLP proves no *deterministic* algorithm can *guarantee* termination in a *fully asynchronous* system with even one crash. Consensus is solved constantly in practice using partial synchrony, failure detectors, or randomization; only the unconditional worst-case guarantee is impossible.

### Misconception 2: Consensus picks the majority-preferred value
- ❌ **Wrong:** Consensus tallies proposals and decides whichever value most processes proposed.
- ✅ **Right:** Consensus guarantees only that all correct processes decide *one legal* (proposed) value — not the most popular, not the "fairest." A leader typically imposes its own value; safety machinery just ensures everyone agrees on it.

### Misconception 3: A held lease/leadership means you're still the leader
- ❌ **Wrong:** Once granted leadership, you remain leader until you voluntarily give it up.
- ✅ **Right:** A GC pause, partition, or clock skew can cause your lease to expire and a new leader to be elected while you still *believe* you lead. This is why every leader-authored action must carry an epoch/term, and why downstream resources must fence out stale epochs.

### Misconception 4: More nodes always means higher availability
- ❌ **Wrong:** Adding voters to a consensus cluster makes it more available.
- ✅ **Right:** More voters means a *larger* quorum is required for progress. A 7-node cluster needs 4 up to make progress (vs. 2 for a 3-node cluster). Bigger clusters tolerate more failures but can have *lower* write availability and higher latency. Size deliberately.

### Misconception 5: A stall during a partition is a bug to be fixed by forcing progress
- ❌ **Wrong:** If the minority side can't accept writes during a partition, override the quorum requirement so it can.
- ✅ **Right:** The stall is *correct* — it prevents split-brain. Forcing the minority to proceed converts a benign, recoverable liveness stall into a catastrophic, often unrecoverable safety violation (two divergent histories). Never trade safety for liveness.

### Misconception 6: Consensus and atomic commit (2PC) are the same thing
- ❌ **Wrong:** Two-phase commit is just consensus applied to transactions.
- ✅ **Right:** They are different problems with different requirements. Consensus decides *some* proposed value and tolerates minority failures (2f+1 survives f). Atomic commit requires *unanimity* — every participant must agree to commit, and any single participant can veto with an abort — and classic 2PC *blocks* if the coordinator fails at the wrong moment (it is not fault-tolerant without extra machinery like 3PC or a consensus-backed coordinator). Conflating them leads to expecting 2PC to survive failures it cannot.

### Misconception 7: If messages are eventually delivered, consensus is easy
- ❌ **Wrong:** FLP relies on messages being lost; with reliable (eventually-delivering) links, consensus is straightforward.
- ✅ **Right:** FLP assumes messages *are* eventually delivered (reliable links) — no message is lost, only arbitrarily delayed. The impossibility comes purely from *unbounded delay* making crash and slowness indistinguishable, not from loss. Reliable delivery does not rescue you; you also need a *timing* assumption (partial synchrony) or randomization.

---

## 15. Summary and connections

We began with diplomats in soundproof rooms and air-traffic control for a shared runway, and we can now see those analogies for what they are: intuition pumps for the two properties that govern everything — agreement (never two different words, never two planes on the runway) and termination (eventually *some* word, eventually *a* plane lands). Everything in between has been an elaboration of how to honor the first absolutely while recovering the second whenever the world permits.

The consensus problem is the theoretical heart of distributed systems, and everything in Phase 4 is a response to it. The problem is easy to *state* — agree on one value (agreement), a proposed one (validity), and eventually (termination) — and profound in its *difficulty*, captured by the FLP impossibility: in a fully asynchronous system with even one crash, no deterministic algorithm can guarantee all three. The resolution that the entire industry runs on is a single, disciplined trade: **safety is unconditional, liveness is conditional.** Real systems never violate agreement, and they make progress whenever the network is "synchronous enough" (partial synchrony after GST), using timeouts, failure detectors, or randomization to escape the impossibility.

The FLP impossibility, once feared as a barrier, is better seen as a *map* — it marks exactly where the hard boundary lies, so you know to add synchrony, a detector, or randomization to cross it, and never to promise what lies beyond. An engineer who has internalized FLP designs with clear eyes: safe always, live conditionally, and honest about which condition liveness depends on.

If you take away one organizing principle, let it be the *safety-versus-liveness* lens. Every design decision, every incident postmortem, every algorithm choice in this phase can be read through it: Paxos's prepare phase and Raft's up-to-date-log rule protect *agreement*; randomized election timeouts and rotating coordinators restore *termination*; quorum intersection is the mathematical device that makes safety *local and checkable*; and epochs/terms/fencing tokens are the reusable mechanism that keeps stale leaders from breaking safety. When you understand that these are all forced moves in the game of "keep safety absolute while recovering liveness whenever possible," the rest of Phase 4 becomes a series of variations on a theme rather than a pile of unrelated protocols.

Above all, remember that consensus is *agreement you can build on permanently* — and that permanence is exactly what makes it both indispensable and hard.

The connections forward are direct. **Paxos** (next) is the first proven-correct solution — its two phases *are* the "learn before you decide, then decide" structure hand-traced in §7b, made rigorous. **Raft** repackages the same guarantees for understandability, decomposing consensus into election, replication, and safety. **Coordination services** (ZooKeeper, etcd) productize consensus so you never have to build it yourself. **Distributed locks and fencing** apply it all and reveal that holding a lock is never enough — you also need the epoch/fencing-token mechanism first seen here in §5.9. And the *replicated state machine* framing (§1.5) is the thread that ties consensus to every fault-tolerant database, config store, and lock service you will ever use.

A final piece of advice: build the safety-vs-liveness habit deliberately. Every time you meet a new distributed protocol, ask "what is its safety property, what is its liveness property, and under what assumption does liveness hold?" The engineers who design the most robust systems and debug incidents fastest are the ones for whom "this stalled" and "this violated agreement" are instantly, categorically different thoughts — one an annoyance, the other an emergency. That reflex is the durable dividend of truly understanding the consensus problem.

To close, here is a compact "mental checklist" to carry into the rest of Phase 4 and into your own designs. When you see any coordination mechanism, run it through these questions: *What value are we agreeing on, and does it truly need cluster-wide agreement (or would eventual consistency do)?* *What is the quorum, and do all safety-critical quorums provably intersect?* *What durable state must survive a crash, and is it written before we reply?* *What is the epoch/term/fencing mechanism that stops a stale leader from causing split-brain?* *Under a partition, does the minority stall safely or split-brain?* *What is the liveness assumption (timeouts, randomization), and how do we keep it satisfied and observe when it lapses?* Every one of these questions traces directly to a concept in this file, and asking them reflexively is what separates engineers who *use* consensus safely from those who are surprised by it. The next files — Paxos, Raft, coordination services, locks and fencing — are, in a real sense, six increasingly concrete answers to these same six questions.

---

## 16. Notation / quick reference

Consistent notation prevents confusion. Throughout Phase 4: *n* is the number of processes/nodes; *f* is the number of tolerated failures; a *majority quorum* is ⌊n/2⌋ + 1; processes are pᵢ; proposed values are vᵢ and decided values dᵢ. Epochs/terms/ballots are monotonically increasing integers used to fence stale leaders.

The notation here is intentionally aligned with the classic papers so that when you open FLP, Paxos Made Simple, or the Raft paper, the symbols feel familiar. Where a specific protocol uses its own term (ballot, term, epoch), the §16.1 map translates it back to the common concept. Keep this reference nearby while reading the rest of Phase 4; the cognitive load of consensus is much lower when you are not simultaneously decoding each paper's private vocabulary.

- **n** — total number of processes/nodes in the consensus group.
- **f** — number of faulty processes tolerated; crash model needs n ≥ 2f + 1, Byzantine needs n ≥ 3f + 1.
- **majority(n)** — ⌊n/2⌋ + 1, the smallest quorum with the intersection property.
- **Agreement / Validity / Termination / Integrity** — the four correctness properties.
- **Safety / Liveness** — "nothing bad ever" / "something good eventually."
- **GST** — Global Stabilization Time; the unknown moment partial synchrony begins holding.
- **⋄S, ⋄W** — eventually-strong/weak failure detectors; the weakest that solve consensus.
- **bivalent / 0-valent / 1-valent** — configurations from which both / only-0 / only-1 outcomes are reachable.
- **epoch / term / ballot** — a monotonic leadership clock; stale epochs are fenced/rejected.
- **RSM** — replicated state machine: apply the same ordered log deterministically on every replica.

| Symbol / term | Meaning |
|---|---|
| n | number of nodes |
| f | tolerated failures |
| ⌊n/2⌋+1 | majority quorum size |
| GST | global stabilization time (partial synchrony) |
| ⋄S / ⋄W | eventually-strong / -weak failure detectors |
| pᵢ, vᵢ, dᵢ | process i, its proposal, its decision |
| bivalent | both outcomes still reachable (undecided) |
| epoch/term/ballot | monotonic leadership clock for fencing |

When reading papers, note that Paxos calls the leadership clock a *ballot number*, Raft calls it a *term*, ZooKeeper's Zab calls it an *epoch*, and the locking literature calls it a *fencing token* — all the same underlying idea. Translating an unfamiliar protocol's vocabulary into these common terms is the fastest way to see that, underneath, they are all solving the one consensus problem defined in this file.

### 16.1 The cross-protocol vocabulary map

Because Phase 4 spans several protocols that use different words for the same concepts, a translation table is invaluable. Keep it handy as you read the Paxos and Raft files; recognizing that a "ballot" and a "term" play the same role is half the battle in seeing past surface differences to the shared consensus core.

| Concept | Basic Paxos | Raft | Zab (ZooKeeper) | Locking |
|---|---|---|---|---|
| Leadership clock | Ballot / proposal number | Term | Epoch | Fencing token |
| Leader role | Distinguished proposer | Leader | Leader | Lock holder |
| Follower role | Acceptor | Follower | Follower/Observer | Waiter |
| One decision | Single decree | Log entry commit | Transaction (zxid) | Lock grant |
| Log of decisions | Multi-Paxos instances | Replicated log | Transaction log | (n/a) |
| Learn a decision | Learner | Apply committed entry | Deliver txn | Read resource |
| Establish leadership | Phase 1 (prepare) | Election (RequestVote) | Leader election + sync | Acquire |
| Replicate a value | Phase 2 (accept) | AppendEntries | Proposal + ACK | (n/a) |

### 16.2 Quick formulas

For fast reference during design and interviews: with *n* nodes under crash faults, a majority quorum is ⌊n/2⌋ + 1, the cluster tolerates ⌊(n−1)/2⌋ failures, and progress requires reaching that many nodes. For Byzantine faults, you need n ≥ 3f + 1 with quorums of 2f + 1. Under partition, at most one side holds a majority, so at most one side makes progress. A decision is "safe / decided" only once a quorum has *durably* recorded it. These handful of formulas, plus the safety-vs-liveness lens, are enough to reason correctly about the vast majority of consensus questions you will encounter.





