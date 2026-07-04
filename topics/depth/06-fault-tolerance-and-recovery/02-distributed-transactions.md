# 02 — Distributed Transactions

> **Mental model:** A distributed transaction is a wedding ceremony conducted across many rooms at once. The officiant (the coordinator) cannot simply pronounce the couple married; first every witness in every room must confirm they are ready and have signed the register in indelible ink (the *prepare* phase). Only after every single room reports "ready" does the officiant declare the marriage complete and instruct all rooms to make it final (the *commit* phase). If even one room says "I object," the whole ceremony is called off everywhere. The tragedy of the classical protocol is that if the officiant collapses in the doorway after collecting all the "ready" signatures but before announcing the verdict, everyone is left standing at the altar, pens in hand, unable to proceed and unwilling to leave — locked in an agonizing state of doubt.

> **A second analogy:** Think of a group of friends deciding whether to buy concert tickets together, where nobody wants to pay unless *everyone* pays. Two-Phase Commit is the cautious friend who first texts "are you all in? reply yes/no" and waits for every single reply before texting "great, everyone Venmo me now." A Saga is the opposite personality: each friend just buys their own portion immediately, and if someone later backs out, the others individually request refunds and undo their purchases one by one. The first approach guarantees nobody overpays but freezes if the organizer's phone dies; the second never freezes but briefly exists in a messy in-between state where some tickets are bought and others are being refunded.

### Prerequisites

- **Atomicity and the ACID properties** on a single node — you should understand what a local transaction, a commit, and a rollback mean before generalizing them across machines.
- **Write-ahead logging (WAL)** and durability — the idea that a decision is only real once it survives a crash by being flushed to stable storage.
- **Failure models** from file `01-failure-models-and-resilience-patterns.md` — crash-stop, crash-recovery, omission, and network partition failures, plus timeouts as the only detection primitive.
- **The impossibility results** — a working intuition for FLP impossibility (no deterministic consensus with one crash in a fully asynchronous system) and the CAP theorem (partition tolerance forces a choice between consistency and availability).
- **Basic message-passing concurrency** — RPC semantics, request/response, retries, and the difference between at-least-once and exactly-once delivery.
- **Consensus fundamentals** — a nodding acquaintance with Paxos or Raft, since fault-tolerant atomic commit is ultimately built on consensus.

### Builds toward

- **Consensus protocols** (Paxos, Raft, Viewstamped Replication) — you will see that atomic commit is *reducible* to consensus, and that the "single coordinator" of 2PC is exactly the single point of failure that consensus replaces.
- **Replicated state machines and linearizability** — distributed transactions are the write path that keeps replicated data consistent.
- **Recovery and durability** (file `03`) — the coordinator recovery log, participant redo/undo logs, and checkpointing all extend the WAL ideas here.
- **Event-driven architectures and workflow engines** — Sagas, choreography, and orchestration are the backbone of modern microservice data consistency (Temporal, Cadence, AWS Step Functions).
- **Exactly-once processing** in stream systems like Kafka, which reuses transactional commit ideas with idempotent producers and transactional offsets.

This chapter sits at the heart of fault tolerance because a transaction is the unit at which we promise consistency, and a *distributed* transaction is where that promise collides with the brutal realities of partial failure. We begin with what ACID means when the data lives on more than one machine, define the atomic commit problem formally, dissect Two-Phase and Three-Phase Commit including exactly why they block or diverge, then climb the ladder to Sagas, Try-Confirm-Cancel, and consensus-based commit. Throughout we favor two channels of understanding at once: the concrete message trace an engineer can debug, and the formal invariant a theoretician can prove.

A brief orientation on how to read the chapter for maximum retention: the protocols form a ladder, and each rung exists to fix a specific flaw in the rung below. 2PC is the base rung and blocks; 3PC tries to fix blocking and introduces divergence; sagas abandon strict atomicity to escape both, at the cost of isolation; TCC recovers some isolation via reservations; and consensus commit returns to strict atomicity while finally fixing blocking properly. Reading the chapter as this problem-fix-newproblem ladder, rather than as a flat catalog of unrelated techniques, is by far the most durable way to remember it — every protocol's reason for existing is the shortcoming of its predecessor.

---

## 1. What is it?

A **distributed transaction** is a single logical unit of work whose effects span two or more independent processes, each with its own local storage, such that the whole unit must appear to take effect atomically — all of it or none of it — despite the fact that the processes can crash independently and the network between them can drop, delay, duplicate, or reorder messages. The central technical challenge is not the "happy path" where everything succeeds; it is guaranteeing a *consistent global decision* (commit or abort) at every participant even when some participants or the coordinator fail at the worst possible moment. This section builds the concept from the ground up across twelve subsections, moving from the familiar single-node ACID guarantees to the protocols that attempt to preserve them across a network.

It is worth pausing on why this problem is genuinely hard rather than merely tedious. On a single machine, the operating system and the storage engine conspire to give you a shared fate: when the process commits, *all* its memory and *all* its disk pages share the same destiny, because they are governed by one instruction stream and one power supply. In a distributed setting there is no shared fate — node A can be humming along while node B is on fire, node A's clock can read a different time than node B's, and the wire between them can silently swallow the one message that would have told A what B decided. The absence of shared fate, shared memory, and shared time is precisely what converts a trivial local operation ("set the commit bit") into one of the deepest problems in computer science. Every protocol in this chapter is a strategy for manufacturing a *synthetic* shared fate out of unreliable messages and durable logs.

A second framing that will recur throughout: a distributed transaction is fundamentally an *agreement* problem dressed in the clothing of a *storage* problem. The storage part — writing redo/undo data, flushing logs — is well understood and locally solvable. The agreement part — getting everyone to concur on a single yes-or-no answer despite failures — is where the difficulty concentrates, and it is exactly the part that connects distributed transactions to the theory of consensus. Keeping these two aspects mentally separate (durable local storage versus fault-tolerant global agreement) is the single most useful analytical habit for reasoning about any commit protocol, and we will invoke it repeatedly as we dissect 2PC, 3PC, sagas, and consensus commit.

### 1.1 ACID across nodes: what breaks

On a single node, the ACID properties — Atomicity, Consistency, Isolation, Durability — are enforced by a single transaction manager that has total control over one WAL and one lock table. Atomicity is achieved by writing all changes to a log and then flipping a single commit bit; if the process crashes before the bit is set, recovery undoes the partial work, and if it crashes after, recovery redoes the committed work. The magic is that there is *one* authoritative decision point: the moment the commit record hits stable storage. Everything downstream of that instant is committed; everything before it can be safely rolled back. This single-writer, single-log arrangement makes atomicity almost trivial to reason about.

The moment you split the data across nodes, that single authoritative decision point vanishes. Now node A has its own log and node B has its own log, and there is no shared clock, no shared memory, and no shared commit bit. If node A flips its commit bit and node B crashes before flipping its own, you have a *partial commit*: half the transaction is durable and half is lost, violating atomicity in the most damaging way. Consistency, defined as the preservation of application invariants (e.g., "total money in the system is constant"), breaks precisely because those invariants often span nodes — the debit lives on A and the credit lives on B, and an invariant like conservation of money is only meaningful if both or neither happen.

Isolation is even harder across nodes. On one machine, two-phase locking or multiversion concurrency control (MVCC) can serialize transactions using a global lock manager or a global timestamp. Across machines, there is no global lock table and no global clock, so preventing anomalies like write skew or non-repeatable reads requires either distributed locking (expensive and deadlock-prone) or a distributed timestamp authority (Spanner's TrueTime, Calvin's deterministic ordering). Durability, finally, is the one property that survives the transition most gracefully — each node can still fsync its own log — but durability alone is worthless without atomicity, because durably committing *half* a transaction is a durable disaster.

To make the isolation difficulty concrete, consider two concurrent transactions that each move money between the same pair of accounts split across nodes A and B. On a single node, a lock manager serializes them: one acquires the row locks first, the other waits, and the schedule is trivially serializable. Across nodes, each transaction may grab the lock on A's row at node A and the lock on B's row at node B, but in *opposite orders*, producing a classic distributed deadlock that no single node can detect because each node sees only half the wait-for graph. Detecting and resolving such deadlocks requires either a global deadlock detector (which must itself gather wait-for edges from every node — an expensive, failure-prone aggregation) or timeout-based deadlock breaking (which sacrifices some transactions to timeouts and cannot distinguish a deadlock from mere slowness). This is one small illustration of how every mechanism that was "free" on a single node becomes a distributed problem in its own right once the data is partitioned.

The upshot is that the difficult ACID property in distributed systems is **Atomicity**, and the problem of achieving it has a name and a formal specification: the *atomic commit problem*. Everything in this chapter is, at bottom, a different strategy for solving or side-stepping that one problem. Some strategies (2PC, 3PC, consensus commit) attack it head-on and try to preserve strict atomicity. Others (Sagas, TCC) relax the requirement — they give up instantaneous atomicity and instead promise *eventual* atomicity through compensation, accepting a window in which the system is observably inconsistent.

### 1.2 The atomic commit problem

The **atomic commit problem** is the task of getting a set of processes, each of which has performed part of a transaction, to agree unanimously on a single outcome — `COMMIT` or `ABORT` — such that the outcome is honored durably by every process. It is deceptively similar to consensus, but with an extra twist: the decision is *not* free. A single participant's veto must force `ABORT`, whereas plain consensus lets any proposed value win. This asymmetry — one "no" outweighs all "yeses" — is what distinguishes atomic commit from generic agreement and is the source of its particular difficulty.

**Formal definition (Atomic Commitment properties AC1–AC5):** Let each participant cast a vote in {`Yes`, `No`} and reach a decision in {`Commit`, `Abort`}. A correct atomic commit protocol satisfies:

- **AC1 (Uniform Agreement):** All participants that reach a decision reach the *same* decision. No two participants decide differently, ever, including after recovery.
- **AC2 (Integrity / Non-triviality):** A participant decides at most once, and the decision is irrevocable — once `Commit` is decided it can never become `Abort` and vice versa.
- **AC3 (Validity / Abort-Validity):** If *any* participant votes `No`, or if any failure occurs that prevents unanimous readiness, then the only permissible decision is `Abort`.
- **AC4 (Commit-Validity):** If *all* participants vote `Yes` and no failure occurs, then the decision must be `Commit`. (This rules out the trivial protocol that always aborts.)
- **AC5 (Termination / Non-blocking, when achievable):** Every non-faulty participant eventually reaches a decision. A *non-blocking* protocol guarantees termination even in the presence of failures; a *blocking* protocol may leave correct participants waiting indefinitely for a failed process to recover.

The tension between AC5 and the FLP impossibility result is the whole story of this chapter. AC1 and AC2 are *safety* properties (nothing bad happens — no disagreement, no reversal). AC5 is a *liveness* property (something good eventually happens — everyone decides). FLP tells us we cannot have both guaranteed safety and guaranteed liveness in a fully asynchronous system with even one crash failure. Two-Phase Commit chooses safety and sacrifices liveness (it can block). Three-Phase Commit tries to reclaim liveness by assuming a synchronous network, and shatters when that assumption is false. Consensus-based commit reclaims liveness by tolerating a minority of failures through replication, at the cost of more messages and more machines.

It is illuminating to note precisely *how* atomic commit is harder than plain consensus, because the difference explains why you cannot simply "run Raft" and be done. In generic consensus, the agreed value may be *any* value some process proposed — the protocol is free to pick a winner. In atomic commit, the value is *constrained* by the votes: AC3 says a single `No` must produce `Abort`, and AC4 says unanimous `Yes` (absent failure) must produce `Commit`. This validity constraint means the "proposal" is not free; it is a function of inputs collected from every participant, and a failure to collect a participant's input must be interpreted conservatively as a `No`. That is why atomic commit protocols always have a *voting* round that plain consensus lacks: they must gather the constrained inputs before agreement can even begin. Consensus is the tool used to *agree* on the collected outcome, but the collection-and-validity structure sits on top of it, which is exactly the architecture of Paxos Commit in §1.12.

A further subtlety worth internalizing early is the distinction between a *unilateral abort* and a *coordinated abort*. Before a participant votes `Yes`, it retains full autonomy and may abort its own work at any moment for any reason — a constraint violation, a deadlock victimization, a resource shortage — and this unilateral abort is always safe because AC3 guarantees the global outcome will be `Abort` anyway. The instant a participant votes `Yes`, however, it *surrenders* that autonomy and enters a subordinate role in which only the coordinator (or a recovery process acting on the coordinator's behalf) may decide its fate. This one-way surrender of autonomy at the moment of the `Yes` vote is the pivotal event in the life of every 2PC participant, and understanding it is the key to understanding both the prepared state and the blocking problem that follows from it.

### 1.3 Two-Phase Commit: the prepare (voting) phase

**Two-Phase Commit (2PC)** is the canonical protocol and the one you will meet in practice most often (it underlies the XA standard, JTA, and many message brokers). It designates one process as the **coordinator** (also called the transaction manager) and the rest as **participants** (resource managers). The protocol proceeds in exactly two round trips. Phase 1 is the *prepare* or *voting* phase: the coordinator sends a `PREPARE` message to every participant, asking, in effect, "Are you able and willing to commit your part of this transaction, and will you promise never to change your mind?"

When a participant receives `PREPARE`, it does something momentous and often underappreciated: it moves into the **prepared** (or "ready") state, which means it must be able to *either* commit or abort on command, forever, regardless of subsequent crashes. To make that promise durable, the participant writes a **prepare record** to its own write-ahead log and flushes it to stable storage *before* replying. This log record contains enough information (the redo and undo data for its local changes) to complete the transaction either way after a crash. Only after that flush completes does the participant reply `Yes` (vote to commit) or, if it cannot commit for any reason — a constraint violation, a deadlock, insufficient resources — it replies `No` and may unilaterally abort its own local work immediately, because AC3 guarantees the global decision will be `Abort` anyway.

The prepared state is the crux of 2PC's power and its peril. Its power: a prepared participant has surrendered its autonomy — it can no longer decide on its own to abort (having voted `Yes`), so the coordinator can safely count on it. Its peril: to keep that promise, the participant must *hold all its locks* on the affected data for the entire duration until it learns the outcome. Those locks block every other transaction that touches the same rows. If the coordinator is slow or crashed, the prepared participant is stuck holding locks with no authority to release them — this is the **uncertainty window**, and it is the single most important operational hazard of 2PC.

The coordinator, meanwhile, collects votes. If it receives `Yes` from *every* participant, it has achieved the precondition for AC4 and will move to commit. If it receives even one `No`, or if any participant fails to answer within a timeout, it will move to abort per AC3. Crucially, before the coordinator can be considered to have "decided," it too must make its decision durable — but that durability step belongs to Phase 2, discussed next.

There is a temporal asymmetry in the prepare phase that rewards careful thought. From the coordinator's perspective, the prepare phase is a *fan-out then fan-in*: it broadcasts `PREPARE` to N participants and then waits for up to N replies, applying a timeout to bound the wait. The latency of the phase is therefore governed by the *slowest* participant (or the timeout, whichever comes first), which is the classic tail-latency amplification of distributed systems — a transaction touching ten participants is only as fast as the slowest of the ten, and the probability that at least one is slow grows with N. This is a quiet but important reason distributed transactions favor few participants: not only does each additional participant add a failure mode, it also raises the expected latency by exposing the transaction to more tail events. Practitioners who profile 2PC-heavy systems almost always find that the prepare phase's wait-for-slowest behavior dominates the latency budget.

### 1.4 Two-Phase Commit: the commit phase and logging

Phase 2 is the *decision* or *commit* phase. Having tallied the votes, the coordinator first writes its decision to *its own* write-ahead log and flushes it. This log flush is the true, singular, atomic moment of the entire distributed transaction — the distributed analogue of flipping the single commit bit on one node. The instant the `COMMIT` record is durable in the coordinator's log, the transaction is *logically committed*, even if not a single participant has heard about it yet. If the coordinator crashes one microsecond after this flush, recovery will read the log, see the `COMMIT` decision, and re-drive the outcome to all participants. Conversely, if the coordinator crashes one microsecond *before* the flush, recovery will find no decision and safely presume abort.

After logging its decision, the coordinator broadcasts `COMMIT` (or `ABORT`) to every participant. Each participant, upon receiving the decision, completes its side: it writes a commit (or abort) record to its own log, makes the changes permanent (or rolls them back), *releases all its locks*, and then sends an `ACK` back to the coordinator. The lock release is the moment the uncertainty window closes for that participant and normal service resumes for other transactions touching those rows. Once the coordinator has collected `ACK`s from all participants, it knows the outcome has been fully propagated and durably applied everywhere, so it may write an `END`/`FORGET` record and garbage-collect the transaction's log entries.

The logging discipline is not incidental — it *is* the protocol. Consider the precise ordering of forced log writes: a participant must force its prepare record *before* voting `Yes`; the coordinator must force its commit record *before* sending any `COMMIT` message; a participant must force its commit record *before* acknowledging. Violating any of these orderings breaks atomicity under a well-timed crash. For example, if a participant sent `Yes` before forcing its prepare record and then crashed, upon recovery it would have no memory of the transaction, might unilaterally abort, and yet the coordinator (having counted its `Yes`) might commit — a direct violation of AC1. The forced-log-before-message rule is the load-bearing invariant.

**Formal invariant (2PC durability ordering):** For every participant `p` and coordinator `c`: `force(prepare_p) → send(Yes_p)`, and `force(decision_c) → send(decision_c → p)`, and `force(outcome_p) → send(Ack_p)`, where `→` denotes happens-before. Under these orderings, any crash leaves the surviving log sufficient to reconstruct a globally consistent decision. This is why 2PC is sometimes called a *presumed nothing* protocol in its basic form: every state transition is explicitly logged so recovery never has to guess.

It helps to count the *forced* (fsync'd) log writes in a bare, unoptimized commit, because each forced write is a durable-storage round trip that costs milliseconds and dominates the protocol's cost. In the commit case with N participants there are 2N + 1 forced writes on the critical path: each participant forces its prepare record (N writes) and later its commit record (N writes), and the coordinator forces its single decision record (1 write). Plus there are 2N messages in each direction across the two phases. This accounting is precisely why the optimizations of §1.6 — presumed-abort to eliminate abort-path writes, read-only votes to drop participants entirely — exist: they attack the forced-write and message counts that make naive 2PC expensive. When you see a system that "uses 2PC," it is almost always using presumed-abort 2PC with the read-only optimization, not the textbook bare protocol, precisely because the bare protocol's I/O cost is punishing under load.

A worthwhile mental exercise is to enumerate the recovery decision table the coordinator consults after a crash, because it makes the logging discipline's payoff explicit. If the coordinator's log contains a `COMMIT` record but no `END`/`FORGET`, recovery re-drives Phase 2 (resend `COMMIT`, await acks). If it contains an `ABORT` record (in the non-presumed-abort variant), recovery resends `ABORT`. If it contains a decision *and* an `END` record, the transaction is fully resolved and recovery ignores it. And if it contains no record at all for a transaction that a participant later asks about, presumed-abort answers `ABORT`. Every branch of this table is unambiguous *because* the forced-write ordering guaranteed that the log state on stable storage is always a truthful, if possibly incomplete, snapshot of how far the protocol progressed. The discipline is what turns "we crashed at some unknown point" into "we crashed at a point our log records, and the record tells us what to do."

### 1.5 The blocking problem and the uncertainty window

Here is the fundamental, provable limitation of 2PC: **it is a blocking protocol.** Consider a participant that has voted `Yes` and is now in the prepared state, waiting for the coordinator's decision. Suppose the coordinator crashes *after* collecting all votes but *before* sending any decision message (and before, or after, forcing its own decision — the participant cannot tell which). The prepared participant is now in the **uncertainty window**: it has irrevocably promised to obey the coordinator, so it *cannot* unilaterally commit (maybe someone voted `No` that it didn't know about) and it *cannot* unilaterally abort (maybe everyone voted `Yes` and the coordinator committed). It can only wait. And it must keep holding its locks the entire time.

This is not an implementation flaw that a cleverer engineer could fix; it is an inherent property proven in the classic result: **no atomic commit protocol can be non-blocking if communication failures (or coordinator failures with lost state) are possible.** The prepared participant genuinely lacks the information to decide, and the only entity that had that information — the coordinator — is gone. If the coordinator's disk is also lost, the transaction may be *permanently* undecidable, requiring human intervention (a DBA manually forcing commit or abort, hoping to guess right). This is why production DBAs dread "in-doubt transactions": they are XA transactions frozen in the uncertainty window, holding locks, sometimes for hours, until an operator resolves them by hand.

The uncertainty window has a precise beginning and end. It *begins* for a participant the moment it forces its prepare record and votes `Yes` — from that instant it has given up autonomy. It *ends* the moment it learns the decision (from the coordinator, from a recovering coordinator, or from a peer via cooperative termination). The width of this window in the happy path is one message round trip plus one log flush — milliseconds. But in the failure path, its width is unbounded: it lasts until the coordinator recovers. During the entire window, the participant's locks are held, so the practical cost of the window is *reduced concurrency and potential cascading stalls* across every transaction that contends for the same data.

A partial mitigation is the **cooperative termination protocol** (also called the *termination protocol*). When a prepared participant times out waiting for the coordinator, instead of blocking forever it can ask its *peers*: "Do any of you know the decision?" If some peer has already received `COMMIT` or `ABORT` from the coordinator, it can relay the decision, unblocking the questioner. This helps when the coordinator sent the decision to *some* but not all participants before crashing. But it does not help in the worst case: if the coordinator crashed before telling *anyone*, then no peer knows, and every prepared participant remains blocked. Cooperative termination narrows the practical blocking window but cannot eliminate the theoretical one.

For cooperative termination to be possible at all, each participant must know the identities of its *peers*, not merely the coordinator — which means the coordinator must include the participant list in the `PREPARE` message so that a stranded participant knows whom to poll. This is an easily overlooked implementation detail with outsized importance: a 2PC implementation that tells each participant only "here is your work" but not "here are the others in this transaction" has quietly disabled cooperative termination and doomed its participants to block on the coordinator alone. The participant list is part of the durable prepare record precisely so that a participant recovering from its *own* crash still knows whom to ask. Small design choices like this are the difference between a protocol that degrades gracefully and one that seizes up at the first coordinator hiccup.

The blocking result deserves to be stated as the theorem it is, because it bounds what is achievable and thereby justifies every subsequent protocol. **Theorem (Skeen, informally):** Any atomic commit protocol that tolerates coordinator failure is *blocking* if the network is asynchronous or can partition — there exist failure scenarios in which correct, non-faulty participants cannot decide until a failed process recovers. The proof intuition is exactly the indistinguishability argument above: a prepared participant that has lost contact cannot tell apart two global states (one leading to commit, one to abort) that both look identical from its local vantage point, and since the two states demand contradictory actions, the only safe move is to wait. No cleverness in message design escapes this, because the limitation is *informational*, not procedural — the participant genuinely lacks the bits needed to decide. This theorem is why the industry did not keep patching 2PC and 3PC but instead moved the decision into a replicated consensus group, where the bits *do* survive.

### 1.6 Presumed-abort and presumed-commit optimizations

Basic 2PC forces many log records and sends many acknowledgments, which is expensive. Two classic optimizations reduce this overhead by encoding a *default assumption* about the outcome of transactions whose records have been forgotten. The insight is that recovery must answer the question "what happened to transaction T?" and if the log is silent about T, the protocol can *presume* an answer rather than requiring an explicit record for every case.

**Presumed-abort (PA)** is the most common optimization and is the default in most real systems (including many XA implementations). Under PA, if a coordinator (or a recovering participant querying the coordinator) finds *no record* of a transaction, it presumes the transaction **aborted**. This is safe because an aborted transaction leaves no committed effects. The payoff: the coordinator does *not* need to force a log record when it decides to abort, and it does *not* need to collect `ACK`s for abort messages — it can simply discard the transaction, and any later inquiry will correctly get "abort" by default. Aborts, which are the common case for read-only participants and for any failure, become nearly free. Only commit requires the full forced-log-and-ack discipline.

**Presumed-commit (PC)** makes the opposite bet: absence of a record means the transaction **committed**. This optimizes for workloads dominated by successful commits. But PC has a subtlety that makes it more expensive and less popular: to safely presume commit for a forgotten transaction, the coordinator must have *durably recorded that the transaction started and was being committed* before it forgot the details — otherwise a transaction that crashed during voting (and never committed) would be wrongly presumed committed after its records aged out. So PC requires an extra forced "collecting/initiation" log record at the start of *every* transaction, trading a start-time write for saved commit-time acknowledgments. In practice presumed-abort wins for most workloads because aborts and read-only transactions are common and PA makes them free.

There is a further refinement worth noting: a **read-only participant** (one that performed no writes) can, upon receiving `PREPARE`, reply with a special `Read-Only` vote instead of `Yes`. This tells the coordinator "I have nothing to commit, don't bother sending me the decision — I'm dropping out now." The read-only participant releases its (read) locks immediately and is excluded from Phase 2 entirely. This is a large and cheap win, because in many transactions most participants only read. Combined with presumed-abort, the read-only optimization can reduce a transaction touching ten nodes, only one of which writes, to nearly the cost of a single-node commit.

A subtle correctness point underlies the read-only vote: a read-only participant may drop out only if the isolation level and the concurrency-control scheme permit releasing its read locks at prepare time without violating serializability. Under strict two-phase locking, releasing read locks early is safe *for that participant* because it holds no writes that others could observe out of order; but if the system relies on the participant to hold a read lock until global commit to prevent some phantom or write-skew anomaly, dropping out early could reintroduce the anomaly. This is why the read-only optimization is often described as safe "for repeatable-read and below" but requiring care at serializable isolation. The general lesson is that optimizations to commit protocols are entangled with the isolation guarantees the system promises, and one cannot reason about the commit protocol in isolation from the concurrency-control layer beneath it.

Another optimization family worth mentioning is the **one-phase commit (1PC)** shortcut, applicable when a transaction turns out to involve only a *single* writing participant (all others being read-only). In that case there is nothing to *coordinate* — the lone writer's local commit *is* the global outcome — so the coordinator can skip the prepare phase entirely and issue a direct commit to that one participant, collapsing two round trips into one. Many transaction managers detect this "last resource" or "single writable resource" case and apply 1PC automatically, because a surprising fraction of real transactions, after read-only participants drop out, reduce to a single writer. This optimization, sometimes combined with the "last resource gambit" that allows one non-XA resource to participate, illustrates a recurring theme: the fastest distributed transaction is the one you discover is not really distributed after all, and good transaction managers work hard to discover exactly that.

### 1.7 Three-Phase Commit and the non-blocking claim

**Three-Phase Commit (3PC)** was designed explicitly to attack 2PC's blocking problem. Its diagnosis of 2PC is precise: participants block because a prepared participant cannot distinguish "the coordinator committed and crashed" from "the coordinator aborted and crashed." The two states are indistinguishable from the participant's vantage point, and they demand opposite actions, so the safe move is to wait. 3PC's remedy is to insert an intermediate phase that eliminates this ambiguity by ensuring no participant is ever a single failure away from an irreversible decision it cannot infer.

3PC splits the commit decision into three phases: (1) a **canCommit?** voting phase, identical in spirit to 2PC's prepare; (2) a new **preCommit** phase, in which the coordinator — having heard all `Yes` votes — announces "everyone agreed, get ready to commit" and waits for acknowledgments; and only then (3) a **doCommit** phase that finalizes. The key property is that the coordinator does *not* enter the final commit phase until it knows that *every* participant has learned the outcome will be commit (they are all in the pre-commit state). Symmetrically, a participant does not finalize a commit until it has received `doCommit`, but once it is in the pre-commit state it *knows* the decision was going to be commit.

The non-blocking claim rests on this reasoning: if the coordinator crashes, the surviving participants run a recovery/election protocol and inspect their collective states. If any participant reached `preCommit`, then *all* participants must have voted `Yes` (that is what allowed pre-commit), so it is safe for the survivors to elect a new coordinator and **commit**. If no participant reached `preCommit`, then it is impossible that anyone committed (commit requires everyone to pass through pre-commit first), so it is safe to **abort**. Because the pre-commit state is a "buffer" that is always entered by everyone before anyone commits, the survivors can always deduce the correct decision from their own states — no single crash leaves them in genuine doubt. Under a *synchronous* system model (bounded message delay and bounded clock drift, so timeouts are reliable failure detectors), 3PC is provably non-blocking.

**Formal statement of 3PC's guarantee (under synchrony):** In a synchronous system where every non-crashed process responds within a known bound and crashes are the only failures, 3PC satisfies AC1–AC5 including the non-blocking termination AC5. The crucial assumption is *fail-stop with reliable timeout detection*: a process that does not respond within the bound is *certainly* crashed, not merely slow, and the network never partitions. That single assumption is where the theory and the messy real world part company, as the next subsection explains.

The design principle 3PC embodies is worth naming because it recurs in other non-blocking algorithms: it maintains the invariant that **no reachable global state is simultaneously "committable" and "abortable."** In 2PC, the state where all participants are prepared is dangerous precisely because it is *both* committable (if the coordinator committed) and abortable (if the coordinator aborted) from the participants' viewpoint — hence the doubt. 3PC's pre-commit phase inserts a buffer state that is committable-only: once any participant is in pre-commit, abort is off the table, and once the coordinator knows all are prepared but before any pre-commit, commit is not yet possible so abort is safe. By ensuring the two "possible outcomes" never overlap in the reachable state space, 3PC lets survivors always deduce a unique safe action. This "separate the committable and abortable states with a buffer" idea is the conceptual seed that, generalized and made partition-safe via replication, becomes the quorum intersection arguments of consensus.

It is also instructive to see 3PC's cost, since nothing is free. The added phase means three round trips instead of two on the happy path, and an extra forced log write per participant (to record the pre-commit state durably), raising both latency and I/O relative to 2PC. So even under its favorable synchronous assumption, 3PC pays a real performance tax for its non-blocking property. This tax, combined with the fatal partition-safety flaw, is a second reason the industry declined to adopt it: you pay more *and* you get an unsafe protocol in real networks. Consensus-based commit, by contrast, pays a comparable or larger message cost but delivers genuine partition safety, so once consensus implementations matured there was simply no reason to prefer 3PC on any axis.

### 1.8 Why 3PC fails under network partitions

3PC's non-blocking guarantee evaporates the instant the network can **partition** — split into two or more groups of nodes that can each talk internally but not across the divide. Under partition, the fundamental assumption that "no response within the timeout means crashed" becomes false: a silent node might be alive and well on the other side of the partition, actively making its own decisions. This turns 3PC's timeout-driven recovery from a safety mechanism into a *safety-violating* one, because two partitions can independently, and correctly-by-their-own-logic, reach *opposite* decisions.

Here is the canonical split-brain scenario. Suppose all participants voted `Yes` and the coordinator sent `preCommit` to participants in partition A but the network split before participants in partition B received it. Partition A contains participants that are in the `preCommit` state; when they time out waiting for `doCommit`, their termination rule says "someone is in pre-commit, so commit" — and partition A **commits**. Meanwhile partition B contains participants still in the `Yes`/uncertain state that never saw `preCommit`; when *they* time out and run their termination rule, they see no pre-commit state among themselves, conclude "nobody could have committed," and **abort**. Now partition A has committed and partition B has aborted the very same transaction — a flagrant violation of AC1 (uniform agreement). Money is created or destroyed.

This is not a bug in a particular 3PC implementation; it is a fundamental consequence of the CAP theorem applied to atomic commit. During a partition you cannot simultaneously guarantee that all reachable participants make progress (availability/non-blocking) *and* that all participants agree (consistency/AC1). 3PC picked non-blocking, so under partition it must, and does, sacrifice agreement. 2PC picked agreement, so under partition it blocks. There is no free lunch: the FLP/CAP boundary is a wall, and every protocol pays the toll somewhere.

The practical consequence is that **3PC is rarely used in production.** Real networks partition — routers fail, links saturate, garbage-collection pauses make healthy nodes look dead for seconds — so 3PC's synchrony assumption does not hold, and the risk of silent divergence (which is worse than blocking, because blocking is at least detectable and correctable) makes it unattractive. The industry's answer was not to patch 3PC but to change the foundation entirely: replace the fragile single coordinator with a *fault-tolerant consensus group*, which is the consensus-based commit approach of §1.12. 3PC remains supremely valuable pedagogically because it teaches exactly which assumption (synchrony/no-partition) the whole edifice depends on.

There is a deeper moral here about the difference between *blocking* and *unsafe* failures, one that should shape how you evaluate any distributed protocol. A blocking failure is *fail-stop at the protocol level*: the system stops making progress, which is painful and expensive, but it is *loud, detectable, and correctable* — monitoring catches the stall, an operator or a recovering coordinator resolves it, and no data is corrupted. An unsafe failure is *silent divergence*: the system keeps running and returns answers, but the answers are inconsistent, and nobody notices until a downstream audit finds money missing or created. Between a protocol that occasionally stalls and one that occasionally corrupts, mature engineering almost always prefers the staller, because you can build alerting and runbooks around stalls but you cannot easily even *detect* silent corruption, let alone undo its laundered consequences. 3PC trades a correctable failure mode for an undetectable one, which is the wrong direction on the axis that matters most, and that value judgment — safety over liveness when forced to choose — is why 2PC outlived 3PC in practice despite 2PC's inferior liveness.

### 1.9 Sagas: choreography versus orchestration

For **long-lived transactions** — business processes that span seconds, minutes, hours, or days, and touch many services — holding locks for the entire duration (as 2PC requires) is simply impossible. A booking that reserves a flight, then a hotel, then a car, then charges a card cannot hold row locks across all four services while a human dithers over seat selection. The **Saga** pattern, introduced by Garcia-Molina and Salem in 1987, addresses exactly this. A saga is a sequence of *local* transactions T1, T2, …, Tn, each of which commits *independently and immediately* at its own service, together with a matching set of **compensating transactions** C1, C2, …, Cn-1 that semantically undo the effects of the corresponding forward step. The saga guarantees that either all forward transactions complete (T1…Tn) *or* a prefix completes and is then unwound by running the compensations in reverse order.

The critical trade-off is stated bluntly: **a saga sacrifices isolation (the I in ACID) to gain non-blocking, long-lived atomicity.** Because each Ti commits immediately, its effects become visible to other transactions *before* the overall saga finishes. If the saga later fails and compensates, other transactions may have already observed intermediate, uncommitted-in-spirit state — a *dirty read* at the business level. Sagas therefore provide **ACD** (atomicity via compensation, consistency, durability) but not I. Managing the consequences of that missing I is the entire art of designing correct sagas, handled through the countermeasures discussed in §1.10.

Sagas come in two coordination styles. In **choreography**, there is no central controller; each service, upon completing its local transaction, emits an *event* (e.g., `FlightReserved`), and other services subscribe to those events and react by performing their own steps and emitting their own events. The saga's control flow is implicit, distributed across the event subscriptions. Choreography is decentralized and loosely coupled — no single point of failure, easy to add new reactive services — but the overall workflow becomes hard to see, understand, and debug because it exists only as an emergent property of many event handlers. Cyclic event dependencies and "event storms" are real hazards.

In **orchestration**, a central **orchestrator** (a saga execution coordinator) explicitly drives the sequence: it calls T1, waits for success, calls T2, and so on, and on failure it invokes the appropriate compensations in reverse. The orchestrator holds the saga's state (which step we are on) durably, typically in a workflow engine like Temporal or Cadence. Orchestration makes the workflow explicit, centrally observable, and easy to modify, at the cost of a central component that must itself be made fault-tolerant (usually by persisting its state to a replicated store and making every step idempotent so it can resume after a crash). Most large-scale production sagas today use orchestration precisely because observability and debuggability dominate at scale.

One might worry that reintroducing a central orchestrator recreates 2PC's single-point-of-failure and blocking problems, but the concern is misplaced for a specific reason: the orchestrator does *not* hold locks across the saga, and it persists its progress durably after each step, so an orchestrator crash does not strand participants — the participants' individual local transactions have already committed independently. When a new orchestrator instance takes over (from the durable workflow log), it simply resumes driving from the last recorded step. Contrast this with 2PC, where a coordinator crash strands *prepared* participants holding locks in the uncertainty window. The saga orchestrator's participants are never "prepared and waiting"; they are either fully committed or not yet invoked, so there is nothing to block. This is why durable workflow engines can offer both centralized orchestration and non-blocking resilience simultaneously — they moved the coordinator's state into a replicated log, which is exactly the consensus-based-commit trick applied to the saga world.

A practical taxonomy helps decide between the two styles beyond the observability argument. Choreography tends to win when the number of steps is small and *stable*, when the services are owned by different teams that value autonomy over central control, and when the reactive, event-driven style already matches the surrounding architecture. Orchestration tends to win when the workflow is complex or *evolving*, when compensation logic is intricate, when the business needs a single place to answer "what state is order 42 in and why," and when the same workflow must be versioned and audited. In the field, many systems start with choreography for its simplicity and migrate to orchestration once the emergent event graph becomes too tangled to reason about — a migration that is painful precisely because choreographed logic is scattered, which is itself an argument for choosing orchestration earlier than instinct suggests for anything expected to grow.

### 1.10 Compensating transactions and the lack of isolation

A **compensating transaction** Ci is *not* a rollback. A rollback restores the exact prior physical state as if the transaction never happened; a compensation performs a new, forward-moving business operation that *semantically negates* the effect of Ti, even though the world has moved on. If Ti charged a customer $100, Ci issues a $100 refund — it does not un-charge; it counter-charges, and both the charge and the refund appear in the ledger. Compensation is therefore inherently *semantic*, application-specific, and sometimes only approximate: you can refund money, but you cannot un-send an email, un-launch a missile, or un-ship a package (you can only send a follow-up, recall it, or accept the return). Steps whose effects cannot be compensated require special handling as *pivot* or *retriable* steps.

Because compensation runs after the forward step has committed and become visible, sagas expose intermediate state and thus violate isolation. Garcia-Molina and Salem catalogued **countermeasures** to manage the anomalies this creates. A **semantic lock** is an application-level flag on a record (e.g., an order marked `PENDING`) that signals "this data is mid-saga; treat it cautiously," so other transactions can choose to skip, wait, or handle it specially rather than treating it as final. **Commutative updates** are operations that yield the same result regardless of order (incrementing a counter, adding to a set), so the ordering ambiguity introduced by concurrent sagas does not matter — if Ti and its compensation Ci commute with other operations, interleaving is harmless. The **pessimistic view** reorders saga steps to minimize the business risk of exposure (do the reversible, low-risk steps first; defer the irreversible or high-value step).

Further countermeasures include **re-reading values** (an optimistic-concurrency check: before acting, re-read the record and verify it hasn't changed since the saga read it, aborting the step if it has, to prevent lost updates), and the **version file** approach (record the operations performed so that out-of-order updates can be reordered or reconciled). Together these countermeasures let a well-designed saga tolerate the missing isolation by containing the blast radius of dirty reads to situations the application can handle correctly. The designer must explicitly reason about *every* pair (intermediate state, concurrent observer) and decide whether a countermeasure is needed — there is no automatic mechanism, which is why sagas demand more design discipline than 2PC.

Recovery direction is another design axis. **Backward recovery** is the compensation-based approach described above: on failure, undo the completed steps in reverse. **Forward recovery** instead assumes the transaction *must* eventually succeed and retries the failing step (possibly after fixing the cause) until it goes through, rather than unwinding. Forward recovery suits steps that are **retriable** — guaranteed to succeed if retried enough times (e.g., "publish to a durable queue"). Many real sagas mix both: they use forward recovery (retry) for retriable steps and backward recovery (compensate) for others, with a designated **pivot transaction** marking the point of no return. The pivot is the step after which the saga can *only go forward* (all subsequent steps are retriable and all prior steps are compensatable): before the pivot, failure triggers compensation; after the pivot, failure triggers retry-until-success.

Choosing the pivot correctly is the single most consequential decision in saga design, and it is worth articulating the reasoning. The pivot should be the step that first produces an *irreversible* or *externally-visible-and-costly* effect — the charge to a credit card, the dispatch of a physical shipment, the transmission of an irrevocable payment instruction to a bank. Everything before the pivot must be a *reservation-like* operation that can be cleanly compensated (a hold, a tentative record, a soft reservation), and everything after the pivot must be a *bookkeeping-like* operation that will certainly succeed given enough retries (sending a receipt email, updating an analytics counter, publishing a domain event). If your natural workflow has two irreversible steps with no way to make the first one reversible, you have a design smell that must be resolved — often by converting the first irreversible step into a two-stage reserve-then-confirm (which is exactly the TCC pattern of §1.11), so that the "reserve" half is compensatable and the "confirm" half becomes the true single pivot.

A related and frequently underappreciated hazard is that compensation is not always *semantically complete*, even when it appears to undo the primary effect. Consider a step that both charges a customer and awards them loyalty points as a side effect; a naive compensation that only refunds the charge leaves the loyalty points erroneously awarded, a partial inconsistency that accumulates silently. Or consider a step that reserves inventory *and* triggers a low-stock reorder to a supplier; compensating the reservation without canceling the reorder leaves the warehouse over-ordering. The discipline required is to enumerate *every* observable effect of a forward step — direct writes, derived writes, emitted events, external calls, notifications — and ensure the compensation reverses or accounts for *all* of them. This enumeration is tedious and easy to shortcut, which is exactly why incomplete compensation is one of the most common and most insidious saga bugs found in production incident reviews.

### 1.11 TCC: Try-Confirm-Cancel

**Try-Confirm-Cancel (TCC)** is a structured, reservation-based variant of the saga idea that reintroduces a form of isolation by making every operation a two-step *reservation then finalization*. Each participating service must expose three idempotent operations. **Try** reserves the resources and checks all preconditions without making the effect visible or final — for example, it places a *hold* on $100 in the account (reducing available balance but not yet transferring), or marks a seat as *reserved-pending* rather than *sold*. **Confirm** finalizes the previously reserved resources, using *only* what Try already set aside, and must not fail for business reasons (it is guaranteed to succeed because Try already validated everything). **Cancel** releases the reservation made by Try, undoing the hold.

The elegance of TCC is that the *Try* phase is the distributed analogue of 2PC's *prepare*: it acquires a soft, business-level reservation instead of a hard database lock, and it validates that Confirm will be able to succeed. The coordinator calls Try on all participants; if all succeed, it calls Confirm on all; if any Try fails or times out, it calls Cancel on all. This gives sagas' non-blocking, lock-free, long-lived character *plus* a measure of isolation, because the reserved resources (the held funds, the pending seat) are protected from other transactions during the window — other transactions see reduced availability, not final effects, so they cannot dirty-read a value that might be canceled. It is, in effect, a two-phase commit implemented at the *application/business* layer rather than the database layer.

TCC's correctness hinges absolutely on **idempotency** and on handling the *empty-Confirm* and *empty-Cancel* races. Every Try, Confirm, and Cancel must be idempotent because networks retry: a duplicate Confirm must not double-finalize, and a duplicate Cancel must not double-release. Two nasty edge cases must be handled: (1) **suspension/empty-cancel** — a Cancel arrives for a Try that never ran (the Try message was lost or delayed), so Cancel must record "this transaction is canceled" and later *reject* the late-arriving Try (a Try must check whether a Cancel already happened); (2) **empty-confirm ordering** — Confirm must never be processed before its Try. These are handled with an idempotency/transaction-status table at each participant, discussed with code in §5.

Compared to plain sagas, TCC trades more implementation effort (each service must implement three careful, idempotent operations and maintain reservation state) for stronger guarantees (better isolation via reservations, no dirty reads of final values). Compared to 2PC, TCC trades the database's automatic locking and logging for application-level reservations that do not hold database locks, making it suitable for long-lived, cross-service, high-concurrency workflows where 2PC's locking would be intolerable. It is heavily used in payment and inventory systems (e.g., Alibaba's Seata TCC mode) where the "reserve then confirm" pattern maps naturally onto business semantics like holding funds or reserving stock.

The reservation timeout is a critical operational parameter that distinguishes robust TCC deployments from fragile ones. Because a `Try` places a hold that consumes real resources (frozen funds, pending inventory), a coordinator that crashes after `Try` but before `Confirm` or `Cancel` would leak that hold forever if there were no timeout. Production TCC systems therefore attach a *time-to-live* to every reservation: if neither Confirm nor Cancel arrives within the TTL, the participant autonomously cancels the hold and releases the resources. This makes TCC self-healing against coordinator failure in a way bare 2PC is not — the reservation's expiry is a built-in termination mechanism. The subtlety is that the TTL-based auto-cancel must interact correctly with a late-arriving Confirm: a Confirm that arrives *after* the reservation expired must be rejected (the resources are gone), which pushes the coordinator to make its Confirm/Cancel decision comfortably within the TTL and to treat TTL expiry as an implicit Cancel that later Confirms must respect.

It is illuminating to map TCC's three operations onto 2PC's phases precisely, because the correspondence reveals both the similarity and the crucial difference. `Try` corresponds to 2PC's *prepare*: it validates preconditions and reserves resources, and its success is a promise that finalization can succeed. `Confirm` corresponds to *commit*: it finalizes using only what was reserved, and — like the commit of a prepared 2PC participant — it must not fail for business reasons. `Cancel` corresponds to *abort*. The crucial difference is *what* is held between the phases: 2PC holds *database locks* (opaque, coarse, blocking to all other transactions on those rows), whereas TCC holds *application-level reservations* (semantic, fine-grained, blocking only to the specific resource reserved, and visible to others as reduced availability rather than an opaque lock wait). This shift from database locks to business reservations is precisely what lets TCC span services and tolerate long confirmation windows where 2PC would grind concurrency to a halt.

### 1.12 Consensus-based atomic commit

The definitive modern solution to 2PC's blocking problem comes from Gray and Lamport's 2006 paper *"Consensus on Transaction Commit"* (often called **Paxos Commit**). Its central insight is a reduction: *atomic commit is just a collection of consensus instances.* Recall that 2PC blocks because the single coordinator is a single point of failure holding the sole copy of the decision. The fix is not to add a phase (3PC) but to *replicate the decision-making itself* using a fault-tolerant consensus protocol, so that the "coordinator's decision" survives coordinator failure.

The construction is elegant. In Paxos Commit, instead of each participant sending its vote to a single fragile coordinator, each participant's vote is decided by a *separate Paxos instance* run over a set of **acceptors** (typically 2f+1 of them to tolerate f failures). Participant `i`'s prepared/aborted status is the value agreed by Paxos instance `i`. The transaction commits if and only if *all* per-participant Paxos instances decide `prepared`; if any instance decides `aborted` (or a participant fails to make its instance decide prepared in time), the transaction aborts. Because the decision for each participant is stored redundantly on 2f+1 acceptors and agreed via Paxos, no single failure — not even the failure of the process playing the coordinator/leader role — can lose the decision or leave a participant permanently in doubt. The system is **non-blocking as long as a majority of acceptors survive.**

Remarkably, Gray and Lamport show that Paxos Commit, when configured with a single acceptor, *degenerates exactly into 2PC* — the single acceptor is the single coordinator, and the blocking behavior reappears. This unifies the theory beautifully: 2PC is the non-fault-tolerant special case (f=0) of the general consensus-based commit, and adding acceptors buys fault tolerance smoothly. The cost is more messages and more machines (you need a majority of a replicated set), but in return you get the holy grail: atomic commit that satisfies AC1–AC5 *including non-blocking termination* under the realistic partial-synchrony model (as opposed to 3PC's unrealistic full-synchrony model), because Paxos itself is safe under asynchrony and live under partial synchrony.

Before leaving the theory, two adjacent topics deserve brief mention because they round out the picture. First, **isolation levels in the distributed setting** are harder to provide and to reason about than in a single node. Serializable isolation across shards requires either distributed two-phase locking (with distributed deadlock detection) or a global ordering mechanism; snapshot isolation requires a globally consistent snapshot timestamp, which is why Spanner needs TrueTime and CockroachDB uses hybrid-logical-clock timestamps with uncertainty intervals. Weaker levels like read-committed are cheaper but permit anomalies (non-repeatable reads, write skew) that, when they span shards, can be subtle to detect. The key insight is that the *commit* protocol and the *isolation* mechanism are separate concerns that must be co-designed: a non-blocking commit protocol buys you atomicity, but the isolation guarantee comes from the concurrency-control layer (locking, MVCC, or deterministic ordering) sitting alongside it.

Second, **deterministic databases** such as Calvin take a radically different route that sidesteps much of the atomic-commit machinery. Calvin's insight is that if all replicas agree *in advance* on a total order of transactions (via a consensus-based sequencing layer) and then execute them *deterministically* in that order, then every replica reaches the same state without needing a per-transaction commit vote — because a transaction cannot abort due to a non-deterministic event, and the outcome is a pure function of the agreed input order. This replaces the two-phase commit's runtime agreement with an up-front agreement on ordering, converting the atomic commit problem into a consensus-on-a-log problem (the same log used for replication). The trade-off is that transactions must declare their read/write sets in advance (or run a reconnaissance phase to discover them), which constrains the programming model, but in exchange Calvin achieves high throughput and simple recovery. It is a valuable counterpoint that shows atomic commit is not the *only* path to distributed consistency — deterministic execution is another.

This is exactly how **Google Spanner** commits distributed transactions: each data shard is a Paxos group (already replicated for durability), and a distributed transaction runs 2PC *across* the shard-leaders, but because each participant is itself a Paxos group rather than a single machine, the "coordinator" and each "participant" are fault-tolerant replicated entities. The result is 2PC's simple structure with consensus's non-blocking resilience — the coordinator can crash and a new leader in its Paxos group continues driving the transaction from the replicated log. Combined with TrueTime for external consistency, this yields globally-distributed, strictly-serializable transactions. Consensus-based commit is thus not an exotic alternative but the *foundation of every serious strongly-consistent distributed database built after 2010.*

It is worth distinguishing two architectural flavors that both go by "consensus-based commit," because they achieve non-blocking through slightly different means. The *Paxos Commit* of Gray and Lamport uses a *separate consensus instance per participant* to agree on each participant's vote, so the coordinator's role dissolves into the acceptors; this is the purest form and the one that literally reduces to 2PC at one acceptor. The *Spanner-style* approach instead keeps the classic 2PC control flow but makes *each role* (coordinator and each participant) a *replicated state machine* backed by its own Paxos/Raft group, so any single machine's failure within a group is masked by leader re-election. Both remove the single point of blocking, but the first replicates the *decision* while the second replicates the *participants*. Understanding that both are valid realizations of "put the durable state where a majority holds it" prevents the common confusion of thinking Spanner "runs Paxos Commit" — it runs 2PC over Paxos groups, a related but distinct construction with the same non-blocking payoff.

The performance story of consensus-based commit is more favorable than the raw message count suggests, for a reason that surprises newcomers: in a system like Spanner the data is *already* replicated via Paxos for durability and availability, independent of any transaction. The consensus rounds are therefore not a new cost imposed by the commit protocol — they are the *same* replication rounds the system already pays to keep data durable. In effect, atomic commit rides for free on top of the replication machinery, because forcing a log record durably (which 2PC requires anyway) and replicating that record to a majority (which the Paxos group does anyway) are folded into one operation. This is the deep reason consensus-based commit displaced bare 2PC in modern databases: once you have already committed to replicating your data via consensus for durability, making your transactions non-blocking costs almost nothing extra, so there is no reason to accept 2PC's blocking behavior.

---

## 2. Why does it matter?

### 2.1 Correctness of money and inventory depends on atomicity

The most visceral reason distributed transactions matter is that the systems that use them move *money* and *goods*, and both are conserved quantities where a partial operation is not a minor glitch but a genuine loss or fabrication of value. When a bank transfer debits account A on one shard and credits account B on another, atomicity is the only thing standing between "correct transfer" and "money vanished into the void" or "money conjured from nothing." A partial commit that debits but fails to credit destroys customer funds; a partial commit that credits but fails to debit prints counterfeit money. There is no acceptable "eventually maybe" for a bank ledger — the invariant *sum of balances is constant* must hold across every failure, and that is precisely what atomic commit protocols exist to guarantee.

The same logic governs inventory, seat reservations, and any resource that can be over-allocated. If reserving a concert seat requires marking it sold in the seating service *and* recording the sale in the order service, a partial commit either sells a seat with no order (lost revenue, angry organizer) or records an order for a seat that was never actually reserved (double-booking, angry customer). The cost of getting atomicity wrong here is not abstract; it is refunds, chargebacks, regulatory penalties, and reputational damage. This is why even teams that philosophically prefer eventual consistency reach for strong distributed-transaction guarantees at the exact points where value is conserved.

The regulatory dimension amplifies these stakes in ways that shape architecture. Financial systems operate under audit regimes (SOX, PCI-DSS, banking regulations) that require a *provable* trail showing that every debit has a matching credit and that no value was created or destroyed outside of authorized operations. A partial commit does not merely inconvenience a customer; it produces an *unexplainable* discrepancy that an auditor will flag and that the institution must investigate, remediate, and often report. This is why financial engineering treats the atomicity of value-conserving operations as a hard, non-negotiable requirement rather than a nice-to-have, and why banks historically accepted the blocking cost of XA 2PC: in that domain, a stalled transaction that a human resolves is vastly preferable to a fast transaction that silently unbalances the books. The choice of protocol is, in the end, downstream of how catastrophic and how detectable an inconsistency would be for the specific data at hand.

### 2.2 Microservices multiplied the problem

The rise of microservice architectures took a problem that was once confined to a handful of enterprise databases and made it ubiquitous. In a monolith with one database, "atomicity across the order and payment tables" was a single local transaction — free, automatic, and reliable. Decompose that monolith into an Order Service and a Payment Service, each with its own database (the "database per service" pattern that microservices demand for independence), and suddenly *every* business operation that spans services is a distributed transaction. The architectural decision to split services is simultaneously a decision to inherit the distributed-transaction problem, whether the team realizes it or not.

Most microservice teams cannot use 2PC across their services because service databases are heterogeneous (a mix of PostgreSQL, MongoDB, DynamoDB, and third-party APIs that do not speak XA), because 2PC's locking hurts throughput, and because it couples service availability. So they turn to Sagas and TCC — which is why understanding these patterns is now table stakes for any engineer building service-oriented systems. The distributed-transaction problem did not go away with microservices; it got *distributed to every team*, and mastering the patterns in this chapter is the difference between a microservice system that stays consistent and one that silently corrupts data.

There is also a coupling argument that many teams discover the hard way. 2PC couples the *availability* of all participants: because the transaction cannot commit unless every participant votes and acknowledges, the transaction is available only when *all* participants are up simultaneously. If each of five services has 99.9% availability, a 2PC transaction spanning all five has at best roughly 99.5% availability, because their downtimes compound — the product of the individual availabilities. This *availability multiplication* runs directly counter to the whole point of microservices, which was to let services fail and deploy independently. Sagas break this coupling by letting each step commit independently and by tolerating temporary unavailability of a downstream service through retries and compensation, so a saga-based system can keep accepting work even when some participants are briefly down. Recognizing that 2PC re-couples what microservices tried to decouple is often the decisive argument that pushes a team toward sagas.

### 2.3 It defines the availability/consistency trade-off in practice

Distributed transactions are where the abstract CAP theorem becomes a concrete engineering decision you make on a Tuesday afternoon. Choosing 2PC means choosing consistency-and-blocking: your system will refuse to make progress rather than risk disagreement, so a coordinator outage stalls transactions. Choosing a saga means choosing availability-and-eventual-consistency: your system keeps taking orders during a partition but temporarily exposes inconsistent intermediate state. There is no universally correct choice; there is only the choice appropriate to *this* invariant's business cost. Distributed transactions are the mechanism through which you *implement* your position on the CAP spectrum for each piece of data.

Understanding this lets you make deliberate, defensible decisions rather than accidental ones. A team that reaches for a saga because "2PC is slow" without realizing they have just accepted dirty reads on order state has made an accidental consistency decision that will surface as a mysterious bug months later. A team that reaches for 2PC because "we need consistency" without realizing they have just made their checkout path unavailable whenever the coordinator hiccups has made an accidental availability decision. Fluency in these protocols is fluency in making the trade-off *on purpose*.

The PACELC extension of CAP sharpens the decision further and is worth keeping in mind. CAP addresses only the partition case (during a Partition, choose Availability or Consistency), but PACELC reminds us that Else — in the normal, non-partitioned case — you still trade Latency against Consistency. A strict protocol like 2PC or consensus commit pays a latency tax on *every* transaction (extra round trips, forced log writes, waiting for the slowest participant) even when nothing is failing, whereas a saga's steps proceed at local-commit speed. So the choice is not merely "consistent when partitioned" but "how much everyday latency am I willing to pay for strong consistency even in the common case?" For a high-throughput checkout path, that everyday latency tax can be the deciding factor even if partitions are rare, which is why latency-sensitive systems often choose the relaxed patterns and reserve strict commit for the narrow slice of value-conserving operations that truly require it.

### 2.4 Blocking behavior has real operational cost

The blocking property of 2PC is not a theoretical footnote; it is a pager-waking, revenue-losing operational reality. An in-doubt transaction holds locks, and held locks block other transactions, and blocked transactions stack up until connection pools exhaust and the whole application tier grinds to a halt. A single crashed coordinator can, through this lock-contention cascade, take down a service far larger than the transaction that started it. DBAs maintain runbooks specifically for "resolve in-doubt XA transactions," and the wrong manual resolution (forcing commit when it should have been abort) permanently corrupts data. Knowing *why* 2PC blocks tells you where to put your monitoring, your timeouts, and your fault-tolerant coordinators.

The cascade is worth tracing once in full because its shape recurs across many distributed failures. It begins with a single in-doubt transaction holding a lock on, say, a hot inventory row. The next transaction that needs that row blocks waiting for the lock. Because that second transaction now holds a database connection while it waits, and connections are a bounded pool, a third transaction that needs *any* connection may block on the pool. Soon the pool is exhausted, and now even transactions that had nothing to do with the original locked row cannot proceed — the failure has spread from one row to the entire service via the shared connection pool. This is *metastable failure*: a small trigger (one crashed coordinator) crosses a threshold (pool exhaustion) that sustains the outage even after the trigger is addressed, because the backlog of blocked work keeps the pool saturated. Understanding that 2PC blocking can seed a metastable cascade is what motivates aggressive timeouts, circuit breakers, and — ultimately — non-blocking commit protocols that never leave a participant in-doubt in the first place.

### 2.5 Idempotency and exactly-once are unavoidable consequences

Every distributed-transaction pattern that survives real networks must confront message duplication, because the only way to tolerate lost messages is to retry, and retries create duplicates. This forces the discipline of **idempotency** into the core of the design: a Confirm must be safe to apply twice, a compensation must be safe to run twice, a saga step must produce the same result whether it runs once or five times. The pursuit of atomicity therefore drags in the pursuit of exactly-once *effects* (as opposed to the impossible exactly-once *delivery*), and mastering idempotency keys, deduplication tables, and effect-tracking is inseparable from mastering distributed transactions. This machinery then pays dividends everywhere else in a distributed system.

The reason exactly-once *delivery* is impossible, while exactly-once *effect* is achievable, deserves crisp statement because it clears up endless confusion. After a sender transmits a message and does not receive an acknowledgment, it faces a fundamental ambiguity: either the message was lost, or the message arrived and the *acknowledgment* was lost. These two cases are indistinguishable to the sender, yet they demand opposite actions — retransmit in the first case, do nothing in the second. Whatever the sender chooses, an adversarial network can make it wrong, which is the essence of the two-generals impossibility. The escape is to stop trying to control *delivery* and instead control *effect*: let the sender retransmit freely (guaranteeing at-least-once delivery) and make the receiver deduplicate on a stable idempotency key so that repeated deliveries collapse into a single effect. This reframing — from "deliver exactly once" (impossible) to "apply at most once, deliver at least once" (achievable) — is one of the most important conceptual moves in all of distributed systems, and distributed transactions are where most engineers first truly internalize it.

### 2.6 It is the write path for consistent replicated data

Any system that keeps multiple copies of data consistent — a replicated database, a geo-distributed store, a strongly-consistent cache — uses distributed-transaction machinery on its write path. Committing a write to a majority of replicas *is* an atomic commit problem: either the write is durable on enough replicas to survive failures and be readable consistently, or it is not applied at all. This is why consensus-based commit (§1.12) is the beating heart of Spanner, CockroachDB, YugabyteDB, and TiDB: the transaction protocol and the replication protocol are the same machinery viewed from two angles. Understanding distributed transactions is therefore understanding how consistent replication works.

### 2.7 Long-lived business processes need it

Real business workflows — loan approvals, insurance claims, order fulfillment, travel booking, supply-chain orchestration — unfold over minutes to weeks and touch many systems, some of them slow humans or slow third-party APIs. No lock-based protocol can span such durations. Sagas, TCC, and workflow engines are the *only* viable way to give these long-lived processes a coherent notion of "complete or safely unwind." As software eats more of the economy, more of these long-running, cross-organizational processes get automated, and the demand for correct saga design grows correspondingly. This is why workflow engines (Temporal, Cadence, Step Functions, Camunda) have become a major infrastructure category.

### 2.8 It is a perennial systems-design interview topic and a marker of seniority

Practically, the ability to reason about distributed transactions is one of the clearest signals of engineering seniority in distributed systems. Junior engineers reach reflexively for "just use a transaction" without noticing it spans services; senior engineers recognize the atomic commit problem, weigh 2PC versus saga versus TCC, reason about the failure modes, and design for idempotency and compensation from the start. Interviews for senior and staff roles routinely probe exactly this: "how do you keep order and payment consistent across two services?" is a question whose depth of answer separates levels. Beyond interviews, the difference shows up in production incident counts.

The maturity progression is fairly universal across engineers who grow into this material. The first stage is denial — "we'll just use a database transaction" — which works until the data spans services. The second stage is naive distribution — "we'll call service B after service A commits" — which works until the first crash between the two calls produces a partial commit. The third stage is defensive retrying — "we'll retry the failed call" — which works until the first duplicate-effect incident from a lost acknowledgment. Only at the fourth stage does the engineer internalize the full picture: identify the invariant, choose a protocol matched to its cost of inconsistency, design idempotent operations and semantically-complete compensations, mark the pivot, and add monitoring for the failure modes. Recognizing where a team or a codebase sits on this progression is itself a valuable diagnostic skill, because the appropriate next investment depends entirely on the current stage, and this chapter's material is what carries an organization from stage three to stage four.

---

## 3. What happens without it?

### 3.1 Partial commits corrupt invariants silently

Without an atomic commit mechanism, the default behavior of a multi-node update is *partial commit*: some nodes apply the change and others do not, because a crash or network drop interrupts the sequence. The insidious quality of partial commits is that nothing crashes loudly — each individual node's write succeeded from its own perspective; only the *global* invariant is broken, and no single node is positioned to notice. A transfer that debits without crediting leaves both databases internally consistent and both services reporting success, while the money quietly disappears. The corruption is silent, cumulative, and often discovered weeks later during a reconciliation audit, by which point tracing the root cause is nearly impossible because the failing crash left no coordinated record.

The "no single node is positioned to notice" property is what makes partial commits so much more dangerous than local failures. A local transaction that fails throws an error the application can catch and handle; a partial distributed commit produces *success* at every node the application checked, so there is no error to catch — the failure is a property of the *set* of nodes, invisible from any one of them. This is the epistemological core of why distributed systems are hard: correctness is a global property, but observation is always local. Detecting a partial commit after the fact requires a separate global observer (a reconciliation job) that gathers state from all nodes and checks the cross-node invariant, which is exactly the expensive, after-the-fact machinery that atomic commit exists to make unnecessary. The whole value of a commit protocol is that it establishes the global property *at commit time*, so no later global audit is needed to discover you got it wrong.

### 3.2 Money is lost or created

The starkest failure without atomicity is monetary. Consider a naive transfer implemented as two independent HTTP calls: `POST /debit` to service A, then `POST /credit` to service B. If A succeeds and the process dies before calling B, the customer's money is gone with no corresponding credit — destroyed. If instead the code credits first and the debit call fails, the customer gains money that was never debited — created. Now imagine automated retries on top: a retry of a debit whose response was merely lost (but which actually succeeded) double-debits. Each of these is a direct violation of the conservation invariant, and in a financial system each is a compliance and legal catastrophe, not merely a bug.

### 3.3 Orphaned reservations accumulate

Reservation flows without proper cancel handling leak held resources. Suppose booking a trip reserves a flight seat, then attempts to reserve a hotel room, and the hotel step fails. Without a compensation to release the flight reservation, that seat stays *held* forever — an **orphaned reservation**. Over time these orphans accumulate: airline seats that appear sold but were never paid for, warehouse stock reserved for orders that were abandoned, gift-card balances locked by transactions that died. Orphaned reservations degrade the business slowly — inventory appears exhausted while real availability exists, revenue is lost to phantom scarcity, and someone eventually has to write a janitor job to sweep up holds older than N minutes, which is itself error-prone.

The janitor-job "solution" deserves scrutiny because it is where many systems accumulate their deepest bugs. A sweep that cancels holds older than N minutes must pick N carefully: too small and it cancels holds for legitimately-slow-but-still-alive transactions (canceling a booking a customer is mid-way through completing); too large and orphans linger for hours, tying up inventory. Worse, the janitor introduces a *race* with the legitimate completion path — a hold might be canceled by the janitor at the exact moment the real transaction tries to confirm it, requiring the confirm path to detect and handle "my hold was swept" gracefully. This is precisely the reservation-TTL problem that TCC formalizes with a built-in, race-aware expiry; ad-hoc janitor jobs reinvent it badly. The existence of a janitor job in a codebase is often a tell that the team is compensating for the absence of a principled reservation-with-expiry mechanism, and that the corresponding races have probably not all been handled.

### 3.4 Inventory becomes inconsistent and oversells

E-commerce without atomic inventory decrement oversells. If two concurrent orders both read "1 unit available," both check "yes there is stock," and both independently decrement without a coordinated commit, you sell two units of a one-unit product. The customer who loses the race gets a cancellation email and a bad experience; at scale, oversells during flash sales generate thousands of angry customers and manual refund work. Conversely, a decrement that commits in the catalog service but fails in the warehouse service *undersells* — stock that exists is marked unavailable, and sales are lost to phantom stockouts. Atomicity across the read-check-decrement is exactly what prevents both directions of inventory drift.

Flash sales expose this failure mode with brutal clarity because they maximize concurrency on a single hot item — thousands of buyers racing for a handful of units in a few seconds. The read-check-decrement anomaly (a lost update) is a textbook concurrency bug on a single node, solved by a conditional decrement or a row lock; but when the inventory count and the order record live in different services, no single-node primitive spans them, and the anomaly returns in distributed form. The correct designs — a reservation with a conditional "decrement only if available" that returns failure when stock is exhausted, wrapped in a saga or TCC so the order can be compensated if a later step fails — are exactly the patterns of this chapter. Teams that skip these patterns and rely on eventually-consistent inventory counts discover, invariably during their biggest sale, that eventual consistency and conserved resources are a poor match: by the time the counts converge, they have already sold what they did not have.

### 3.5 Dirty reads propagate into permanent decisions

Even systems that eventually reconcile suffer when *intermediate* inconsistent state is read and acted upon irreversibly before reconciliation. Suppose a saga has completed step 1 (marked order `PLACED`) but not yet step 3 (charged the card), and a downstream analytics or fulfillment process reads the `PLACED` order and *ships the goods* — then step 3 fails and the saga compensates by canceling the order. The goods are already on a truck. The dirty read has been "laundered" into a physical, irreversible action, and no compensation can un-ship a package cheaply. Without isolation or its countermeasures (semantic locks marking the order `PENDING` rather than `PLACED`), intermediate state escapes into decisions that cannot be undone.

### 3.6 Duplicate effects from retries

The absence of idempotency turns the network's own resilience mechanism — retries — into a corruption engine. When a client times out waiting for a response, it cannot tell whether the operation succeeded and only the *response* was lost, or the operation itself never happened. The safe-looking choice, retrying, then double-applies any operation whose response was lost: double charges, double shipments, double emails, doubled inventory decrements. Without an idempotency key and a dedup table, a system that retries (which it must, to tolerate loss) will inevitably produce duplicate effects under load, and these duplicates are among the most common and most embarrassing production incidents in payment systems.

The particular cruelty of duplicate-effect bugs is that they are *load-dependent* and *timing-dependent*, so they hide during testing and surface in production at the worst moment. Under light load with a healthy network, responses arrive promptly, timeouts never fire, and retries never happen — the code path that double-applies is simply never exercised. It is only when a traffic spike, a slow dependency, or a brief network hiccup causes responses to lag past the timeout that retries fire and duplicates appear, precisely when the system is already stressed and the on-call engineer least wants a new class of bug. This is why idempotency cannot be bolted on after an incident; it must be designed in from the start, because the absence of it is invisible until the exact conditions that reveal it are also the conditions under which it does the most damage. Payment processors like Stripe make idempotency keys a mandatory, first-class part of their API for exactly this reason — they learned that clients *will* retry and that only server-side deduplication keyed on a client-supplied idempotency key can make those retries safe.

### 3.7 In-doubt transactions freeze the system

Systems that do use 2PC but *without* a fault-tolerant coordinator or a termination protocol will, when the coordinator crashes at the wrong moment, leave participants stuck in-doubt, holding locks, blocking everything that contends for the locked rows. Without operational tooling to detect and resolve these, the lock contention cascades: waiting transactions pile up, connection pools drain, healthy requests time out, and a single crashed coordinator manifests as a total service outage far out of proportion to its cause. The lack of a plan for the blocking case is the difference between "one transaction is delayed" and "the checkout service is down."

### 3.8 Reconciliation debt and eroded trust

The cumulative effect of all the above is **reconciliation debt**: the growing pile of inconsistencies that some batch job or human must find and fix after the fact. Every system that skips proper distributed-transaction handling implicitly signs up for a reconciliation process — nightly jobs that compare ledgers, sweep orphaned holds, refund double charges, and reconcile inventory. This debt compounds: as the mismatch rate grows, the reconciliation jobs grow more complex, more of them run, and more edge cases slip through. Beyond the engineering cost, there is a trust cost — customers who see double charges or lost orders, auditors who find unexplained discrepancies, and downstream systems that learn not to believe the data. Getting distributed transactions right up front is far cheaper than paying reconciliation debt forever.

To be clear, reconciliation is not *inherently* bad — a well-run system keeps reconciliation jobs even when it believes its transactions are correct, precisely as a safety net and an auditable measure of the residual inconsistency rate. The pathology is *relying* on reconciliation as the primary consistency mechanism rather than as a backstop. When reconciliation is the safety net over a correct transactional design, its mismatch rate hovers near zero and any nonzero reading is an alarm that surfaces a real bug early. When reconciliation is the primary mechanism, its mismatch rate is structurally nonzero, the "fixes" it applies are themselves a source of new races and errors, and the organization slowly loses the ability to distinguish "expected" mismatches from genuine corruption. The healthiest posture treats a rising reconciliation-mismatch metric as a paged incident, not a routine cleanup — which is only tenable if the underlying transactions were designed to be correct in the first place, making reconciliation the last line of defense rather than the front line.

---

## 4. Side-by-side comparison

This section compares the major approaches along several axes. Read each table together with its surrounding prose; the tables compress the decisions and the prose explains the *why* behind each cell. No single protocol dominates — the right choice depends on transaction duration, the number and nature of participants, the isolation the business requires, and the failure modes you must survive.

### 4.1 The five protocols at a glance

The first and most important table places the five approaches side by side across the dimensions that matter most in practice: isolation, blocking, latency, and typical scope. Notice how they trade off along a spectrum from "strong isolation, can block" (2PC) to "no isolation, never blocks" (Saga), with TCC and consensus-commit occupying deliberate middle and improved positions respectively.

| Dimension | 2PC | 3PC | Saga | TCC | Consensus Commit |
|---|---|---|---|---|---|
| Isolation | Full (holds locks) | Full (holds locks) | None (dirty reads possible) | Partial (reservations) | Full (holds locks) |
| Blocking on coordinator crash | Yes (blocks, in-doubt) | No under synchrony; unsafe under partition | No | No | No (majority survives) |
| Network model needed | Async OK (but blocks) | Synchronous / no partition | Async OK | Async OK | Partial synchrony |
| Round trips (happy path) | 2 | 3 | n (one per step) | 2 (try, confirm) | ~2 + consensus rounds |
| Transaction duration | Short (locks held) | Short | Long-lived | Medium/long | Short |
| Participant coupling | Tight (XA, homogeneous) | Tight | Loose | Loose (3 ops each) | Tight but replicated |
| Failure recovery | Coordinator log + termination | State-based election | Compensations | Cancel / idempotent retry | Consensus log |
| Typical use | XA/JTA, single-DC DBs | Rarely used (teaching) | Microservices | Payments, inventory | Spanner, CockroachDB |

The overarching lesson of this table is that 2PC and consensus commit are *strict* (they preserve real isolation and atomicity) but require short transactions and tight coupling, whereas Saga and TCC are *relaxed* (they trade isolation for the ability to run long, loosely-coupled, cross-service workflows). 3PC is the odd one out: it looks strict and non-blocking on paper but is unsafe in real partition-prone networks, which is why it survives mainly as a teaching device that isolates the exact assumption (synchrony) the whole field depends on. Consensus commit is essentially "2PC done right" — same guarantees, but the coordinator is replicated so it no longer blocks.

### 4.2 Choreography versus orchestration (for sagas)

Within the saga world, the choice between choreography and orchestration is a governance and observability decision as much as a technical one. The table below contrasts them; the prose that follows explains why most large systems drift toward orchestration despite choreography's initial appeal.

| Aspect | Choreography | Orchestration |
|---|---|---|
| Control flow | Implicit, via events | Explicit, in orchestrator |
| Coupling | Loose (services react to events) | Services coupled to orchestrator |
| Single point of failure | None | Orchestrator (must be made HA) |
| Observability of workflow | Poor (emergent) | Excellent (central state) |
| Ease of adding steps | Easy (add a subscriber) | Requires editing orchestrator |
| Debugging | Hard (distributed logic) | Easier (one place to look) |
| Risk of cyclic dependencies | High | Low |
| Best for | Simple, few-step, stable flows | Complex, many-step, evolving flows |

Choreography is seductive early: it feels maximally decoupled, each service minds its own business and reacts to events, and there is no central bottleneck. But as the number of steps grows, the *workflow itself* becomes an invisible emergent property scattered across dozens of event handlers, and no engineer can answer "what happens when a booking fails at step 4?" without tracing event subscriptions across many repositories. Orchestration reintroduces a central coordinator, which must be made fault-tolerant (usually by a durable workflow engine), but in exchange the entire workflow is *explicit, versioned, observable, and debuggable in one place.* At scale, observability and the ability to reason about failure paths dominate, so mature systems overwhelmingly choose orchestration via workflow engines like Temporal.

### 4.3 Compensating versus pivot versus retriable transactions

Saga steps are not all alike; classifying them by their recovery behavior is essential to designing a correct saga. This taxonomy, from the saga literature and popularized by Chris Richardson, determines what happens when each step fails.

| Type | Definition | On failure | Example |
|---|---|---|---|
| Compensatable | Has a compensating transaction that semantically undoes it | Run its compensation | Reserve hotel (compensate: cancel reservation) |
| Pivot | The point of no return; commits the saga irrevocably | N/A — saga will not roll back past here | Charge the credit card |
| Retriable | Guaranteed to eventually succeed if retried; comes after the pivot | Retry until success | Send confirmation email; publish event |

The saga is structured as a run of compensatable steps, then exactly one pivot transaction, then a run of retriable steps. Before the pivot, any failure triggers **backward recovery**: the completed compensatable steps are undone in reverse. The pivot is the decisive commit — once it succeeds, the saga is committed and *cannot* roll back. After the pivot, any failure triggers **forward recovery**: the retriable steps are retried until they succeed, because by design they always eventually will. Designing a saga therefore begins with identifying the pivot: the single, irreversible, value-committing step around which the compensatable prefix and retriable suffix are arranged. A saga with two pivots (two irreversible steps) has a fundamental design flaw, because a failure between them cannot be recovered in either direction.

### 4.4 Presumed-abort versus presumed-commit

The two 2PC logging optimizations make opposite default assumptions about forgotten transactions, and the choice affects how many forced log writes and acknowledgments the protocol needs. The table isolates the differences.

| Aspect | Presumed-Abort (PA) | Presumed-Commit (PC) |
|---|---|---|
| Default for unknown transaction | Abort | Commit |
| Extra log write at transaction start | None | Yes (must log "collecting") |
| Forced log for abort decision | Not needed | Needed |
| Acks required for abort | No | Yes |
| Optimizes | Aborts and read-only txns | Commit-heavy workloads |
| Popularity | Common (XA default) | Rare |

Presumed-abort is the pragmatic winner in most systems because aborts, read-only participants, and failures are common, and PA makes all of them cheap — no forced abort record, no abort acknowledgments, and the read-only optimization composes naturally. Presumed-commit optimizes the commit path but pays an unconditional forced write at the *start* of every transaction (to record that a transaction is in progress, so a forgotten one is not mistakenly presumed committed when it actually crashed mid-vote). That start-time cost is levied on *every* transaction including the ones that abort, which usually outweighs the savings on commits, so PA dominates in practice. The deeper lesson is that "what do we assume about the transactions we've forgotten?" is a real design lever with measurable cost.

### 4.5 Blocking behavior under different failures

Understanding *exactly* which failure blocks which protocol is the key to operational readiness. This table maps failure scenarios to outcomes.

| Failure scenario | 2PC | 3PC (synchronous) | Consensus commit |
|---|---|---|---|
| One participant crashes before voting | Coordinator times out, aborts | Aborts | Aborts (instance decides abort) |
| One participant crashes after voting Yes | Coordinator commits; participant recovers via log | Same | Same, but replicated |
| Coordinator crashes before deciding | Participants block (in-doubt) | Survivors elect + decide | New leader continues |
| Coordinator crashes after deciding, before sending | Participants block until coordinator recovers | Survivors decide | Decision durable in consensus log |
| Network partition | Blocks (safe) | May diverge (UNSAFE) | Minority side blocks, majority proceeds (safe) |

The single most important cell in this entire chapter is "3PC under network partition: may diverge (UNSAFE)." It is the reason 3PC is not used in production and the reason consensus-based commit exists. 2PC's failures are *safe but blocking* — it never disagrees, it only stalls, and stalls are correctable. 3PC's failures under partition are *unsafe* — it can silently commit on one side and abort on the other, which is worse than any stall because it corrupts data undetectably. Consensus commit gives the best of both: the majority partition proceeds (non-blocking) while the minority partition safely blocks (no divergence), so it is both live and safe under exactly the failures that break the other two.

### 4.6 Isolation guarantees provided

Because isolation is the property most affected by the choice of protocol, it deserves its own comparison. This table states what a *concurrent observer* can see under each approach.

| Protocol | Can observer see intermediate state? | Anomalies possible | Mitigation |
|---|---|---|---|
| 2PC | No (locks held until commit) | None (serializable) | Built-in via locking |
| 3PC | No (locks held) | None | Built-in |
| Saga | Yes (each step visible immediately) | Dirty reads, lost updates, non-repeatable reads | Semantic locks, commutativity, re-read |
| TCC | Reservations visible, final effects not | Reduced availability visible; no dirty final reads | Reservation isolates |
| Consensus commit | No (locks held) | None (serializable) | Built-in |

This table crystallizes the central trade of the whole chapter: **isolation is the price of going long-lived and loosely-coupled.** The strict protocols (2PC, 3PC, consensus commit) give you serializable isolation for free but demand short transactions and tight coupling. Sagas give you long-lived, loosely-coupled workflows but hand you the isolation problem to solve manually with countermeasures. TCC stakes out a clever middle: by making the visible intermediate state a *reservation* rather than a *final value*, it ensures observers never dirty-read something that might be undone — they only see "temporarily unavailable," which is a truthful and safe intermediate state. Choosing among these is really choosing how much isolation you are willing to give up for how much scalability and decoupling.

---

## 5. How it works — step by step

This section walks through the mechanics with executable-style code. The primary language is Go, chosen for its explicit concurrency and clarity around context deadlines, mutexes for shared coordinator state, and error handling. Python appears as a secondary illustration where its brevity aids understanding, and protocol logic is shown in language-neutral pseudocode where the *algorithm* matters more than the syntax. Every example emphasizes the durability discipline (force the log before you act), idempotency (operations safe to repeat), and bounded concurrency (no unbounded goroutine sprawl). Read the prose before each block: it tells you what invariant the code is protecting and where the subtle crash windows are.

Throughout, remember the load-bearing rules from §1: force the prepare record before voting Yes; force the decision before sending it; make every retryable operation idempotent; and never hold locks (or reservations) longer than necessary. The code makes these rules concrete.

A note on how to read the code that follows: treat every `force`/`Force`/`force_log` call as a *durability barrier* — an fsync that must complete before the next line runs, and whose placement is a correctness requirement rather than a performance tuning. Treat every mutex as protecting *only* in-memory shared state, orthogonal to durability. And treat every status check at the top of an operation as *idempotency armor* against the retries the network will inevitably send. If you internalize these three lenses — durability barriers, in-memory synchronization, and idempotency armor — you will find that the code in this section, and in real transaction systems, decomposes cleanly into those three concerns, each of which can be reasoned about and tested independently. Much of the difficulty beginners experience with commit-protocol code comes from conflating these three concerns; keeping them mentally separate is the key to writing and reviewing it correctly.

### 5.1 The 2PC coordinator (pseudocode)

The coordinator drives the two phases. In Phase 1 it broadcasts `PREPARE` and collects votes with a timeout; a missing vote counts as a `No` per AC3. If all vote `Yes`, it *forces its COMMIT decision to stable storage* — this is the atomic instant — and only then broadcasts `COMMIT`. If any vote is `No` (or times out), it decides `ABORT`. Note the deliberate ordering: the decision is durable before any decision message leaves the coordinator, so a crash after logging is recoverable and a crash before logging safely presumes abort. The pseudocode below abstracts the network but keeps the critical forced-write ordering explicit.

```pseudocode
function coordinator_commit(txn, participants):
    # ---- Phase 1: voting ----
    votes = {}
    for p in participants:                      # send in parallel with a deadline
        votes[p] = send_with_timeout(p, PREPARE(txn), T_vote)
    if any(votes[p] \!= YES for p in participants):
        decision = ABORT                        # AC3: one No forces abort
    else:
        decision = COMMIT                       # AC4: unanimous Yes -> commit

    # ---- The atomic instant: force decision BEFORE announcing ----
    if decision == COMMIT:
        force_log(txn, COMMIT)                  # must survive a crash here
    else:
        # presumed-abort: no forced record needed for abort
        pass

    # ---- Phase 2: dissemination ----
    for p in participants:
        retry_until_ack(p, decision, T_ack)     # resend on loss; participant idempotent
    if decision == COMMIT:
        log_forget(txn)                         # all acked -> GC the txn record
    return decision
```

The `retry_until_ack` loop is where the coordinator honors termination for the parts it controls: it keeps resending the decision until every participant acknowledges, tolerating message loss. On the coordinator's own recovery after a crash, it scans its log; if it finds a `COMMIT` record without a matching forget, it re-drives Phase 2 for that transaction; if it finds no record at all, presumed-abort means it does nothing (any inquiring participant will be told "abort"). This recovery logic is what makes the forced-write ordering pay off.

Note the two distinct timeouts, `T_vote` and `T_ack`, because conflating them is a common bug. `T_vote` bounds how long the coordinator waits for votes in Phase 1; if it fires, the coordinator *aborts* the transaction, which is always safe. `T_ack` bounds how long it waits for acknowledgments in Phase 2; if it fires, the coordinator must *not* abort — the decision is already made and durable — it must instead keep *retrying* the decision message until the participant acknowledges or recovers. In other words, a timeout in Phase 1 means "give up (abort)," but a timeout in Phase 2 means "try harder (resend)," and the reason is precisely the asymmetry of the durable decision point: before the decision is forced, aborting is safe; after it is forced, the outcome is settled and the coordinator's only remaining job is to deliver it. Getting these two timeout semantics backwards — aborting in Phase 2 or infinitely retrying in Phase 1 — is a classic and dangerous implementation error.

### 5.2 The 2PC participant with WAL of its vote (Go)

The participant is where the durability discipline is most delicate. On receiving `PREPARE`, it must decide whether it *can* commit, and if so, force a prepare record (containing redo/undo info and its `Yes` vote) to stable storage *before* replying `Yes`. Only after that flush returns does it enter the prepared state and reply. The Go code below models this with a `sync.Mutex` guarding the transaction table and an explicit `wal.Force` call that must complete before the vote is returned. The prepared state means locks stay held until Phase 2 arrives.

```go
package twopc

import (
	"context"
	"errors"
	"sync"
)

type State int

const (
	StateInit State = iota
	StatePrepared
	StateCommitted
	StateAborted
)

type WAL interface {
	Force(txnID string, rec Record) error // must fsync before returning
	Read(txnID string) (Record, bool)
}

type Record struct {
	State   State
	Redo    []byte
	Undo    []byte
}

type Participant struct {
	mu   sync.Mutex
	wal  WAL
	txns map[string]State
	// canCommit validates business rules and acquires local locks.
	canCommit func(ctx context.Context, txnID string) (redo, undo []byte, ok bool)
	applyRedo func(txnID string) error
	applyUndo func(txnID string) error
}

// Prepare handles Phase 1. It MUST force the log before voting Yes.
func (p *Participant) Prepare(ctx context.Context, txnID string) (vote string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// Idempotency: if we already prepared/decided, answer consistently.
	if st, ok := p.txns[txnID]; ok {
		switch st {
		case StatePrepared:
			return "YES", nil
		case StateAborted:
			return "NO", nil
		case StateCommitted:
			return "YES", nil // already committed; safe to report Yes
		}
	}

	redo, undo, ok := p.canCommit(ctx, txnID)
	if \!ok {
		p.txns[txnID] = StateAborted
		return "NO", nil // unilateral abort is safe (AC3)
	}

	// LOAD-BEARING: force the prepare record BEFORE voting Yes.
	if err := p.wal.Force(txnID, Record{State: StatePrepared, Redo: redo, Undo: undo}); err \!= nil {
		// Could not make the promise durable -> must vote No.
		p.txns[txnID] = StateAborted
		return "NO", nil
	}
	p.txns[txnID] = StatePrepared // now in the uncertainty window, holding locks
	return "YES", nil
}

// Decide handles Phase 2. Idempotent: safe to call repeatedly.
func (p *Participant) Decide(ctx context.Context, txnID string, commit bool) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	st, ok := p.txns[txnID]
	if ok && (st == StateCommitted || st == StateAborted) {
		return nil // already decided; idempotent ACK
	}
	if commit {
		if err := p.wal.Force(txnID, Record{State: StateCommitted}); err \!= nil {
			return err
		}
		if err := p.applyRedo(txnID); err \!= nil {
			return err
		}
		p.txns[txnID] = StateCommitted
	} else {
		_ = p.wal.Force(txnID, Record{State: StateAborted}) // PA: could skip
		_ = p.applyUndo(txnID)
		p.txns[txnID] = StateAborted
	}
	// release locks here (omitted); uncertainty window closes.
	return nil
}

var ErrInDoubt = errors.New("participant in-doubt: awaiting coordinator decision")
```

The `Prepare` and `Decide` methods are both idempotent, which is essential because the coordinator retries. Observe that a participant that has voted `Yes` and finds itself in `StatePrepared` with no decision arriving is *in-doubt* — the `ErrInDoubt` sentinel represents the uncertainty window. In a real system, `Decide` would also release the locks acquired during `canCommit`; that release is what ends the uncertainty window and restores concurrency for other transactions.

Note carefully the placement of the mutex and the WAL force relative to each other. The mutex serializes access to the in-memory `txns` map so that concurrent `Prepare`/`Decide` calls for different transactions do not corrupt shared state, satisfying the project's race-freedom requirement. The `wal.Force` call, however, is the *durability* boundary and is conceptually orthogonal to the mutex: even with perfect in-memory synchronization, a crash between "reply Yes" and "force the prepare record" would be catastrophic, which is why the force *precedes* the return. In production one must also be careful that holding the mutex across a slow `Force` (an fsync) does not serialize all transactions behind one disk flush — real implementations use per-transaction latches or group-commit batching so that many transactions' log records are flushed together, amortizing the fsync cost. The illustration keeps a single coarse mutex for clarity, but the comment about group commit is where real-world 2PC participants reclaim throughput.

### 5.3 Presumed-abort handling on recovery (pseudocode)

Presumed-abort's whole benefit shows up at *recovery time* and at *inquiry time*. When a recovering participant finds a transaction in `StatePrepared` in its log but does not know the outcome, it must ask the coordinator "what happened to T?" Under presumed-abort, if the coordinator has no record of T, the correct answer is `ABORT`. This lets the coordinator skip forcing abort records entirely — silence means abort. The following pseudocode shows both sides of the inquiry.

```pseudocode
# Participant recovery after a crash
function participant_recover():
    for txn in wal.scan():
        if txn.state == PREPARED:            # in-doubt: we voted Yes, don't know outcome
            outcome = ask_coordinator(txn.id) # or run cooperative termination with peers
            if outcome == COMMIT:
                apply_redo(txn); mark COMMITTED
            else:  # ABORT or "unknown" -> presumed abort
                apply_undo(txn); mark ABORTED
        # COMMITTED/ABORTED states need no action; already final

# Coordinator answering an inquiry under presumed-abort
function coordinator_inquiry(txn_id):
    rec = log.lookup(txn_id)
    if rec == null:            return ABORT   # PA: no record -> presume abort
    if rec.state == COMMIT:    return COMMIT
    return ABORT
```

The elegance is that the coordinator's abort path writes nothing and remembers nothing, yet inquiries still get the right answer because *absence is meaningful.* This is safe precisely because an aborted transaction leaves no committed effects anywhere — presuming abort for a forgotten transaction can never contradict reality, whereas presuming commit could (hence PC's extra start record).

This "absence is meaningful" design pattern recurs throughout distributed systems and is worth naming explicitly, because it is a powerful and slightly counterintuitive technique. Normally we think of state as something that must be *recorded* to be true; presumed-abort inverts this by making the *default interpretation of missing state* carry information. The catch, always, is that you may only presume a default that is safe to be wrong about in the "I forgot" direction — abort is safe because a forgotten transaction that actually committed would be a contradiction the forced-commit-record rule prevents. Whenever you design a protocol with a "no record means X" rule, you must prove that no reachable execution can leave you with no record when the truth was not-X; presumed-abort's proof is that commit *always* forces a record first, so no-record implies not-committed implies safe-to-abort. Recognizing this pattern lets you spot both correct uses (presumed-abort) and dangerous ones (presuming commit without the compensating start record).

### 5.4 Cooperative termination protocol (pseudocode)

When a prepared participant times out on the coordinator, rather than blocking forever it consults its peers. If any peer has already learned the decision, it relays it. This narrows the blocking window whenever the coordinator managed to inform *someone* before crashing. It cannot break the blocking result in the worst case (coordinator told no one), but it substantially helps in practice.

```pseudocode
function terminate_when_in_doubt(txn, peers):
    for q in peers:
        resp = ask_state(q, txn)
        if resp == COMMITTED:  return COMMIT      # a peer already committed
        if resp == ABORTED:    return ABORT       # a peer already aborted
        if resp == NOT_PREPARED:                  # a peer never even prepared
            return ABORT                          # then coordinator can't have committed
    # every peer is also PREPARED and equally in-doubt:
    return BLOCK   # genuinely undecidable; must wait for coordinator recovery
```

The rule `if any peer is NOT_PREPARED -> ABORT` is subtle and important: if even one participant never entered the prepared state, then the coordinator could not have received unanimous `Yes` votes, so it could not have committed, so aborting is safe. This lets the group unblock in more cases than naive "wait for coordinator" would. Only when *all* surviving peers are themselves prepared-and-in-doubt does the group truly block.

It is worth being precise about *why* cooperative termination cannot escape the blocking theorem, because the boundary is instructive. The protocol resolves the case where *some* reachable peer holds a decisive piece of information (a decision received, or the fact that it never prepared). But when every reachable peer is in exactly the same prepared-and-uncertain state, the group collectively holds no more information than any single member — the decisive bit (what the coordinator decided, or whether some unreachable peer voted No) simply is not present anywhere in the reachable set. Termination protocols redistribute existing information; they cannot manufacture information that was lost with the coordinator. This is the precise sense in which blocking is an *informational* limit: no amount of peer chatter creates a bit that no reachable process holds, which is exactly why the only true escape is to have stored that bit redundantly in the first place — the consensus-based approach.

### 5.5 A Saga orchestrator with a compensation stack (Go)

The saga orchestrator executes forward steps in order, pushing each step's compensation onto a stack as it goes. On any step's failure, it pops and runs compensations in reverse (LIFO), which is exactly the correct undo order. Context deadlines bound each step; the compensation stack is a plain slice guarded by nothing because it is owned by a single goroutine (the orchestrator), avoiding shared-state races entirely. This is the essence of orchestration-style sagas.

```go
package saga

import (
	"context"
	"fmt"
)

type Step struct {
	Name       string
	Action     func(ctx context.Context) error // forward transaction Ti
	Compensate func(ctx context.Context) error // Ci; must be idempotent
}

type Orchestrator struct {
	steps []Step
}

func (o *Orchestrator) Run(ctx context.Context) error {
	var completed []Step // compensation stack (LIFO), owned by this goroutine

	for _, s := range o.steps {
		if err := s.Action(ctx); err \!= nil {
			// backward recovery: compensate completed steps in reverse order
			compErr := o.compensate(context.Background(), completed)
			if compErr \!= nil {
				return fmt.Errorf("step %q failed: %w; compensation also failed: %v",
					s.Name, err, compErr)
			}
			return fmt.Errorf("step %q failed, saga compensated: %w", s.Name, err)
		}
		completed = append(completed, s) // push onto compensation stack
	}
	return nil // all steps succeeded
}

func (o *Orchestrator) compensate(ctx context.Context, completed []Step) error {
	// run compensations in reverse (LIFO); use a fresh context so shutdown
	// of the original ctx does not abort cleanup.
	for i := len(completed) - 1; i >= 0; i-- {
		s := completed[i]
		if s.Compensate == nil {
			continue // retriable/pivot step with no compensation
		}
		if err := s.Compensate(ctx); err \!= nil {
			// In production: retry with backoff; compensations must eventually succeed.
			return fmt.Errorf("compensation for %q failed: %w", s.Name, err)
		}
	}
	return nil
}
```

Two design choices deserve emphasis. First, `compensate` uses `context.Background()` rather than the (possibly-canceled) request context, because cleanup must run even if the original operation was canceled or timed out — you never want a canceled context to abandon compensations mid-unwind. Second, in a real orchestrator the completed-step list and the current position must be *persisted durably* after each step, so that if the orchestrator itself crashes it can resume compensation on restart; the in-memory slice here is the single-run illustration of a state that must be checkpointed.

Observe also that the orchestrator owns the `completed` slice exclusively within a single goroutine, so no mutex is needed to protect it — this is a deliberate application of "share memory by communicating" turned inside out: by *not* sharing the compensation stack across goroutines at all, we sidestep the entire class of data races on it. If the design were to execute steps concurrently (a fork-join saga where independent steps run in parallel), the compensation bookkeeping would become shared state requiring synchronization, and the correct undo order would become a partial order rather than a simple reverse. Keeping saga steps sequential unless there is a concrete throughput reason to parallelize is a sound default precisely because it keeps the compensation logic — the part most likely to harbor subtle bugs — single-threaded and easy to reason about.

### 5.6 A choreography example with events (Python)

Choreography replaces the central orchestrator with event publish/subscribe. Each service performs its local transaction and emits an event; the next service subscribes and reacts. Compensation is also event-driven: a failure emits a `*Failed` event that upstream services subscribe to in order to trigger their compensations. The Python sketch below shows the reactive style; note how the workflow logic is *distributed* across handlers, which is exactly the observability cost discussed in §4.2.

```python
# Choreography: no central controller; services react to events on a bus.
class OrderService:
    def on_start(self, cmd):
        order = create_order(cmd, status="PENDING")   # semantic lock
        bus.publish("OrderCreated", order_id=order.id, amount=cmd.amount)

    def on_payment_failed(self, evt):                 # compensation handler
        cancel_order(evt.order_id)                    # C1: undo the order

class PaymentService:
    def on_order_created(self, evt):
        try:
            charge(evt.order_id, evt.amount, idem_key=evt.order_id)
            bus.publish("PaymentCompleted", order_id=evt.order_id)
        except PaymentError:
            bus.publish("PaymentFailed", order_id=evt.order_id)  # triggers C1

class OrderConfirmer:
    def on_payment_completed(self, evt):
        set_order_status(evt.order_id, "CONFIRMED")   # release semantic lock

# Wiring: the "workflow" exists only as these subscriptions.
bus.subscribe("OrderCreated",     PaymentService().on_order_created)
bus.subscribe("PaymentCompleted", OrderConfirmer().on_payment_completed)
bus.subscribe("PaymentFailed",    OrderService().on_payment_failed)
```

The `idem_key=evt.order_id` on the charge is not optional — because the event bus may redeliver `OrderCreated`, the charge must be idempotent so a redelivery does not double-charge. The `status="PENDING"` on order creation is a *semantic lock*: it advertises that the order is mid-saga so downstream readers do not treat it as final. This tiny example already contains the two hardest saga disciplines (idempotency and semantic locks) that beginners routinely omit.

Notice how the "workflow" is nowhere written down explicitly — it exists only in the three `bus.subscribe` wirings at the bottom, and to understand the failure path you must mentally trace `PaymentFailed` back to `OrderService.on_payment_failed`. With three steps this is manageable; with a dozen services each publishing and subscribing to several event types, the graph of who-reacts-to-what becomes a maze that no single file captures, and adding a new step risks accidentally creating a cycle (service X's event triggers Y, whose event triggers X). This is the concrete, code-level manifestation of the observability cost from §4.2, and seeing it in a five-line example makes vivid why teams migrate to orchestration: not because choreography is wrong, but because the workflow's *shape* deserves to live in one readable place rather than being reconstructed from scattered subscriptions during a 3 a.m. incident.

### 5.7 A TCC reservation (Go)

TCC implements a two-phase commit at the business layer via reserve-then-finalize. The `Try` phase places a hold and records intent; `Confirm` finalizes using only what `Try` reserved; `Cancel` releases the hold. All three are idempotent, guarded by a status table so duplicates are no-ops, and `Try` must refuse if a `Cancel` already recorded the transaction (the empty-cancel/suspension case). The Go code models an account balance service.

```go
package tcc

import (
	"context"
	"errors"
	"sync"
)

type txStatus int

const (
	statusNone txStatus = iota
	statusTried
	statusConfirmed
	statusCancelled
)

type AccountTCC struct {
	mu        sync.Mutex
	available int64            // spendable balance
	frozen    int64            // held-but-not-yet-transferred
	status    map[string]txStatus
	holds     map[string]int64 // per-txn hold amount
}

func New(balance int64) *AccountTCC {
	return &AccountTCC{available: balance, status: map[string]txStatus{}, holds: map[string]int64{}}
}

var ErrInsufficient = errors.New("insufficient available balance")
var ErrCancelled = errors.New("transaction already cancelled")

// Try: reserve funds (move available -> frozen). Idempotent.
func (a *AccountTCC) Try(ctx context.Context, txID string, amount int64) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch a.status[txID] {
	case statusTried, statusConfirmed:
		return nil // idempotent replay
	case statusCancelled:
		return ErrCancelled // empty-cancel already happened; reject late Try
	}
	if a.available < amount {
		return ErrInsufficient
	}
	a.available -= amount
	a.frozen += amount
	a.holds[txID] = amount
	a.status[txID] = statusTried
	return nil
}

// Confirm: finalize the hold (frozen -> gone; the transfer completes). Idempotent.
func (a *AccountTCC) Confirm(ctx context.Context, txID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch a.status[txID] {
	case statusConfirmed:
		return nil // idempotent
	case statusTried:
		a.frozen -= a.holds[txID]
		delete(a.holds, txID)
		a.status[txID] = statusConfirmed
		return nil
	default:
		return errors.New("confirm without try") // must not happen; ordering bug
	}
}

// Cancel: release the hold (frozen -> available). Idempotent; handles empty-cancel.
func (a *AccountTCC) Cancel(ctx context.Context, txID string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	switch a.status[txID] {
	case statusCancelled:
		return nil // idempotent
	case statusTried:
		a.available += a.holds[txID]
		a.frozen -= a.holds[txID]
		delete(a.holds, txID)
		a.status[txID] = statusCancelled
		return nil
	case statusNone:
		a.status[txID] = statusCancelled // EMPTY CANCEL: record so late Try is rejected
		return nil
	default: // statusConfirmed
		return errors.New("cannot cancel a confirmed transaction")
	}
}
```

The `frozen` counter is the reservation that gives TCC its partial isolation: other transactions see `available` reduced, so they cannot spend the held funds, yet the transfer is not final until `Confirm`. The `statusNone -> statusCancelled` transition in `Cancel` is the *empty-cancel* handling that prevents the classic suspension bug where a `Cancel` outruns its `Try`; by recording the cancellation, a later-arriving `Try` is correctly rejected with `ErrCancelled`.

Trace the three tricky orderings this code defends against, because they are the entire reason TCC is harder than it looks. First, *duplicate Try*: a retried Try finds `statusTried` and returns `nil` without double-freezing — the hold is placed exactly once. Second, *Cancel-before-Try* (suspension): the Cancel writes a `statusCancelled` tombstone, so when the delayed Try finally arrives it sees the tombstone and refuses, preventing an orphaned hold that would never be confirmed or canceled. Third, *duplicate Confirm/Cancel*: both are no-ops on their terminal states, so redelivery is harmless. The `default` cases that return errors (Confirm without Try, Cancel of a Confirmed transaction) represent *ordering violations that should never occur* if the coordinator behaves correctly; surfacing them as loud errors rather than silently ignoring them is deliberate, because they indicate a coordinator bug that must be found rather than masked. This defensive posture — handle the expected races idempotently, but shout about the impossible ones — is the hallmark of production-grade reservation code.

### 5.8 An idempotency-key dedup for confirm/cancel (Go)

Idempotency is enforced with a durable dedup table keyed by an idempotency key (often the transaction ID plus operation name). Before performing an effect, check whether the key was already processed; if so, return the stored result without repeating the effect. The Go helper below wraps any effectful operation with dedup, using a mutex-guarded map as a stand-in for a durable store.

```go
package idem

import (
	"context"
	"sync"
)

type Store struct {
	mu   sync.Mutex
	seen map[string]result
}

type result struct {
	done bool
	err  error
}

func NewStore() *Store { return &Store{seen: map[string]result{}} }

// Do runs fn at most once per key. Concurrent/duplicate calls with the same
// key see the first outcome instead of re-executing the side effect.
func (s *Store) Do(ctx context.Context, key string, fn func(context.Context) error) error {
	s.mu.Lock()
	if r, ok := s.seen[key]; ok && r.done {
		s.mu.Unlock()
		return r.err // already applied: return stored outcome, DO NOT re-run
	}
	s.mu.Unlock()

	err := fn(ctx) // the actual side effect (charge, confirm, cancel...)

	s.mu.Lock()
	s.seen[key] = result{done: true, err: err}
	s.mu.Unlock()
	return err
}
```

In production the `seen` map must be a *durable, transactional* store, and ideally the dedup record is written *in the same local transaction* as the effect, so that "did the effect happen?" and "is it recorded as happened?" can never disagree across a crash. This co-located write is the difference between real exactly-once-effect and a race where the effect applies but the dedup record is lost, allowing a retry to double-apply.

A subtle concurrency hazard the illustration glosses over is the *concurrent-first-call* race: two duplicate requests with the same key arriving at nearly the same instant, both finding no record and both proceeding to run `fn`. The in-memory version releases the mutex during `fn`, so both could execute the side effect before either records completion — a double-apply despite the dedup. Real implementations close this window by making the dedup-record insert itself the concurrency gate: insert a "pending" record for the key *within* the same database transaction that will perform the effect, relying on the database's unique-constraint enforcement so that the second concurrent inserter fails and backs off rather than re-running the effect. This turns the idempotency check from a read-then-act pattern (racy) into an atomic insert-or-conflict pattern (safe), which is why production idempotency layers are almost always backed by a unique key in a transactional store rather than an in-memory map.

### 5.9 Consensus-based commit sketch (pseudocode)

Consensus commit replaces the single coordinator's decision with per-participant consensus instances over a set of acceptors. The transaction commits iff every participant's instance decides `prepared`. Because each decision is replicated across a majority, no single failure loses it. The sketch abstracts Paxos as `consensus_decide(instance, value)` which is safe under asynchrony and returns the single agreed value for that instance.

The mental shift this sketch requires is to stop thinking of "the coordinator's decision" as a thing stored in one place and start thinking of it as a *derived quantity* computed from a set of independently-replicated per-participant facts. In 2PC the sentence "the transaction committed" refers to a single log record on a single machine; in consensus commit that sentence has no single referent — it is a *conclusion* any node reaches by reading the per-participant consensus outcomes and applying the commit rule. Because the inputs to that conclusion are each majority-replicated, the conclusion itself is as durable as a majority, and because the rule is deterministic, every node that reads the same inputs reaches the same conclusion. This decomposition of "the decision" from a stored fact into a replicated-and-recomputed conclusion is the conceptual heart of why the protocol is non-blocking, and it is the same move that underlies replicated state machines generally.

```pseudocode
# Each participant i has its own consensus instance over acceptors A (|A| = 2f+1).
function paxos_commit(txn, participants):
    for i in participants:                    # in parallel
        proposal_i = try_prepare(i, txn)      # YES(prepared) or NO(aborted)
        # The value for instance i is agreed by consensus, not by one coordinator:
        decided[i] = consensus_decide(instance=(txn,i), value=proposal_i)

    if all(decided[i] == PREPARED for i in participants):
        outcome = COMMIT
    else:
        outcome = ABORT

    # The outcome itself is a deterministic function of replicated decisions,
    # so ANY node can recompute it after any leader failure -> non-blocking.
    for i in participants:
        notify(i, outcome)
    return outcome
```

The profound property is that `outcome` is a pure function of the `decided[]` values, and each `decided[i]` is durably replicated on a majority of acceptors, so *any* surviving node can recompute the outcome after the leader crashes — there is no single point whose failure loses the decision. Set the acceptor count to one and this degenerates exactly into 2PC (Gray and Lamport's unification): the lone acceptor is the lone coordinator, and blocking returns. Add acceptors and you buy non-blocking resilience continuously.

The message-count comparison is instructive and less discouraging than it first appears. Naive Paxos Commit uses more messages than 2PC — each participant's vote goes through a full consensus round rather than a single message to one coordinator — but Gray and Lamport show that in the fault-free fast path, with an optimization that lets participants send their prepared value directly to acceptors, Paxos Commit achieves the *same message delay* as 2PC (a constant number of message hops) while tolerating acceptor failures. So the extra cost is in message *count* and machine count, not in the critical-path *latency* that users feel. Given that the acceptors are usually the same replicas already storing the data for durability, the practical overhead over 2PC is modest, and the payoff — never blocking on a single failure — is exactly the property that makes the difference between a database that stays up during a node failure and one that stalls. This favorable trade is why the technique became the default foundation for the strongly-consistent distributed databases of the last fifteen years.

---

## 6. Mental models / diagrams

Diagrams turn the message-passing protocols into something you can see. Each of the following ASCII figures captures one protocol or scenario; read the accompanying paragraph to connect the picture to the invariants. Time flows downward in the sequence charts, and each vertical line is a process.

A word on how to *use* these diagrams rather than merely glance at them. The most valuable habit is to trace a failure into the diagram by covering part of it with your hand: place your hand at the moment of a crash and ask, for each process, "what does this process know, and what will it do next?" The blocking, divergence, and safety properties of every protocol fall out of that single exercise, because they are all statements about what processes can and cannot infer at specific cut points in the execution. The diagrams are not decoration; they are the state space you reason over, and fluency with them is fluency with the protocols themselves.

### 6.1 2PC happy path (message sequence)

The happy path shows the two round trips clearly: PREPARE/vote, then decision/ACK, with the coordinator's forced log write sitting between them as the atomic instant. Notice that participants force their prepare records *before* replying YES, and the coordinator forces COMMIT *before* sending it.

```text
 Coordinator                 Participant A            Participant B
     |                            |                        |
     |------- PREPARE ----------->|                        |
     |------- PREPARE ------------|----------------------->|
     |                     force(prepared)          force(prepared)
     |<------ YES ----------------|                        |
     |<------ YES ----------------|------------------------|
  force(COMMIT)  <== the atomic instant: decision is now durable
     |------- COMMIT ------------>|                        |
     |------- COMMIT -------------|----------------------->|
     |                     force(committed)         force(committed)
     |                     release locks            release locks
     |<------ ACK ----------------|                        |
     |<------ ACK ----------------|------------------------|
  log_forget(txn)
```

The chart makes the ordering discipline visible: every `force(...)` precedes the message that depends on it. If you cover the bottom half with your hand at the "force(COMMIT)" line, you can see that everything above is recoverable-as-abort and everything below is recoverable-as-commit — that single line is the boundary between the two possible worlds.

Count the round trips and you see why 2PC costs what it does: there are two full request-response exchanges (PREPARE→YES, then COMMIT→ACK), so the client-perceived latency is roughly two network round trips plus the coordinator's forced log flush plus each participant's two forced flushes. In a single datacenter with sub-millisecond RPCs this is tolerable; across regions, where a round trip can be 100+ milliseconds, two round trips plus disk flushes make cross-region 2PC painfully slow, which is another reason wide-area distributed transactions gravitate toward asynchronous saga patterns or toward consensus protocols that overlap the commit with replication they were paying for anyway.

### 6.2 2PC coordinator crash: the blocking scenario

Now inject the fatal failure: the coordinator crashes right after collecting votes, before sending any decision. Both participants are prepared, holding locks, and cannot tell whether the coordinator committed or aborted. They block.

```text
 Coordinator                 Participant A            Participant B
     |------- PREPARE ----------->|----------------------->|
     |<------ YES ----------------|------------------------|
     |<------ YES ----------------|------------------------|
   [ CRASH ]  X  (decision never sent; maybe not even logged)
     .                            |                        |
     .                     force(prepared)          force(prepared)
     .                     locks HELD                locks HELD
     .                     timeout waiting...        timeout waiting...
     .                            |<== in-doubt ==>|       |
     .                     "Do YOU know?" ---------->        (cooperative
     .                            |<---- "no, also prepared" termination fails:
     .                     BLOCK (must wait for coordinator recovery)  both in-doubt)
```

This is the picture every distributed-systems engineer must carry in their head. The X marks the single failure that 2PC cannot recover from without waiting; the "locks HELD" annotations show why the cost is not just this transaction but every other transaction contending for the same rows. Cooperative termination between A and B fails here because *both* are equally in-doubt — neither knows more than the other. Only the coordinator's recovery (reading its log) or a human can break the deadlock.

Compare this diagram mentally with what the same scenario looks like under consensus-based commit and the value proposition becomes obvious. Replace the single coordinator line with a *group* of three coordinator replicas sharing a Paxos log; when one crashes at the X, the other two elect a new leader that reads the replicated decision (or the absence of one) from the shared log and immediately re-drives Phase 2. The participants that were blocked in this diagram would instead receive their decision within an election timeout — seconds at most, not "until a human intervenes." The only thing that changed is *where the decision was stored*: moving it from one disk to a majority of disks converts an unbounded, human-scale blocking window into a bounded, automatic recovery. That single change is the entire practical difference between 2PC and the modern databases built on consensus commit.

### 6.3 Saga forward + compensation timeline

The saga runs forward, committing each step immediately, until a step fails; then it unwinds by running compensations in reverse. Unlike 2PC, nothing blocks and no locks are held, but intermediate state is visible between steps.

```text
 time ->
   T1 commit    T2 commit    T3 FAILS
  [Reserve]----[Reserve]----[Charge X]
   Flight       Hotel         |
     |            |           v (failure detected)
     |            |        <backward recovery begins>
     |            |
     |         C2 run  <----- compensate Hotel (cancel reservation)
     |          [Cancel Hotel]
     |            |
  C1 run  <------------------ compensate Flight (cancel reservation)
  [Cancel Flight]
   |
   v  saga ends: net effect = nothing happened (semantically)
```

The timeline shows backward recovery: compensations C2 then C1 run in the reverse of the forward order, LIFO, so dependencies unwind correctly (you cancel the hotel before the flight, matching the stack discipline in the §5.5 code). Between "T1 commit" and "C1 run," an observer could have seen the flight reservation exist — that is the visible intermediate state, the isolation gap that semantic locks must guard.

Contrast the *time axis* of this diagram with the 2PC sequence charts to internalize the deepest difference between the two families. The 2PC charts measure time in milliseconds — the protocol is a tight burst of messages and flushes that completes or blocks quickly. The saga timeline can stretch across seconds, minutes, or days, with real gaps between steps where a human approves something or a third-party API responds slowly. This difference in *timescale* is the root of everything else: 2PC can hold locks because its window is tiny, while a saga cannot hold locks because its window is enormous, and so a saga must trade isolation for the ability to span that long window without freezing the resources it touches. When choosing between the families, the first question to ask is simply "how long is the window?" — and the honest answer usually decides the pattern before any other consideration.

### 6.4 3PC phases (and where partition breaks it)

Three-Phase Commit inserts preCommit between voting and finalizing so that no participant is a single failure away from an undecidable state. The diagram shows the three phases and annotates the partition hazard.

```text
 Coordinator                 Participants
     |---- canCommit? --------->|      Phase 1: vote
     |<--- YES -----------------|
     |---- preCommit ---------->|      Phase 2: "all agreed, prepare to commit"
     |<--- ACK -----------------|      (participants now KNOW outcome = commit)
     |---- doCommit ----------->|      Phase 3: finalize
     |<--- ACK -----------------|

  PARTITION HAZARD:
   If coordinator sends preCommit to {A} but not {B}, then splits:
     Side {A}: saw preCommit -> on timeout, COMMITS
     Side {B}: never saw preCommit -> on timeout, ABORTS
   => split-brain: same txn committed on one side, aborted on the other (AC1 broken)
```

The three phases succeed at removing 2PC's single-failure ambiguity *under synchrony*, but the annotated partition hazard shows precisely why 3PC is unsafe in real networks: the timeout-based termination rules on the two sides of a partition reach opposite, locally-correct conclusions, violating uniform agreement. This is the diagram to reach for when someone asks "why not just use 3PC?"

The subtle point the diagram encodes is that *both* sides behave correctly according to 3PC's own rules — neither side is buggy, neither made a mistake. Side A saw pre-commit and correctly inferred "everyone must have voted yes, so commit is safe." Side B never saw pre-commit and correctly inferred "no one could have committed yet, so abort is safe." Each inference is sound *given the information available on that side of the partition*. The catastrophe is that the two locally-sound inferences are globally contradictory, and the protocol has no way to detect that its "everyone" is really only "everyone on my side of the split." This is the essence of why partition-tolerance is the hard requirement in CAP: a protocol cannot make a globally-safe decision from purely local information when the network has silently divided the world into two, and 3PC's reliance on local timeout inference is exactly the assumption that fails.

### 6.5 TCC try/confirm/cancel

TCC's two-phase business-layer commit reserves in Try, then either Confirms all or Cancels all. The reservation (frozen funds, pending seat) is the visible-but-safe intermediate state.

```text
        ---- Phase 1: TRY (reserve) ----
 Coord --> AcctA.Try(hold $100)      available-=100, frozen+=100  [OK]
 Coord --> Inv.Try(hold 1 seat)      seat -> RESERVED-PENDING     [OK]

   all Try OK?  --------- YES ----------\           ---- NO / timeout ----\
        v                                                v
  ---- Phase 2a: CONFIRM ----             ---- Phase 2b: CANCEL ----
 Coord --> AcctA.Confirm  frozen-=100     Coord --> AcctA.Cancel   available+=100
 Coord --> Inv.Confirm    seat -> SOLD    Coord --> Inv.Cancel     seat -> AVAILABLE
        (idempotent)                              (idempotent, empty-cancel safe)
```

The picture mirrors 2PC's structure (Try ≈ prepare, Confirm ≈ commit, Cancel ≈ abort) but at the application layer with reservations instead of locks. The key visual insight is that during Phase 1 the resources are *held* (frozen/pending), giving isolation without database locks, and Phase 2 is guaranteed to succeed because Try already validated everything — Confirm cannot fail for business reasons, which is what makes TCC's two-phase structure sound.

Reading these five diagrams together reveals a unifying grammar. Every strict protocol has a *voting* moment (PREPARE / canCommit? / Try) where participants promise, a *durable decision* moment (the coordinator's forced write / preCommit / the all-Try-succeeded check), and a *finalization* moment (COMMIT / doCommit / Confirm) with a symmetric *undo* path (ABORT / Cancel / compensation). What distinguishes the protocols is *where the durable decision lives and how it survives failure*: in one fragile coordinator (2PC, blocks), in a buffer state assuming synchrony (3PC, diverges under partition), in a replicated consensus log (consensus commit, non-blocking), or nowhere central at all with per-step commits and reverse-order undo (saga, no isolation). Holding this shared grammar in mind turns the zoo of protocols into variations on a single theme, which is the most durable way to remember them long after the specific message names fade.

---

## 7. Code snippet

The following is a complete, runnable Go program implementing a saga orchestrator for a multi-step travel booking: reserve a flight, then a hotel, then a car. If any step fails, the previously completed steps are compensated in reverse order (LIFO), exactly as an orchestration-style saga demands. The program is deliberately race-clean: the orchestrator runs in a single goroutine and owns the compensation stack, each service guards its state with a `sync.Mutex`, and compensations run under a fresh context so cancellation of the request does not abandon cleanup.

The design demonstrates the core saga disciplines from earlier sections: each forward step commits immediately at its own service (no distributed locks held across the whole booking), each service exposes an idempotent compensation, and the orchestrator drives backward recovery on failure. The `failAt` field on the demo lets you inject a failure at a chosen step to watch the compensation cascade. In a production system the orchestrator's step index and compensation stack would be persisted durably after each step so a crashed orchestrator could resume; here they live in memory to keep the example self-contained and runnable.

To run it: save as `main.go` and execute `go run -race main.go`. The `-race` flag confirms the program is free of data races. Change `failAt` to `0`, `1`, `2`, or `3` to see the booking succeed fully (`3`) or fail-and-compensate at each earlier step.

The program is deliberately minimal so the saga mechanics stand out, but it is worth cataloguing what a production version would add so you can see the gap between illustration and real system. It would persist the compensation stack and current step to durable storage after each step, so an orchestrator crash resumes rather than restarts. It would wrap each `Reserve` and `Cancel` in retry-with-backoff, since a transient network error should not abort a whole booking. It would attach a unique booking-scoped idempotency key to every remote call so retries and resumptions do not double-reserve or double-cancel. It would emit structured logs and metrics (step latencies, compensation counts, failure rates) for observability. And it would run the whole thing inside a durable workflow engine so the orchestrator itself is fault-tolerant. Each of these additions maps directly onto a principle from earlier sections, and mentally applying them to this skeleton is an excellent way to check your understanding of what production saga correctness actually requires.

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// ---- A generic service that reserves and cancels a resource ----

type Service struct {
	name       string
	mu         sync.Mutex
	reserved   map[string]bool // bookingID -> reserved?
	shouldFail bool
}

func NewService(name string, shouldFail bool) *Service {
	return &Service{name: name, reserved: map[string]bool{}, shouldFail: shouldFail}
}

// Reserve is the forward transaction Ti.
func (s *Service) Reserve(ctx context.Context, bookingID string) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shouldFail {
		return fmt.Errorf("%s: reservation rejected", s.name)
	}
	if s.reserved[bookingID] {
		return nil // idempotent: already reserved
	}
	s.reserved[bookingID] = true
	fmt.Printf("  [%s] reserved for %s\n", s.name, bookingID)
	return nil
}

// Cancel is the compensating transaction Ci. It is idempotent.
func (s *Service) Cancel(ctx context.Context, bookingID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if \!s.reserved[bookingID] {
		return nil // idempotent: nothing to cancel (or already cancelled)
	}
	delete(s.reserved, bookingID)
	fmt.Printf("  [%s] CANCELLED reservation for %s\n", s.name, bookingID)
	return nil
}

// ---- Saga orchestrator ----

type Step struct {
	Name       string
	Action     func(ctx context.Context) error
	Compensate func(ctx context.Context) error
}

type Saga struct{ steps []Step }

func (sg *Saga) Run(ctx context.Context, bookingID string) error {
	var completed []Step // compensation stack, owned by this goroutine only

	for _, st := range sg.steps {
		fmt.Printf("-> executing step: %s\n", st.Name)
		if err := st.Action(ctx); err \!= nil {
			fmt.Printf("\!\! step %q failed: %v\n", st.Name, err)
			fmt.Printf("-- beginning backward recovery (%d step(s) to compensate)\n", len(completed))
			if cerr := sg.compensate(completed); cerr \!= nil {
				return fmt.Errorf("saga failed at %q and compensation errored: %w", st.Name, cerr)
			}
			return fmt.Errorf("saga rolled back after failure at %q: %w", st.Name, err)
		}
		completed = append(completed, st)
	}
	return nil
}

func (sg *Saga) compensate(completed []Step) error {
	// fresh context: cleanup must not be abandoned if the request ctx expired
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var firstErr error
	for i := len(completed) - 1; i >= 0; i-- { // reverse (LIFO)
		st := completed[i]
		if st.Compensate == nil {
			continue
		}
		if err := st.Compensate(ctx); err \!= nil && firstErr == nil {
			firstErr = err // record first failure; keep compensating the rest
		}
	}
	return firstErr
}

// ---- Demo ----

func buildSaga(flight, hotel, car *Service, bookingID string) *Saga {
	return &Saga{steps: []Step{
		{
			Name:       "reserve-flight",
			Action:     func(ctx context.Context) error { return flight.Reserve(ctx, bookingID) },
			Compensate: func(ctx context.Context) error { return flight.Cancel(ctx, bookingID) },
		},
		{
			Name:       "reserve-hotel",
			Action:     func(ctx context.Context) error { return hotel.Reserve(ctx, bookingID) },
			Compensate: func(ctx context.Context) error { return hotel.Cancel(ctx, bookingID) },
		},
		{
			Name:       "reserve-car",
			Action:     func(ctx context.Context) error { return car.Reserve(ctx, bookingID) },
			Compensate: func(ctx context.Context) error { return car.Cancel(ctx, bookingID) },
		},
	}}
}

func main() {
	// failAt: 0=flight fails, 1=hotel fails, 2=car fails, 3=all succeed
	const failAt = 2
	bookingID := "BK-1001"

	flight := NewService("flight", failAt == 0)
	hotel := NewService("hotel", failAt == 1)
	car := NewService("car", failAt == 2)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	sg := buildSaga(flight, hotel, car, bookingID)
	err := sg.Run(ctx, bookingID)

	fmt.Println("----------------------------------------")
	if err \!= nil {
		if errors.Is(err, context.DeadlineExceeded) {
			fmt.Println("RESULT: timed out")
		} else {
			fmt.Printf("RESULT: booking failed & compensated: %v\n", err)
		}
	} else {
		fmt.Println("RESULT: booking fully committed (all reservations held)")
	}
}
```

Trace through the `failAt = 2` case mentally: the flight reserves, the hotel reserves, then the car fails; the orchestrator pushes flight and hotel onto the compensation stack, and on the car failure it pops hotel (cancels it) then flight (cancels it), leaving the system in a clean net-nothing state. This is precisely the LIFO backward-recovery behavior the saga pattern guarantees, and running under `-race` verifies the shared `Service` state is accessed safely under its mutex.

---

## 7b. Worked example (trace, step by step)

Concrete message traces cement the protocols. We give two: a 2PC where the coordinator crashes and participants block, then recover via cooperative termination; and a saga where step 3 fails and compensations C2, C1 run. Read each trace slowly, pausing at each numbered step to note the *durable* state at every process and the *messages in flight* — the correctness of the whole protocol hinges on what survives at exactly the moments a crash could occur, and a trace is the most reliable way to check that survival claim by hand.

### 7b.1 2PC coordinator crash and cooperative termination

Consider a transaction T across coordinator C and participants P1, P2, P3. Follow the numbered steps, watching the state of each participant and the location of the durable decision.

1. **C -> P1, P2, P3: `PREPARE(T)`.** The coordinator broadcasts the vote request. All three participants are in `INIT`.
2. **P1 forces prepare record, replies `YES`.** P1 acquires locks, writes redo/undo + `prepared` to its WAL, flushes, and votes Yes. P1 is now `PREPARED`, holding locks, in the uncertainty window.
3. **P2 forces prepare record, replies `YES`.** Same as P1. P2 is `PREPARED`.
4. **P3 forces prepare record, replies `YES`.** All three are now `PREPARED`. The coordinator has received three Yes votes.
5. **C is about to force `COMMIT` — and crashes.** Critically, C crashes *before* it forces its decision and *before* it sends any decision message. The decision does not exist anywhere durably.
6. **P1, P2, P3 wait.** Each is `PREPARED`, holding locks, expecting a decision. Their timers run.
7. **Timeout at P1.** P1's decision timer fires. It does not block blindly; it launches the cooperative termination protocol, asking peers P2 and P3 for the outcome.
8. **P1 -> P2: `STATE?(T)`. P2 replies `PREPARED`.** P2 knows no more than P1 — it is also in-doubt.
9. **P1 -> P3: `STATE?(T)`. P3 replies `PREPARED`.** P3 is also in-doubt. Cooperative termination cannot resolve: every reachable peer is equally uncertain.
10. **P1 (and P2, P3) BLOCK.** Because no participant reached a decision and none is `NOT_PREPARED`, they cannot safely commit or abort. They must wait, locks held. This is the blocking result in action.
11. **C recovers.** The coordinator process restarts and runs recovery. It scans its log for T.
12. **C finds no COMMIT record for T -> presumed abort.** Under presumed-abort, the absence of a decision record means the transaction is aborted (C had not yet forced COMMIT in step 5). C now knows the safe answer.
13. **C -> P1, P2, P3: `ABORT(T)`.** The coordinator disseminates the (recovered) decision.
14. **Each participant applies undo, releases locks, ACKs.** P1, P2, P3 roll back their prepared changes, force `aborted`, release locks — the uncertainty window finally closes — and acknowledge.
15. **Outcome: T aborted, atomicity preserved (AC1 held).** All participants reached the *same* decision (abort); nothing partial persisted. The cost was the blocking interval from step 6 to step 13, during which locks were held.

The lesson is stark: 2PC never *violated* correctness (all agreed on abort), but it *blocked* from step 6 to step 13 — an interval bounded only by the coordinator's recovery time. Had the coordinator's disk been destroyed in step 5, the transaction would be permanently in-doubt, requiring manual resolution. This is exactly the failure that consensus-based commit eliminates by replicating the decision.

A useful variation to trace on your own: suppose the coordinator in step 5 crashes *after* forcing COMMIT but before sending any COMMIT message. Now step 12 changes — recovery finds a COMMIT record — and the coordinator drives the transaction to *commit* rather than abort. The participants, who were blocked identically in steps 6–10, now receive COMMIT and finalize. The instructive point is that the participants' experience up to step 10 is *byte-for-byte identical* in the commit and abort variants — they cannot tell which world they are in, which is precisely why they must block rather than guess. Only the coordinator's durable log distinguishes the two worlds, and that is why losing that log is catastrophic and replicating it is salvation.

### 7b.2 Saga with failure at step 3

Now a saga S with forward steps T1 (reserve flight), T2 (reserve hotel), T3 (charge card) and compensations C1 (cancel flight), C2 (cancel hotel). Suppose T3 fails.

1. **Orchestrator executes T1 (reserve flight): success.** The flight is reserved and *committed immediately* at the flight service. The compensation stack is now [C1].
2. **Intermediate state is visible.** At this instant, any concurrent reader of the flight service sees the reservation exist — this is the isolation gap. A semantic lock (marking it `PENDING`) would advertise its provisional nature.
3. **Orchestrator executes T2 (reserve hotel): success.** The hotel is reserved and committed. The compensation stack is now [C1, C2].
4. **Orchestrator executes T3 (charge card): FAILS.** The payment gateway declines. No pivot has been crossed (charge *is* the pivot here, and it failed before committing), so backward recovery is the correct response.
5. **Backward recovery begins.** The orchestrator will pop the compensation stack in LIFO order: C2 first, then C1.
6. **Orchestrator runs C2 (cancel hotel).** The hotel reservation is released. Because C2 is idempotent, even if it had partially run before, re-running is safe. The stack is now [C1].
7. **Orchestrator runs C1 (cancel flight).** The flight reservation is released. Stack is now empty.
8. **Outcome: net-nothing.** Semantically, no booking occurred; the flight and hotel reservations are gone, no charge was made. Atomicity is achieved *through compensation* rather than through locking, and at no point did the saga block or hold cross-service locks.

Contrast the two traces: the 2PC trace preserved isolation (locks) but blocked on failure; the saga trace never blocked but briefly exposed intermediate state (steps 2–3). This is the central trade of the chapter made concrete in two side-by-side execution histories. Note also that if T3 had been *after* the pivot, the correct response would have been forward recovery (retry T3 until it succeeds) rather than compensation — the recovery direction is determined by the step's position relative to the pivot.

---

## 7c. Real-world case studies

### Case study 1 — Google Spanner: 2PC over Paxos groups with TrueTime

Google Spanner is the archetype of consensus-based distributed transactions at planetary scale. Each shard of data (a "split") is replicated across datacenters as a **Paxos group**, so every participant in a transaction is not a single fragile machine but a fault-tolerant replicated entity. A cross-shard transaction runs **Two-Phase Commit across the Paxos leaders** of the involved groups: the coordinator leader drives prepare and commit exactly as in classic 2PC, but because each participant (and the coordinator itself) is a Paxos group, a leader crash does not block the transaction — a new leader is elected within the group and continues from the replicated log. This is precisely the "consensus removes the single point of blocking" idea of §1.12 realized in production. Spanner layers **TrueTime** — an API exposing bounded-uncertainty globally-synchronized clocks backed by GPS and atomic clocks — on top, using commit-wait to guarantee external consistency (linearizability) across datacenters. The result is globally-distributed, strictly-serializable ACID transactions, long thought impossible at that scale, and it directly inspired open-source successors like CockroachDB, YugabyteDB, and TiDB.

### Case study 2 — Bank transfer via XA / JTA two-phase commit

The classic enterprise use of 2PC is the XA standard, exposed in Java as the **Java Transaction API (JTA)** and orchestrated by a transaction manager (JBoss/WildFly's Narayana, Atomikos, or a commercial app server). A canonical example is a funds transfer that must update an account balance in one XA-capable resource (say an Oracle database) and post a message to an XA-capable message queue (say IBM MQ) atomically: the JTA transaction manager acts as coordinator, enlists both resources, drives `xa_prepare` on each, and then `xa_commit` or `xa_rollback`. This works and provides real atomicity, but it inherits every 2PC pain point discussed here: the resources hold locks during the prepared window, a transaction-manager crash leaves **in-doubt transactions** that a DBA must resolve manually (Oracle's `V$GLOBAL_TRANSACTION` view and `COMMIT FORCE`/`ROLLBACK FORCE` commands exist exactly for this), and throughput suffers under contention. XA remains widely deployed in banking and legacy enterprise systems precisely because those domains value strict atomicity over availability and run in controlled single-datacenter networks where blocking is tolerable and partitions are rare.

### Case study 3 — E-commerce order fulfillment sagas on Temporal/Cadence

Modern microservice companies (Uber, Netflix, and countless e-commerce platforms) implement long-lived business processes as **orchestration-style sagas** on durable workflow engines — Uber's Cadence and its successor **Temporal** being the dominant open-source choices. An order-fulfillment workflow might reserve inventory, authorize payment, create a shipment, and notify the customer, with compensations to release inventory and void authorization on failure. The workflow engine persists the workflow's state (which step it is on, the results so far) to a durable store after every step, so if a worker crashes mid-saga, another worker resumes exactly where it left off — this is orchestration with durable execution, solving the "make the orchestrator fault-tolerant" problem of §1.9. Temporal makes compensations natural via defer-like patterns and guarantees each activity runs with configurable retries and idempotency, letting engineers express complex sagas as ordinary-looking sequential code while the engine handles the distributed failure semantics underneath. This has become the default architecture for cross-service consistency at scale precisely because it makes the workflow explicit and observable.

### Case study 4 — Payment reservation with TCC in Seata

**Seata** (Simple Extensible Autonomous Transaction Architecture), open-sourced by Alibaba, offers several distributed-transaction modes including a **TCC mode** heavily used in payment and inventory systems. In Alibaba's e-commerce flows, placing an order must reserve balance, reserve inventory, and reserve a coupon, all atomically across services. Each service implements `Try` (freeze the balance / hold the stock / lock the coupon), `Confirm` (deduct the frozen balance / decrement the held stock / consume the coupon), and `Cancel` (unfreeze / release / unlock). Seata's transaction coordinator drives the two-phase try-then-confirm/cancel across services, and the framework provides the idempotency and empty-cancel/suspension handling described in §1.11 and §5.7. TCC is chosen over Seata's AT (automatic 2PC-like) mode when the business logic naturally maps onto reserve-then-finalize and when avoiding database locks during the (potentially long) confirmation window is important — for example, when a human or a slow risk-check sits between Try and Confirm. It is a textbook production instance of application-layer two-phase commit with business-semantic reservations.

### Case study 5 — Kafka transactions and exactly-once processing

The unifying thread across these five case studies is that each one places the durable decision — or the durable ordering that makes a decision unnecessary — into a *replicated* substrate, and each one leans on *idempotency* to survive the retries that unreliable networks force. Spanner and Kafka replicate via consensus; the XA case accepts blocking because its single-datacenter substrate rarely partitions and a human backstop exists; the saga and TCC cases push durability into a workflow engine or a reservation store and make every operation idempotent. Seen this way, the case studies are not five unrelated systems but five points on the same design space defined by two axes: where the durable decision lives, and how retries are made safe. Any new distributed-transaction design you encounter can be located on those same two axes, which is why studying these five gives disproportionate leverage over the whole field.

Apache Kafka provides **transactions** to achieve exactly-once *effects* in stream processing — the classic "consume from topic A, process, produce to topic B, and commit the consumer offset, all atomically" pattern. Under the hood Kafka combines an **idempotent producer** (each producer has a producer ID and per-partition sequence numbers so the broker deduplicates retried sends) with a **transaction coordinator** that runs a two-phase-commit-like protocol: the producer's writes to multiple partitions and its consumer-offset commit are grouped into a transaction, and the coordinator writes transaction markers so consumers reading with `read_committed` isolation only see committed records. This is not a general cross-database transaction — it works within Kafka's own storage — but it embodies the same principles: a coordinator, a two-phase commit, idempotency keys (producer ID + sequence number) to make retries safe, and durable markers so the decision survives crashes. It is the mechanism behind Kafka Streams' exactly-once guarantee and a widely-deployed real-world example of transactional messaging that turns at-least-once delivery into exactly-once effects.

---

## 8. Common pitfalls & gotchas

1. **Forgetting to force the log before acting.** The single most common correctness bug: replying `YES` before the prepare record is durable, or sending `COMMIT` before the decision is durable. A well-timed crash then produces disagreement (AC1 violation). The rule is absolute — force before you promise, force before you announce.

2. **Non-idempotent compensations or confirms.** Networks retry, so every compensation, Confirm, and Cancel *will* eventually be delivered more than once. A compensation that subtracts a fixed amount, or a Confirm that charges again, corrupts data on the second delivery. Guard every effect with a status check or idempotency key.

3. **Compensating with the request context.** Running compensations under the same (possibly already-canceled or timed-out) context that triggered the failure causes cleanup to abort mid-unwind, leaving orphaned reservations. Always compensate under a fresh context with its own deadline.

4. **Assuming 3PC is safe.** Engineers who read about 3PC's "non-blocking" property sometimes deploy it, unaware it is unsafe under network partitions. In a partition it can silently commit on one side and abort on the other — corruption worse than blocking. Never use 3PC in a partition-prone network; use consensus-based commit instead.

5. **Holding database locks across a saga.** The whole point of a saga is *not* to hold locks across the long-lived process. Beginners sometimes wrap saga steps in a database transaction that stays open, reintroducing exactly the blocking they were trying to avoid. Each saga step must be its own short, committed local transaction.

6. **Ignoring the isolation gap in sagas.** Because saga steps commit immediately, intermediate state is visible. Failing to add semantic locks (e.g., `PENDING` status) lets downstream systems read and act on provisional data, laundering a dirty read into an irreversible action (like shipping goods for an order that later gets canceled).

7. **Two pivots in one saga.** A saga must have at most one point of no return. If two steps are both irreversible (uncompensatable) and non-retriable, a failure between them is unrecoverable in either direction. Redesign so there is exactly one pivot, with compensatable steps before and retriable steps after.

8. **Empty-cancel / suspension race in TCC.** A `Cancel` can arrive before its `Try` (the Try was delayed or lost). If Cancel does not record the cancellation, a late-arriving Try will reserve resources that are never confirmed or canceled — an orphaned hold. Cancel must record a tombstone so a subsequent Try is rejected.

9. **Treating timeouts as certain failure detection.** A timed-out participant might be slow, not dead. Acting on a timeout as if the peer definitely crashed (especially in 3PC-style termination) causes divergence under partition. Timeouts are heuristics; design so that acting on a wrong timeout is still *safe* (blocks rather than diverges).

10. **No coordinator recovery log.** A coordinator that does not durably log its decisions cannot recover them after a crash, turning every crash into a permanent in-doubt situation requiring manual resolution. The recovery log is not optional in real 2PC.

11. **Coordinator as a single point of failure.** Basic 2PC's coordinator is a SPOF; if it and its disk are lost, transactions are permanently undecidable. Production systems must make the coordinator fault-tolerant (replicate it via consensus) or accept the blocking risk explicitly with operational runbooks.

12. **Unbounded blocking with no monitoring.** Even correct 2PC blocks on coordinator failure; without alerting on long-held prepared transactions and lock waits, a single crash cascades into a full outage before anyone notices. Monitor prepared-state duration and in-doubt transaction counts.

13. **Assuming exactly-once delivery.** Exactly-once *delivery* is impossible; only exactly-once *effects* (via idempotency) are achievable. Designs that assume the network delivers each message exactly once are broken; assume at-least-once and deduplicate.

14. **Compensation that isn't semantically complete.** A refund that returns money but forgets to also reverse loyalty points, or a cancel that releases inventory but forgets to notify the warehouse, leaves partial inconsistency. Compensation must undo *all* observable effects of the forward step, not just the obvious one.

15. **Storing the dedup record separately from the effect.** If the idempotency record is written in a different transaction than the effect it guards, a crash between them lets a retry double-apply (effect happened, record lost) or falsely skip (record written, effect lost). Write the dedup record in the *same* local transaction as the effect.

16. **Read-only participants doing full 2PC.** A participant that only read still going through the full prepare/commit/ack cycle wastes a round trip and holds read locks unnecessarily. Use the read-only vote optimization so read-only participants drop out after Phase 1.

17. **Compensations that can themselves fail permanently.** If a compensation can fail in a way that is not retriable, backward recovery can get stuck. Compensations should be designed to be retriable-until-success (forward recovery of the undo), with alerting for the rare cases that need human intervention.

18. **Choreography without a global view.** Pure event-choreography sagas become impossible to reason about as they grow, and cyclic event dependencies cause infinite loops or storms. Beyond a few steps, prefer orchestration for observability and cycle-freedom.

---

## 9. Best practices & when to use vs. not

### 9.1 Use when...

Use **strict protocols (2PC or, preferably, consensus-based commit)** when you have a small number of tightly-coupled participants within a single administrative and network domain (ideally a single datacenter or a system you control end-to-end), when transactions are short, and when the business invariant is non-negotiable and cannot tolerate even transient inconsistency — canonical examples are ledger updates within one database cluster, or the internal write path of a strongly-consistent distributed database. Prefer consensus-based commit over bare 2PC whenever you can afford the extra replicas, because it gives you the same guarantees without the blocking single point of failure. Use **XA/JTA 2PC** specifically when you must atomically span heterogeneous XA-capable resources (a database and a message queue, two databases) in an enterprise setting where blocking is operationally acceptable and partitions are rare.

Use **Sagas** when the process is long-lived, spans multiple independently-owned services with their own databases, and involves slow steps (human approvals, third-party APIs) that make lock-holding impossible — the microservice order-fulfillment, travel-booking, and loan-approval workflows are archetypal. Use **orchestration** (a durable workflow engine) for any saga beyond a handful of steps or any saga that will evolve, because observability and debuggability dominate at scale; reserve **choreography** for very simple, stable, few-step reactive flows. Use **TCC** when the business logic naturally maps onto reserve-then-finalize and you need better isolation than a plain saga (no dirty reads of final values) — payment and inventory reservation systems are the sweet spot.

### 9.2 Avoid when...

Avoid **2PC** across the public internet, across organizational boundaries, or across wide-area networks where partitions are common and coordinator/participant availability is uncorrelated — the blocking behavior turns routine network blips into outages, and locks held across WAN latency destroy throughput. Avoid 2PC for long-lived processes; holding locks for the duration of a human-speed workflow is a non-starter. Avoid **3PC entirely** in any real (partition-prone) network — its non-blocking property is a synchrony-assumption artifact that becomes silent data corruption when the assumption fails.

Avoid **Sagas** when the business genuinely cannot tolerate *any* window of visible intermediate inconsistency and the steps are short enough for a strict protocol — do not accept dirty reads when you do not have to. Avoid Sagas and TCC when a single local transaction would suffice: if all the data can live in one database, use one ordinary transaction and skip the entire distributed-transaction complexity. The best distributed transaction is the one you designed away by keeping related data together.

### 9.3 Tips

Design for idempotency from line one: give every operation a stable idempotency key (often the transaction or booking ID), and write the dedup record in the same local transaction as the effect. Identify the **pivot** of every saga explicitly and arrange compensatable steps before it and retriable steps after it — this single act clarifies the entire recovery design. Make compensations idempotent and retriable-until-success, and run them under a fresh context. Add **semantic locks** (status flags like `PENDING`) to advertise provisional state so downstream systems do not launder dirty reads into irreversible actions. Persist orchestrator/coordinator state durably after every step so a crash can resume rather than restart. Monitor prepared-state duration, in-doubt counts, and compensation failure rates as first-class operational signals.

### 9.4 Decision checklist

- **Can all the data live in one database?** If yes, use one local transaction — you do not have a distributed transaction. Stop here.
- **Is the transaction short and are participants few, tightly-coupled, same-domain?** If yes, consider consensus-based commit (or XA 2PC if you need heterogeneous resources and can tolerate blocking).
- **Is the process long-lived or cross-service with independent databases?** If yes, use a saga.
- **Do you need to avoid dirty reads of final values?** If yes, use TCC (reserve-then-confirm) rather than a plain saga.
- **More than a few steps, or evolving?** Use orchestration on a durable workflow engine, not choreography.
- **What is the pivot?** Identify the single point of no return; place compensatable steps before and retriable steps after.
- **Are all effects idempotent and all compensations semantically complete and retriable?** If not, fix that before shipping.
- **Do you have monitoring for blocking/in-doubt/compensation-failure?** If not, add it before production.

### 9.5 Organizational and testing practices

Beyond the technical choices, treat distributed-transaction correctness as a testing discipline, not a design-time hope. Write **chaos/failure-injection tests** that crash the coordinator between phases, drop decision messages, redeliver every message twice, and partition the network, then assert that no invariant (money conservation, no orphaned reservations, no double effects) is ever violated — these are exactly the timing windows where bugs hide, and only deliberate injection reveals them. Maintain **reconciliation jobs as a safety net even when you believe the transactions are correct**, because they catch the residual edge cases and give you an auditable measure of your inconsistency rate; a rising reconciliation-mismatch metric is an early warning that a transaction design has a hole. Finally, document each cross-service invariant and its chosen protocol in an architecture decision record, so the CAP trade-off for each piece of data is a deliberate, reviewed decision rather than an accident an engineer stumbles into.

---

## 10. Glossary

| Term | Definition |
|---|---|
| Atomic commit | Getting all participants to agree unanimously and durably on COMMIT or ABORT for a transaction. |
| ACID | Atomicity, Consistency, Isolation, Durability — the classic transaction guarantees. |
| Coordinator | The process that drives a commit protocol, collecting votes and disseminating the decision. Also called transaction manager. |
| Participant | A process holding part of the transaction's data that votes and applies the decision. Also called resource manager or cohort. |
| Prepare phase | Phase 1 of 2PC: the coordinator asks participants to vote and promise to obey. |
| Prepared state | A participant's committed-to-obey state after voting Yes; it holds locks and cannot decide unilaterally. |
| Uncertainty window | The interval a prepared participant spends waiting for the decision, holding locks, unable to decide on its own. |
| In-doubt transaction | A prepared transaction whose outcome is unknown because the coordinator is unreachable; blocks, holding locks. |
| Blocking protocol | A protocol that may leave correct participants waiting indefinitely for a failed process (2PC blocks). |
| Non-blocking protocol | A protocol where every non-faulty participant eventually decides despite failures (consensus commit, 3PC-under-synchrony). |
| Write-ahead log (WAL) | A durable log written before applying changes, enabling redo/undo recovery after a crash. |
| Force (a log record) | To flush a log record to stable storage (fsync) so it survives a crash before proceeding. |
| Presumed-abort | 2PC optimization: a forgotten transaction is presumed aborted; makes aborts free (no forced record/acks). |
| Presumed-commit | 2PC optimization: a forgotten transaction is presumed committed; requires a forced start record per transaction. |
| Cooperative termination | A protocol where prepared participants ask peers for the decision when the coordinator is unreachable. |
| Read-only optimization | A read-only participant votes Read-Only and drops out after Phase 1, releasing locks early. |
| Two-Phase Commit (2PC) | The classic atomic commit protocol: prepare/vote then commit/abort; safe but blocking. |
| Three-Phase Commit (3PC) | 2PC plus a preCommit phase; non-blocking under synchrony but unsafe under partitions. |
| PreCommit | 3PC's added phase ensuring all participants know the outcome will be commit before anyone finalizes. |
| Split brain | Two partitions independently making conflicting decisions (e.g., one commits, one aborts). |
| Saga | A sequence of local transactions with compensations, providing long-lived atomicity without isolation. |
| Compensating transaction | A forward operation that semantically undoes a completed saga step (e.g., a refund undoes a charge). |
| Choreography | Saga coordination via events, with no central controller; logic is distributed across subscribers. |
| Orchestration | Saga coordination via a central orchestrator that explicitly drives steps and compensations. |
| Pivot transaction | The saga's point of no return; steps before are compensatable, steps after are retriable. |
| Backward recovery | Handling failure by compensating completed steps in reverse (LIFO). |
| Forward recovery | Handling failure by retrying the failed step until it succeeds (for retriable steps). |
| Semantic lock | An application-level flag marking a record as mid-saga so others treat it cautiously. |
| TCC (Try-Confirm-Cancel) | A reservation-based commit: Try reserves, Confirm finalizes, Cancel releases; business-layer 2PC. |
| Idempotency | The property that applying an operation multiple times has the same effect as applying it once. |
| Idempotency key | A stable identifier used to deduplicate retried operations. |
| Empty cancel | A Cancel that arrives before its Try; must record a tombstone to reject the late Try. |
| Consensus commit (Paxos Commit) | Atomic commit built on per-participant consensus instances; non-blocking with majority survival. |
| XA / JTA | The standard/Java API for distributed transactions via 2PC across enticed resources. |
| AC1–AC5 | The formal atomic commitment properties: agreement, integrity, abort-validity, commit-validity, termination. |
| Exactly-once effect | Achieving one net effect despite at-least-once delivery, via idempotency (delivery itself cannot be exactly-once). |

---

## 11. Further reading

- **Gray, J. & Lamport, L. (2006). "Consensus on Transaction Commit."** ACM TODS. The definitive paper unifying atomic commit with consensus; shows 2PC is the single-acceptor special case of Paxos Commit and constructs a non-blocking commit protocol. Essential for §1.12.
- **Garcia-Molina, H. & Salem, K. (1987). "Sagas."** ACM SIGMOD. The original saga paper introducing long-lived transactions, compensating transactions, and the countermeasures for lost isolation. The source for §1.9–§1.10.
- **Bernstein, P. & Newcomer, E. (2009). "Principles of Transaction Processing" (2nd ed.).** The comprehensive reference on transaction managers, 2PC, presumed-abort/commit, recovery, and XA — the practitioner's bible for §1.3–§1.6.
- **Kleppmann, M. "Designing Data-Intensive Applications," Chapter 9 (Consistency and Consensus).** The best modern, accessible treatment of atomic commit, 2PC's blocking problem, and its relationship to consensus and linearizability.
- **Corbett, J. et al. (2012). "Spanner: Google's Globally-Distributed Database."** OSDI. Shows 2PC over Paxos groups with TrueTime in production; the reference for case study 1.
- **Helland, P. (2007). "Life beyond Distributed Transactions: an Apostate's Opinion."** CIDR. The influential argument that at scale you should avoid distributed transactions in favor of idempotent, entity-scoped operations and workflows — the philosophical backdrop for sagas and TCC.
- **Skeen, D. (1981). "Nonblocking Commit Protocols."** SIGMOD. The origin of 3PC and the formal analysis of blocking; read to understand §1.7–§1.8 rigorously.

Beyond the primary sources, several secondary resources repay study. Chris Richardson's *Microservices Patterns* gives the most practical, code-oriented treatment of sagas, the pivot/compensatable/retriable taxonomy, and semantic countermeasures, and is the best bridge from theory to a real microservice codebase. The Temporal and Cadence documentation, read as engineering literature rather than mere API reference, illustrates how durable-execution workflow engines operationalize orchestration-style sagas at scale. The Seata project's documentation is the clearest worked exposition of TCC's three operations and the empty-cancel/suspension edge cases in a production framework. And the CockroachDB and TiDB engineering blogs contain unusually candid write-ups of building 2PC over consensus in the open, including the performance optimizations and the corner cases that the original papers gloss over. Reading a paper and then its production realization in one of these systems is the fastest way to convert conceptual understanding into the kind of operational judgment that distinguishes senior engineers.

These works span four decades yet form a coherent arc. Skeen and the Gray/Bernstein tradition establish the classical protocols and their blocking limits; Garcia-Molina and Salem, echoed later by Helland, chart the pragmatic escape into compensation-based consistency; and Gray/Lamport plus Spanner close the loop by showing that the "right" answer to blocking is consensus, now realized in every serious strongly-consistent distributed database. Reading them in that order — problem, escape, resolution — gives you the whole intellectual history of the field in about a week of study, and it will make every design decision in this chapter feel inevitable rather than arbitrary.

---

## 12. Test your understanding

### Conceptual

**Q1.** Why is Atomicity, rather than Durability, the ACID property that becomes hard in a distributed setting?

<details><summary>Answer</summary>
Durability survives the transition gracefully because each node can still fsync its own log independently. Atomicity breaks because there is no longer a single authoritative commit point — each node has its own log and commit bit, and a crash can leave some nodes committed and others not (a partial commit). Coordinating a single global decision across independently-failing nodes is the atomic commit problem, which is why atomicity, not durability, is the hard property.
</details>

**Q2.** State the atomic commitment properties AC1–AC5 in your own words and identify which are safety and which are liveness.

<details><summary>Answer</summary>
AC1 Uniform Agreement (all deciders decide the same), AC2 Integrity (decide once, irrevocably), AC3 Abort-Validity (any No or failure forces Abort), AC4 Commit-Validity (all Yes and no failure forces Commit), AC5 Termination (every non-faulty participant eventually decides). AC1–AC4 are safety properties (nothing bad happens: no disagreement, no reversal, no wrong decision). AC5 is a liveness property (something good eventually happens). FLP says you cannot guarantee both safety and AC5-liveness in a fully asynchronous system with one crash — the tension the whole chapter navigates.
</details>

### Applied

**Q3.** A participant votes YES but crashes before receiving the decision. On recovery it finds its prepare record but no outcome. Under presumed-abort, what does it do, and why is that safe?

<details><summary>Answer</summary>
It asks the coordinator (or peers via cooperative termination). If the coordinator has a COMMIT record, it commits; if the coordinator has no record, presumed-abort means the answer is ABORT, so it undoes and aborts. This is safe because an aborted transaction leaves no committed effects anywhere, so presuming abort for a transaction the coordinator forgot can never contradict reality — whereas presuming commit could, if the transaction had actually crashed during voting.
</details>

**Q4.** You have a saga: reserve inventory (compensatable), charge card (pivot), send confirmation email (retriable). The email step fails. What is the correct recovery, and why not compensate?

<details><summary>Answer</summary>
Because the email step is *after the pivot* (the card charge already committed — the point of no return), the correct recovery is *forward recovery*: retry the email until it succeeds. You do not compensate, because compensating would mean undoing the committed charge and inventory reservation, but the saga has already crossed its pivot and is committed. Retriable steps after the pivot are guaranteed to eventually succeed, so retry-until-success is both correct and the only option.
</details>

### Interview

**Q5.** Explain to an interviewer why 2PC blocks and why 3PC does not fix this in real networks.

<details><summary>Answer</summary>
2PC blocks because a prepared participant that loses contact with the coordinator cannot distinguish "coordinator committed and crashed" from "coordinator aborted and crashed" — the two states demand opposite actions, so the only safe move is to wait, holding locks. 3PC adds a preCommit phase so that survivors can always infer the decision from their own states (if anyone is in preCommit, all voted Yes, so commit; otherwise abort). But this inference relies on timeouts being reliable failure detectors, which holds only in a synchronous network. Under a partition, a silent node may be alive on the other side; the two partitions apply their termination rules independently and can reach opposite decisions (split brain), violating agreement. So 3PC trades 2PC's safe-but-blocking behavior for unsafe-under-partition behavior, which is why production uses consensus-based commit instead.
</details>

**Q6.** How would you keep an Order Service and a Payment Service consistent across separate databases?

<details><summary>Answer</summary>
Use a saga (likely orchestration on a durable workflow engine). Create the order in PENDING status (semantic lock), then call the payment service with an idempotency key; on success mark the order CONFIRMED, on failure compensate by canceling the order. Make the payment charge idempotent (dedup on the order ID) so retries don't double-charge, and make the cancel compensation idempotent. Identify the pivot (the charge) and ensure post-pivot steps are retriable. Avoid 2PC because the databases are likely heterogeneous, 2PC would hold locks and couple availability, and the flow may be long-lived. Add monitoring for stuck PENDING orders and failed compensations.
</details>

### Advanced

**Q7.** In what precise sense is 2PC a special case of Paxos Commit, and what does that unification teach us?

<details><summary>Answer</summary>
Gray and Lamport show that Paxos Commit with a *single acceptor* per consensus instance degenerates exactly into 2PC: the lone acceptor plays the role of the single coordinator, each participant's prepared/aborted status is "decided" by that one acceptor, and the blocking behavior reappears because losing that single acceptor loses the decision. Increasing the acceptor count to 2f+1 buys fault tolerance smoothly — the decision is replicated on a majority, so no single failure loses it, giving non-blocking commit. The unification teaches that atomic commit *is* consensus (a collection of per-participant consensus instances), that 2PC's blocking is exactly the f=0 non-fault-tolerant point on a continuum, and that the correct cure for blocking is replication via consensus, not an extra phase.
</details>

**Q8.** Why can't you achieve exactly-once *delivery*, and how does exactly-once *effect* work instead?

<details><summary>Answer</summary>
Exactly-once delivery is impossible because, after a send, the sender cannot distinguish "message lost" from "message delivered but ack lost." To tolerate the first case it must retry, which risks duplicating in the second case; no protocol escapes this dilemma over an unreliable network (it reduces to the two-generals problem). Exactly-once *effect* sidesteps it: accept at-least-once delivery (retry freely) but make the receiver *idempotent* using a durable idempotency key, so duplicate deliveries produce the same single net effect. Writing the dedup record in the same local transaction as the effect ensures "effect happened" and "recorded as happened" can never disagree across a crash, yielding exactly one effect despite many deliveries.
</details>

---

## 13. Hands-on exercises

### Exercise 1 — Implement a crashing 2PC coordinator and observe blocking

Build a 2PC coordinator and three participants (in-process is fine). Add a flag that crashes the coordinator after collecting all votes but before sending the decision. Observe that participants remain in the prepared state indefinitely, holding a simulated lock.

**Why this matters:** Directly experiencing the blocking window — watching participants stuck holding locks — makes the theoretical limitation visceral and teaches you where to add timeouts and monitoring in real systems.

```pseudocode
coordinator.commit(txn):
    votes = collect_votes(participants, PREPARE)   # all YES
    if crash_after_votes: os.exit()                # inject the fatal crash HERE
    force_log(COMMIT); broadcast(COMMIT)
# participants: after voting YES, loop printing "in-doubt, locks held" every second
```

### Exercise 2 — Add cooperative termination

Extend Exercise 1 so that a prepared participant, on timeout, queries its peers for the decision. Test two scenarios: (a) the coordinator sent COMMIT to one participant before crashing (termination should unblock the others), and (b) the coordinator crashed before telling anyone (termination fails, they still block).

**Why this matters:** You learn exactly what cooperative termination can and cannot do — it narrows the blocking window but cannot break the fundamental blocking result — which is a subtle point interviewers probe.

```pseudocode
on_timeout(txn):
    for peer in peers:
        s = ask_state(peer, txn)
        if s in (COMMITTED, ABORTED): apply(s); return
        if s == NOT_PREPARED: apply(ABORT); return
    block()   # all peers also in-doubt
```

### Exercise 3 — Build the booking saga with failure injection

Take the §7 saga program and add a chaos mode that (a) makes each compensation fail on its first attempt and retry, and (b) delivers each compensation twice. Assert that no reservation is ever left orphaned and no cancel is applied twice destructively.

**Why this matters:** Compensation idempotency and retriability are where real saga bugs live; forcing duplicate and failing compensations proves your implementation survives the network's actual behavior.

```go
// wrap each Compensate with: retry up to 3 times, and invoke it twice on purpose
func chaos(c func(context.Context) error) func(context.Context) error {
    return func(ctx context.Context) error {
        _ = c(ctx)          // duplicate delivery
        return withRetry(ctx, c, 3)
    }
}
```

### Exercise 4 — Implement TCC with empty-cancel handling

Implement a TCC account service (Try/Confirm/Cancel) and write a test where a Cancel arrives *before* its Try (simulate message reordering). Verify that the late Try is correctly rejected and no funds are orphaned.

**Why this matters:** The empty-cancel/suspension race is the classic TCC bug; handling it correctly is the difference between a toy TCC and a production-safe one.

```go
// Test: call Cancel(tx) FIRST, then Try(tx). Assert Try returns ErrCancelled
// and available balance is unchanged (no orphaned hold).
svc.Cancel(ctx, "tx1")
err := svc.Try(ctx, "tx1", 100) // must be ErrCancelled
assert(err == ErrCancelled && svc.Available() == startingBalance)
```

### Exercise 5 — Reduce a saga to a consensus-commit sketch

On paper (or in pseudocode), take a 3-participant transaction and rewrite the single-coordinator 2PC as three per-participant consensus instances over 3 acceptors. Show that the outcome is a pure function of the three decided values and argue why no single acceptor failure loses the decision.

**Why this matters:** Internalizing that "atomic commit = a collection of consensus instances" is the conceptual leap that connects this chapter to consensus and explains why modern databases are built the way they are.

```pseudocode
for i in {P1,P2,P3}: decided[i] = consensus(acceptors, propose(i))  # PREPARED/ABORTED
outcome = COMMIT if all(decided[i]==PREPARED) else ABORT
# argue: each decided[i] is on 2 of 3 acceptors -> any 1 failure survivable;
#        outcome is deterministic -> any node recomputes it -> non-blocking.
```

---

## 14. Common misconceptions

### Misconception 1: "Two-Phase Commit guarantees the system never blocks."

- ❌ **Wrong:** People assume that because 2PC is "correct," it also makes progress under failure. In fact 2PC is *provably blocking*: if the coordinator crashes after participants prepare but before disseminating the decision, prepared participants block indefinitely, holding locks, until the coordinator recovers.
- ✅ **Right:** 2PC guarantees *safety* (agreement, AC1) but not *liveness* under failure. It chooses to block rather than risk disagreement. To get non-blocking behavior you need consensus-based commit (replicate the coordinator), not plain 2PC.

### Misconception 2: "Three-Phase Commit fixes 2PC's blocking, so we should use it."

- ❌ **Wrong:** 3PC's "non-blocking" property is real only under a *synchronous* network with reliable timeout-based failure detection. Deploying it in a real network assumes an assumption that does not hold.
- ✅ **Right:** Under network partitions, 3PC can *silently diverge* — commit on one side and abort on the other (split brain) — which is worse than blocking because it corrupts data undetectably. Real systems avoid 3PC and use consensus-based commit, which is both safe and non-blocking under realistic (partial-synchrony) assumptions.

### Misconception 3: "A compensating transaction is just a rollback."

- ❌ **Wrong:** People think Ci restores the exact prior state like a database rollback. But the forward step already committed and became visible; you cannot un-commit it.
- ✅ **Right:** A compensation is a *new forward business operation* that semantically negates the original (a refund, not an un-charge). Both the original and the compensation appear in the record, and some effects (a sent email, a shipped package) can only be approximately compensated, never truly undone. This is why sagas need careful semantic design.

### Misconception 4: "Sagas give you the same guarantees as a transaction, just distributed."

- ❌ **Wrong:** Sagas are sold as "distributed transactions," leading people to assume full ACID.
- ✅ **Right:** Sagas provide atomicity (via compensation), consistency, and durability, but *sacrifice isolation* — intermediate state is visible, enabling dirty reads. You must add countermeasures (semantic locks, commutativity, re-read) to manage the missing I. A saga is emphatically not a drop-in replacement for a serializable transaction.

### Misconception 5: "If we retry failed operations, we get exactly-once processing for free."

- ❌ **Wrong:** Retrying to tolerate loss seems to give exactly-once, but retries create duplicates whenever a *response* (not the operation) was lost.
- ✅ **Right:** Exactly-once *delivery* is impossible; retries yield at-least-once. You achieve exactly-once *effects* only by making operations idempotent with a durable idempotency key, writing the dedup record in the same transaction as the effect. Retrying without idempotency guarantees duplicate charges and shipments, not exactly-once.

---

## 15. Summary and connections

This chapter developed distributed transactions from the ground up: we saw that Atomicity is the ACID property that shatters across nodes because the single authoritative commit point disappears, defined the atomic commit problem formally via AC1–AC5, and traced the family of solutions. Two-Phase Commit preserves strict atomicity through a prepare/vote phase and a commit phase disciplined by forced write-ahead logging, but it is provably *blocking*: a coordinator crash in the uncertainty window strands prepared participants holding locks, mitigated but not cured by presumed-abort optimizations and cooperative termination. Three-Phase Commit adds a preCommit phase to escape blocking under synchrony, but collapses into unsafe split-brain divergence under network partitions, teaching us exactly which assumption the whole edifice rests on. The pragmatic escape — Sagas — trades isolation for long-lived, non-blocking, cross-service atomicity via compensating transactions, with choreography versus orchestration and the pivot/compensatable/retriable taxonomy governing design; TCC recovers partial isolation through business-layer reservations; and consensus-based commit (Paxos Commit) resolves the blocking problem definitively by replacing the fragile single coordinator with a fault-tolerant consensus group, revealing that 2PC is merely the single-acceptor special case of a more general, non-blocking construction.

The connections radiate outward. To **resilience patterns (file 01):** timeouts, retries, and failure detection from that chapter are the primitives every commit protocol relies on, and the blocking-versus-diverging distinction is a direct application of the failure models and the CAP trade-off established there — 2PC chooses CP (blocks under partition), sagas choose AP (stay available, reconcile later). To **recovery and WAL (file 03):** the forced-log-before-action discipline, the coordinator recovery log, participant redo/undo, and presumed-abort all extend the write-ahead logging and crash-recovery machinery that file 03 treats in depth; a distributed transaction is, at bottom, a coordinated dance of several local WALs. To **consensus:** the chapter's climax is the reduction of atomic commit to consensus, which is the bridge to Paxos and Raft — once you see that "the coordinator's decision" is just a value that must survive failure, you see that consensus is the general tool and 2PC the degenerate instance, and you understand why every strongly-consistent distributed database (Spanner, CockroachDB, TiDB) is built on consensus underneath its transaction layer.

One final synthesis ties the whole chapter to a single decision procedure you can carry into any design review. Ask, in order: Can this data live together so there is no distributed transaction at all? If not, how costly and how detectable would an inconsistency be — because that cost decides whether you need strict atomicity or can tolerate compensation. How long is the window — because a long window forbids locks and pushes you toward sagas or TCC. And where will the durable decision live — because putting it on one machine means blocking, while replicating it via consensus means non-blocking. Those four questions — colocate, cost, window, durability — route you to the right pattern more reliably than memorizing any protocol, because they interrogate the *requirements* rather than the *mechanisms*, and requirements are what actually determine the correct choice.

The deepest takeaway is that distributed transactions are where the impossibility results become engineering. FLP and CAP are not abstract curiosities; they are the walls that make 2PC block, make 3PC diverge, and make sagas surrender isolation. Every pattern in this chapter is a different, principled choice about *where to pay the toll* those walls impose — in latency, in availability, in isolation, in machine count, or in design complexity. Mastery is not memorizing the protocols but internalizing the trade-off so you can, for each invariant your system must hold, deliberately choose the pattern whose price your business can afford. That judgment — matching the protocol to the invariant's cost of inconsistency — is the mark of a distributed-systems engineer.

---

## 16. Notation / quick reference

### Commit protocol states

| State | Protocol | Meaning |
|---|---|---|
| INIT | 2PC/3PC | No decision yet; transaction just begun. |
| PREPARED / READY | 2PC | Voted Yes; obliged to obey; holds locks (uncertainty window). |
| PRECOMMIT | 3PC | Knows outcome will be commit; buffer before finalizing. |
| COMMITTED | all | Decision applied and durable; locks released. |
| ABORTED | all | Decision undone and durable; locks released. |
| TRIED | TCC | Resources reserved (Try done); awaiting Confirm/Cancel. |
| CONFIRMED | TCC | Reservation finalized. |
| CANCELLED | TCC | Reservation released (or empty-cancel tombstone). |
| PENDING | Saga | Semantic lock: step committed but saga not complete. |

### Atomic commitment properties (AC1–AC5)

| Property | Type | Statement |
|---|---|---|
| AC1 Uniform Agreement | Safety | All participants that decide, decide the same value. |
| AC2 Integrity | Safety | Each participant decides at most once, irrevocably. |
| AC3 Abort-Validity | Safety | Any No vote or failure forces the decision to Abort. |
| AC4 Commit-Validity | Safety | All Yes votes and no failure forces the decision to Commit. |
| AC5 Termination | Liveness | Every non-faulty participant eventually decides (non-blocking, when achievable). |

### Message types

| Message | Protocol | Direction | Meaning |
|---|---|---|---|
| PREPARE / canCommit? | 2PC / 3PC | Coord -> Part | Request vote. |
| YES / NO | 2PC / 3PC | Part -> Coord | Vote to commit / abort. |
| READ-ONLY | 2PC | Part -> Coord | No writes; drop out after Phase 1. |
| preCommit | 3PC | Coord -> Part | All agreed; prepare to commit. |
| COMMIT / doCommit | 2PC / 3PC | Coord -> Part | Finalize commit. |
| ABORT | 2PC / 3PC | Coord -> Part | Finalize abort. |
| ACK | all | Part -> Coord | Decision applied and durable. |
| STATE? | termination | Part -> Part | Cooperative termination inquiry. |
| Try / Confirm / Cancel | TCC | Coord -> Part | Reserve / finalize / release. |
| propose / decide | Paxos Commit | Part <-> Acceptors | Per-participant consensus instance. |

The tables above are intended as a desk reference: when debugging a stuck transaction, consult the state table to identify where each process is; when reviewing a commit-protocol implementation, check the durability ordering rules line by line against the code; and when designing a new protocol, verify it against the AC1–AC5 properties. A protocol that satisfies AC1–AC4 is *safe* but may block; adding AC5 requires either an unrealistic synchrony assumption (3PC) or a replicated decision (consensus commit). Keeping this compact reference at hand turns the chapter's theory into a checklist you can actually apply under the time pressure of an incident or a review.

### Durability ordering rules (must hold)

| Rule | Statement |
|---|---|
| R1 | force(prepared) happens-before send(YES). |
| R2 | force(decision) happens-before send(decision). |
| R3 | force(outcome) happens-before send(ACK). |
| R4 | write(dedup record) is in the same local transaction as the effect. |
| R5 | compensation runs under a fresh context, idempotent, retriable-until-success. |
