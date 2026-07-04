# 05 — Distributed Locks and Fencing

> **Mental model:** Think of a distributed lock as a *coat-check ticket* for a shared resource — you hand over your coat (acquire the lock), get a ticket, and only the ticket-holder may retrieve the coat (access the resource). This works beautifully until the coat-check attendant, unable to reach you (you wandered off, i.e., GC-paused or got partitioned), assumes you've left, gives your coat to someone else, and issues *them* a ticket. Now two people hold tickets for the same coat. The lock service did nothing wrong — it reasonably reclaimed an abandoned lease — but you still *believe* your ticket is valid. Disaster looms if you both try to grab the coat. The fix is *fencing*: every ticket carries a strictly-increasing number, and the coat-rack itself refuses anyone whose ticket number is lower than the highest it has already honored. Your stale ticket #33 is worthless once the rack has seen ticket #34. The lock tells you "you may proceed"; the fencing token, checked *by the resource*, guarantees that even a mistaken "you may proceed" cannot cause harm.

> **A second analogy:** Imagine a bank vault with a single key, lent out one person at a time. The lending desk (lock service) tracks who has the key. But the desk can only *lend* the key — it cannot *see inside the vault*. If a borrower is stuck in an elevator (paused) past their lending period, the desk lends the key to the next person, and now two people have "the key" in some sense (the first has a stale grant, the second a fresh one). The vault door alone cannot tell them apart — a key is a key. The safe design gives each lending a monotonic *authorization number* stamped on the withdrawal slip, and the vault teller (the resource) records the highest number seen and refuses any withdrawal slip numbered lower. The elevator-stuck borrower, arriving late with an old number, is turned away by the teller even though they hold "the key." Fencing moves the final safety check from the *lending desk* (which can't see the vault) to the *vault teller* (who guards the actual resource) — and that relocation is the entire lesson of this file.

### Prerequisites
- **The consensus problem** — agreement, FLP, safety vs. liveness, split-brain (file 01)
- **Raft / Paxos** — the consensus that backs lock services (files 02–03)
- **Leader election & coordination services** — locks are built on the same primitives; the session-loss gap this file resolves was introduced there (file 04)
- Logical clocks / monotonic counters (fencing tokens are these; etcd revisions, ZooKeeper versions)
- Failure modes: GC pauses, clock skew, network partitions, process freezes
- Idempotency and at-least-once delivery (fencing pairs with idempotency)

### Builds toward
- **Transactions and atomic commit** — locks and fencing underpin safe distributed transactions
- **Replicated data safety** — fencing protects any shared resource from stale writers
- **The general "epoch/token" safety pattern** — fencing generalizes the ballot/term/epoch idea to arbitrary resources
- **Effectively-once processing** — fencing + idempotency yields safe retries under at-least-once delivery
- **Understanding real-world lock backends** — etcd, ZooKeeper, Redis, and their (varying) safety guarantees

This file is the culmination of Phase 4 and delivers its most practically-consequential lesson: **a distributed lock, by itself, is never safe — you also need a fencing token.** File 04 established that leadership (or a lock) has a fundamental limitation: a holder can lose its grant (via GC pause or partition) without noticing, while a new holder is granted the lock, so *two* holders believe they hold it. This file confronts that hazard head-on. It shows *why* locks alone fail (the classic GC-pause-plus-clock-skew timeline), introduces *fencing tokens* (monotonically increasing numbers the resource checks) as the complete fix, examines the famous **Redlock debate** (Kleppmann vs. antirez) as a case study in getting this wrong, and compares real lock backends (etcd, ZooKeeper, Redis). The single sentence to carry away: *the lock service saying "you have the lock" is not enough; the protected resource must reject stale holders via a fencing token.*

---

## 1. What is it?

Before diving into definitions, it helps to frame *why* this file sits where it does in the learning path. Everything before it in Phase 4 built machinery for *agreement inside a cluster of cooperating replicas*: Paxos and Raft let a set of servers agree on a log; coordination services package that agreement into locks, leader election, and configuration. This file turns outward. It asks: once you have a lock — however it is implemented — how do you *use* it to protect a resource *outside* the consensus system without getting burned? The answer forces us to confront a truth the earlier files could partly hide behind their internal invariants: the boundary between "the coordination system" and "the resource being coordinated" is where safety leaks out, and fencing is the plug for that leak.

A second framing worth holding in mind is that this file is fundamentally about *trust boundaries*. A lock service asks you to trust a statement — "you hold the lock" — that was true at the moment it was uttered but may be false by the time you act on it. Every distributed-systems bug in this space comes from trusting a stale statement. The discipline this file teaches is to identify which statements can go stale (all of them, across a network) and to design so that acting on a stale statement is *harmless* rather than *catastrophic*. That reframing — from "prevent stale statements" (impossible) to "make stale statements harmless" (achievable via fencing) — is the intellectual core of the whole topic, and it recurs in transactions, replication, and messaging.

### 1.1 Definition and scope

A **distributed lock** is a mechanism that grants one process, out of many across a cluster, exclusive access to a shared resource — the distributed analog of a mutex. Where a single-machine mutex protects a critical section among threads, a distributed lock protects a shared resource (a file, a database row, an external API, a piece of work) among *processes on different machines*. The goal is **mutual exclusion**: at most one process should hold the lock — and thus access the resource — at any time. Distributed locks are used to prevent concurrent conflicting operations: two workers processing the same job, two nodes writing the same file, two schedulers assigning the same task, two services calling a non-idempotent external API simultaneously.

The critical thing to understand up front — and the entire thesis of this file — is that distributed mutual exclusion is *fundamentally harder and more dangerous* than single-machine mutual exclusion, because of the failure modes distributed systems face. A single-machine mutex is backed by hardware and the OS scheduler; a thread either holds it or does not, unambiguously, and a thread cannot "pause so long the OS gives its mutex away" (the OS does not do that). A distributed lock, by contrast, is granted by a *lock service* over an unreliable network to a process that can crash, pause, or be partitioned. The lock service must decide, based on timeouts, whether a holder is still alive — and this decision can be *wrong*, leading to the lock being granted to a second process while the first still believes it holds it. This is the *fundamental unsafety* of distributed locks, and confronting it is what fencing is for.

**Fencing** is the mechanism that makes distributed locking safe despite this fundamental unsafety. A **fencing token** is a monotonically increasing number issued with each lock grant: the first grant gets token 1, the next token 2, and so on, strictly increasing. The holder presents this token with every operation on the protected resource, and — crucially — *the resource itself* remembers the highest token it has seen and *rejects any operation carrying a lower token*. So even if a stale holder (with an old, lower token) and a fresh holder (with a new, higher token) both believe they hold the lock, the resource honors only the fresh holder's operations and rejects the stale one's. Fencing relocates the safety check from the *lock service* (which cannot see the resource) to the *resource* (which guards the actual state), and that relocation is what makes distributed locking safe.

The scope of this file, then, is: what distributed locks are, why they are needed, why they are unsafe by themselves (the core lesson), how fencing tokens fix them, the patterns for using fencing correctly (including combining it with idempotency), the cautionary tale of Redlock, and how real lock backends compare. Throughout, the recurring theme from all of Phase 4 recurs in its sharpest form: the fencing token is the same monotonic-epoch mechanism as Paxos's ballot number, Raft's term, and ZooKeeper's/etcd's version/revision — now applied to protect an arbitrary resource. This file is where that mechanism's *purpose* becomes unmistakable: to render stale holders harmless.

To set expectations about what a distributed lock is *for*, it is usually a *coarse-grained* coordination tool, not a fine-grained one. You use a distributed lock to say "only one node runs this migration" or "only one worker owns this shard," where acquisitions are infrequent and held for seconds to minutes. You do *not* use a distributed lock the way you use an in-process mutex — thousands of times a second around tiny critical sections — because each acquisition involves network round-trips to a consensus service and is orders of magnitude slower than a local lock. Confusing the two granularities leads to designs that hammer the lock service and perform terribly. When you find yourself wanting fine-grained distributed locking, that is usually a signal to redesign toward partitioning (so each shard has a single owner and no per-operation lock is needed) or toward optimistic concurrency at the data layer.

It is also worth distinguishing distributed locks from two neighbors they are often confused with. A *distributed lock* is about *mutual exclusion over time* — one holder at a time, released and reacquired. It is not the same as a *barrier* (all participants wait until everyone reaches a point) nor a *semaphore* (up to N holders). And it is emphatically not the same as a *database transaction*, though the two interact: a transaction gives atomicity and isolation *within* a database, whereas a distributed lock coordinates access *across* systems that may include, but are not limited to, that database. Confusing "I have a lock" with "I am in a transaction" is a common source of over-confidence; the lock does not roll back your external side effects the way a transaction rolls back database writes.

Finally, note the word *advisory*. Most distributed locks are *advisory*, meaning nothing physically stops a process that ignores the lock from touching the resource — the lock works only because all participants agree to consult it first. This is unlike an OS file lock that the kernel enforces. Advisory locks put the burden of correctness on *convention*: every accessor must acquire the lock (and, for safety, present a fencing token) before acting. Fencing is precisely what converts an advisory, convention-based lock into something the resource *enforces*, because the resource's token check is not advisory — it physically rejects stale operations. This is another way to see fencing's role: it upgrades advisory coordination into enforced safety at the one place enforcement is possible, the resource.

### 1.2 What a distributed lock provides (and its two properties)

A distributed lock, like any lock, is specified by two properties. **Safety (mutual exclusion):** at most one process holds the lock at a time — this is the *whole point*, and it is what prevents concurrent conflicting access. **Liveness (progress):** a process that wants the lock eventually gets it (no permanent starvation), and a lock held by a crashed process is eventually released (no permanent deadlock). These are the same safety/liveness properties that structure all of Phase 4, now applied to mutual exclusion, and — as always — safety is non-negotiable while liveness is subject to the failure realities.

The tension between these two properties is precisely where distributed locks get dangerous, and understanding it is understanding the whole file. To provide *liveness* — specifically, to ensure a lock held by a *crashed* process is eventually released so others can proceed — distributed locks use **leases**: a lock is granted for a bounded time (the lease TTL), and if the holder does not renew it before expiry, the lock is automatically released. This solves the crashed-holder deadlock (a dead holder can't renew, so its lock frees up). But it *creates* a safety hazard: the lease can expire while the holder is merely *paused* (not crashed), so the lock is granted to a second process while the first, upon resuming, still believes it holds the (now-expired) lease. The lease that provides liveness undermines safety — and resolving this tension is exactly what fencing does.

It is worth being precise about what "at most one holder" can and cannot mean in a distributed setting, because the impossibility of the strong version is the crux. The lock service can guarantee "at most one holder *in its own consistent view*" — via consensus, it ensures its records show exactly one lease holder at a time. But it *cannot* guarantee "at most one process *acting* as holder at any wall-clock instant," because a process's belief about whether it holds the lock can lag the service's view (during a pause or partition, the service may have expired and reassigned the lease while the process is oblivious). So the lock service provides *at-most-one-in-its-view*, which is *not* the same as *at-most-one-actor*, and the gap between them is where two processes can both act. Fencing bridges this gap by making the *resource* enforce at-most-one-effective-actor, regardless of how many processes *believe* they hold the lock.

This distinction — *at-most-one-in-view* versus *at-most-one-actor* versus *at-most-one-effective-actor* — is the vocabulary that makes the rest of the file precise, so it is worth fixing now. *At-most-one-in-view* is what consensus buys you (the service's records are consistent). *At-most-one-actor* is what you *wish* you had (no two processes ever touch the resource at once) but *cannot* have, because belief lags view. *At-most-one-effective-actor* is what fencing gives you (two may touch the resource, but only one's operations *take effect*). The whole art of safe distributed locking is accepting that you cannot have at-most-one-actor and instead engineering at-most-one-effective-actor, which is just as good for correctness because a rejected operation is as harmless as an operation never attempted.

### 1.3 Why locks alone are unsafe — the fundamental problem

Let us state the fundamental problem crisply, because it is the heart of the file. A distributed lock grants a lease based on the lock service's belief about who is alive, and that belief is formed via *timeouts* — the service concludes a holder is dead if it stops renewing within the lease TTL. But a process can *stop renewing without being dead*: a long garbage-collection pause, a VM being descheduled, a network partition isolating the holder from the service, or the process being paused by the OS. In all these cases, the holder is alive and *believes it holds the lock*, but the service, seeing no renewals, expires the lease and grants the lock to another process. Now two processes believe they hold the lock — a violation of mutual exclusion — and neither did anything wrong.

The insidious part is that this is *not a bug in the lock service*. The service behaved correctly: it granted a lease, saw no renewal within the TTL, reasonably concluded the holder was gone, and granted the lock to the next waiter. The problem is *fundamental*, arising from the impossibility (file 01, FLP) of reliably distinguishing "crashed" from "slow/paused" in a distributed system. The lock service *must* use a timeout to provide liveness (else a crashed holder deadlocks everyone), and any timeout can be exceeded by a merely-paused holder, so the two-holders scenario is *unavoidable at the lock layer*. No amount of careful lock-service engineering eliminates it — it is a consequence of the underlying impossibility.

Because the problem is unavoidable at the lock layer, the fix must be *elsewhere* — at the resource. This is the key conceptual move of the entire file. Since the lock service cannot guarantee at-most-one-actor, and since the danger is that a stale actor *corrupts the resource*, the solution is to make the *resource* reject stale actors. The resource is the one component that sees all the actual operations, so it is the right place to enforce the final safety check. Fencing tokens are the mechanism: the resource, remembering the highest token it has seen, rejects any operation with a lower token, so a stale holder's operations are refused regardless of what the stale holder believes. The lock service still does useful work (it grants leases, provides liveness, and *usually* ensures one holder), but the *ultimate* safety guarantee comes from the resource's fencing check. Locks provide coordination and liveness; fencing provides safety.

A helpful way to see why "move the fix to the resource" is not merely one option among many but the *only* option: enumerate the components and ask which could possibly enforce the check. The *paused holder* cannot — it is frozen and cannot check anything during its pause. The *lock service* cannot — it is not in the path between the holder and the resource, so it never sees the operation. Other *peer holders* cannot — they have no visibility into what a given holder sends to the resource. That leaves exactly one component that is guaranteed to be present, awake, and in the path of every operation: the *resource itself*. By elimination, the safety check must live at the resource; there is nowhere else it *can* live. This is not a design preference; it is forced by which components exist and where they sit.

### 1.4 The GC-pause-and-clock-skew timeline

The canonical illustration of the fundamental problem is the **GC-pause timeline**, and it is worth walking through in detail because it makes the abstract danger concrete. Consider a process, Client A, that acquires a lock with a 10-second lease and begins doing work. Partway through, A's runtime enters a long garbage-collection pause — say 15 seconds — during which A executes *no code at all*, including not renewing its lease. A is frozen but alive; it will resume and, from its perspective, no time will have "passed" (it was just about to do its next operation).

Meanwhile, the lock service's clock advances. After 10 seconds with no renewal from A, the service declares A's lease expired and grants the lock to the next waiter, Client B. B acquires the lock and begins doing its work on the resource. Now, from second 10 to second 15 (until A's GC pause ends), *both A and B hold the lock in their own minds*: A because it was frozen and never learned its lease expired, B because it legitimately acquired the freed lock. This is the two-holders window.

At second 15, A's GC pause ends and A *resumes exactly where it left off* — about to perform its next operation on the resource, still believing it holds the lock. A performs the operation. But B is also operating on the resource. If both write, the resource is corrupted (A's stale write clobbers B's, or they interleave inconsistently); if the operation is "the last seat on a flight," both A and B might allocate it. Mutual exclusion is violated, and data is corrupted — all because A's pause exceeded the lease TTL and A had no way to know. This timeline is the concrete form of the fundamental problem, and it is the scenario every distributed-lock design must survive.

**Clock skew** adds a second dimension to the hazard. Lease expiry depends on time, and if the lock service's clock and the client's clock disagree (clock skew), the client's belief about when its lease expires can differ from the service's. A client whose clock runs slow might believe its lease is still valid when the service considers it expired, widening the two-holders window. This is why lease-based safety arguments that rely on synchronized clocks are fragile — clocks *do* skew, drift, and jump (NTP adjustments, VM migrations), and a safety argument that assumes bounded clock skew fails when that assumption is violated. Fencing tokens, being monotonic *counters* rather than *times*, sidestep the clock-skew problem entirely: the resource's "reject lower tokens" check does not depend on any clock, only on the monotonic ordering of tokens. This clock-independence is a major reason fencing is the robust fix.

It is worth stressing that the GC pause in this timeline is just one representative of a whole *family* of "the holder stops running without dying" events, all of which produce the identical hazard. A container being CPU-throttled by its cgroup limits, a VM being paused during live migration, a laptop suspending, a debugger breakpoint, an overloaded scheduler that does not run your thread for seconds, a `SIGSTOP`, or swap thrashing that makes every instruction take ages — each freezes the holder mid-operation while wall-clock time (and the lease) marches on. Fixating on "GC pause" can mislead you into thinking "I use a non-GC language, so I'm safe" — you are not, because the other members of the family afflict every language and runtime. The correct generalization is: *any* event that can suspend your process for longer than the lease breaks a naive lock, and such events exist in every environment, which is why the fix cannot be language- or runtime-specific and must live at the resource.

### 1.5 Fencing tokens — the fix

**Fencing tokens** solve the fundamental problem by moving the safety check to the resource and making it clock-independent. The mechanism, in full:

1. When the lock service grants a lock, it also issues a **fencing token** — a number that strictly increases with each grant. Grant 1 gets token 1, grant 2 gets token 2, and so on. (In practice, this is often the lock service's own monotonic version/revision — etcd's revision, ZooKeeper's znode version — which is naturally monotonic.)
2. The lock holder includes its fencing token with *every operation* it sends to the protected resource.
3. The protected resource *remembers the highest fencing token it has ever seen* and, on each operation, *rejects any operation carrying a token lower than that highest*.

The safety this provides is complete and clock-independent. Return to the GC-pause timeline: A acquired the lock with token 33; after A's lease expired, B acquired it with token 34 (strictly higher, because tokens increase). B performs an operation on the resource with token 34; the resource records 34 as the highest seen. When A resumes and performs its operation with its *stale* token 33, the resource sees 33 < 34 and *rejects* it. A's stale operation is refused, mutual exclusion at the *resource* is preserved, and no corruption occurs — even though A still believed it held the lock, and even though the clocks may have been skewed. The fencing token converts "two processes believe they hold the lock" (unavoidable) into "only one process can *effectively act*" (which is what actually matters for safety).

Read that last sentence again, because it is the single most important reframing in the file. The goal is *not* to prevent two processes from believing they hold the lock — that is impossible, and chasing it wastes effort. The goal is to ensure that *at most one of them can effectively change the resource*, which *is* achievable, via the resource's token check. Fencing does not make the impossible possible; it makes the impossible *unnecessary*, by redefining the safety property from "at most one believer" (unachievable) to "at most one effective actor" (achievable). Every time you feel the pull to prevent the two-believers situation, remember that you don't need to — you only need to make it harmless.

The elegance of fencing is that it requires the resource to do almost nothing: remember one number (the highest token seen) and compare. It does not require the resource to understand locks, sessions, or leases — just to reject operations with stale tokens. This minimal requirement is what makes fencing broadly applicable: any resource that can be given a "remember the highest token, reject lower ones" check can be fenced, whether it is a database, a file store, or an external API (via a gateway that enforces the check). The token is the same monotonic-epoch idea seen throughout Phase 4 — Paxos's ballot, Raft's term — now used to fence a *resource* rather than a *consensus participant*, and its job is identical: render stale actors harmless.

A useful way to internalize fencing is to notice that it turns a *temporal* problem into an *ordering* problem. The naive lock tries to answer "are you the holder *right now*?" — a question about the present instant, which is exactly what a distributed system cannot answer reliably because "now" is not shared across machines. Fencing instead asks "is your grant *newer* than the newest one this resource has served?" — a question about *order*, not *time*. Order is something a monotonic counter can pin down without any shared clock, which is why fencing succeeds where lease-timing reasoning fails. Whenever you find yourself reasoning about "who holds it now," suspect a bug; reframe to "whose grant is newest," and the fencing solution appears naturally.

Another angle: fencing is *optimistic concurrency control* applied to a lock. Optimistic concurrency (familiar from databases) lets writers proceed and checks a version at commit time, rejecting the write if the version moved. Fencing is the same idea — the token *is* a version, the resource's check *is* the commit-time version check — with the version supplied by the lock service rather than the row itself. Seeing fencing as "optimistic concurrency where the version comes from the lock" connects it to a well-understood database pattern and demystifies it: you are not inventing a new safety concept, you are applying compare-and-set at the resource, keyed on a lock-issued version.

A third framing, for those who think in terms of security: fencing is *capability revocation done right*. A lease is a time-limited capability ("you may act on this resource until T"), and the hard problem with any capability is *revocation* — how do you take it back from a holder who isn't listening? You cannot reliably message a paused or partitioned holder to revoke its capability. Fencing solves revocation not by reaching the holder but by making the *resource* refuse capabilities older than the newest one it has honored — an implicit, automatic revocation of all prior grants the instant a new grant is used. This is a robust revocation model precisely because it requires no cooperation from the (possibly unreachable) old holder; the resource unilaterally invalidates the old capability by advancing its high-water mark.

### 1.6 Why the token must be monotonic and resource-checked

Two properties of the fencing mechanism are essential, and understanding *why* prevents subtle mistakes. First, the token must be **monotonically increasing** across grants — a later grant always gets a higher token. This is what lets the resource's simple "reject lower" check work: because tokens only increase, a lower token unambiguously means "an older grant," which is exactly what should be rejected. If tokens could repeat or decrease, the resource could not distinguish stale from fresh by comparing tokens. The lock service must therefore issue tokens from a monotonic source — its own consensus-backed version/revision is ideal, because consensus guarantees the monotonicity even across the service's own failures.

Second, the check must be performed **by the resource**, not by the lock holder or the lock service. This is the crux and the most common point of confusion. It is *not enough* for the holder to check "is my lease still valid?" before operating — because a paused holder cannot check *during* its pause, and by the time it resumes and checks, it may have already acted, or the check itself may race. And it is not enough for the *lock service* to enforce exclusion, because the lock service does not sit in the operation path to the resource — the holder talks to the resource directly. Only the *resource*, which is in the path of every operation, can reject stale operations at the moment they arrive. Moving the check to the resource is the whole point; a fencing scheme where the resource does not check the token provides *no* safety, because the stale holder's operation still reaches the resource unchecked.

This "resource must check" requirement has a practical implication that is sometimes inconvenient: *the resource must be modified to support fencing.* A database must be able to store and compare fencing tokens; an external API must have a gateway that enforces the check; a file store must reject writes with stale tokens. If the resource *cannot* be modified to check tokens, fencing (in its pure form) is not possible, and you must fall back on other safety measures (idempotency, careful design). This is a real constraint — not every resource supports fencing out of the box — and it is why the Redlock debate (§7c) turned partly on whether the resources being protected could actually check tokens. The lesson: fencing requires resource cooperation, and if the resource cannot cooperate, you have a harder safety problem.

The good news is that many common resources already support fencing *natively*, even if you don't think of it that way. Any SQL database supports it via a `token` column and an `UPDATE ... WHERE token <= :incoming` clause — the database's own row-level atomicity makes the check atomic for free. Any key-value store with compare-and-swap supports it (the token is the compared version). Object stores with conditional writes (if-match on an ETag/version) support it. Message brokers with per-partition epochs support it. So before concluding "my resource can't be fenced," check whether it already exposes some form of conditional/versioned write — the fencing primitive is more widely available than its name suggests, because it is the same primitive as optimistic concurrency, which most storage systems provide.

### 1.7 Combining fencing with idempotency

Fencing tokens and **idempotency** are complementary safety mechanisms, and combining them yields robust safety under the realities of unreliable networks. Idempotency means an operation can be safely applied multiple times with the same effect as applying it once (e.g., "set x = 5" is idempotent; "increment x" is not). Idempotency matters because unreliable networks cause *retries*: a client that does not receive an acknowledgment retries, potentially causing the operation to be applied twice. Idempotent operations make such retries safe.

Fencing and idempotency address *different* failure modes, which is why both are valuable. Fencing addresses the *stale-actor* problem: a paused holder that acts after being demoted. Idempotency addresses the *duplicate-delivery* problem: an operation applied more than once due to retries. A system that has both is robust against both: fencing rejects a stale holder's operations, and idempotency ensures a legitimate holder's retried operations don't cause harm. Together, they provide *effectively-once* semantics — each intended operation takes effect exactly once, despite stale actors and duplicate deliveries — which is the practical safety goal under at-least-once delivery. The AGENTS.md guidance "prefer idempotent operations so retries are safe under at-least-once delivery" and "use fencing tokens" are two halves of this combined safety.

Note that "effectively-once" is deliberately not called "exactly-once," and the distinction matters. True exactly-once *delivery* is impossible in an asynchronous network with failures (a sender can never be certain a message arrived, so it must either risk zero deliveries or risk duplicates). What you *can* achieve is exactly-once *effect*: messages may be delivered zero, one, or many times, but the resource ensures each intended operation *takes effect* exactly once, via fencing (drop stale) and idempotency (dedup duplicates). This is why the mature term is "effectively-once" — it honors the impossibility of exactly-once delivery while delivering the correctness property applications actually want. Confusing the two leads people to chase impossible delivery guarantees instead of achievable effect guarantees.

There is a subtle interaction worth noting: idempotency can *sometimes* substitute for fencing, and sometimes cannot. If *all* operations on a resource are naturally idempotent, then even a stale holder's operation, if it happens to match what the fresh holder did, causes no harm — so idempotency alone might suffice for purely-idempotent workloads. But most real workloads have *non-idempotent* operations (increments, appends, "allocate the next ID," "process this once"), and for those, idempotency alone does not prevent a stale holder from corrupting state — you need fencing. The safe default is to use *both*: fencing to reject stale actors, and idempotency to make retries safe. Relying on idempotency alone is dangerous unless you can guarantee *every* operation is idempotent, which is rarely true, so fencing remains the primary safety mechanism with idempotency as a complementary layer.

Even the "idempotency alone suffices" case deserves a caveat, because it is subtler than it looks. Idempotency guarantees "applying the same operation twice equals applying it once" — but a stale holder does not necessarily apply the *same* operation as the fresh holder; it applies an operation computed from *stale state*. Consider "set balance to (what I read) minus 10": the stale holder read an old balance, so its "idempotent" set writes a value inconsistent with the fresh holder's work, corrupting the balance even though "set" is idempotent in the narrow sense. True safety requires that the stale holder's operation be *rejected*, not merely idempotent, whenever the operation depends on state the stale holder may have read incorrectly. This is why fencing — which rejects the stale holder outright — is more robust than reasoning about idempotency: it does not require you to prove that every operation's *stale-state dependence* is harmless, only that the token is checked.

### 1.8 The Redlock debate in brief

The **Redlock debate** is the field's most famous case study in distributed-lock safety, and it crystallizes this file's lessons. Redlock is an algorithm proposed by Salvatore Sanfilippo (antirez), the creator of Redis, for implementing distributed locks across multiple independent Redis instances (to avoid a single Redis being a single point of failure). Martin Kleppmann, author of *Designing Data-Intensive Applications*, wrote a widely-read critique ("How to do distributed locking") arguing that Redlock — and indeed *any* lock-based approach — is unsafe for correctness-critical use *without fencing tokens*, and that Redlock additionally relies on unsafe timing assumptions. antirez responded defending Redlock, and the exchange became a landmark discussion of distributed-lock safety.

Kleppmann's core argument is exactly this file's thesis: a distributed lock *by itself* cannot guarantee safety, because of the GC-pause/partition problem (a holder can be demoted without noticing), so any lock used to protect a correctness-critical resource *must* be paired with a fencing token that the resource checks. This argument applies to Redlock *and to every other lock*, including ZooKeeper- and etcd-based locks — no lock escapes the fundamental problem. Where Redlock is *additionally* criticized is that its correctness argument relies on *bounded clock drift and timing assumptions* across the multiple Redis instances, which Kleppmann argues are unsafe in an asynchronous system (clocks can jump, processes can pause), making Redlock's safety claims even weaker than a single-service lock's. The debate is nuanced (antirez contests some points), but the *durable lesson* is unambiguous and is this file's central message: for correctness-critical use, a lock is not enough — you need fencing.

We introduce the debate here only in brief and return to it at length in §7c.1, but even this summary carries the key discipline: separate the *universal* claim (every lock needs fencing) from the *Redlock-specific* claim (its timing assumptions are unsafe). The universal claim is the one you must internalize now, because it governs how you use *any* lock, including the etcd and ZooKeeper locks this phase otherwise recommends. Do not read "Redlock is criticized" as "use a different lock and you're fine" — the fencing requirement follows you to every backend. The choice of backend affects the *quality of the token* and *failover safety*, but never removes the need for the resource-side check.

### 1.9 Lease-based locks and their timing

Since leases are how locks provide liveness (releasing crashed holders' locks), understanding lease timing is important. A **lease** grants the lock for a bounded time (the TTL); the holder must *renew* (heartbeat) before the TTL expires to retain the lock. If the holder stops renewing (crash, pause, partition), the lease expires and the lock is released. The lease TTL is the key parameter, and it embodies a tradeoff analogous to session timeouts (file 04): a short TTL means fast release of crashed-holder locks (good liveness) but requires frequent renewals and makes accidental expiry (from a brief pause) more likely; a long TTL reduces accidental expiry but delays the release of a genuinely-crashed holder's lock.

Crucially — and this is the point that connects to fencing — *no TTL value makes lease-based locks safe by themselves.* A shorter TTL narrows the two-holders window but does not eliminate it (a pause longer than the TTL still causes the problem); a longer TTL widens the crashed-holder deadlock but does not add safety. The lease is a *liveness* mechanism (it ensures crashed holders' locks are released) that *creates* a safety hazard (accidental expiry during a pause), and tuning the TTL only trades between the two failure modes without resolving the safety hazard. This is why fencing is necessary regardless of TTL: fencing provides the safety that no lease timing can. A common mistake is to think "I'll set a long enough TTL that pauses never exceed it" — but GC pauses can be arbitrarily long (multi-second, even multi-minute under memory pressure), VM freezes can last minutes, and partitions can last arbitrarily long, so no TTL is safely long enough. Fencing, not TTL tuning, is the answer.

There is one more reason lease timing cannot carry safety, and it is worth stating because it connects to the CAP intuitions from earlier phases. During a network partition, the holder and the lock service are, by definition, unable to communicate — so the holder cannot renew and the service cannot tell the holder anything. The service must then *choose*: either keep the lease alive (favoring the possibly-alive holder, risking a stuck lock if the holder is actually dead) or expire it (favoring liveness, risking two holders if the holder is actually alive). This is a CAP-flavored dilemma with no safe answer at the lease layer, because the partition removes the very communication a safe answer would require. Fencing dissolves the dilemma: the service can expire aggressively (favoring liveness) without risking safety, because even if the old holder is alive and later reconnects, its stale token is rejected. Fencing lets you choose liveness at the lock layer *without* paying for it in safety at the resource layer.

A refinement some systems use is to have the holder *check its lease validity before each operation and abort if the lease might have expired* — but this is only a partial mitigation, not a complete fix. The problem is the race: between the holder checking "is my lease valid?" and performing the operation, the lease could expire (or the holder could pause). The check reduces the window but does not close it, because the check-then-act sequence is not atomic with respect to lease expiry and pauses. This is exactly why the safety check must be at the *resource* (fencing), which *is* atomic with the operation (the resource checks the token as part of accepting the operation). Holder-side lease checks are a useful defense-in-depth but never a substitute for resource-side fencing. The lease provides liveness; the fencing token provides safety; and no clever holder-side checking bridges the gap that only resource-side fencing can close.

---

## 2. Why does it matter?

The stakes of this file are unusually asymmetric, and that asymmetry is worth naming before the details. A correct fencing implementation costs almost nothing — a single integer stored per resource and one comparison per operation. An incorrect (absent) fencing implementation costs, in the worst case, silent corruption of business-critical data or irreversible real-world effects like double charges. Few engineering decisions have this shape: near-zero cost to do right, potentially unbounded cost to do wrong, and a failure mode that hides for months because it only triggers under rare pauses. That asymmetry is the whole reason the topic deserves a dedicated file and the whole reason "just add a lock" is such a seductive trap — the trap looks free and works in every demo.

There is also a career-level reason this matters: understanding fencing is a reliable marker of distributed-systems maturity. Engineers early in the discipline reach for locks and trust them like mutexes; engineers who have been burned (or who have studied the Redlock debate) reach for locks *and* ask "what fences the resource?" The transition between those two mindsets is exactly the content of this file, and it generalizes far beyond locks. Once you habitually ask "what happens if the actor holding this authority is stale?", you start seeing the same question — and the same monotonic-token answer — everywhere: in leader-based replication, in message processing, in cache invalidation, in schema migrations.

### 2.1 Distributed locks are everywhere — and often used unsafely

Distributed locks appear throughout real systems, usually to prevent two processes from doing the same thing at once. A job scheduler uses a lock so that only one worker processes a given job. A cron-like system uses a lock so that only one instance runs a scheduled task (else the task runs multiple times). A leader-election system (file 04) is itself a distributed lock — the "leader lock." A data-migration tool uses a lock so that only one migration runs at a time. A service that calls a non-idempotent external API (charging a credit card, sending an email) uses a lock to avoid double-charging or double-sending. Distributed locks are one of the most commonly reached-for coordination primitives.

A striking feature of this list is how many of these use cases are *correctness*-critical rather than merely efficiency-oriented — charging a card, allocating the last seat, running a migration exactly once. These are precisely the cases where an unfenced lock is dangerous, and precisely the cases developers most often reach for a lock without fencing because the lock "obviously" solves the problem. The overlap between "cases where locks are reached for" and "cases where fencing is mandatory" is nearly total, which is why the misuse this section describes is not a fringe concern but a mainstream one affecting the most important operations in many systems.

The reason this matters — urgently — is that distributed locks are also one of the most commonly *misused* primitives, precisely because they *look* simple ("just acquire a lock like a mutex") while hiding the fundamental unsafety this file exposes. A developer who treats a distributed lock like a local mutex — acquire, do work, release, trusting that "I hold the lock so I'm the only one" — has written unsafe code, because the GC-pause/partition problem means another process may *also* believe it holds the lock. This misuse is *pervasive*: countless production systems use distributed locks without fencing, and they work *most of the time* (pauses long enough to cause the problem are rare), which is exactly what makes the bug so dangerous — it lurks, passes testing, and strikes rarely but catastrophically. Understanding *why* locks alone are unsafe, and *why* fencing is needed, is therefore not academic — it is the difference between code that is safe and code that appears safe but corrupts data under rare-but-inevitable conditions.

### 2.2 The cost of getting it wrong: data corruption and duplicated effects

This subsection catalogs what actually goes wrong when the safety lesson is ignored, so that the abstract "it's unsafe" becomes a concrete list of business consequences you can point to when justifying the (small) cost of fencing to a skeptical stakeholder.

The consequences of unsafe distributed locking are severe because they manifest as *data corruption* or *duplicated real-world effects*, both of which are hard to detect and harder to recover from. When two processes both believe they hold a lock and both write to the protected resource, the writes can interleave inconsistently, one can clobber the other, or an invariant the lock was meant to protect can be violated. Because this happens rarely (only when a pause exceeds the lease), the corruption is *sporadic and hard to reproduce* — the classic profile of a bug that survives testing and surfaces in production at the worst time.

Duplicated *real-world effects* are even worse than data corruption because they cannot be rolled back. If a distributed lock is meant to ensure "charge this customer once" but two processes both act, the customer is charged twice — and while you can refund, the trust damage is done. If the lock is meant to ensure "send this notification once," two processes send it twice, annoying users. If the lock guards "allocate the last seat," two customers are sold the same seat, and one must be bumped. These effects escape the system (a charge hits a payment processor, an email leaves the mail server) and cannot be undone by fixing internal state. Fencing (plus idempotency) prevents them by ensuring the stale actor's operation is rejected before it takes effect. The cost of getting distributed locking wrong is thus measured in corrupted data, double-charges, duplicated messages, and lost trust — which is why the safety lesson of this file is so consequential.

The detection difficulty compounds the cost. Because stale-holder corruption is rare and does not throw an error at the time it happens (both writes "succeed" from their own perspective), it leaves no stack trace, no exception, no obvious failure — just data that is subtly wrong. By the time someone notices the inconsistency (a customer complains about a double charge, a reconciliation job finds a mismatched total), the triggering pause happened days or weeks ago and is long gone from the logs. This forensic difficulty is why teams can operate an unsafe lock for a long time without realizing it, and why the eventual investigation is so painful. Fencing turns this silent, delayed corruption into a *loud, immediate* rejection at the moment a stale actor tries to act — converting an invisible data-integrity bug into a visible, logged, alertable event, which is far cheaper to diagnose and fix.

### 2.3 It generalizes the epoch/token pattern to arbitrary resources

Beyond its direct practical importance, distributed locking and fencing matter because they *generalize* the epoch/token safety pattern seen throughout Phase 4 to *arbitrary resources*. In file 01, split-brain was prevented by quorum; in Paxos (file 02), stale leaders were fenced by ballot numbers; in Raft (file 03), stale leaders were fenced by terms; in coordination services (file 04), stale sessions were handled by epochs and znode versions. In every case, a *monotonic number* rendered a stale actor harmless *within the consensus system*. Fencing tokens extend this exact pattern *outside* the consensus system, to any resource a lock protects.

This generalization is conceptually important because it reveals that the epoch/token pattern is not a special trick of consensus protocols but a *universal solution to the stale-actor problem*. Whenever you have a resource that can be accessed by an actor that might be stale (demoted, expired, partitioned) without knowing it, the safe design is: issue monotonic tokens with each grant of access, and have the resource reject operations carrying stale tokens. This pattern applies to leader-based systems, lock-based systems, lease-based systems, and more — it is the general answer to "how do I ensure only the *current* authorized actor can effectively act?" Learning fencing tokens for distributed locks thus teaches a pattern of far broader applicability, which is a major reason this file is the culmination of Phase 4: it distills the phase's recurring mechanism into its most general and reusable form.

To see the generality concretely, consider primary-backup replication (a topic later in the roadmap): a demoted primary that hasn't noticed its demotion is *exactly* a stale actor, and the fix is *exactly* fencing — backups (or the storage) reject writes stamped with an epoch older than the current primary's. Or consider a message consumer that processes a partition of a topic: if two consumers are assigned the same partition during a rebalance hiccup, a fencing epoch on the partition assignment lets the broker reject the stale consumer's commits. In each case the *names* differ (epoch, generation, term, revision, fencing token) but the *shape* is identical. Recognizing the shape means that once you have truly understood this file, you have understood a template you will reuse for the rest of your distributed-systems career.

### 2.4 It clarifies the relationship between coordination and safety

Finally, distributed locking and fencing matter because they *clarify a subtle and important relationship*: coordination and safety are *separate concerns*, and conflating them is the root of most distributed-lock bugs. A lock service provides *coordination* — it helps processes agree on who should act, and it provides liveness by releasing crashed holders' locks. But coordination is *not* safety: the lock service's "you hold the lock" is a coordination signal, not a safety guarantee, because the signal can be stale by the time the holder acts. Safety — the actual guarantee that only one actor effectively affects the resource — comes from the *resource's* fencing check, which is a separate mechanism from the lock.

Internalizing this separation changes how you design distributed systems. Instead of asking "how do I get a reliable lock?" (an unanswerable question, since no lock is reliable enough to be safe alone), you ask two questions: "how do I coordinate access?" (use a lock service for liveness and usual-case exclusion) and *separately* "how do I ensure safety despite coordination being fallible?" (fence the resource). This separation of coordination from safety is one of the most valuable mental shifts in distributed-systems design, and distributed locking is the canonical context for learning it. It is why the file's one-sentence summary — "the lock is not enough; the resource must fence" — is really a statement about separating coordination (the lock) from safety (the fence), and why that separation is the durable lesson to carry forward into transactions, replication, and every other context where a fallible signal must not be trusted for safety.

The separation also explains why "safety" and "liveness" — the two properties structuring all of Phase 4 — end up handled by *different components* in a well-designed lock system. Liveness (waiters eventually acquire; crashed holders' locks release) is the lock service's job, achieved via leases and renewal. Safety (at most one *effective* actor) is the resource's job, achieved via fencing. Trying to make one component provide both is where designs go wrong: a lock service that tries to guarantee safety runs into the impossibility of distinguishing crashed from paused, and a resource that tries to guarantee liveness has no way to grant access to waiters. Assigning liveness to the coordinator and safety to the resource is not just a convenience — it is the *only* division that respects what each component can actually guarantee.

---

## 3. What happens without it?

To organize this section, it helps to see that "without it" has *layers*, each removing one of the three safety mechanisms, and each producing a distinct failure signature. Remove coordination entirely (no lock) and you get frequent, obvious races. Add a lock but remove fencing and you get rare, hidden, catastrophic corruption. Add fencing but remove idempotency and you get duplicate effects from retries. And remove the *understanding* of why locks are unsafe, and you get misdirected engineering effort — elaborate locks that feel safe but aren't. The subsections below walk these layers from the crudest failure to the most subtle, because seeing them as a graded series clarifies exactly what each mechanism buys you and why omitting any one leaves a specific, nameable hole.

A recurring theme across all these layers is that *the severity of a failure is inversely related to its frequency*, which is what makes the middle layers so dangerous. Uncontrolled access (no lock) fails often and visibly, so it gets caught and fixed. Stale-holder corruption (lock, no fencing) fails rarely and invisibly, so it survives review, testing, and months of production before striking. This inverse relationship is the reason "it works in testing" is worthless evidence for distributed-lock safety: the failure mode you care about is precisely the one that testing, by its nature, almost never triggers. Only deliberate fault injection — pausing and partitioning holders on purpose — exercises the dangerous path, which is why §9.8 insists on it.

### 3.1 Without any locking: uncontrolled concurrent access

The most basic failure is having *no* coordination at all: multiple processes access a shared resource concurrently with no lock, causing races. Two workers both pick up the same job and both process it; two schedulers both run the same task; two nodes both write the same file, corrupting it. This is the distributed analog of a data race, and its consequences are the familiar ones: corrupted state, duplicated effects, violated invariants. The obvious "fix" is to add a distributed lock — but, as this file's whole argument shows, adding a naive lock only *reduces* the frequency of the problem without eliminating it, because the lock itself is unsafe under pauses. So "without locking" is bad, but "with naive locking" is *deceptively* bad (§3.2).

The one virtue of the no-locking state is that it fails *honestly*: the races happen frequently and visibly, so the problem is caught early — in development or the first days of production — and someone is prompted to add coordination. This is the inverse-frequency-severity relationship at work: no-locking is the *least severe* of the failure states precisely because it is the *most frequent* and therefore the *most likely to be caught and fixed*. It is a real problem, but a self-announcing one. The states that follow — lock without fencing, fencing without idempotency — are more insidious exactly because they fail less often and thus hide longer, which is the recurring theme of this section.

### 3.2 With a lock but no fencing: the deceptive middle ground

The most dangerous state is the *middle ground*: using a distributed lock but *without* fencing tokens. This is dangerous precisely because it *appears* safe and works *almost* always. The lock provides mutual exclusion in the common case (no pauses), so the system passes testing, works in staging, and runs correctly in production for a long time. Then, one day, a holder experiences a GC pause (or a partition) longer than the lease TTL, its lease expires, another process acquires the lock, and *both* act — corrupting data or duplicating an effect. Because this is rare and hard to reproduce, it can persist undetected for a long time, and when it strikes, the cause is baffling ("but we have a lock!").

This deceptive middle ground is *worse than no lock in one important sense*: it breeds false confidence. A team using a naive lock *believes* their concurrent access is safe, so they don't add other safeguards (idempotency, reconciliation, fencing) and don't scrutinize the code for concurrency bugs. The lock's *usual* correctness lulls them into treating the resource as protected when it is not. This is why simply "adding a lock" to fix a concurrency problem is a trap: it converts a *visible, frequent* problem (uncontrolled access) into an *invisible, rare, catastrophic* one (stale-holder corruption), which is a worse position because the problem now hides. The correct fix is not "add a lock" but "add a lock *and* fence the resource" — coordination *and* safety.

### 3.3 Without fencing: the concrete corruption

To make §3.2 concrete, walk through what actually happens to the data. Client A holds the lock (token 33, though without fencing there is no token) and reads the resource's current value, say a counter at 100. A intends to write 101. A then GC-pauses. Meanwhile B acquires the lock, reads 100, writes 101. B releases. A resumes, and — still holding the value 100 it read before pausing, still believing it holds the lock — writes 101, or worse, performs an operation based on stale state. If the operation were "append A's record," the resource now has A's record appended after B already finished, out of order; if it were "set status = done by A," it overwrites B's "done by B." The invariant the lock was meant to protect (one writer at a time) is violated, and the resulting state is inconsistent with any single serial execution.

With fencing, this same scenario is safe: B's write carries token 34, the resource records 34 as highest; A's resumed write carries stale token 33, the resource sees 33 < 34 and rejects it. A's stale operation is refused, the resource's state reflects only B's (current) operation, and consistency is preserved. The *difference* between the corruption of §3.3-without-fencing and the safety of §3.3-with-fencing is *exactly* the resource's token check — one comparison of two numbers. That a single comparison is the difference between corruption and safety is the sharp lesson of this file, and it explains why fencing is such a high-leverage mechanism: minimal cost, complete safety against the stale-actor problem.

It is worth noticing *which* invariant is violated in the without-fencing case, because it clarifies why the corruption is so damaging. The lock exists to enforce "at most one writer acts on the resource in any interval," and that single-writer invariant is what the rest of the application's correctness silently depends on — read-modify-write sequences assume the value they read is still current when they write. When two writers act, every such read-modify-write built on top of the lock becomes wrong, so the damage is not confined to one field but propagates through any logic that trusted the exclusion. Fencing restores the single-*effective*-writer invariant at the resource, which is the invariant all that downstream logic actually needed.

### 3.4 Without idempotency (even with fencing): retry hazards

Fencing addresses stale actors, but *without idempotency*, a *different* hazard remains: retries under at-least-once delivery. Suppose the legitimate holder (token 34) performs an operation, the resource applies it, but the acknowledgment is lost in the network. The holder, not knowing the operation succeeded, retries with the *same* token 34. The resource sees token 34 (equal to its highest, so *not* rejected by fencing — fencing rejects *lower*, not equal) and applies the operation *again*. If the operation is non-idempotent (increment, append), it is now applied twice — a duplicate effect, even though there was only one holder and fencing worked correctly.

This shows that fencing and idempotency address *different* problems, and you generally need *both*. Fencing rejects *stale* actors (lower tokens); idempotency makes *retries* by the *legitimate* actor (same token) safe. A system with fencing but no idempotency is safe against stale actors but not against duplicate delivery; a system with idempotency but no fencing is safe against duplicate delivery but not against stale actors (a stale actor's *idempotent* operation based on stale state can still corrupt). Only *both together* provide full effectively-once safety. So "what happens without idempotency" — even with fencing — is duplicated effects from retries, which is why the complete safety recipe is *fencing + idempotency*, not either alone.

It helps to see that these two hazards live at *different token relationships*. Fencing acts when the incoming token is *less than* the highest (a stale actor). Idempotency acts when the incoming token is *equal to* the highest but the request has been *seen before* (a legitimate retry). The two mechanisms partition the space of "operations that should not change state twice" cleanly: strictly-lower tokens are rejected outright, equal-token duplicates are deduped, and only genuinely-new equal-or-higher operations take effect. Once you internalize this partition — lower → reject, equal-and-seen → dedup, otherwise → apply — the necessity of both mechanisms is obvious, because neither alone covers both the lower-token and the equal-and-seen cases.

### 3.5 Without understanding the fundamental problem: Redlock-style overconfidence

A final failure mode is *conceptual*: not understanding *why* locks are unsafe, and therefore building elaborate lock schemes that *feel* safer but aren't. Redlock is the cautionary example: it adds *multiple* Redis instances and a majority-acquisition protocol, which *feels* more robust than a single lock, and indeed it improves *availability* (no single Redis is a SPOF). But it does *not* fix the fundamental problem — a holder can still pause and be superseded — so a Redlock-protected resource *still* needs fencing, and Redlock's *additional* reliance on timing assumptions arguably makes it *less* safe than a simpler consensus-backed lock. The failure here is investing effort in the wrong dimension (lock-acquisition robustness) while neglecting the dimension that actually matters for safety (resource-side fencing).

The lesson of this conceptual failure is that *no amount of cleverness at the lock layer substitutes for fencing at the resource layer*, because the problem is fundamental (FLP: can't distinguish crashed from paused) and its fix must be at the resource (the only component in the operation path). Teams that don't understand this pour effort into "better locks" (more replicas, fancier protocols, tighter timeouts) and remain unsafe, while teams that understand it add a simple fencing check and *are* safe. This is why the file emphasizes *understanding the fundamental problem* so heavily: the understanding directs your effort to the fix that works (fencing) rather than the fixes that don't (better locks). Understand deeply, then fence — and, per the phase's recurring guidance, deploy a battle-tested lock backend rather than rolling your own.

This conceptual failure has a recognizable symptom in design discussions: whenever someone proposes making a lock "more reliable" as the answer to a *correctness* concern, that is the tell. Reliability of the lock (availability, fewer false expiries, faster failover) is a fine goal for *liveness*, but it is answering the wrong question if the worry is *correctness*, because even a perfectly reliable lock cannot close the pause-induced gap. The productive redirect in such discussions is: "Reliability helps liveness, but for correctness, what fences the resource?" Steering the conversation from lock-reliability to resource-fencing is often the single most valuable contribution someone who understands this material can make, precisely because the instinct to improve the lock is so strong and so misdirected.

---

## 4. Side-by-side comparison

The comparisons in this section are organized to build one cumulative picture: a bare lock is insufficient, fencing is the fix, the fix is the same monotonic-epoch pattern seen all through Phase 4, real backends vary in how well they support it, and lease timing is a liveness knob that never substitutes for safety. Read the tables not as isolated fact sheets but as a single argument told five ways. If any one table feels abstract, jump to its neighboring prose, which restates the same distinction in words; the redundancy is deliberate, because the lock-alone-versus-fencing distinction is subtle enough that seeing it from several angles is what makes it stick.

One reading tip: in every table below, find the row or cell that says "no" or "unsafe" for the bare lock and "yes" or "safe" for lock-plus-fencing, and treat that as the table's thesis sentence. The surrounding cells explain the *cost* of achieving that flip (you must modify the resource, you must supply idempotency for retries) and the *conditions* under which the cheaper option is acceptable (best-effort/advisory use). Distributed-systems design is largely the art of knowing when the cheap-but-unsafe option is genuinely acceptable and when it is a disaster waiting to happen; these tables are meant to train that judgment.

### 4.1 Lock alone vs. lock + fencing

This first table is the one to memorize if you memorize only one, because it directly answers the question "why isn't my lock enough?" The central comparison of this file is between a distributed lock used *alone* and one used *with* fencing. The following table makes the difference stark.

| Aspect | Lock alone | Lock + fencing token |
| --- | --- | --- |
| Mutual exclusion in common case | Yes | Yes |
| Safe under GC pause / partition | **No** — stale holder can act | **Yes** — resource rejects stale token |
| Depends on clocks for safety | Often yes (lease timing) | **No** — token is a monotonic counter |
| Where safety is enforced | Lock service (not in operation path) | **Resource** (in operation path) |
| Requires resource modification | No | **Yes** — resource must check tokens |
| Protects against duplicate delivery | No | No (need idempotency too) |
| Correctness-critical use | **Unsafe** | Safe (with idempotency for retries) |
| Best-effort / advisory use | Acceptable | Overkill but fine |

The table's key row is "safe under GC pause / partition": *no* for lock-alone, *yes* for lock+fencing. This single row is the reason fencing exists and the reason this file exists. Every other difference flows from it: because lock-alone is unsafe under pauses, it is unsafe for correctness-critical use; because fencing moves the check to the resource and uses a clock-independent counter, it *is* safe. The one cost of fencing — "requires resource modification" — is the price of safety, and it is usually a small price (store and compare one number).

Do not overlook the row "protects against duplicate delivery: no / no." Both columns say *no*, which is a deliberate reminder that fencing does *not* subsume idempotency — this is the §8.6 pitfall foreshadowed in the comparison table. Lock-plus-fencing is safe against *stale actors* but still needs idempotency for *retries*, which is why the full recipe in §4.5 has three columns, not two. A reader who takes away only "lock bad, lock+fencing good" from this table has learned the most important lesson but not the complete one; the duplicate-delivery row is the table quietly pointing toward the third layer you still need.

### 4.2 Fencing token vs. the other Phase 4 epoch mechanisms

The second table steps back to place fencing in the context of the whole phase, showing it is not a new idea but the generalization of one you have already met four times.

Fencing tokens are the same monotonic-epoch idea seen throughout Phase 4. This table unifies them.

| Mechanism | System | What it numbers | Who checks it | Rejects |
| --- | --- | --- | --- | --- |
| Ballot number | Paxos | Each proposal round | Acceptors | Lower ballots |
| Term | Raft | Each election epoch | All nodes | Lower terms |
| Epoch | Zab / general | Each leadership | Followers | Lower epochs |
| Revision | etcd | Each cluster mutation | (Basis for tokens) | — |
| znode version | ZooKeeper | Each znode update | Server (CAS) | Wrong version |
| **Fencing token** | **Locks** | **Each lock grant** | **The resource** | **Lower tokens** |

The pattern is identical across every row: a *monotonically increasing number* is issued with each *grant of authority*, and a *guardian* (acceptor, node, follower, server, or resource) *rejects* actions carrying a *stale* (lower) number. Fencing tokens are the generalization of this pattern to *arbitrary resources* — the guardian is the *resource itself* rather than a consensus participant. Recognizing this unity is the payoff of studying all of Phase 4: the same safety mechanism recurs, and fencing is its most general form.

There is a pleasing directionality to this table when read top to bottom: it moves from *inside* the consensus protocol (ballots, terms — numbers that fence participants of the algorithm itself) toward *outside* it (znode versions, revisions — numbers the service exposes) and finally *entirely outside* (fencing tokens — numbers that fence an arbitrary external resource). Each row pushes the same device one step further from the algorithm's core toward the application's resources. Fencing tokens are the last step of that journey: the epoch mechanism, having proven itself inside consensus, is handed to application code to protect whatever the application cares about. This is why fencing feels like the "graduation" concept of the phase — it is the internal safety device of consensus, finally released for general use.

The unification in the table above rewards a moment's reflection because it is the intellectual payoff of the entire phase. Five different systems, invented by different people for different purposes across three decades, all independently converged on the *same* device: a strictly increasing number attached to each grant of authority, checked by whoever guards the protected thing, with lower numbers rejected. This is not coincidence; it is the *unique* shape a solution to the stale-actor problem can take in an asynchronous system. You cannot use time (clocks are unreliable), you cannot use liveness detection (crashed and paused are indistinguishable), so the only remaining handle is *order*, and a monotonic counter is the minimal, canonical way to impose order. Once you see that the mechanism is forced rather than chosen, you will never forget it.

### 4.3 Lock backend comparison — etcd, ZooKeeper, Redis

The next table is the one to consult when actually choosing what to run in production.

Real distributed locks are built on coordination backends. This table compares the common choices.

| Property | etcd | ZooKeeper | Redis (single) | Redlock (multi-Redis) |
| --- | --- | --- | --- | --- |
| Consensus | Raft | Zab | None (async repl.) | None (independent) |
| Lock primitive | Lease + key | Ephemeral sequential znode | SET NX PX | Majority SET NX |
| Fencing token source | Key revision | znode version / czxid | None built-in | None built-in |
| Safe under leader failover | Yes (consensus) | Yes (consensus) | **No** (async loses lock) | Debated |
| Liveness on holder crash | Lease expiry | Ephemeral node deletion | Key TTL | Key TTL |
| Watch / notify | Yes | Yes | Pub/sub | — |
| Recommended for correctness | Yes (+ fencing) | Yes (+ fencing) | **No** for correctness | **No** for correctness (Kleppmann) |

The critical distinction is *consensus-backed* (etcd, ZooKeeper) vs. *not* (single Redis, Redlock). Consensus-backed backends provide a monotonic version/revision that serves naturally as a fencing token, and they don't lose lock state on leader failover. Single Redis uses asynchronous replication, so a lock acquired on the primary can be *lost* if the primary fails before replicating — two clients can hold the "same" lock even without any pause. Redlock addresses the SPOF but not the fundamental problem, and it relies on timing assumptions. For correctness-critical locking, consensus-backed backends *with fencing* are the recommendation; Redis-based locks are acceptable only for best-effort/advisory use where occasional double-holding is tolerable.

Reading the "fencing token source" row across the table is the quickest way to evaluate any lock backend for correctness use. etcd and ZooKeeper have a *built-in* monotonic source (revision, version), so fencing is natural — you get the token for free from the acquisition. Single Redis and Redlock have *none built-in*, so if you wanted to fence with them you would have to bolt on a separate monotonic counter, which reintroduces the "where does a correct monotonic counter come from?" problem that consensus-backed services solve for you. This is the practical crux of the recommendation: it is not that Redis is bad software, but that it does not *hand you* the one number fencing needs, whereas the consensus-backed services do. When evaluating any new lock backend, the first question to ask is simply "what monotonic token does an acquisition give me, and does it survive the backend's own failover?"

A practical caution about reading the backend table: "safe for correctness" is a property of the *whole design*, not of the backend alone. Even etcd and ZooKeeper, marked "yes," are only safe *when you actually use their revision/version as a fencing token and the resource checks it*. A ZooKeeper-based lock used naively — acquire the znode, do work, no token passed to the resource — is exactly as unsafe as a Redis lock under a GC pause. The table's "yes" means "this backend gives you the raw material (a monotonic token and failover-safe lock state) to build a safe design," not "using this backend makes you safe automatically." The backend is necessary but not sufficient; the sufficient part is the resource-side check, which is on you regardless of backend.

### 4.4 Lease TTL tradeoffs

This table is included mainly to *dispel* the hope that TTL tuning is a safety lever; read it as a table about liveness knobs, with the recurring reminder that none of them is a safety knob.

The lease TTL parameter embodies a liveness/safety-window tradeoff, summarized here.

| TTL setting | Crashed-holder release | Accidental-expiry risk | Renewal overhead | Note |
| --- | --- | --- | --- | --- |
| Very short (1–5s) | Fast | **High** (brief pause expires it) | High (frequent renew) | Narrow two-holder window but frequent false expiry |
| Moderate (10–30s) | Moderate | Moderate | Moderate | Common default |
| Long (60s+) | **Slow** (crashed lock held long) | Low | Low | Long deadlock on genuine crash |
| Any value | — | **Never zero** | — | **No TTL makes lock safe alone — fence!** |

The table's last row is the essential one: *no TTL value provides safety* — tuning TTL only trades between crashed-holder deadlock (long TTL) and accidental expiry (short TTL), and neither extreme is safe without fencing. This reinforces §1.9: fencing, not TTL tuning, is the answer to safety. TTL tuning is a *liveness/overhead* decision, not a *safety* decision.

Once fencing is in place, TTL tuning actually becomes *easier and less fraught*, which is a pleasant secondary benefit worth noting. Without fencing, a short TTL is scary (more accidental expiries mean more two-holders windows means more corruption), so teams push TTLs longer to reduce corruption risk — at the cost of slow crashed-holder recovery. *With* fencing, accidental expiry is no longer a *safety* problem (a superseded holder is harmlessly rejected), so you are free to choose a shorter TTL purely for *liveness* (fast recovery from crashes) without worrying that the resulting extra expiries endanger data. Fencing thus decouples the TTL decision from safety entirely, letting you optimize it for recovery speed. This is another way fencing simplifies the whole design: it removes safety from the list of things TTL has to worry about.

### 4.5 Safety mechanisms compared

The final table in this section is the synthesis: it lists every mechanism, what each addresses, and — crucially — that none is sufficient alone.

Finally, compare the mechanisms that contribute to safe distributed access.

| Mechanism | Addresses | Enforced by | Clock-dependent | Sufficient alone? |
| --- | --- | --- | --- | --- |
| Distributed lock | Common-case exclusion | Lock service | Yes (lease) | **No** |
| Fencing token | Stale actors | Resource | No | No (need idempotency for retries) |
| Idempotency | Duplicate delivery | Resource / operation design | No | No (stale non-idem. still corrupts) |
| Lock + fencing + idempotency | All of the above | Service + resource | No (for safety) | **Yes** — effectively-once |

The composite bottom row is the safe recipe: lock (coordination + liveness) + fencing (stale-actor safety) + idempotency (retry safety) = effectively-once. No single mechanism suffices; the *combination* provides full safety. This decomposition — coordination, stale-actor safety, retry safety, handled by lock, fencing, idempotency respectively — is the design template to carry forward.

Reading down the "clock-dependent" column of this table is its own small lesson. The distributed lock is clock-dependent (its lease expiry is a time), which is the seed of its unsafety. Fencing and idempotency are *not* clock-dependent — they rest on counters and identifiers, not times. So the composite design's *safety* is clock-independent even though it includes a clock-dependent lock, because the lock contributes only *liveness* (which may legitimately depend on time) while safety comes from the clock-independent layers. This is the precise sense in which "tune TTL for liveness, fence for safety" is more than a slogan: the clock lives in the liveness layer where its unreliability is tolerable, and it is kept out of the safety layers where its unreliability would be fatal. A well-designed distributed system quarantines clock-dependence to the parts that can tolerate it.

---

## 5. How it works — step by step

The pedagogy of this section is deliberately adversarial: instead of presenting the correct design and admiring it, we build the *wrong* design first, watch it fail, and add exactly one mechanism at a time until it is right. This mirrors how the field actually learned these lessons — naive locks came first, the failures came second, and fencing was the hard-won fix. Building it this way also inoculates you against the naive design, because you will have seen precisely where and why it breaks rather than merely being told to avoid it. Each step below states what it adds, what it fixes, and — crucially — what it *does not* fix, so you can see the residual hole that motivates the next step.

Keep the three-layer model (§6.4) in mind as you read: steps 1–2 build layer 1 (coordination and liveness) and demonstrate it is insufficient; steps 3–5 add layer 2 (fencing / stale-actor safety); step 6 adds layer 3 (idempotency / retry safety); steps 7–9 handle deployment realities (un-fenceable resources, reacting to supersession, the end-to-end flow). By the end you will have assembled, from failing parts, the complete effectively-once recipe, and you will be able to point at each line of the final code and say which layer and which failure mode it addresses.

This section builds up distributed locking and fencing incrementally, starting with a naive (unsafe) lock, exposing its flaw, and then adding fencing to make it safe.

The code is illustrative pseudocode and Go/Python; production systems should use a battle-tested lock backend (etcd, ZooKeeper) rather than these snippets, per the phase's recurring guidance to never roll your own coordination core. The value of reading the from-scratch versions is *understanding*, not reuse — you build them to see the mechanism clearly, then deploy a tested library that implements the same mechanism correctly at scale.

### 5.1 Step 1 — A naive distributed lock (unsafe)

We begin with the design almost everyone writes first, precisely so we can watch it fail and understand *why* before layering on the fix. The naive approach: acquire a lock, do work, release. It looks like a mutex and is used like one — and it is unsafe.

```go
// UNSAFE: naive distributed lock, no fencing.
func doWorkNaive(lock *LockClient, resource *Resource) error {
    if err := lock.Acquire("my-lock", 10*time.Second); err != nil {
        return err // someone else holds it
    }
    defer lock.Release("my-lock")

    // Critical section: we BELIEVE we are the only holder.
    value := resource.Read()
    resource.Write(value + 1) // <-- unsafe: a paused peer may also be here
    return nil
}
```

The flaw is invisible in the code and lethal in production. Between `Acquire` and `Write`, this process could GC-pause for longer than the 10-second lease; the lock service would expire the lease and grant it to another process, which would also reach `Write`; and when this process resumes, its `Write` corrupts the resource. The code *looks* correct — acquire, work, release — but it embodies the fundamental unsafety. Nothing about the *lock API* prevents this; the API happily grants exclusion "in its view," which is not enough.

Notice specifically that the `defer lock.Release(...)` — which looks like careful, idiomatic resource cleanup — does *nothing* to help, and can even mislead. If the process was superseded during its pause, calling `Release` on resume may release a lock the process no longer holds (or that a new holder now holds), which is at best a no-op and at worst releases the *new* holder's lock prematurely. The presence of tidy acquire/defer-release scaffolding is part of what makes this code *look* trustworthy; it has the shape of correct mutex usage. The shape is a lie in the distributed setting, and recognizing that the familiar mutex idiom does not transfer is the first step to writing safe distributed code.

### 5.2 Step 2 — Adding a lease and renewal (liveness, still unsafe)

To handle crashed holders, we add lease renewal (heartbeating). This improves *liveness* but does *not* add safety.

```go
// Lease renewal keeps the lock while we work; releases it if we crash.
func doWorkWithRenewal(lock *LockClient, resource *Resource) error {
    if err := lock.Acquire("my-lock", 10*time.Second); err != nil {
        return err
    }
    stop := make(chan struct{})
    go func() { // renew every 3s until we stop
        t := time.NewTicker(3 * time.Second)
        defer t.Stop()
        for {
            select {
            case <-t.C:
                lock.Renew("my-lock", 10*time.Second)
            case <-stop:
                return
            }
        }
    }()
    defer func() { close(stop); lock.Release("my-lock") }()

    value := resource.Read()
    resource.Write(value + 1) // <-- STILL unsafe under a long pause
    return nil
}
```

Renewal helps: if this process *crashes*, it stops renewing and the lease expires, releasing the lock (good liveness). But it does *not* help under a *pause*: if the whole process (including the renewal goroutine) GC-pauses for longer than the lease, renewal stops *during the pause*, the lease expires, another process acquires, and on resume this process's `Write` still corrupts. The renewal goroutine cannot run during a stop-the-world GC pause — it is frozen along with everything else. So renewal fixes crashed-holder deadlock but not the stale-holder hazard. Liveness improved; safety unchanged.

A tempting but false fix at this stage is to have the renewal goroutine *also* signal the main goroutine to abort if a renewal fails ("I lost the lease, stop working"). This helps in the *partition* case (renewal fails, main goroutine notices and stops) but *not* in the *pause* case, because during a stop-the-world pause *both* goroutines are frozen — the renewal goroutine cannot detect the failure and the main goroutine cannot receive the abort signal, since neither is running. When the pause ends, both resume simultaneously, and the main goroutine may perform its write before it processes any abort signal. In-process coordination cannot save you from a pause that freezes the whole process, which is the deep reason the safety check must live *outside* the paused process entirely — at the resource.

### 5.3 Step 3 — Obtaining a fencing token

Having seen that renewal (§5.2) improves liveness but not safety, we now begin the *safety* work in earnest, and every remaining step builds toward the resource-side check that actually closes the hazard. The fix begins by having the lock service issue a monotonic fencing token with each grant. A consensus-backed service (etcd, ZooKeeper) provides this naturally via its version/revision.

```go
type Grant struct {
    Held  bool
    Token int64 // monotonically increasing across all grants of this lock
}

// AcquireWithToken returns a strictly-increasing token per successful grant.
func (c *LockClient) AcquireWithToken(name string, ttl time.Duration) (Grant, error) {
    // Backed by consensus: the returned token is the key's revision (etcd)
    // or the znode's version/czxid (ZooKeeper) — guaranteed monotonic.
    rev, err := c.acquireAndGetRevision(name, ttl)
    if err != nil {
        return Grant{}, err
    }
    return Grant{Held: true, Token: rev}, nil
}
```

The token comes from the *consensus layer's* monotonic counter, which is the key to its correctness: because consensus totally orders all mutations (files 02–03), successive grants get strictly increasing revisions, even across the lock service's own leader failovers. This monotonicity is *not* something the client can fake or that clock skew can perturb — it is a property of the replicated log. The token is the same revision/version discussed in file 04, now put to use as a fencing token.

The `AcquireWithToken` return type deliberately bundles the token *with* the grant, so a caller cannot obtain the lock without also obtaining the token to fence with. This is a small API-design choice with outsized safety consequences: if `Acquire` returned only "held: true" and the token had to be fetched separately, callers would forget to fetch it, and the fencing would silently not happen. Bundling forces the token into the caller's hands at the exact moment they acquire the lock, making it natural — almost unavoidable — to pass the token onward to the resource. Good safety APIs make the safe path the *easy* path and the unsafe path *awkward or impossible*, and returning the token inseparably from the grant is an instance of that principle.

Before the resource-side check, pause on *what kind of number* a good token is. The ideal token is (a) strictly increasing across all grants, (b) generated by the same consensus that grants the lock (so its monotonicity survives the lock service's own failovers), and (c) small and cheap to store and compare (an integer). etcd's revision and ZooKeeper's zxid/version satisfy all three. Bad token choices — a wall-clock timestamp (can go backwards on NTP adjustment or clock skew), a random UUID (not orderable), a per-client counter (not global), or a database sequence that a new leader might reset — fail (a) or (b) and silently break fencing. The token's *provenance* matters as much as its presence: a token from outside the consensus that grants the lock cannot be trusted to be monotonic across failures.

### 5.4 Step 4 — The resource checks the token (the crux)

This is the pivotal step of the entire build — everything before it was setup, and everything after it is refinement. Now the essential step: the *resource* records the highest token it has seen and rejects lower ones. This is where safety actually lives.

```go
type FencedResource struct {
    mu         sync.Mutex
    highest    int64 // highest fencing token ever accepted
    value      int
}

// Write applies the op ONLY if token >= highest seen; else rejects (stale).
func (r *FencedResource) Write(token int64, newValue int) error {
    r.mu.Lock()
    defer r.mu.Unlock()
    if token < r.highest {
        return fmt.Errorf("stale token %d < highest %d: rejected", token, r.highest)
    }
    r.highest = token
    r.value = newValue
    return nil
}
```

This is the entire safety mechanism, and its smallness is the point: remember one number, compare, reject if stale. Note the check is `token < r.highest` (reject strictly lower); equal tokens are accepted (the current holder retrying — see §5.6 on idempotency). The check is performed *inside the resource's critical section*, atomically with the write, so there is no race between checking the token and applying the operation. Because the resource is in the path of every operation, and because it enforces the token check atomically, a stale holder's write is refused *at the moment it arrives*, regardless of what the stale holder believes or what the clocks say.

Observe that `r.highest` is *durable-worthy* state: if the resource is a database, `highest` must be persisted alongside the data, so that a resource restart does not lose the high-water mark and accidentally accept a stale token it had previously superseded. If the resource forgot `highest` on restart (reset to 0), a stale holder's low token would suddenly be accepted again, reopening the corruption window. This mirrors the phase's recurring "persist durable state before responding" discipline: just as a consensus node must persist its term before acting, a fenced resource must persist its highest-seen token before acknowledging a write. The high-water mark is not incidental bookkeeping; it is safety-critical durable state on par with the data it protects.

### 5.5 Step 5 — Putting it together: safe fenced work

With the token source (§5.3) and the resource check (§5.4) both in place, we can now assemble them into the client-side flow that ties the pieces together. Combining the token-issuing lock with the token-checking resource gives safe distributed access.

```go
func doWorkFenced(lock *LockClient, resource *FencedResource) error {
    grant, err := lock.AcquireWithToken("my-lock", 10*time.Second)
    if err != nil {
        return err
    }
    defer lock.Release("my-lock")

    value := resource.Read()
    // Pass the fencing token with the operation. If we paused and were
    // superseded, the resource will reject this write as stale.
    if err := resource.Write(grant.Token, value+1); err != nil {
        return err // stale token: another holder superseded us — safe!
    }
    return nil
}
```

Now the GC-pause scenario is safe.

If this process pauses, is superseded by a peer with a higher token, and then resumes, its `resource.Write(grant.Token, ...)` carries a *stale* token, and the resource *rejects* it with an error. The process learns (via the error) that it was superseded and can abort or retry-with-a-new-lock. No corruption occurs. The critical addition over §5.1 is one argument (`grant.Token`) and one resource-side check — that is the whole difference between unsafe and safe.

Contrast this side by side with §5.1's `doWorkNaive`: the two functions are nearly line-for-line identical, differing only in that this one obtains a token with the grant and passes it to `resource.Write`, and that `Write` now takes and checks that token. That is the entire delta. If you were reviewing a pull request that changed §5.1 into this version, the diff would be a handful of characters — yet it is the difference between a function that corrupts data under pauses and one that provably cannot. Internalizing how *small* the safe-versus-unsafe diff is will make you far less willing to skip it.

It is worth pausing on how *small* this diff is relative to how *large* its consequence is. Compared to the unsafe §5.1, we added one parameter to one method call and one comparison inside the resource. No new components, no new protocols, no timing assumptions, no extra round-trips on the happy path. Yet this diff moves the code from "corrupts data under rare pauses" to "provably rejects stale actors." The disproportion between the tiny cost and the complete safety benefit is exactly why fencing is considered one of the highest-leverage patterns in distributed systems, and why forgetting it is such an avoidable tragedy — the fix was never expensive, it was only *unknown* or *forgotten*.

### 5.6 Step 6 — Adding idempotency for retry safety

We now have stale-actor safety (§5.4–§5.5); the remaining hole is retry safety, which is a distinct problem requiring a distinct mechanism. Fencing rejects *stale* tokens (lower), but a legitimate holder retrying after a lost ack sends the *same* token (equal), which fencing accepts — so a non-idempotent op could apply twice. Idempotency closes this.

```go
type IdempotentFencedResource struct {
    mu       sync.Mutex
    highest  int64
    applied  map[string]bool // request IDs already applied
    value    int
}

// Apply is safe against BOTH stale actors (fencing) AND retries (idempotency).
func (r *IdempotentFencedResource) Apply(token int64, reqID string, delta int) error {
    r.mu.Lock()
    defer r.mu.Unlock()
    if token < r.highest {
        return fmt.Errorf("stale token: rejected")
    }
    r.highest = token
    if r.applied[reqID] { // already applied this exact request -> no-op
        return nil
    }
    r.value += delta
    r.applied[reqID] = true
    return nil
}
```

Now both hazards are handled: the `token < highest` check rejects *stale actors*, and the `applied[reqID]` check makes *retries* by the legitimate holder no-ops. A retried request (same token, same reqID) is recognized as already-applied and skipped, so the non-idempotent `delta` is not double-counted. This is the full effectively-once recipe from §4.5 in code: fencing + idempotency. Note both checks live *in the resource*, atomically — the resource is the single point where all safety is enforced.

One production concern this simplified code glosses over is that the `applied` set grows without bound. A real implementation must bound it: expire request IDs after a window during which retries are plausible (say, a few minutes), or scope them so old entries can be pruned (e.g., keyed by a monotonically advancing sequence you can truncate below). Unbounded dedup state is a memory leak and, at scale, an availability risk — an instance of the phase's "never unbounded buffering" guidance. The tradeoff is that expiring a request ID too early reopens the double-apply window for a very late retry, so the expiry window should exceed your maximum retry horizon. This is a real design parameter, not an afterthought, and it is why dedup-based idempotency carries operational cost that naturally-idempotent operations avoid.

A design note on the equal-token case, because it trips people up. The check is deliberately `token < highest` (reject strictly lower), not `token <= highest` (reject lower-or-equal). Rejecting equal tokens would be wrong: the *current, legitimate* holder retries with its *own* token after a lost ack, and that retry carries a token *equal* to `highest`; rejecting it would break the legitimate holder's normal retry path. So equal tokens must be *accepted* by the fence — and then handled by idempotency (step 6) so the retry doesn't double-apply. This is the precise seam between the two safety layers: the fence draws the line at "strictly older = reject," and idempotency handles "same grant, seen before = no-op." Getting the `<` versus `<=` right is a small but essential detail.

### 5.7 Step 7 — Fencing an external resource via a gateway

The preceding steps assumed you can modify the resource to check tokens. This step handles the common real-world case where you cannot. If the resource is an external system that can't be modified to check tokens (a third-party API), put the check in a *gateway* you control that sits in front of it.

```python
class FencingGateway:
    """Enforces fencing for a resource that can't check tokens itself."""
    def __init__(self):
        self._highest = 0
        self._lock = threading.Lock()

    def call(self, token: int, request):
        with self._lock:
            if token < self._highest:
                raise StaleTokenError(f"token {token} < {self._highest}")
            self._highest = token
        # Only now forward to the external resource.
        return external_api.call(request)
```

The gateway is a stand-in for the resource's fencing check when the resource itself can't perform it. It records the highest token, rejects stale calls, and only forwards fresh ones to the external API. This pattern extends fencing to resources you don't control — *provided* all access goes through the gateway (if a stale holder can bypass the gateway and hit the API directly, safety is lost). The gateway must therefore be the *sole* path to the resource, which is a real deployment constraint but often achievable (network policy, credentials only the gateway holds).

A caveat about the gateway pattern's own availability: the gateway now sits in the critical path of every operation, so it must itself be highly available, or it becomes a new single point of failure and a new bottleneck. In practice, gateways are often replicated — but then the *highest-token* state must be shared consistently across gateway replicas (otherwise one replica might accept a token that another has already superseded), which usually means backing the gateway's high-water-mark with the same consensus store that issues the tokens. At that point the gateway is essentially a thin, consistent proxy in front of an un-fenceable resource. This is more moving parts than an in-resource check, which is why modifying the resource directly is preferable when possible; the gateway is the fallback for when it is not.

### 5.8 Step 8 — Detecting supersession and reacting

Safety is now complete; this step is about *good citizenship* — how a holder should behave when the resource tells it that it has been superseded. A well-behaved holder should notice when it has been superseded (its token rejected) and stop trying to act, rather than looping on stale writes.

```go
func workLoop(lock *LockClient, resource *FencedResource) {
    grant, err := lock.AcquireWithToken("my-lock", 10*time.Second)
    if err != nil {
        return
    }
    for _, item := range workItems() {
        if err := resource.Write(grant.Token, process(item)); err != nil {
            // Our token was rejected -> we were superseded. Stop immediately.
            log.Warn("superseded; abandoning work", "token", grant.Token)
            return // do NOT keep trying with a stale token
        }
    }
    lock.Release("my-lock")
}
```

This step adds no safety — the resource already guarantees that — but it makes the holder a good citizen that stops promptly instead of thrashing.

Reacting to supersession is about *graceful behavior*, not safety (the resource already guarantees safety by rejecting stale writes). A holder that keeps retrying with a stale token wastes effort and log noise; a holder that stops on the first rejection behaves cleanly. The key discipline: *treat a token rejection as authoritative* — it means "you are no longer the holder," and the correct response is to stop, not to reacquire-and-continue mid-operation (which could double-apply). If the holder wants to continue, it must reacquire the lock (getting a fresh, higher token) and *restart* the operation from a consistent read.

The subtle danger in "reacquire and continue" deserves spelling out, because it is a tempting mistake. Suppose the superseded holder, on rejection, simply reacquires the lock (getting a new higher token) and then re-issues *the operation it was midway through* — but using state it read *before* the supersession. It now holds a valid token, so the resource accepts the write, but the write is based on stale state (it doesn't reflect what the intervening holder did). This reintroduces corruption *through a valid token*, defeating fencing. The rule is therefore not just "reacquire" but "reacquire *and re-read* and *restart* from the fresh state." Fencing protects against stale *tokens*, not stale *reads*; recovering correctly requires discarding the stale read, which is why supersession must trigger a full restart of the read-modify-write, not a resume.

### 5.9 Step 9 — The end-to-end sequence

Putting all the pieces in order, the full lifecycle of a safe fenced operation is:

```
1. Client calls lock.AcquireWithToken(name, ttl)
2. Lock service (consensus-backed) grants lock, returns token = revision
3. Client starts lease renewal (heartbeat) in background
4. Client reads resource state
5. Client performs operation, PASSING the fencing token
6. Resource checks: token >= highest?  -> apply and record; else reject
7. On reject: client knows it was superseded -> abort/reacquire
8. On success + idempotency: resource dedups retries by request ID
9. Client releases lock (or lease expires if client crashes/pauses)
```

Reading the sequence top to bottom, notice how responsibility is *divided*: the lock service handles steps 1–3 and 9 (coordination and liveness), while the *resource* handles steps 6 and 8 (safety — stale-actor rejection and retry dedup). This division is the architectural expression of the file's thesis: coordination lives at the lock service, safety lives at the resource. A design that puts *all* trust in steps 1–3 (the lock) and skips step 6 (the resource check) is the unsafe naive lock of §5.1; adding step 6 is what makes it safe. Every safe distributed-lock design has this shape.

Notice also what is *absent* from this sequence on the happy path: no extra network round-trips, no waiting, no timing checks. The token rides along with operations that were going to happen anyway (step 5), and the resource's check (step 6) is a local comparison. Fencing adds essentially zero latency to the common case — the cost is paid only in the *rare* case, where a stale operation is rejected (which is desirable, since that rejection is exactly the safety you wanted). This near-zero happy-path overhead is another reason fencing is such a favorable trade: unlike, say, acquiring the lock on a majority of five Redis instances (which adds latency to *every* acquisition), fencing's cost is invisible until it saves you, at which point it saves you completely.

---

## 6. Mental models and diagrams

Diagrams carry this file's argument more efficiently than prose in several places, because the failure and its fix are fundamentally *temporal* and *spatial* — a timeline of events across actors, and a topology of where checks can live. The five diagrams below are chosen so that, together, they let you *see* rather than merely read the central claims.

The diagrams in this section are meant to be *read in pairs and sequences*, not glanced at individually. The first two (§6.1 and §6.2) are the same scenario with and without fencing, and their power comes from comparing them line by line — the identical events, the one added mechanism, the flipped outcome. The third (§6.3) explains geometrically *why* the fix must live at the resource. The fourth (§6.4) organizes all the mechanisms into layers. The fifth (§6.5) delivers the deepest reframe: the problem is a gap between belief and reality, and fencing makes stale beliefs harmless rather than trying to prevent them. Together they form a visual argument that, once absorbed, makes the whole topic feel obvious in retrospect.

A note on how to *use* these diagrams when you are actually debugging or designing. When you suspect a distributed-lock bug, mentally overlay §6.1 on your system: is there a step where a holder could pause, its lease expire, and a second holder act? If yes, and there is no resource-side token check, you have the bug. When you are designing, overlay §6.3: draw your components, find the resource (the chokepoint every operation passes through), and make sure the token check lives *there* and not at the client or the lock service. These diagrams are not just for learning; they are working tools for reasoning about real systems, and experienced engineers sketch versions of them on whiteboards constantly.

### 6.1 The GC-pause failure timeline (without fencing)

This diagram is the canonical picture of *why locks alone are unsafe*. Follow the two clients and the resource across time.

```
Time ─────────────────────────────────────────────────────────────►
      0s        5s        10s       15s       20s
      │         │         │         │         │
A:   ACQUIRE────work──[■■■■ GC PAUSE ■■■■]──RESUME:WRITE(x)  ← STALE!
      lease=10s          (frozen, no renew)      │
                          │                       ▼
                          │                   CORRUPTS x
Lock: grant to A ─────── A's lease EXPIRES (10s, no renew)
                                    │
                                    ▼  grant to B
B:                              ACQUIRE──work──WRITE(x)──release
                                                  │
                                                  ▼
                                              (B thinks it's alone)

   Window 10s–15s: BOTH A and B believe they hold the lock.
   A's WRITE at 15s is STALE but the resource has no way to know.
   RESULT: data corruption. Mutual exclusion VIOLATED.
```

Study the "window 10s–15s": this is the two-holders window, and it exists because A's pause (0–15s of frozen time starting mid-work) outlasted its 10s lease, so the lock service reasonably reassigned to B while A was oblivious. The corruption at 15s is A's stale write landing after B has already acted. Nothing in this picture is a bug — the lock service, A, and B all behaved correctly — yet the resource is corrupted. This is the fundamental problem in one diagram, and it is why the *next* diagram (fencing) is necessary.

Trace your finger along A's row and note the exact instant the design fails: it is *not* when A pauses (pausing is fine), *not* when the lease expires (expiring is correct), and *not* when B acquires (B is entitled to). It is the very last event — A's `WRITE(x)` on resume — that does the damage, and *only because nothing checks that A is stale at that moment*. Everything up to that final write is legitimate; the single missing safeguard is a check *at the write*. This is why the fix in §6.2 changes nothing about the pause, the expiry, or B's acquisition, and adds only one thing: a check at A's final write. Locating the precise failure instant in this diagram is the fastest way to understand why the fix is so small and where exactly it must go.

### 6.2 The same timeline WITH fencing (safe)

Now add fencing tokens and watch the corruption become a clean rejection.

```
Time ─────────────────────────────────────────────────────────────►
      0s        5s        10s       15s
      │         │         │         │
A:   ACQUIRE(tok=33)─work─[■■ GC PAUSE ■■]─RESUME:WRITE(tok=33,x)
                                              │
Lock: A's lease EXPIRES ── grant to B(tok=34) │
                                    │          │
B:                          ACQUIRE(tok=34)──WRITE(tok=34,x)
                                                 │
Resource:  highest=0 ──► highest=34 (B's write accepted) ──► ...
                                                 │
                          A's WRITE(tok=33): 33 < 34 → ★ REJECTED ★
                                                 │
                                                 ▼
                              A learns it was superseded. NO corruption.
```

Compare pixel-for-pixel with §6.1: the *only* change is that grants carry tokens (33, 34) and the resource tracks `highest` and rejects lower. B's write (token 34) sets `highest=34`; A's resumed write (token 33) is rejected because 33 < 34. A's staleness — invisible and lethal in §6.1 — is now *detected and refused* by the resource. The corruption is gone. This side-by-side of §6.1 and §6.2 is the single most important pair of pictures in the file: same failure, one comparison of two numbers separating disaster from safety.

Note the specific tokens 33 and 34 are illustrative — in practice they might be 33 and 41, or 33 and 33000, because the token source (a consensus revision) advances for all sorts of reasons between your two acquisitions. What matters is *strictly greater*, not *consecutive*. The resource does not care about the gap between tokens; it cares only that B's token exceeds every token it has previously accepted and that A's does not. This is why any strictly-monotonic source works, even a sparse one, and why you should never write resource logic that assumes tokens are consecutive (e.g., "reject unless token == highest + 1") — that would break the moment the source skips values, which it will.

### 6.3 Where the safety check lives (architecture)

This diagram shows *why* the check must be at the resource, not the lock service.

```
        ┌──────────────┐         grant(token)      ┌──────────┐
        │ Lock Service │ ───────────────────────►  │ Client A │
        │ (consensus)  │ ◄─── renew / release ───  │ (paused!)│
        └──────────────┘                           └────┬─────┘
              │  the lock service is NOT in              │ operation
              │  the operation path ↓↓↓                  │ (token=33)
              │                                          ▼
              │                                   ┌─────────────┐
        grant(token=34)                           │  RESOURCE   │
              │                                   │ highest=34  │◄── B (token=34)
              ▼                                   │  ★ CHECK ★  │
        ┌──────────┐  operation (token=34)        │ reject <34  │
        │ Client B │ ───────────────────────────► └─────────────┘
        └──────────┘

   Only the RESOURCE sees every operation. So only the RESOURCE
   can reject stale ones. The lock service can't — it's off the path.
```

The picture makes the "why resource-side" argument visual: the lock service sits *off to the side*, issuing grants and taking renewals, but it is *not* in the arrow-path between clients and the resource. Clients talk to the resource *directly*. So the lock service *cannot* intercept and reject a stale operation — it never sees the operation. Only the resource, through which every operation flows, is positioned to reject stale ones. This is the geometric reason fencing must be resource-side: the resource is the *chokepoint*, the one component all operations pass through, and safety checks must live at the chokepoint.

This "safety checks live at the chokepoint" principle generalizes well beyond locks and is worth carrying as a design heuristic. Any time you want to enforce an invariant on a resource, ask "what is the narrowest chokepoint every state-changing operation must pass through?" and put the check there. For a database, it is the write path (hence fencing via a column check or an `UPDATE ... WHERE`). For an external API, it is the gateway you interpose (hence §5.7). For a filesystem, it is the write call. Checks placed *before* the chokepoint (at clients) can be bypassed or raced; checks placed *at* the chokepoint cannot, because the chokepoint is by definition unavoidable. Fencing is one instance of this broader principle; recognizing the principle lets you apply the same reasoning to authorization, quota enforcement, schema validation, and any other invariant a resource must uphold.

### 6.4 The three-layer safety model

This diagram organizes the mechanisms into the three-layer model from §4.5.

```
   ┌─────────────────────────────────────────────────────┐
   │ LAYER 1: COORDINATION  (who should act?)             │
   │   Distributed lock + lease + renewal                 │
   │   Provides: common-case exclusion, liveness          │
   │   Does NOT provide: safety under pause/partition      │
   └─────────────────────────────────────────────────────┘
                          │ token
                          ▼
   ┌─────────────────────────────────────────────────────┐
   │ LAYER 2: STALE-ACTOR SAFETY  (is this actor current?)│
   │   Fencing token, checked BY THE RESOURCE             │
   │   Provides: rejection of superseded holders          │
   │   Does NOT provide: retry/duplicate safety            │
   └─────────────────────────────────────────────────────┘
                          │ + request ID
                          ▼
   ┌─────────────────────────────────────────────────────┐
   │ LAYER 3: RETRY SAFETY  (did we already do this?)     │
   │   Idempotency / request dedup, at the resource       │
   │   Provides: at-most-once effect despite retries      │
   └─────────────────────────────────────────────────────┘

   All three together = EFFECTIVELY-ONCE. None alone suffices.
```

The three-layer model is the design template to internalize. Each layer addresses a distinct question — *who should act* (coordination), *is this actor current* (stale-actor safety), *did we already do this* (retry safety) — and each is handled by a distinct mechanism — *lock*, *fencing*, *idempotency*. Layer 1 alone is the unsafe naive lock; layers 1+2 handle stale actors; layers 1+2+3 give full effectively-once safety. When designing any safe distributed access, walk down these three layers and ensure each is addressed; a gap at any layer is a class of bug left open.

A quick way to use this model as a checklist during design review: for the resource in question, name the mechanism at each layer. "Layer 1: etcd lease. Layer 2: mod-revision checked by an `UPDATE ... WHERE` clause. Layer 3: request-ID dedup table with a five-minute TTL." If you can name all three concretely, the design is likely safe; if any layer's answer is "um, nothing" or "the lock handles that" (which it doesn't for layers 2 and 3), you have found the gap. This naming exercise takes thirty seconds and catches the vast majority of distributed-locking mistakes, because those mistakes almost always take the form of an unnamed — and therefore absent — layer.

It is worth dwelling on *why* the three-layer model is drawn as a vertical stack with tokens and request IDs flowing downward. The layering encodes a dependency: each lower layer assumes the one above has run, and each lower layer catches what the one above cannot. Layer 1 (the lock) narrows the field to *usually one* actor, but cannot guarantee it. Layer 2 (fencing) accepts that layer 1 sometimes lets two actors through, and guarantees only the *newest* one's operations take effect. Layer 3 (idempotency) accepts that layer 2 lets the newest actor's *duplicate retries* through, and guarantees each distinct operation applies once. Read downward, each layer is a safety net for the imperfections of the one above — which is exactly why you need all three, and why removing any middle layer leaves the one below it catching the wrong thing.

A subtle but important property of the stack is that the *lower* the layer, the *closer* to the resource it must be enforced, and the *less* it can be faked or bypassed. Layer 1 lives at the lock service, which is off the operation path and thus advisory. Layers 2 and 3 both live *at the resource*, in the operation path, and are therefore *enforced* rather than advisory. This is not an accident of drawing; it reflects the deep truth that enforcement is only possible at the chokepoint, so the two layers that actually *guarantee* safety (fencing and idempotency) are precisely the two that live at the resource. If you ever find a design claiming safety from a mechanism that is *not* at the resource, the layering model tells you to be suspicious.

### 6.5 The "belief vs. reality" mental model

The deepest mental model for this whole file is the gap between *belief* and *reality*.

```
   What each party BELIEVES         What is actually TRUE
   ─────────────────────────       ──────────────────────
   A: "I hold the lock"       ✗     A's lease expired at 10s
   B: "I hold the lock"       ✓     B holds the current lease
   Lock service: "B holds it" ✓     (its view is consistent)

   The BUG is not disagreement about REALITY —
   it's that A's BELIEF lags reality (A was paused).

   Fencing doesn't fix A's belief (impossible — A can't know
   during a pause). It makes A's belief HARMLESS: the resource
   rejects A's action regardless of what A believes.
```

This model reframes the entire problem: the issue is never that the system's *reality* is inconsistent (the consensus-backed lock service has a perfectly consistent view — exactly one holder). The issue is that a *client's belief* can *lag* reality, because a paused or partitioned client cannot learn that its lease expired. You *cannot* fix the lagging belief (a paused process can't be told anything — it's frozen), so the only recourse is to make the stale belief *harmless*. Fencing does exactly that: it doesn't correct A's belief, it ensures that A *acting on* the stale belief has no effect. "Make stale beliefs harmless rather than trying to prevent them" is the profound and general lesson — it applies far beyond locks, to any system where actors can hold stale views.

This reframe also dissolves a lot of fruitless design effort. Engineers new to the problem often try to *shrink the belief-reality gap* — faster failure detection, tighter timeouts, more frequent heartbeats — hoping to make the window so small it never matters. But shrinking the window is a losing game: it can never reach zero (a pause can always outlast any timeout), and tightening timeouts trades the stale-actor risk for a false-positive risk (healthy holders wrongly declared dead). The belief-vs-reality model tells you to stop optimizing the gap and instead *tolerate* it — accept that beliefs will sometimes be stale, and make that staleness inconsequential at the resource. Designs built on "tolerate the gap, make it harmless" are stable and simple; designs built on "shrink the gap to nothing" are fragile and forever chasing an unreachable target. Choosing tolerance over prevention is the mature stance, and fencing is its concrete embodiment.

---

## 7. Code snippet — a complete fenced lock client and resource

The example below is intended as a *reference implementation* of the pattern — something you can read top to bottom and see every piece in relation to the others, rather than the piecemeal snippets of §5. It is deliberately minimal (in-memory, single-process) so the *logic* is unobscured; §7's closing note explains exactly what a production version adds (durability and fault-tolerance of the same state). Study it as the canonical shape, then map that shape onto your real backend and resource.

The following consolidates §5 into a single, coherent, race-free example: a lock client that issues fencing tokens and a resource that enforces them, with idempotency, in Go.

```go
package fencing

import (
    "errors"
    "fmt"
    "sync"
    "time"
)

var ErrStaleToken = errors.New("stale fencing token: superseded")

// --- Lock client (backed by a consensus service in production) ---

type Lock struct {
    mu      sync.Mutex
    holder  string
    token   int64     // monotonic: increments on every successful acquire
    expires time.Time
}

// Acquire grants the lock if free/expired, returning a strictly higher token.
func (l *Lock) Acquire(who string, ttl time.Duration, now time.Time) (int64, bool) {
    l.mu.Lock()
    defer l.mu.Unlock()
    if l.holder != "" && now.Before(l.expires) {
        return 0, false // still held by someone with a live lease
    }
    l.token++ // strictly increasing across all grants — the fencing token
    l.holder = who
    l.expires = now.Add(ttl)
    return l.token, true
}

// Renew extends the lease iff the caller still holds it.
func (l *Lock) Renew(token int64, ttl time.Duration, now time.Time) bool {
    l.mu.Lock()
    defer l.mu.Unlock()
    if l.token != token || now.After(l.expires) {
        return false // superseded or already expired
    }
    l.expires = now.Add(ttl)
    return true
}

// --- Fenced, idempotent resource ---

type Resource struct {
    mu      sync.Mutex
    highest int64           // highest token ever accepted
    seen    map[string]bool // request IDs already applied (idempotency)
    state   int
}

func NewResource() *Resource {
    return &Resource{seen: make(map[string]bool)}
}

// Apply is safe against BOTH stale actors and duplicate delivery.
func (r *Resource) Apply(token int64, reqID string, delta int) error {
    r.mu.Lock()
    defer r.mu.Unlock()
    if token < r.highest {
        return fmt.Errorf("%w: %d < %d", ErrStaleToken, token, r.highest)
    }
    r.highest = token         // advance the fence
    if r.seen[reqID] {        // idempotency: already applied
        return nil
    }
    r.state += delta
    r.seen[reqID] = true
    return nil
}

func (r *Resource) State() int {
    r.mu.Lock()
    defer r.mu.Unlock()
    return r.state
}
```

Notice the discipline in this code. The `Lock.token++` guarantees strict monotonicity — every grant gets a higher token, which is what the resource's `token < r.highest` check relies on. The resource enforces *both* safety layers atomically under one mutex: the fencing check (`token < r.highest`) rejects stale actors, and the idempotency check (`r.seen[reqID]`) makes retries no-ops. Because both checks and the state mutation happen under the same lock, there is no race between checking and applying. This ~60-line example is a complete, race-free illustration of the effectively-once recipe — though, again, production systems should back the lock with a real consensus service rather than the in-memory `Lock` shown here.

Two things this illustrative code deliberately simplifies, so you know what a production version adds. First, the in-memory `Lock` is not fault-tolerant or persistent — a real lock service replicates its state via consensus so a crash does not lose the current holder or reset the token counter; the `token++` here would reset to zero on restart, which would be catastrophic for fencing, whereas a consensus revision never resets. Second, the resource keeps `highest` and `seen` in memory, but a real resource must persist both durably (per §5.4's note) so a restart cannot forget the high-water mark or the dedup set. The *logic* shown is exactly right and complete; what production adds is *durability and fault-tolerance* of the two pieces of state the logic depends on. Keeping the logic and the durability concerns separate in your mind helps you port this pattern onto whatever real backend and resource you have.

The equivalent Python resource, for readers who prefer it:

```python
import threading

class FencedResource:
    def __init__(self):
        self._lock = threading.Lock()
        self._highest = 0
        self._seen = set()
        self._state = 0

    def apply(self, token: int, req_id: str, delta: int) -> None:
        with self._lock:
            if token < self._highest:
                raise RuntimeError(f"stale token {token} < {self._highest}")
            self._highest = token
            if req_id in self._seen:
                return              # idempotent: already applied
            self._state += delta
            self._seen.add(req_id)
```

The Python version mirrors the Go one exactly: one lock guarding the fence check, the idempotency check, and the state mutation together. The structural identity across languages underscores that fencing is a *pattern*, not a language feature — remember the highest token, reject lower, dedup by request ID, all atomically at the resource.

The `threading.Lock` in the Python version (and the `sync.Mutex` in Go) is worth a clarifying word, because it can confuse newcomers: this local lock protects the resource's *own in-process state* (`_highest`, `_seen`, `_state`) from concurrent requests hitting *this resource instance*, and it is a completely different thing from the *distributed* lock the clients acquired. The distributed lock coordinates *which client* may act; this local lock merely makes the resource's own check-and-mutate atomic within its process. If the resource is itself distributed (multiple instances), this in-process lock is insufficient and the atomicity must come from the resource's own consistency mechanism (e.g., a single-row database transaction, or a `compare-and-swap`). Do not mistake the resource's internal mutex for the fencing mechanism; the fencing mechanism is the *token comparison*, and the mutex is just the mundane concurrency control that makes that comparison atomic locally.

---

## 7b. Worked example — tracing the GC-pause scenario with fencing

The purpose of this trace is to make the mechanism *concrete and mechanical*, so that "the resource rejects lower tokens" stops being an abstract slogan and becomes something you can compute step by step. Reading the code (§7) tells you *what* the mechanism is; tracing it through a real timeline tells you *that it works*, by letting you watch the exact moment the stale operation is refused. If any part of the earlier explanation still feels hand-wavy, this trace is where it should become airtight — follow every state-variable update yourself and confirm each transition before moving on.

Let us trace the code of §7 through the exact GC-pause scenario, step by step, watching the state variables. Two clients, A and B, contend for a lock protecting a resource whose `state` starts at 100. TTL is 10 seconds.

**t=0s.** A calls `Acquire("A", 10s, t=0)`. The lock is free, so `token` increments from 0 to 1, `holder="A"`, `expires=10s`. A receives token **1**. Resource: `highest=0, state=100`.

**t=1s.** A reads the resource: `state=100`. A intends to apply `delta=+5` with `reqID="op-A"`. A is about to call `Apply(1, "op-A", 5)` — but then A GC-pauses.

**t=1s–16s.** A is frozen. It executes no code: no `Apply`, no `Renew`. A's lease, set to expire at t=10s, will lapse while A is frozen.

**t=10s.** A's lease expires (no renewal arrived). The lock is now reclaimable, though A does not know this — A is still frozen mid-`Apply`-call.

**t=11s.** B calls `Acquire("B", 10s, t=11)`. Since `now(11s)` is after A's `expires(10s)`, the lock is free. `token` increments from 1 to 2, `holder="B"`, `expires=21s`. B receives token **2**.

**t=12s.** B reads the resource: `state=100`. B calls `Apply(2, "op-B", 5)`. Check: `token(2) < highest(0)`? No. So `highest` advances to **2**, `"op-B"` not seen, `state` becomes **105**, `"op-B"` recorded. B's operation succeeds.

**t=16s.** A's GC pause ends. A resumes *exactly where it left off* — about to call `Apply(1, "op-A", 5)` with its *stale* token 1, still believing it holds the lock and that `state` is 100. A calls `Apply(1, "op-A", 5)`.

**t=16s (the critical moment).** The resource checks: `token(1) < highest(2)`? **Yes** — 1 < 2. So the resource returns `ErrStaleToken` and applies *nothing*. `state` remains **105**. A's stale operation is *rejected*.

**t=16s (aftermath).** A receives `ErrStaleToken` from `Apply`. Per §5.8, A treats this as authoritative: it was superseded. A stops, logs the supersession, and does *not* retry with its stale token. If A wants to continue, it must `Acquire` afresh (getting token 3) and *re-read* the resource (seeing `state=105`, not its stale 100) before acting.

Pause here and confirm the result matches your intuition: exactly one operation (B's) took effect, exactly one (A's) was rejected, and the final state is consistent with a world in which A's frozen attempt simply never happened. That is precisely the "at-most-one-effective-actor" property from §1.2, demonstrated arithmetically.

The final `state` is **105** — exactly the result of B's single operation, with A's stale operation correctly discarded. Contrast the *no-fencing* trace: at t=16s, A would apply `+5` to the `state` it believes is 100, writing 105 based on stale data, or `state += 5` making it 110 — either way corrupting the value that should reflect only B's action. The fencing check `1 < 2 → reject` is the single comparison that turns 110-or-corrupted into a correct 105. Trace it again if the mechanism isn't yet automatic: *token increments per grant → resource tracks highest → stale (lower) token rejected → no corruption.* That loop is the entire safety argument.

One more subtlety worth tracing: what if A's operation had reached the resource *before* B's (network reordering), i.e., A's `Apply(1,...)` at t=16s arrives at the resource *before* B's `Apply(2,...)`? Then A's op is applied (`highest` becomes 1, `state` becomes 105), and B's op arrives with token 2 ≥ 1, also applied (`highest` becomes 2, `state` becomes 110). This would be *wrong* — but it *cannot happen* in our scenario because B already acted at t=12s (setting `highest=2`) *before* A resumed at t=16s. The fencing guarantee holds *as long as the superseding holder's operation reaches the resource before the stale holder's* — which is normally the case because the new holder is active while the old one is paused. If you need protection even against extreme reordering, the fence still helps: once *any* token-2 operation lands, *all* token-1 operations are permanently rejected. The monotonic `highest` is a ratchet — it only goes up, permanently locking out lower tokens.

The reordering subtlety points at a precise statement of what fencing does and does not guarantee, which is worth committing to memory. Fencing guarantees: *once the resource has accepted an operation from token N, it will forever reject all operations from tokens below N.* It does *not* guarantee that the *first* operation to arrive is the newest — arrival order is set by the network. So the safety property fencing provides is "no operation older than the newest-accepted can ever take effect," which is exactly the property needed to prevent a stale holder from clobbering a fresh holder's work, *provided the fresh holder's work reaches the resource first* — which holds naturally when the fresh holder is active and the stale one is paused. In pathological reordering where a stale op could arrive first, fencing still prevents the stale op from overwriting a *later* fresh op, because the fresh op's higher token is accepted and the stale op, if it arrives after, is rejected.

This is why the ratchet framing is the most durable mental image for the mechanism. A ratchet permits motion in one direction and locks against the other; `highest` permits acceptance of ever-newer grants and permanently locks out ever-older ones. There is no operation, no clock event, and no failure that can lower `highest` — which is precisely why the guarantee is robust. Every other safety mechanism in this file (leases, renewal, session detection) can be defeated by a sufficiently long pause or a sufficiently bad clock; the ratchet cannot, because it depends on nothing but the arithmetic comparison of two integers and the durability of a single stored number. That irreducibility is what makes fencing the *complete* answer to the stale-actor problem rather than a partial mitigation.

---

## 7c. Real-world case studies

Case studies ground the abstract argument in real systems and real history, which is especially valuable for a lesson as counterintuitive as "your lock is unsafe." It is one thing to be told the principle; it is another to see a famous debate turn on it, a Google system solve it in 2006, and the two most popular coordination services provide exactly the mechanism it prescribes.

The three case studies below were chosen to cover the full spectrum of how the industry has grappled with distributed-lock safety: a *public debate* that crystallized the lesson (Redlock), a *production system that solved it early and quietly* (Chubby), and the *mainstream backends most engineers actually use today* (etcd and ZooKeeper). Reading them together shows that the fencing lesson is neither new nor controversial at its core — Google shipped sequencers in 2006 — even though it periodically gets rediscovered the hard way. The debate is famous precisely because it dragged a lesson that experts already knew into the open where practitioners could learn it, which is why it remains the single most-cited reference on distributed locking.

As you read, notice a common thread: in every case, the *fix* is the same monotonic-token-checked-by-the-resource pattern, and the *variation* is only in whether and how well each system supplies that pattern. Chubby names it a "sequencer"; etcd calls the token a "revision"; ZooKeeper exposes a "version" and "zxid"; Redlock, tellingly, offers no built-in token at all, which is the heart of Kleppmann's critique. The pattern is invariant; the branding and the quality of support vary. Training yourself to see past the branding to the invariant pattern is what lets you evaluate *any* lock backend quickly: just ask "what is its monotonic token, and can my resource check it?"

### 7c.1 The Redlock debate (Kleppmann vs. antirez) — the canonical case study

The Redlock debate is the field's defining case study in distributed-lock safety, and it is worth studying in depth because it crystallizes every lesson in this file. In 2016, Martin Kleppmann published "How to do distributed locking," a critique of the Redlock algorithm that Salvatore Sanfilippo (antirez), Redis's creator, had proposed for distributed mutual exclusion across multiple Redis instances. antirez responded, and the exchange became required reading for distributed-systems engineers.

**What Redlock is.** Redlock tries to make Redis-based locking fault-tolerant by using *N* independent Redis instances (typically 5). To acquire the lock, a client sets a key (with `SET NX PX`, i.e., set-if-not-exists with an expiry) on a *majority* of the instances within a bounded time; it holds the lock only if it succeeded on a majority quickly enough. The intent is that no single Redis failure loses the lock (unlike a single-Redis lock, which is a SPOF and can lose the lock on failover because Redis replication is asynchronous).

It is worth appreciating what Redlock *does* get right, so the critique is fair. Using a majority of independent instances genuinely eliminates the single-point-of-failure of a lone Redis, and the majority-acquisition idea echoes the quorum intuition from file 01 — you need agreement from more than half, so two clients cannot both win a majority simultaneously (in the absence of timing pathologies). For *availability* and for *best-effort* locking (reducing duplicate work), Redlock is a reasonable design. The critique is not that Redlock is worthless; it is that Redlock is marketed and often used for *correctness*, and for correctness the majority-of-Redis machinery addresses the wrong problem (availability) while leaving the fundamental stale-holder problem unsolved and adding timing assumptions on top.

**Kleppmann's critique — the core argument.** Kleppmann's central point is *exactly this file's thesis*: a distributed lock, by itself, cannot guarantee safety for a correctness-critical resource, because of the GC-pause/partition problem — a holder can be superseded without knowing. Therefore, *any* lock used for correctness (Redlock or otherwise) *must* be paired with a fencing token that the resource checks. Kleppmann's famous fencing-token diagram (a client GC-pausing, its lease expiring, another client acquiring, and the first's stale write being rejected by the storage because it carries a lower token) is the picture reproduced in §6.1–§6.2 of this file. This argument applies to *all* locks, not just Redlock, and it is the durable, universally-accepted lesson of the debate.

**Kleppmann's critique — the Redlock-specific part.** Beyond the universal fencing point, Kleppmann argued Redlock is *additionally* unsafe because its correctness relies on *timing assumptions*: bounded clock drift across the Redis instances and bounded process pauses. In an asynchronous system, clocks can jump (NTP steps, VM migration) and processes can pause arbitrarily, so these assumptions can be violated, breaking Redlock's majority-timing argument and allowing two clients to hold the lock even *without* the GC-pause scenario. He argued that Redlock is thus *neither* a good efficiency lock (a single Redis is simpler) *nor* a good correctness lock (it lacks fencing and relies on timing), occupying an awkward middle ground.

**antirez's response.** antirez pushed back on several points, arguing that Redlock's timing assumptions are reasonable in practice, that the fencing-token argument applies to *all* locks (so it isn't a unique Redlock flaw), and that for many use cases Redlock's guarantees are adequate. He also noted that fencing tokens require the resource to support them, which isn't always possible. The debate did not end in consensus, but the *practical takeaways* are widely agreed.

antirez's point that "fencing applies to all locks, so it isn't a unique Redlock flaw" is actually *correct and important* — and it strengthens rather than weakens this file's thesis. He is right that the fencing requirement is universal; where the disagreement remains is on Redlock's *additional* timing weaknesses and on whether Redlock's positioning encourages unsafe use. His observation that some resources can't support fencing is also fair, and it is exactly why §5.7 (gateways) and Chubby's lock-delay fallback exist. A charitable and accurate reading of the whole exchange is: both agree fencing is needed universally; they disagree on Redlock's specific safety margins and on how it should be marketed and used. That nuanced conclusion is more useful than treating the debate as a winner-take-all fight.

**The takeaways — what to actually do.** First, and universally: for correctness-critical locking, use a fencing token that the resource checks — this is non-negotiable and applies regardless of lock backend. Second, prefer a *consensus-backed* lock service (etcd, ZooKeeper) over Redis-based locks for correctness, because consensus-backed services provide a natural monotonic fencing token (revision/version) and don't lose locks on failover. Third, Redis-based locks (single or Redlock) are acceptable for *best-effort/advisory* use (efficiency — avoiding redundant work) where occasional double-holding is tolerable, but *not* for correctness where double-holding corrupts data. The Redlock debate, more than any other single episode, taught the industry that *locks need fencing* — which is why it is this file's marquee case study.

There is a useful decision framing hidden in these takeaways: first classify your use case as *efficiency* (a lock that, if it occasionally double-grants, merely causes duplicate work — wasteful but not incorrect) or *correctness* (a lock that, if it double-grants, corrupts data or duplicates irreversible effects). For *efficiency* locks, almost any lock will do, including single Redis, because the worst case is wasted CPU. For *correctness* locks, you must use fencing, full stop, and you should use a consensus-backed backend to get the token cleanly. Kleppmann frames the whole debate around this efficiency-versus-correctness distinction, and it is the single most useful question to ask at the *start* of any distributed-locking design, because it tells you immediately how much machinery you need. Misclassifying a correctness lock as an efficiency lock is exactly how the dangerous middle ground of §3.2 is entered.

One more reflection on the debate before moving on, because it models good engineering discourse. Both participants were *right about different things*, and the durable value came from separating the universal claim from the Redlock-specific claim. The universal claim — locks need fencing — is uncontested and is what every practitioner should take away. The Redlock-specific claim — that its timing assumptions are unsafe — is a narrower, more contestable point about one algorithm. A common mistake in reading the debate is to collapse the two, either dismissing the whole thing as "Redis drama" or over-generalizing "Redlock is bad" into "Redis is always bad." The disciplined reading keeps them separate: fencing is mandatory everywhere (universal), and Redlock additionally has timing weaknesses (specific). Holding both without conflating them is the mark of having actually understood the exchange rather than merely picked a side.

### 7c.2 Google Chubby — locks with sequencers (fencing in production)

Where the Redlock debate is a case study in getting distributed locking *wrong* (and learning from it), Chubby is a case study in getting it *right* from the outset — a valuable contrast, because seeing the correct design in a real, large-scale system builds confidence that the fencing prescription is practical, not merely theoretical.

Google's Chubby lock service (Burrows, OSDI 2006) is a production system that *anticipated and solved* the fencing problem years before the Redlock debate, making it an instructive positive case study. Chubby is a Paxos-backed lock service used across Google for coarse-grained locking and leader election (file 04 discussed its coordination role). Crucially for this file, Chubby explicitly addresses the stale-holder problem with a mechanism it calls **sequencers**.

A Chubby **sequencer** is exactly a fencing token: when a client acquires a lock, it can request a sequencer — an opaque byte-string encoding the lock's name, a *lock generation number* (which increases each time the lock is acquired), and the lock mode. The client passes the sequencer to the resource (server) it is protecting. The resource *validates* the sequencer against Chubby (or caches recent validity) and *rejects* operations bearing a stale sequencer (one with an older generation number). This is fencing, built into Chubby from the start — Google recognized, in the mid-2000s, that a lock service must provide a way for resources to reject stale holders, and sequencers are that way.

One design choice in Chubby's sequencers is instructive: the sequencer is an *opaque* string that the resource *validates against Chubby* rather than a bare integer the resource compares locally. This lets the resource offload the "is this the current generation?" judgment to Chubby (with caching for performance), which is useful when the resource cannot easily maintain its own high-water mark or when the validity depends on more than a single number (lock mode, lock name). The tradeoff is a dependency from the resource back to the lock service for validation. The bare-integer high-water-mark approach used elsewhere in this file is simpler and needs no callback, but Chubby's validate-against-the-service approach is a legitimate variant that trades a little coupling for flexibility. Both are fencing; they differ only in *where the highest-generation knowledge lives* — cached at the resource versus authoritative at the service.

The Chubby paper is candid about *why* sequencers are needed: it explicitly discusses the problem of a client holding a lock, being delayed (e.g., paused), having its lease expire and the lock reassigned, and then sending a delayed request that could corrupt data — the exact GC-pause scenario of §6.1. Chubby's answer is sequencers (fencing) for resources that support them, plus a weaker fallback (a `lock-delay` period during which a lock cannot be re-acquired after a holder's session lapses, giving in-flight requests time to drain) for resources that cannot check sequencers. Chubby thus embodies both the *right* answer (fencing via sequencers) and a *pragmatic fallback* (lock-delay) for un-fenceable resources — a nuance worth carrying: when you *can* fence, fence; when you *can't*, use time-based draining as a weaker mitigation and understand it is weaker.

The lock-delay fallback deserves a moment of honesty because it is what real systems reach for when a resource genuinely cannot be modified to check tokens. The idea is: after a holder's session lapses, refuse to grant the lock to anyone for a *lock-delay* interval, betting that any in-flight operations from the old holder will either complete or fail within that window before the new holder starts. This *reduces* the two-holders window but does not eliminate it, because the bet relies on bounded operation-delivery time — the same kind of timing assumption that makes lease-based safety fragile. Chubby is explicit that sequencers are the *superior* mechanism and lock-delay is a *fallback*; the paper does not pretend the fallback is as safe. The takeaway for your own systems is the same ordering of preference: fence if you possibly can (modify the resource, or front it with a gateway), and treat time-based draining as a last resort for resources you truly cannot fence, while documenting that it is a weaker guarantee.

That Google identified and solved this in 2006 — a decade before the Redlock debate popularized it — is a useful historical corrective to the sense that fencing is a recent or exotic idea. The people building the largest distributed systems treated resource-side stale-holder rejection as a *basic requirement* of a lock service from the start. If anything, the lesson of Chubby is that the fencing requirement is so fundamental that a serious lock service should provide the token *as a first-class feature* (as Chubby does with sequencers and etcd/ZooKeeper do with revisions/versions), so that application authors are nudged toward safety rather than having to discover the need for it after a production incident.

### 7c.3 etcd and ZooKeeper locks in the wild — fencing via revision/version

etcd and ZooKeeper are the two most common consensus-backed lock backends, and how real systems use them for fencing is instructive. Both provide a naturally-monotonic number suitable as a fencing token: etcd exposes a global **revision** that increments on every mutation, and ZooKeeper exposes per-znode **version** and the globally-monotonic **czxid/mzxid** (ZooKeeper transaction IDs). A lock built on either can hand the resource a fencing token derived from these.

In practice, a common etcd locking pattern uses a lease-attached key: the client creates a key with a lease (TTL) to acquire the lock (the key's creation *revision* orders contenders — lowest revision wins, giving fair, monotonic ordering), renews the lease to hold it, and the key auto-deletes when the lease expires (liveness on crash). The fencing token is the key's *mod-revision* (the revision at which the client acquired), which is monotonic across acquisitions. The resource checks this token. Kubernetes, which uses etcd, applies analogous ideas: its `resourceVersion` (backed by etcd revision) enables optimistic-concurrency `compareAndSwap`-style updates, which is a form of fencing at the API-object level (a stale writer's update, carrying an old `resourceVersion`, is rejected).

These two systems are the phase's recommended defaults for a reason: they are mature, widely deployed, well-documented, and — most importantly for this file — they hand you a correct fencing token as a natural byproduct of acquisition, so the safe design is also the easy one.

A practical note on choosing *which* etcd revision to use as the token, since etcd exposes several. The *global* revision increments on *every* mutation clusterwide, so it is monotonic but jumps by large amounts between your acquisitions (other keys' changes bump it too); it is still perfectly usable as a fencing token because you only need monotonicity, not density. The key's *create-revision* and *mod-revision* are more specific to your lock key. Any of these works as long as it strictly increases across successive lock acquisitions, which they do because etcd's revision space is globally monotonic. The key discipline is to capture the token *at acquisition* and carry *that* value through all your operations, rather than re-reading the revision later (which might have advanced for unrelated reasons and would defeat the point of pinning your grant's identity).

ZooKeeper's canonical lock recipe uses ephemeral sequential znodes (file 04): each contender creates an ephemeral sequential child, and the lowest sequence number holds the lock. The sequence number and znode version provide the monotonic fencing token. The ephemeral nature gives liveness (the znode vanishes when the holder's session ends). The lesson across both systems is the same and reinforces the phase's guidance: *use a consensus-backed coordination service, take its monotonic version/revision as your fencing token, and have the resource check it.* Don't build the lock or its token source yourself — the correctness of the token's monotonicity depends on the consensus underneath, which these battle-tested systems provide and a hand-rolled solution would not.

A subtlety in both systems worth flagging is the *session* concept that underlies their liveness guarantees. In ZooKeeper, an ephemeral znode is tied to the client's *session*; if the session times out (missed heartbeats), the znode is deleted and the lock released — but there is a *danger window* during which the client may not yet know its session expired (the same session-loss gap discussed in file 04). etcd's leases behave analogously. This is exactly why fencing is still required even with these robust backends: the session-loss window is a form of the stale-holder problem, and only the resource's token check closes it. The backend's session machinery provides excellent *liveness* (locks release promptly when holders die) but the *safety* against a holder acting inside its own unnoticed session-loss window comes, as always, from fencing at the resource.

Seeing the same mechanism in etcd, ZooKeeper, and Chubby — three independently-designed production systems — should settle any lingering doubt that fencing is the standard, expected way to build safe distributed locks. It is not a niche technique; it is how the field's most-used coordination systems have always worked.

The Kubernetes `resourceVersion` example deserves one more sentence because it shows fencing hiding in plain sight in a system millions of engineers use. Every Kubernetes object carries a `resourceVersion` (backed by an etcd revision), and updates via the API server use optimistic concurrency: you read an object at version V, submit your update tagged with V, and the API server rejects it if the object has since moved past V. This is precisely fencing — the `resourceVersion` is the token, the API server is the resource performing the check, and a stale controller's update (carrying an old version) is rejected. Controllers that read-modify-write Kubernetes objects rely on this to avoid clobbering each other, which is why two controllers racing on the same object don't corrupt it: the loser gets a conflict and retries from a fresh read. Recognizing this pattern in a familiar system is a good check on whether the concept has clicked.

---

## 8. Pitfalls

The pitfalls below are ordered roughly from most to least catastrophic, and they cluster into three groups. The first group (8.1–8.4) is about *failing to fence, or fencing wrongly* — the safety failures that corrupt data. The second (8.5) is about *choosing a backend that undermines the lock beneath fencing*. The third (8.6–8.8) is about *incomplete or careless correct-ish designs* — fencing without idempotency, ignoring rejections, rolling your own token source. Nearly every real-world distributed-locking incident traces to one of these eight, so treating this list as a pre-flight checklist before shipping any lock-protected feature is time well spent.

A meta-observation ties them together: almost every pitfall here is a form of *trusting a signal that can be stale, or checking it in a place where the check can be bypassed or raced.* The bare lock trusts "you hold it" (8.1); the client-side check trusts a validity that can lapse (8.2); TTL tuning trusts that pauses are bounded (8.3); clock assumptions trust synchronized time (8.4); Redis trusts async replication (8.5). Seeing the common shape — misplaced trust in a stale-able or bypassable signal — helps you recognize novel variants of these pitfalls that aren't literally in this list, because the underlying error is always the same.

### 8.1 Using a lock without a fencing token

This is *the* pitfall — the one the entire file exists to prevent. Using a distributed lock to protect a correctness-critical resource *without* a fencing token is unsafe, full stop, because a paused or partitioned holder can be superseded and still act. The insidiousness is that it works almost always, so it passes testing and lulls teams into false confidence. The fix is always the same: issue a monotonic token with each grant and have the *resource* reject stale tokens. If you take one thing from this file, take this: *never protect a correctness-critical resource with a bare lock; always fence.*

How this pitfall typically enters a codebase is worth knowing so you can catch it in review. Someone hits a concurrency bug (two workers doing the same job), reaches for a lock library, wraps the critical section in acquire/release, sees the bug disappear in testing, and ships. Nothing in that workflow ever surfaces the word "fencing," because the lock library's API doesn't demand a token and the happy path never fails. The defense is a review habit: whenever you see a distributed lock acquired around a critical section, immediately ask "where does the resource check the fencing token?" — and if the answer is "it doesn't," flag it for correctness-critical resources. Make that question a checklist item, because the code will never prompt it for you.

### 8.2 Checking the token in the wrong place

A subtler pitfall is *having* a fencing token but checking it in the wrong place — at the client or the lock service rather than the resource. A client-side check ("is my lease still valid before I write?") races: the lease can expire between the check and the write, or the client can pause after checking. A lock-service check is impossible because the service isn't in the operation path. Only the *resource*, which is in the path of every operation and can check the token atomically with applying it, provides real safety. If your fencing check isn't at the resource, it isn't fencing — it's theater.

The "check-then-act" race deserves special emphasis because it is so tempting and so wrong. A holder that does `if lease.valid() { resource.write() }` has *reduced* the window but not closed it: the pause can happen in the gap between the `if` and the `write`, or the lease can expire in that gap, and the stale write proceeds anyway. This is the same class of bug as time-of-check-to-time-of-use (TOCTOU) in security. The only way to make the check atomic with the act is to *combine* them at the resource — the resource checks the token *as part of* accepting the write, so there is no gap. Any safety check separated from the operation it guards by so much as a single instruction is racy in a system where the actor can pause between instructions.

### 8.3 Relying on lease TTL tuning for safety

Believing that a "long enough" lease TTL makes a lock safe is a dangerous pitfall. No TTL is safely long enough: GC pauses can last many seconds or minutes (under memory pressure), VM freezes can last minutes, and partitions can last arbitrarily long. A longer TTL narrows the accidental-expiry window but also lengthens crashed-holder deadlock, and it *never* provides actual safety. TTL is a liveness/overhead knob, not a safety knob. Safety comes from fencing, independent of TTL. Tune TTL for liveness; fence for safety.

A concrete anecdote-shaped illustration of why "long enough" is a myth: teams have been bitten by *stop-the-world GC pauses of tens of seconds* on heavily-loaded JVM services, by *VM live-migration freezes* of many seconds when the hypervisor moves a guest, and by *STW pauses during large heap compaction* that dwarf any reasonable lease. Setting the TTL to, say, 60 seconds to "be safe" does not help against a 90-second pause under memory pressure, and it makes every genuine crash hold the lock for a full minute. There is no TTL that is simultaneously short enough for good liveness and long enough to outlast every possible pause, because pauses have no finite upper bound. This is the mathematical reason the safety argument must not depend on the TTL at all.

### 8.4 Assuming clocks are synchronized

Lease-based reasoning that assumes bounded clock skew is fragile. Clocks skew, drift, and jump (NTP adjustments, VM migrations, leap-second handling), so a client's belief about when its lease expires can differ from the service's, widening the two-holders window unpredictably. Redlock's timing assumptions are the famous example. Fencing tokens sidestep this entirely because they are *counters*, not *times* — the resource's "reject lower token" check depends on no clock. Prefer clock-independent safety (fencing) over clock-dependent safety (lease timing).

A particularly nasty variant is the clock *jump*: an NTP correction or a leap-second smear can move a machine's clock *backward*, so a lease the client thinks expires at T actually expires earlier (or a monotonically-reasoned deadline is violated). This is why careful lease implementations use a *monotonic* clock source (which never goes backward) for measuring elapsed time rather than the wall clock — but even a monotonic clock does not solve the *cross-machine* disagreement between the client's and the service's sense of elapsed time during a partition. The deeper point stands: any safety argument that mentions a clock is standing on sand, whereas fencing's "compare two integers" argument mentions no clock at all and is therefore robust to every clock pathology.

### 8.5 Using single-Redis or Redlock for correctness

Using a single Redis instance for correctness-critical locking is unsafe because Redis replication is asynchronous — a lock acquired on the primary can be lost if the primary fails before replicating, letting two clients hold the "same" lock *without any pause*. Redlock addresses the SPOF but not the fundamental problem, and adds timing assumptions. For correctness, use a consensus-backed backend (etcd, ZooKeeper) with fencing. Reserve Redis-based locks for best-effort/advisory use where double-holding merely wastes work rather than corrupting data.

Note the important distinction this pitfall introduces: single-Redis locks can fail *even without a pause*, purely because of asynchronous replication and failover. Client A acquires the lock on the primary; the primary crashes before the SET is replicated to the replica; the replica is promoted; Client B acquires the "same" lock on the new primary — and now A and B both hold it, and neither ever paused. This is a *different* failure mode from the GC-pause scenario, and it is why consensus-backing matters: a Raft/Zab-backed service does not acknowledge the lock acquisition until it is durably replicated to a majority, so a failover cannot lose it. The lesson is that the backend's *replication model* is part of the lock's safety story, not just the fencing token — asynchronous replication undermines the lock at a layer below fencing.

### 8.6 Forgetting idempotency (fencing alone isn't enough for retries)

A pitfall for those who *do* fence: forgetting that fencing rejects *lower* tokens but *accepts equal* ones, so the legitimate holder's retried operation (same token, after a lost ack) is applied again. For non-idempotent operations this causes duplicate effects. Fencing handles stale actors; idempotency handles retries; you need *both*. The complete recipe is fencing + idempotency = effectively-once. Don't stop at fencing and assume you're fully safe against duplicate delivery.

This pitfall is easy to fall into precisely because fencing feels so complete once you've internalized it — you fixed the scary stale-actor bug, so surely you're done. But the retry hazard is orthogonal and just as real: networks drop acknowledgments constantly, clients retry, and a non-idempotent operation (charge, increment, append, allocate-next) applied twice by the *legitimate* holder corrupts state without any stale actor involved. The mental model to keep is the three-layer stack: fencing is layer 2, idempotency is layer 3, and skipping layer 3 leaves a hole that layer 2 was never designed to cover. Assign every operation a stable request ID at creation time (not at send time, so retries reuse it) and dedup on it at the resource.

### 8.7 Not reacting to token rejection

A holder that ignores a token rejection and keeps retrying with its stale token wastes effort and generates confusing behavior. A token rejection is *authoritative*: it means "you were superseded." The correct response is to stop, not to loop. If the holder wants to continue, it must reacquire the lock (getting a fresh, higher token) and *restart* the operation from a fresh read — not resume mid-operation with the stale token (which could double-apply). Treat rejection as a hard signal to stop and reset.

### 8.8 Rolling your own lock and token source

The final pitfall is building the lock service and token source yourself. The fencing token's correctness depends on *strict monotonicity across failures*, which in turn depends on the consensus underneath — a subtle, easy-to-break property. Hand-rolled token sources (a database sequence, a timestamp, a local counter) can violate monotonicity across failovers (a new leader might reset or reuse numbers), silently breaking fencing. Use a consensus-backed service's revision/version as your token; per the phase's guidance, don't reimplement the coordination core.

---

## 9. Best practices

The practices below are the positive mirror of the pitfalls: where §8 says "don't," §9 says "do," and following all eight yields a distributed-locking design that is safe, operable, and maintainable. If you internalize only the first three (always fence, check at the resource, add idempotency), you will avoid the catastrophic-corruption class of bugs entirely; the remaining five (consensus-backed backend, TTL for liveness, react to rejection, prefer harmless concurrency, test with fault injection) turn a merely-safe design into a robust, well-operated one.

A theme running through these practices is *make the safe thing structural rather than dependent on discipline*. Bake the token into API signatures so it can't be forgotten (9.1); enforce sole-path access to gateways so fencing can't be bypassed (9.2); make operations naturally idempotent so no dedup bookkeeping is needed (9.3); use a backend that hands you a correct token so you can't botch the token source (9.4). Discipline fails under deadline pressure and staff turnover; structure endures. The best distributed-locking designs are the ones where doing it wrong is *hard*, not the ones where doing it right merely *remembered*.

### 9.1 Always fence correctness-critical resources

The paramount best practice: for any resource where concurrent access could corrupt data or duplicate effects, use a fencing token that the resource checks. This is not optional for correctness. Issue a monotonic token with each lock grant (from a consensus-backed service's revision/version), pass it with every operation, and have the resource remember the highest token and reject lower ones. This single practice eliminates the stale-actor class of bugs entirely.

To make this practice a habit rather than an afterthought, bake the token into your APIs' *type signatures* so it cannot be forgotten. If the resource's write method *requires* a `token` argument, no caller can accidentally omit it, and reviewers see the token flowing through the code. Contrast this with a design where the token is optional or passed out-of-band: it will be dropped somewhere, and the drop will be invisible until an incident. Making the fencing token a mandatory, first-class parameter of every state-mutating operation is the structural way to guarantee the practice is followed, turning "remember to fence" from a discipline into a compiler-enforced invariant.

### 9.2 Put the safety check at the resource

Enforce the fencing check *at the resource*, atomically with the operation. Never rely on client-side lease checks or lock-service enforcement for safety — the resource is the only component in the operation path and the only place a stale operation can be reliably refused. If the resource can't check tokens, put the check in a gateway that is the *sole* path to the resource.

When you use a gateway to fence an un-fenceable resource, the critical design requirement is *sole-path enforcement*: the gateway must be the *only* way to reach the resource, enforced by network policy, firewall rules, or credentials that only the gateway holds. A fencing gateway that can be bypassed provides no safety, because a stale holder can route around it and hit the resource directly. This is often the hardest part of retrofitting fencing onto a legacy resource — not building the token check, but *guaranteeing* that no path to the resource skips the check. Audit every access path before trusting a gateway; a single forgotten direct-access route defeats the entire scheme.

### 9.3 Combine fencing with idempotency

Pair fencing with idempotency (or request deduplication) for full effectively-once safety. Fencing rejects stale actors; idempotency makes the legitimate holder's retries safe. Together they defend against both stale actors and duplicate delivery. Assign each operation a unique request ID and have the resource dedup by it, in the same atomic step as the fencing check.

A practical refinement: prefer *naturally idempotent* operations over *dedup-based* idempotency where you can, because natural idempotency needs no bookkeeping. "Set status = done" is naturally idempotent — applying it twice is harmless — whereas "increment count" needs a dedup table to be safe under retries. Where you can redesign an operation to be naturally idempotent (e.g., "set the value to X" instead of "add delta"), do so; it eliminates the need to store and garbage-collect request IDs. Where you cannot (genuine counters, appends, allocations), fall back to request-ID dedup, and plan for the dedup table's growth (TTL-expire old IDs, or key them so they can be pruned). Idempotency by design beats idempotency by bookkeeping.

### 9.4 Use a consensus-backed lock service

Prefer etcd or ZooKeeper (Raft/Zab-backed) over Redis-based locks for correctness. Consensus-backed services provide a naturally-monotonic version/revision (ideal fencing token) and don't lose lock state on failover. Take the service's revision/version as your fencing token rather than inventing your own. Reserve Redis-based locks for best-effort/advisory use.

Beyond correctness, using an established coordination service buys you operational maturity you would otherwise have to build: battle-tested failure handling, well-understood operational characteristics, existing monitoring and client libraries, and a large community that has already hit and fixed the edge cases. This connects to the phase's standing guidance to *not implement bespoke consensus* — the lock service sits on top of consensus, and getting that consensus right (leader election, log replication, membership changes, persistence-before-reply) is exactly the hard, subtle work that battle-tested systems have already done. Rolling your own lock service means rolling your own consensus, which the phase explicitly warns against. Stand on the shoulders of etcd or ZooKeeper.

### 9.5 Tune TTL for liveness, fence for safety

Choose the lease TTL to balance liveness (fast release of crashed holders) against overhead (renewal frequency) and accidental-expiry risk — but never rely on TTL for safety. A moderate TTL (10–30s) with renewal at a fraction of the TTL is a common starting point. Fence regardless of TTL; the two decisions are independent.

A useful renewal heuristic is to renew at roughly one-third of the TTL, so that a single lost or delayed renewal does not immediately cost you the lock — you get two or three renewal attempts within one TTL window. Renewing too close to expiry (e.g., at 90% of the TTL) leaves no margin for a slow network round-trip and causes spurious lock loss; renewing too aggressively (e.g., every second on a 30-second TTL) wastes traffic. The one-third rule balances resilience against overhead. And remember: even perfect renewal tuning is a *liveness/availability* optimization — it keeps the legitimate holder from losing the lock unnecessarily — and contributes nothing to *safety*, which remains the fencing token's job.

### 9.6 React to token rejection as authoritative

Design holders to treat a token rejection as a definitive "you were superseded" signal: stop immediately, log it, and do not retry with the stale token. If continuation is needed, reacquire the lock (fresh token) and restart the operation from a fresh consistent read. Never resume mid-operation with a rejected token.

Instrument token rejections as a first-class metric and alert on them, because a rejection is a signal that your system experienced a real supersession event — a holder was paused or partitioned long enough to lose its lease. A low, steady rate of rejections is expected in a healthy system (leases occasionally expire). A *spike* in rejections indicates something worth investigating: unusually long GC pauses, network instability, or an undersized lease TTL causing frequent false expiries. Treating rejections as pure errors to be swallowed loses this valuable operational signal; treating them as observable events turns your fencing layer into a monitor for the very pauses and partitions that threaten your system.

### 9.7 Prefer advisory locks + reconciliation where possible

Where the workload permits, prefer designs that don't *depend* on locks for correctness at all: make operations idempotent and reconcilable, use optimistic concurrency (compare-and-swap on a version), or design so that occasional double-execution is harmless. Locks are a coordination convenience; the safest systems minimize reliance on them for correctness and lean on idempotency, fencing, and reconciliation. Use locks to reduce contention/duplicate work, not as the sole guardian of correctness.

The deepest expression of this practice is to ask, for each place you reach for a lock, "what if two processes did this simultaneously — could I make that harmless instead of preventing it?" Often the answer is yes: instead of locking to ensure one worker processes a job, make job processing idempotent and let two workers race harmlessly (the second detects the job is already done). Instead of locking to update a record, use a compare-and-swap on a version column so a losing writer simply retries. Designs that make concurrency *harmless* are more robust than designs that make concurrency *impossible*, because the former degrade gracefully under the failures that break the latter. Locks-plus-fencing remain the tool when true mutual exclusion is genuinely required, but many problems that *look* like they need a lock are better solved by embracing safe concurrency.

### 9.8 Test with injected pauses and partitions

Test lock safety by *injecting* the failure that breaks naive locks: pause a holder past its lease, partition it from the lock service, or delay its operations, and assert the resource rejects its stale operations. Deterministic simulation (per the phase's guidance) lets you reproduce these rare scenarios reliably. A lock design that isn't tested against pauses/partitions is untested where it matters most, because that is exactly where naive locks fail.

Concretely, a good test suite for a fenced lock includes at least these scenarios, each asserting no corruption: (1) a holder pauses past its lease, a second holder acts, the first resumes and is rejected; (2) a holder is partitioned from the lock service, the lease expires, a second holder acts, the partition heals and the first is rejected; (3) the legitimate holder's operation is delivered twice (lost ack + retry) and applies only once; (4) operations from two holders arrive at the resource reordered, and the resource still rejects all operations older than the highest token it has seen; (5) the lock service itself fails over mid-operation and the token remains monotonic across the failover. Because these scenarios are timing-dependent and rare in the wild, only deterministic simulation — a virtual clock and a controllable network you can pause, partition, drop, and reorder at will — makes them reproducible. Testing the happy path proves nothing; the failure-injection tests are the only ones that exercise the code paths fencing exists to protect.

---

## 10. Glossary

The terms below cluster into three families worth keeping straight. The *lock/lease family* (distributed lock, lease, TTL, renewal) is about coordination and liveness. The *fencing family* (fencing token, fencing, stale holder, two-holders window) is about stale-actor safety. The *delivery family* (idempotency, request ID, effectively-once) is about retry safety. Mapping each term to its family — coordination, stale-actor safety, or retry safety — is a compact way to remember not just what each term means but *which of the three layers it belongs to*.

- **Distributed lock** — a mechanism granting one process, across a cluster, exclusive access to a shared resource; the distributed analog of a mutex.
- **Mutual exclusion** — the safety property that at most one process accesses the resource at a time.
- **Lease** — a lock granted for a bounded time (TTL); must be renewed before expiry or it is automatically released.
- **TTL (time-to-live)** — the duration of a lease before it expires without renewal.
- **Renewal / heartbeat** — periodic messages a holder sends to extend its lease and prove liveness.
- **Fencing token** — a monotonically increasing number issued with each lock grant, checked by the resource to reject stale holders.
- **Fencing** — the technique of having the resource reject operations carrying a stale (lower) fencing token.
- **Stale holder / superseded holder** — a process that still believes it holds the lock but whose lease has expired and been reassigned.
- **Two-holders window** — the interval during which two processes both believe they hold the lock (one stale, one fresh).
- **GC pause** — a garbage-collection pause during which a process executes no code, potentially outlasting its lease.
- **Clock skew** — disagreement between the clocks of different machines, which can distort lease-expiry reasoning.
- **Idempotency** — the property that an operation can be applied multiple times with the same effect as once.
- **Request ID / dedup key** — a unique identifier per operation, used by the resource to deduplicate retries.
- **Effectively-once** — the combined guarantee (fencing + idempotency) that each intended operation takes effect exactly once despite stale actors and retries.
- **Redlock** — antirez's algorithm for distributed locking across multiple independent Redis instances.
- **Sequencer (Chubby)** — Google Chubby's name for a fencing token: an opaque string encoding a lock generation number.
- **Lock generation number** — a counter that increases each time a lock is acquired; the basis of Chubby sequencers.
- **Revision (etcd) / version (ZooKeeper)** — the consensus-backed monotonic counters used as fencing tokens.
- **Lock-delay (Chubby)** — a period after a holder's session lapses during which the lock can't be reacquired, giving in-flight requests time to drain; a weaker fallback for un-fenceable resources.
- **Advisory lock** — a lock that coordinates by convention but is not enforced by the resource; best-effort, not correctness-critical.
- **Optimistic concurrency** — a compare-and-swap approach where an update carries an expected version and is rejected if the version changed; a form of fencing.

---

## 11. Further reading

If you read only one item, read Kleppmann's "How to do distributed locking" — it is short, contains the canonical fencing diagrams, and states this file's entire thesis with authority. Pair it with antirez's response to hear both sides, then read the Chubby paper's sequencer discussion to see the idea in production a decade earlier. The FLP and Lamport papers explain *why* the mechanism must take the form it does (impossibility of distinguishing crashed from paused; monotonic logical ordering). The etcd and ZooKeeper docs turn the theory into runnable practice. Read in that order, these sources move you from *understanding* fencing to *deploying* it correctly.

- **Kleppmann, "How to do distributed locking" (2016)** — the definitive argument that locks need fencing tokens; includes the canonical fencing diagrams. Essential reading.
- **Sanfilippo (antirez), "Is Redlock safe?"** — antirez's response to Kleppmann; the other side of the debate.
- **Sanfilippo (antirez), "Distributed locks with Redis"** — the original Redlock proposal.
- **Burrows, "The Chubby Lock Service for Loosely-Coupled Distributed Systems" (OSDI 2006)** — Google's production lock service; discusses sequencers (fencing) and lock-delay.
- **Kleppmann, *Designing Data-Intensive Applications*, Ch. 8–9** — distributed-systems trouble (clocks, pauses) and consistency/consensus; the book-length treatment of this file's themes.
- **etcd documentation — concurrency (lock, election) and lease APIs** — how to build fenced locks on etcd revisions.
- **ZooKeeper Recipes — Locks** — the ephemeral-sequential-znode lock recipe and its version-based fencing.
- **Lamport, "Time, Clocks, and the Ordering of Events" (1978)** — the foundation of monotonic logical ordering underlying fencing tokens.
- **FLP, "Impossibility of Distributed Consensus with One Faulty Process" (1985)** — why crashed and paused are indistinguishable, the root of the fencing problem (file 01).
- **The Raft and Paxos papers (files 02–03)** — the consensus that backs safe lock services and issues monotonic tokens.

---

## 12. Test your understanding

These questions progress from conceptual (why locks are unsafe) through applied (why the check goes at the resource, why TTL doesn't help) to synthesis (how fencing relates to the whole phase's epoch pattern). Try to answer each *before* reading the answer, and pay special attention to the "follow-up" note after each — those notes capture the subtler point that separates a surface understanding from a deep one. If you can reconstruct the follow-ups without looking, you have genuinely internalized the material.

**Q1. Why is a distributed lock, by itself, unsafe for a correctness-critical resource?**
Because a holder can be *superseded without knowing it*: a GC pause, partition, or freeze can stop the holder from renewing, so the lock service (reasonably) expires its lease and grants the lock to another process, while the first holder — still frozen or partitioned — believes it holds the lock and can later act on the resource. This produces a two-holders window in which both act, corrupting data. The problem is fundamental (FLP: crashed and paused are indistinguishable), so no lock-layer engineering eliminates it.
*Follow-up:* note that the lock service did nothing wrong — it granted, saw no renewal, and reasonably reclaimed the lease. Blaming the lock service misdiagnoses the problem; the issue is that "at most one holder in the service's view" is not the same as "at most one actor at the resource," and only the resource can enforce the latter.

**Q2. What is a fencing token and how does it make locking safe?**
A fencing token is a monotonically increasing number issued with each lock grant. The holder passes it with every operation, and the *resource* remembers the highest token it has seen and rejects any operation with a lower token. This makes a stale holder's operations harmless: even though it believes it holds the lock, its old (lower) token is rejected by the resource, so it cannot corrupt state. Safety is enforced at the resource, clock-independently.
*Follow-up:* the token converts an unsolvable temporal question ("who holds it right now?") into a solvable ordering question ("whose grant is newest?"). Because ordering needs only a monotonic counter and no shared clock, the resource's comparison is robust to every clock pathology (skew, drift, jumps) that would break lease-timing reasoning.

**Q3. Why must the fencing check be at the resource, not the client or lock service?**
Because the resource is the only component in the path of every operation. A client-side check races (the lease can expire between check and act, or the client can pause after checking). The lock service isn't in the operation path — clients talk to the resource directly — so it can't intercept stale operations. Only the resource, checking the token atomically with applying the operation, can reliably refuse stale operations.
*Follow-up:* this is why a fencing scheme where the resource *ignores* the token provides zero safety, even if the token is issued and passed correctly. The token is inert unless something in the operation path checks it, and the only thing guaranteed to be in every operation's path is the resource itself.

**Q4. Why doesn't tuning the lease TTL make a lock safe?**
Because no TTL is safely long enough: pauses (GC, VM freeze) and partitions can last arbitrarily long, exceeding any TTL. A longer TTL narrows accidental-expiry but lengthens crashed-holder deadlock, and never provides actual safety. TTL trades between two liveness failure modes; it doesn't add safety. Safety comes from fencing, which is independent of TTL.
*Follow-up:* the mathematical crux is that pauses have no finite upper bound, so there is no TTL value that is simultaneously short enough for good liveness and provably longer than every possible pause. Any safety argument that depends on the TTL is therefore standing on an assumption that can be violated.

**Q5. What was the core, universally-accepted lesson of the Redlock debate?**
That a distributed lock — *any* lock, not just Redlock — cannot guarantee safety for a correctness-critical resource by itself, because of the GC-pause/partition problem, and therefore must be paired with a fencing token that the resource checks. (Redlock was *additionally* criticized for relying on timing assumptions, but the fencing lesson applies universally.)
*Follow-up:* keep the two claims separate — the universal claim (locks need fencing) applies to etcd and ZooKeeper locks too, not just Redlock, while the Redlock-specific claim (its timing assumptions are unsafe) is narrower. Conflating them leads either to dismissing the debate as "Redis drama" or over-generalizing to "Redis is always bad," both of which miss the durable lesson.

**Q6. Why do you need idempotency in addition to fencing?**
Because fencing rejects *lower* tokens but *accepts equal* ones. When the legitimate holder retries an operation after a lost acknowledgment, it sends the *same* token, which fencing accepts — so a non-idempotent operation would apply twice. Idempotency (dedup by request ID) makes such retries no-ops. Fencing handles stale actors; idempotency handles duplicate delivery; both together give effectively-once.
*Follow-up:* the `<` versus `<=` detail is where this lives — the fence must reject strictly-lower tokens (`token < highest`) and *accept* equal ones, because the legitimate holder's retry carries an equal token; rejecting equal tokens would break the normal retry path. Idempotency then handles the accepted-but-duplicate equal-token retry.

**Q7. Why are consensus-backed lock services (etcd, ZooKeeper) preferred over single-Redis locks for correctness?**
Because they provide a naturally-monotonic version/revision (ideal fencing token) whose monotonicity holds across their own failovers (guaranteed by consensus), and they don't lose lock state on leader failover. Single Redis uses asynchronous replication, so a lock can be lost on failover, letting two clients hold it *without any pause*. Consensus-backed services give both a correct token source and failover-safe lock state.
*Follow-up:* note this exposes a *second*, distinct failure mode from the GC-pause one: async replication can lose a lock on failover with no pause involved at all. So the backend's replication model is part of the safety story, sitting *below* the fencing layer — you need both a failover-safe lock (consensus) and a resource-side token check (fencing).

**Q8. How does fencing relate to the epoch mechanisms in Paxos, Raft, and ZooKeeper?**
It is the same mechanism generalized. Paxos ballots, Raft terms, ZooKeeper znode versions / etcd revisions, and fencing tokens are all *monotonically increasing numbers issued with each grant of authority, checked by a guardian that rejects stale (lower) ones*. The difference is only *who guards*: acceptors/nodes/followers in consensus, versus the *resource itself* for fencing tokens. Fencing applies the epoch pattern to arbitrary resources.
*Follow-up:* this unity is not coincidence — it is the *unique* shape a solution can take in an asynchronous system, because you cannot use time (unreliable clocks) or liveness detection (crashed and paused are indistinguishable), leaving *order* as the only usable handle, and a monotonic counter as its minimal representation. Seeing the mechanism as forced rather than chosen is what makes it unforgettable.

---

## 13. Hands-on exercises

These exercises follow the same adversarial arc as §5: build the unsafe version first, feel it break, then add fencing and idempotency and watch it become safe. Do them in order, because each builds on the previous, and resist the urge to skip Exercise 1 — *reproducing* the corruption with your own hands is what converts the intellectual understanding of "locks are unsafe" into the visceral understanding that makes you never forget to fence. Use deterministic simulation (a virtual clock and a controllable "pause" you can trigger on demand) so the rare failure is reproducible on every run rather than something you have to wait for.

**Exercise 1 — Reproduce the unsafe lock.**
Implement the naive lock of §5.1 (in-memory lock service + resource, no tokens). Write a test with two clients where client A acquires the lock, "pauses" (sleep) past the lease TTL, client B acquires and writes, then A resumes and writes. Assert the resource is corrupted (A's stale write lands). This makes the fundamental problem tangible before you fix it.
*Stretch:* run the same test under Go's race detector (`go test -race`) to confirm that the corruption is *not* a data race in the memory-model sense — it is a *logical* race at the distributed-lock level that the race detector cannot see. This distinction is important: the race detector catches unsynchronized memory access within a process, but the two-holders bug is a higher-level correctness violation that passes the race detector cleanly, which is precisely why it needs a different class of test (fault injection) to catch.

**Exercise 2 — Add fencing and prove safety.**
Extend Exercise 1: have the lock issue a monotonic token per grant, and have the resource track the highest token and reject lower ones (§5.4). Re-run the two-client test; assert that A's stale write is now *rejected* and the resource reflects only B's write. Verify the resource's `highest` never decreases. This is the core lesson, proven by test.
*Stretch:* add a property-based or fuzz test that generates random interleavings of acquire/pause/write/renew events across several clients and asserts an invariant after every step: the resource's state is always consistent with *some* serial execution of only the accepted (non-rejected) operations, and `highest` is monotonic. Property tests over random schedules are how you gain confidence that fencing holds not just in the one hand-crafted scenario but across the whole space of possible timings.

**Exercise 3 — Add idempotency for retries.**
Extend Exercise 2 with request-ID dedup (§5.6). Write a test where the legitimate holder (correct token) sends the *same* operation twice (same token, same request ID, simulating a lost ack + retry) and assert the non-idempotent effect (e.g., an increment) is applied only *once*. Then confirm a stale token is still rejected. You now have the full effectively-once recipe.
*Stretch:* combine both hazards in one test — a stale holder retries an old operation (lower token, should be rejected) *and* the current holder retries a delivered operation (equal token, should be deduped) — and assert the final state reflects exactly one application of the current holder's operation and zero of the stale holder's. This exercises the precise seam between the fencing check (`<`) and the idempotency check (`seen[reqID]`) and confirms they compose correctly.

**Exercise 4 — Build an etcd (or ZooKeeper) fenced lock.**
Using a real etcd (or ZooKeeper) instance, acquire a lock via a lease-attached key (or ephemeral sequential znode), take the key's mod-revision (or znode version) as your fencing token, and protect a resource (e.g., a file or a table row with a `fence` column) by checking the token. Test by killing/pausing the holder and confirming a new holder gets a higher token and the old one's writes are rejected. This connects the concept to production tooling.
*Stretch:* implement the resource-side check as a SQL `UPDATE ... WHERE fence_token <= :token` (with the token also stored) so the check and the write are a single atomic statement, and observe how the database's own concurrency control makes the fencing check atomic for free. Then deliberately kill the etcd/ZooKeeper leader mid-test and confirm the token issued after failover is still strictly higher than before — verifying that the backend's consensus preserves token monotonicity across its own failures, which is the property a hand-rolled token source would likely break.

**Exercise 5 — Explore the Redlock timing failure.**
Read Kleppmann's critique and antirez's response. Then, in a simulation, model Redlock's timing assumption breaking: inject clock skew or a pause between a client's majority-acquisition and its use of the lock, and show two clients can hold the lock. Then add a fencing token and show the resource stays safe *despite* the timing failure. Write a short paragraph explaining why fencing makes the timing assumption irrelevant for safety.

---

## 14. Common misconceptions

The misconceptions below are not random errors — each is a *reasonable* extrapolation from a *wrong* base intuition, which is exactly why they are so common and so sticky. Misconception 1 extrapolates from single-machine mutexes; 2 and 3 extrapolate from "rarer must mean safer"; 4 extrapolates from "I solved the hard part"; 5 extrapolates from the prestige of the word "majority." For each, the ❌/✅ pair below names the wrong intuition and replaces it with the correct one, and the added "why it persists" note diagnoses the faulty extrapolation so you can spot the same reasoning error when it appears in a new guise.

**Misconception 1: "If I hold the lock, I'm guaranteed to be the only one accessing the resource."**
❌ Wrong. Holding the lock means the lock service *granted* it to you and, *in the service's view*, you hold it. But your *belief* can lag reality: if you paused or were partitioned, your lease may have expired and been reassigned while you were oblivious, so another process may *also* believe it holds the lock and be accessing the resource.
✅ Right: holding the lock guarantees exclusion only *in the service's view*, not *at the resource in real time*. To guarantee real-time exclusion *at the resource*, you need a fencing token that the resource checks. The lock coordinates; the fence protects.
*Why it persists:* this misconception comes directly from single-machine intuition, where holding a mutex *does* guarantee you are alone, because the OS never gives your mutex away while you hold it. The distributed lock breaks that guarantee because the lock service *must* be able to reclaim leases (to survive crashed holders), and reclamation can happen while you are merely paused. The word "lock" imports the wrong intuition; think "revocable lease," not "mutex."

**Misconception 2: "A long enough lease TTL prevents the problem."**
❌ Wrong. No TTL is safely long enough. GC pauses can last many seconds or minutes under memory pressure; VM freezes can last minutes; partitions can last arbitrarily long. Any of these can exceed any TTL, causing the lease to expire while the holder is alive-but-frozen.
✅ Right: TTL is a liveness/overhead knob (how fast a crashed holder's lock is released, how often you renew), not a safety knob. Safety requires fencing, which works regardless of how long a holder pauses.
*Why it persists:* longer TTLs *do* make the failure rarer, so teams that lengthen the TTL observe fewer incidents and conclude the TTL "fixed" it. It didn't — it just pushed the failure further into the tail, where it is even harder to catch and even more surprising when it finally strikes. Rarer is not safer; a bug that fires once a year still corrupts data once a year, and now with a year of accumulated trust behind the false belief that it's solved.

**Misconception 3: "Fencing is only needed for exotic edge cases."**
❌ Wrong. The failure fencing prevents (a pause exceeding the lease) is *rare but inevitable* in any long-running system — GC pauses, VM migrations, and partitions happen. "Rare" is not "never," and when it happens without fencing, it corrupts data silently.
✅ Right: fencing is a *standard requirement* for correctness-critical locking, not an exotic add-on. The cost (remember and compare one number at the resource) is tiny; the benefit (eliminating the entire stale-actor bug class) is large. Fence by default for correctness.
*Why it persists:* the triggering events (multi-second GC pauses, VM freezes, partitions) are invisible in normal operation and absent from most test environments, so engineers who have never *witnessed* one underestimate their frequency. They are, however, routine at scale and over long uptimes — anyone who has operated large fleets has seen them. The "exotic" label reflects inexperience with production tails, not the actual rarity of the events.

**Misconception 4: "Fencing alone gives exactly-once — I don't need idempotency."**
❌ Wrong. Fencing rejects *lower* tokens but *accepts equal* ones. The legitimate holder's retry after a lost ack carries the *same* token, which fencing accepts, so a non-idempotent operation applies twice. Fencing stops stale actors, not duplicate delivery.
✅ Right: you need *both* fencing (for stale actors) and idempotency (for retries) to get effectively-once. Dedup operations by a unique request ID at the resource, in the same atomic step as the fencing check.
*Why it persists:* fencing is the harder, more impressive concept to grasp, so once someone masters it they feel they have solved "the distributed lock problem" and stop looking. Idempotency, by contrast, is a humbler and more familiar idea, easy to overlook as already-handled. But the two guard orthogonal doors — stale actor versus duplicate delivery — and mastering one does not close the other.

**Misconception 5: "Redlock (multiple Redis) is safe because it uses a majority."**
❌ Wrong. Majority acquisition across independent Redis instances improves *availability* (no single SPOF) but does *not* solve the fundamental problem — a holder can still pause and be superseded — and Redlock *additionally* relies on timing/clock assumptions that can be violated. It lacks a built-in fencing token.
✅ Right: for correctness, pair *any* lock (Redlock or otherwise) with a resource-checked fencing token, and prefer a consensus-backed service (etcd, ZooKeeper) whose monotonic revision/version gives a correct token and whose lock state survives failover. Redis-based locks suit best-effort/advisory use only.
*Why it persists:* "majority" is a genuinely powerful word from consensus, so borrowing it makes Redlock *sound* consensus-grade. But a majority of *independent, non-replicated* stores is not the same as a *replicated consensus log* — the former agrees only at acquisition time and relies on synchronized clocks to stay agreed, while the latter maintains a durably-ordered, monotonic history. The superficial resemblance to quorum masks the absence of the durable ordering that makes real consensus safe.

---

## 15. Summary

This summary compresses the file into a few paragraphs you can reread as a refresher; if you internalize nothing else, internalize the progression from "the problem" through "the fix" to "the complete recipe."

A **distributed lock** grants one process, across a cluster, exclusive access to a shared resource — the distributed analog of a mutex. It is specified by *safety* (at most one holder) and *liveness* (waiters eventually acquire; crashed holders' locks are released). Liveness is provided by **leases**: a lock is granted for a bounded TTL and must be renewed, so a crashed holder's lock is released automatically. But leases create the file's central hazard.

The **fundamental problem** is that a lock, by itself, is *unsafe* for correctness-critical resources. A holder can be *superseded without knowing it*: a GC pause, VM freeze, or partition stops it from renewing, so the lock service (correctly) expires its lease and grants the lock to another process — while the first, frozen or partitioned, still believes it holds the lock and can later act. This is the **GC-pause timeline**, and it produces a two-holders window in which both act, corrupting data. The problem is *fundamental* (FLP: crashed and paused are indistinguishable), so no lock-layer engineering — no TTL tuning, no clever protocol — eliminates it. **Clock skew** worsens it by distorting lease-expiry reasoning.

The fix is the **fencing token**: a monotonically increasing number issued with each grant, passed with every operation, and — crucially — checked *by the resource*, which remembers the highest token seen and rejects any lower one. This makes a stale holder's operations *harmless*: its old token is rejected regardless of what it believes or what the clocks say. Fencing works because it (1) moves the safety check to the *resource* (the only component in every operation's path), (2) uses a *counter*, not a *time*, so it's clock-independent, and (3) is a *ratchet* (highest only increases), permanently locking out lower tokens. The token comes from a consensus-backed service's monotonic **revision/version**, which guarantees monotonicity across the service's own failovers.

For full safety, combine fencing with **idempotency**: fencing rejects *stale* actors (lower tokens), while idempotency (dedup by request ID) makes the *legitimate* holder's retries (same token) safe against duplicate delivery. Together they give **effectively-once**. The three-layer model — *coordination* (lock), *stale-actor safety* (fencing), *retry safety* (idempotency) — is the design template; a gap at any layer is a class of bug left open.

The **Redlock debate** (Kleppmann vs. antirez) is the field's defining case study: its universal lesson is exactly this file's thesis — *any* lock used for correctness must be paired with a resource-checked fencing token. **Google Chubby** anticipated this with *sequencers* (fencing tokens) plus *lock-delay* (a weaker fallback for un-fenceable resources). **etcd** and **ZooKeeper** provide natural fencing tokens via revision/version and are the recommended consensus-backed backends; single-Redis and Redlock suit only best-effort/advisory use.

Zooming out, this file also completes a conceptual arc that ran through all of Phase 4. File 01 established that agreement is *possible* despite failures but *bounded* by impossibility (FLP) — you cannot reliably tell crashed from paused. Files 02 and 03 showed *how* to achieve agreement (Paxos, Raft) and, in doing so, introduced the monotonic-epoch device (ballot, term) to fence stale leaders *inside* the protocol. File 04 packaged agreement into usable services (locks, election, config) and surfaced the session-loss gap. This file confronts that gap head-on and resolves it by pushing the same epoch device *outside* the protocol, to the resource, as the fencing token. The arc is: impossibility → how to agree anyway → how to package agreement → how to *use* it safely against the residual impossibility. Fencing is the final move, the one that lets you build correct systems on top of the fundamentally-imperfect coordination the impossibility results guarantee you are stuck with.

Practically, the disposition this file should leave you with is a reflex. Whenever you are about to protect something with a distributed lock, a lease, or a leadership grant, immediately ask: "if the holder is stale, what stops its operation from taking effect?" If the answer is "nothing, but that's rare," you have found a bug. If the answer is "the resource checks a monotonic token," you are safe. That single reflexive question — asked at design time, every time — is the entire practical payload of this file, and it will protect you across locks, leases, replication, messaging, and every other place a fallible grant of authority meets a resource that must not be corrupted.

The one sentence to carry from this file, and from all of Phase 4: *the lock saying "you have it" is not enough — the resource must reject stale holders via a fencing token.* Coordination lives at the lock; safety lives at the resource. Fencing is the epoch/token pattern (Paxos ballot, Raft term, Zab epoch, etcd revision) generalized to protect *any* resource — the phase's recurring mechanism in its most general and consequential form. And per the phase's standing guidance: understand the mechanism deeply, then *deploy a battle-tested backend* rather than rolling your own.

---

## 16. Notation and quick reference

This section condenses the file into lookup tables and one-line rules you can consult without re-reading the prose. The most important single line is §16.2 (the fencing rule); the most important single table is §16.3 (the three-layer recipe); and the most important single question to carry into design work is in §16.5's checklist ("Is the resource correctness-critical? Then fence it, mandatory."). Everything else here is scaffolding around those three anchors.

### 16.1 Notation

| Symbol / term | Meaning |
| --- | --- |
| `token` / `t` | Fencing token: monotonic number issued per lock grant |
| `highest` | Highest fencing token the resource has accepted |
| TTL | Lease time-to-live (duration before expiry without renewal) |
| `Acquire(name, ttl)` | Request the lock; returns a grant with a fencing token |
| `Renew(token, ttl)` | Extend the lease; fails if superseded/expired |
| `Release(name)` | Voluntarily give up the lock |
| `Apply(token, reqID, op)` | Perform an operation on the resource with fencing + dedup |
| reqID | Unique request identifier for idempotent dedup |
| revision / version | Consensus-backed monotonic counter used as the token |

### 16.2 The fencing rule (one line)

```
Resource accepts operation  ⟺  token ≥ highest   (then: highest ← token)
Resource rejects operation  ⟺  token <  highest   (stale: superseded)
```

### 16.3 The three-layer safety recipe

| Layer | Question | Mechanism | Enforced by |
| --- | --- | --- | --- |
| 1. Coordination | Who should act? | Lock + lease + renewal | Lock service |
| 2. Stale-actor safety | Is this actor current? | Fencing token | **Resource** |
| 3. Retry safety | Did we already do this? | Idempotency / dedup | Resource |
| All three | — | Lock + fence + idempotency | = effectively-once |

### 16.4 Backend quick reference

| Backend | Token source | Safe for correctness? |
| --- | --- | --- |
| etcd (Raft) | key mod-revision | Yes (+ fencing) |
| ZooKeeper (Zab) | znode version / czxid | Yes (+ fencing) |
| Chubby (Paxos) | sequencer (generation #) | Yes (sequencers) |
| Single Redis | none built-in | No |
| Redlock (multi-Redis) | none built-in | No (Kleppmann) |

### 16.5 Decision checklist

| If... | Then... |
| --- | --- |
| Resource is correctness-critical | Fence it (mandatory) |
| Resource can't check tokens | Put fencing in a sole-path gateway, or use Chubby-style lock-delay (weaker) |
| Operations are non-idempotent | Add request-ID dedup alongside fencing |
| Need failover-safe locks | Use consensus-backed backend (etcd/ZooKeeper) |
| Only avoiding redundant work | Advisory lock (Redis) acceptable, no fencing needed |
| Choosing a TTL | Tune for liveness/overhead; fence for safety separately |

### 16.6 The one-sentence takeaway

> **A distributed lock is never safe by itself: the lock coordinates, but the *resource* must reject stale holders via a monotonic fencing token — and for full safety, pair fencing (stale actors) with idempotency (retries) to achieve effectively-once.**

### 16.7 The reflex to build

Whenever you protect a resource with a lock, lease, or leadership grant, ask one question at design time:

```
"If the holder is STALE (paused/partitioned/demoted without knowing),
 what stops its operation from taking effect at the resource?"

  answer = "nothing, but that's rare"      → BUG (fence it)
  answer = "the resource checks a token"    → SAFE
```

That single reflexive question is the practical distillation of this entire file. Asked every time, at design time, it will protect you not only in distributed locking but in leader-based replication, message processing, cache coherence, schema migration, and every other setting where a fallible grant of authority meets a resource that must not be corrupted. The mechanism (a monotonic token checked at the resource) is always the same; only the names change. Learn the reflex, and you have learned the transferable core of Phase 4.

### 16.8 Cross-references within Phase 4

For quick navigation, the fencing token in this file corresponds to: the *ballot number* in Paxos (file 02), the *term* in Raft (file 03), and the *epoch / znode version / etcd revision* in coordination services (file 04). The *impossibility* that makes fencing necessary — the inability to distinguish a crashed process from a merely-slow one — is established in the consensus-problem file (file 01) via FLP. If any part of this file's argument feels ungrounded, those files supply the foundations; this file is where their common mechanism is finally turned outward to protect arbitrary resources.
