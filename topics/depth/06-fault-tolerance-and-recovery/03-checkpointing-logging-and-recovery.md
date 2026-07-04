# 03 — Checkpointing, Logging, and Recovery

> **Mental model:** Think of a durable system as a careful accountant who never trusts memory. Before the accountant *does* anything — before moving money between ledgers, before erasing a pencil mark — they first write down, in permanent ink, in a bound journal, exactly what they are *about* to do. The journal is append-only: pages are never torn out, entries are never rewritten. If the office burns down and the accountant loses their entire mental picture of the books, they can rebuild every balance from scratch simply by replaying the journal from the beginning. That journal is the **write-ahead log**, the append-only ink is **durability via fsync**, and replaying it after a fire is **recovery**. The whole discipline of checkpointing, logging, and recovery is the study of how to make a system that can lose everything volatile and still wake up believing exactly what it believed the instant before it died.

> **A second analogy:** Now imagine you must photograph a bustling city at a single instant to prove the total amount of money in it — but you have no synchronized clock, no drone that can capture the whole city at once, and only a fleet of local photographers who can each snap their own street and note which armored trucks (messages) are currently driving between streets. If two photographers snap at slightly different times, a truck full of cash might get counted twice (once at the bank that already sent it, once at the bank that received it) or vanish entirely (sent but not yet arrived, photographed by neither). The art of taking a *consistent global snapshot* — the **Chandy-Lamport algorithm** — is the art of coordinating these local photographers with special "marker" flares so that the assembled mosaic is a picture the city *could* have been in, with every dollar counted exactly once, even though the city was never actually frozen at any single moment.

### Prerequisites

- **Processes, state, and volatile vs. non-volatile memory** — the distinction between what is lost on a crash (RAM, CPU registers, unflushed OS page cache) and what survives (data physically written to stable storage).
- **The crash-stop / fail-recover failure model** — a node halts abruptly and later restarts with only its durable state intact; it does not behave maliciously (that is the Byzantine model, out of scope here).
- **Basic concurrency primitives** — mutexes, channels, goroutines, and the notion of a data race, since the reference code is written in idiomatic Go.
- **Messages and channels between processes** — the idea that distributed processes communicate only by sending and receiving messages, and that a channel may be **FIFO** (order-preserving) or not.
- **Happened-before / causality** (Lamport's relation `→`) — a partial order over events used to reason about which events could have influenced which others.
- **Transactions and atomicity at a high level** — the "all or nothing" property that logging is designed to guarantee across crashes.

### Builds toward

- **Consensus and replicated state machines** (see file `02`) — every serious consensus implementation (Raft, Multi-Paxos, ZAB) is built on a durable log plus snapshots; the ideas here are the storage substrate beneath agreement.
- **Two-phase and three-phase commit** — atomic commit protocols rely on write-ahead logging to remember votes and decisions across coordinator or participant crashes.
- **Exactly-once stream processing** — systems like Apache Flink use a distributed-snapshot variant of Chandy-Lamport to checkpoint entire dataflows and recover with exactly-once semantics.
- **Partitioning and rebalancing** (see file `04`) — moving a shard between nodes is fundamentally a snapshot-transfer-plus-log-tail-replay problem.
- **Resilience patterns** (see file `01`) — retries, idempotency, and bounded recovery time all depend on the durability and recoverability guarantees established here.

This chapter sits at the intersection of two worlds that are usually taught separately: the *single-node* discipline of database durability (WAL, ARIES, buffer-management policies) and the *multi-node* discipline of distributed snapshots (consistent cuts, Chandy-Lamport, message logging). We deliberately treat them together, because they are two answers to the same question — *how do I capture enough state, durably and consistently, that I can reconstruct a valid past after a failure?* The single-node case worries about torn writes and buffer eviction; the distributed case worries about the impossibility of a global instant. But both revolve around the same three verbs: **log**, **checkpoint**, and **recover**.

A word on how to read this chapter. The prose is dense by design, because the subject rewards careful, slow reading over skimming — a single overlooked ordering constraint (log before apply, snapshot before truncate, fsync before ack) is the difference between a correct system and a corrupt one. Where a concept has both an intuitive analogy and a formal definition, both are given, and you should let them reinforce each other: the analogy for a durable mental model, the formalism for the precision needed to implement correctly. The worked examples and traces are not decoration; they are where abstract rules become concrete steps, and working through them by hand is the single highest-leverage activity for genuine understanding. Finally, the code is idiomatic and race-free and meant to be *run* — the reference key-value store in §7 compiles and recovers from a simulated crash, and building on it (per the exercises in §13) is how the ideas move from your short-term memory into your engineering instincts.

---

## 1. What is it?

Checkpointing, logging, and recovery together form the discipline of *surviving failure by capturing enough durable, consistent state to reconstruct a valid past*. The twelve subsections below build this discipline in two arcs. The first arc (§1.1–§1.8) is single-node: durability and the crash model, the write-ahead-logging golden rule, the redo/undo duality and the buffer-policy matrix that dictates it, checkpoints and the ARIES recovery phases, snapshots, log compaction, and the unifying snapshot-plus-replay recovery recipe. The second arc (§1.9–§1.12) is distributed: the impossibility of a global instant and the consistent-cut concept that replaces it, the Chandy-Lamport snapshot algorithm, the coordinated-versus-uncoordinated checkpointing spectrum and the domino effect, and message logging with its determinants and piecewise-deterministic replay. The two arcs are deliberately taught together because they are two answers to one question, and the connections between them (both use "snapshot," both use idempotent "replay," both place a durability barrier before an irreversible action) are among the most illuminating ideas in the chapter.

### 1.1 Durability and the crash-recovery model

Durability is the foundation on which every other idea in this chapter rests, so it is worth defining with care. Durability is the promise that once a system has *acknowledged* a change to a client, that change will survive any subsequent crash of the process, the operating system, or (with the right hardware) the power supply. It is the "D" in ACID, and it is deceptively hard because between your application and the spinning platter (or flash cell) sits a tower of caches: the language runtime's buffers, the C library's `stdio` buffer, the operating system's page cache, the disk controller's write-back cache, and the on-device cache of the SSD itself. Data can linger, unwritten, in any of these layers, and a crash at the wrong instant loses whatever had not yet reached *stable storage* — the technical term for a medium that survives the failures you care about.

The **crash-recovery model** (also called fail-recover) frames the problem precisely. A process executes normally until, at an arbitrary and unannounced moment, it *crashes*: its volatile state (RAM, registers, unflushed caches) evaporates instantly and completely. Later, the process *recovers*: it restarts and can read back whatever it had previously forced to stable storage, but nothing else. Crucially, a crash can happen at *any* instruction boundary — in the middle of updating a data structure, halfway through writing a record, between deciding to do something and actually doing it. Recovery code must therefore be correct no matter where the guillotine fell. This "correct under arbitrary interruption" requirement is the source of nearly every subtlety in this chapter.

It is important to distinguish the crash-recovery model from its neighbors, because each demands different machinery. The *crash-stop* model assumes a crashed process never returns — recovery is someone else's problem (a replica takes over), and the techniques are replication and failover rather than logging and replay. The *crash-recovery* model, our focus, assumes the process *does* come back and must rebuild its own state from durable storage. The *Byzantine* model assumes processes can behave arbitrarily, even maliciously, sending contradictory messages — a far harsher setting requiring cryptographic and voting-based defenses that are out of scope here. And the *fail-slow* or *gray failure* model assumes processes do not crash cleanly but degrade (a disk that takes ten seconds per write, a network that drops 30% of packets), which is arguably the hardest of all because there is no clean "it's dead" signal to trigger recovery. This chapter lives squarely in crash-recovery, and every design choice — logging, checkpointing, replay — is tailored to "the process died abruptly and now must reconstruct itself."

A final framing point: the crash-recovery model treats a crash as *instantaneous and total* loss of volatile state, which is a deliberate simplification. Real crashes can be messier — a failing power supply might corrupt a few in-flight writes before the machine dies, a kernel panic might flush some buffers and not others — but the beauty of designing to the clean model is that a design correct under "lose everything volatile at an arbitrary instant" is automatically correct under these messier realities, provided your durability barriers and checksums are honest. This is why the model is worth taking literally: it is the worst plausible case for volatile-state loss, and surviving it means surviving the rest.

The engineering response to this model is a division of state into two categories. *Volatile* working state (an in-memory hash map, a page cache, computed indexes) is fast but ephemeral and may be freely lost. *Durable* state (the log, checkpoints, snapshots) is slower to write but is the ground truth from which everything volatile can be reconstructed. The central design tension of the entire chapter is that making state durable requires expensive synchronous writes to stable storage (`fsync`), while keeping the system fast requires doing as few of those as possible. Every technique that follows — WAL, group commit, checkpoints, log compaction — is ultimately a strategy for getting strong durability guarantees while paying the `fsync` tax as rarely as possible.

It is worth pausing on *what precisely* is lost in a crash, because imprecise mental models here breed subtle bugs. The CPU registers and the entire process heap vanish, of course. But so does anything sitting in the language runtime's I/O buffers (Go's `bufio.Writer`, Python's file buffers), anything in the C library's `stdio` buffers, and — the part people forget — anything in the *operating system's* page cache that has not yet been written back to the device. A plain `write()` system call succeeds the instant the bytes are copied into the kernel's page cache; the kernel writes them back to the device lazily, on its own schedule, unless you force the issue. This is why "my program wrote the file and got no error" is *not* the same as "the data survived the power cut." The `fsync` (or `fdatasync`) call is the barrier that forces the page cache down to the device and, on well-behaved hardware with write barriers enabled, past the device's own volatile cache onto truly stable media.

A further subtlety is that different failures require different notions of "stable." Stable-against-process-crash is easy: even a plain `write()` survives, because the OS page cache outlives the process. Stable-against-OS-crash requires `fsync`, because the page cache dies with the kernel. Stable-against-power-loss requires `fsync` *plus* honest hardware (write barriers, battery-backed or capacitor-backed caches, no lying firmware). Stable-against-disk-destruction requires *replication to another machine*, which no amount of local `fsync` can provide. Throughout this chapter, when we say "durable" we mean at least stable-against-OS-crash-and-power-loss on a single node, and we treat cross-machine durability as the separate concern of replication (§4.3). Being explicit about which failure you are defending against is the first step to not over- or under-engineering your durability story.

### 1.2 Write-Ahead Logging (WAL) — the golden rule

Write-Ahead Logging is the single most important idea in crash recovery, and it can be compressed into one imperative: **log the intention before you perform the action.** Before a system mutates its durable data structures (the "database proper", the heap pages, the on-disk B-tree), it first appends a description of that mutation to a sequential, append-only log and forces that log record to stable storage. Only *after* the log record is durable is the system permitted to apply the change to the actual data, and only after the log record is durable may it acknowledge success to the client. The log is written *ahead of* the data — hence the name.

The golden rule is so simple to state that its power is easy to underestimate, so it is worth pausing to appreciate that this single ordering constraint is what makes crash recovery *possible at all*. Without it, a crash leaves you guessing about the relationship between the log and the data; with it, the log is guaranteed to be an authoritative, complete record of everything the data might reflect. Every recovery algorithm in this chapter, and every production database, ultimately reduces to "trust the log, reconcile the data to match it" — and that reduction is only valid because the golden rule guarantees the log is never behind the data. Internalize this rule above all others: it is the load-bearing wall of the entire edifice.

> **Formal definition (the WAL invariant):** For every update `u` that modifies durable data page `p`, let `LSN(u)` be the log sequence number of the log record describing `u`, and let `flushLSN` be the highest LSN that has been forced to stable storage. Then the system maintains the invariant that page `p` may be written to stable storage only when `flushLSN ≥ LSN(u)` for every update `u` reflected in the on-disk image of `p`. Equivalently: *the log record describing a change must reach stable storage no later than the changed data page itself.* A stricter commit-time corollary adds: *before a transaction `T` is reported committed, the log record marking `T`'s commit must be on stable storage.*

Why does this ordering rescue us? Because it guarantees that the log always contains *at least as much* information as the data files. If we crash after logging but before applying, recovery finds the intention in the log and can *redo* the missing application. If we crash after logging and after applying, recovery may redo it again harmlessly (application is made idempotent via LSN comparison). What can *never* happen under WAL is the catastrophic case where the data files reflect a change that the log knows nothing about — because that would leave a mutation the recovery process cannot see, understand, or undo. The golden rule turns "we crashed at an unknown instant" from an unbounded horror into a bounded, replayable, deterministic cleanup.

A subtle but essential consequence is that the log records must be **self-describing and self-validating**. Each record typically carries an LSN, a length, a type, the identity of what it touches, the payload (the new value, or before/after images), and a **checksum** (e.g., CRC32C) computed over the record's bytes. The checksum lets recovery detect a **torn write** — a record that was only partially flushed when the crash hit — and stop replay at the last intact record rather than feeding garbage into the state machine. Without checksums, a partial trailing record is indistinguishable from a valid one, and recovery can corrupt the very state it is trying to restore.

The commit-time corollary deserves special emphasis because it is where WAL earns its keep for *transactional* systems. When a transaction spans multiple updates, the individual update records may be flushed lazily, but the moment we tell the client "committed," a special **commit record** for that transaction must be on stable storage. This single, cheap, sequential log flush is what makes the whole transaction atomic and durable: if the commit record is present at recovery time, redo will reconstruct all of the transaction's effects (even those whose data pages never reached disk); if the commit record is absent, the transaction is treated as a loser and undo will erase any partial effects that leaked to disk. The commit record is thus the atomic "flip" that turns a set of tentative changes into a permanent, all-or-nothing fact — and because it is a single append to a sequential log rather than a scatter of random data-page writes, it is far cheaper than forcing the data itself. This is the mechanical reason a no-force policy is so much faster than a force policy: commit becomes one log flush instead of many page flushes.

Finally, note that WAL is not merely a database technique; it is a *universal* pattern for making any stateful operation crash-safe. Filesystems journal metadata changes with exactly this discipline. Message queues persist messages to a log before acknowledging producers. Configuration stores log changes before applying them. Even the humble "write to a temp file then rename" idiom is WAL in miniature: the temp file is the durable intention, the rename is the atomic apply. Recognizing WAL as a pattern rather than a database feature lets you apply it wherever you have the shape "I must survive a crash at any instant while mutating durable state" — which is astonishingly often.

### 1.3 Redo logging vs. undo logging

Logging comes in two fundamental flavors distinguished by *what* they record and *which direction* recovery moves. **Redo logging** records the *new* values (or an operation sufficient to reproduce them). Its purpose is to reapply committed changes that had not yet reached the data files at crash time — recovery moves *forward*, re-executing the tail of the log to bring the data up to date. Redo requires that committed changes be discoverable in the log; it does not require that uncommitted changes be absent from the data files as long as they can be redone-or-ignored appropriately. Pure redo pairs naturally with a **no-steal** buffer policy (see §1.4), where uncommitted data never reaches disk, so there is nothing to undo.

**Undo logging** records the *old* values (the before-images). Its purpose is to roll back the effects of transactions that had *not* committed at crash time but whose dirty data had already leaked to the data files — recovery moves *backward*, restoring the pre-transaction state. Undo requires the before-image so it can reverse a partial change; it pairs naturally with a **force** policy where committed changes are guaranteed on disk (so nothing committed needs redoing) but uncommitted changes may have been flushed (so they need undoing). Undo logging enables the desirable **steal** policy — evicting uncommitted dirty pages to free buffer space — because the log holds the antidote.

Real systems, and ARIES in particular, use **combined redo/undo logging**: each record carries *both* the before-image (for undo) and the after-image (for redo), or enough information to compute both. This is the most flexible combination and is what enables the powerful **steal + no-force** policy — the best combination for performance, because it lets the buffer manager evict dirty uncommitted pages whenever it likes (thanks to undo) and defer flushing committed pages indefinitely (thanks to redo). The cost is that you must maintain and log both directions of every change, but the throughput and buffer-flexibility benefits are so large that virtually every production database chooses this path.

One more framing before the example: the words "redo" and "undo" describe the *direction of correction*, and it helps to bind them to a physical picture. Redo is like a construction crew returning to a half-finished building and *completing* the work the blueprints (the log) specify — moving the world forward to where it was supposed to be. Undo is like a demolition crew *reversing* unauthorized construction that was started but never approved — moving the world backward to erase what should not have persisted. ARIES employs both crews in sequence: first the construction crew rebuilds everything the log describes (repeat history), then the demolition crew tears down the parts belonging to transactions that never got final approval (undo losers). Holding this two-crew picture makes the otherwise abstract three-phase algorithm concrete and memorable.

> **Worked micro-example.** Suppose transaction `T` sets `x` from `10` to `20`. A pure-redo record says `LSN=42: REDO x=20 (txn=T)`. A pure-undo record says `LSN=42: UNDO x=10 (txn=T)`. A combined record says `LSN=42: x: before=10 after=20 (txn=T)`. If we crash *before* `T` commits but *after* `x=20` reached disk, only the undo/combined record can restore `x=10`. If we crash *after* `T` commits but *before* `x=20` reached disk, only the redo/combined record can restore `x=20`. The combined record survives both scenarios, which is exactly why ARIES uses it.

The choice between redo and undo is one of the most consequential in single-node recovery, so it rewards careful understanding rather than memorization. A useful way to build intuition is to notice that redo and undo answer two *opposite worries*, and each buffer policy exposes you to exactly one (or both) of them. The redo worry is "a committed change might not be on disk yet" — it exists whenever you allow no-force. The undo worry is "an uncommitted change might already be on disk" — it exists whenever you allow steal. If you forbid both (no-steal + force), you have neither worry and need no log at all for crash recovery (though you still lose the performance benefits and you still need a log for other purposes like replication and PITR). The moment you relax either constraint for performance, the corresponding worry appears and the corresponding log direction becomes mandatory. This is why the choice of logging is not an independent design decision but a *forced consequence* of the buffer-management choices you make to go fast.

There is also a determinism dimension that distinguishes *physical*, *logical*, and *physiological* logging, which real systems must choose among. Physical logging records raw before/after byte images of pages — simple and robust to redo, but bulky. Logical logging records the *operation* ("insert row R into table T") — compact, but redo must be perfectly deterministic and idempotent, which is hard across page splits and index maintenance. Physiological logging (the ARIES choice) is a pragmatic hybrid: "physical to a page, logical within it" — it logs which page changed and a logical description of the change within that page, capturing most of the compactness of logical logging while keeping redo tractable. The reference code in this chapter uses a simple logical-style record ("set key to value") because our state is a flat map with idempotent overwrites, but production storage engines wrestle constantly with this physical-vs-logical tradeoff.

### 1.4 The steal/no-steal × force/no-force policy matrix

Whether you need undo, redo, both, or neither is *dictated* — not by taste, but by two orthogonal decisions the buffer manager makes about when dirty pages move between the volatile buffer pool and stable storage. These are the **steal** and **force** policies, and understanding the 2×2 matrix they form is the deepest single insight in single-node recovery.

The **steal / no-steal** axis governs *uncommitted* data. Under a **steal** policy, the buffer manager is allowed to evict ("steal") a dirty page belonging to an *uncommitted* transaction, writing it to disk to reclaim buffer space. This is great for memory pressure but means uncommitted changes can pollute the data files — so if that transaction later aborts or the system crashes before it commits, you must be able to **undo**. Under a **no-steal** policy, dirty pages of uncommitted transactions are pinned in the buffer and never written to disk until the transaction commits — so no uncommitted change is ever on disk, and **no undo is ever needed**, at the cost of potentially large buffer requirements.

The **force / no-force** axis governs *committed* data. Under a **force** policy, all of a transaction's dirty pages are forced (flushed) to disk *before* the commit is acknowledged. This guarantees committed data is on disk, so **no redo is ever needed** — but it turns every commit into a flurry of random page writes, which is slow. Under a **no-force** policy, committed changes may live only in the log (and volatile buffers) at commit time, flushed lazily later; this makes commits cheap (one sequential log flush instead of many random page flushes) but means a crash can lose committed-but-unflushed pages, so you must be able to **redo** them from the log.

| Buffer policy          | Uncommitted data on disk? | Committed data on disk at commit? | Undo needed? | Redo needed? | Notes                                                        |
| ---------------------- | ------------------------- | --------------------------------- | ------------ | ------------ | ----------------------------------------------------------- |
| No-steal + Force       | No                        | Yes                               | No           | No           | Simplest recovery, worst runtime (huge buffers + slow commit) |
| No-steal + No-force    | No                        | Maybe not                         | No           | **Yes**      | Redo-only; large buffers but cheap commits                    |
| Steal + Force          | Maybe                     | Yes                               | **Yes**      | No           | Undo-only; flexible buffers but slow commits                  |
| Steal + No-force       | Maybe                     | Maybe not                         | **Yes**      | **Yes**      | ARIES choice: best runtime, most complex recovery            |

The punchline is that the *most desirable runtime policy* (steal + no-force) is precisely the one that requires *both* undo and redo logging, and this is not a coincidence — it is why ARIES, the canonical industrial recovery algorithm, is designed around combined logging. The matrix also demystifies a lot of folklore: "why does my database need a log at all?" is answered by "because it uses no-force, so committed data may not be on disk, so it needs redo." And "why does the log store old values too?" is answered by "because it uses steal, so uncommitted data may be on disk, so it needs undo."

A helpful way to remember the matrix is to associate each policy with the *problem it optimizes*. No-steal optimizes recovery simplicity at the cost of memory: you must keep every uncommitted transaction's dirty pages pinned in RAM until it commits, which caps the size and duration of transactions you can support (a long transaction touching many pages could exhaust the buffer pool). Force optimizes recovery simplicity at the cost of commit latency: every commit becomes a burst of random I/O to scatter the transaction's pages across the disk, which is exactly the access pattern spinning disks (and, to a lesser degree, SSDs) handle worst. Steal frees you from the memory cap by letting the buffer manager reclaim space whenever it wants; no-force frees you from the commit-latency cost by turning commit into a single sequential log append. The combined steal + no-force policy therefore optimizes *both* runtime costs — and pays for it once, in recovery complexity, which you amortize because crashes are rare and normal operation is constant.

This asymmetry — pay a rare, one-time cost (complex recovery) to eliminate a constant, per-operation cost (slow commits, pinned memory) — is a recurring theme in systems design and a large part of why the theory in this chapter is worth mastering. Beginners often optimize for the code they can most easily reason about (no-steal + force, no log needed) and are baffled that production databases do something so much more complicated. The answer is always the same: the complicated thing is complicated *only in the rare recovery path*, and it is dramatically faster *in the common path that runs billions of times*. Good systems engineers learn to happily accept complexity in cold paths to buy simplicity and speed in hot ones.

### 1.5 Checkpoints (sharp vs. fuzzy) and the ARIES phases

Checkpoints are the mechanism that keeps recovery *bounded*, and understanding them requires appreciating the problem they solve. If recovery replayed the log from the very beginning of time, restart would take longer the older the system got — an unacceptable, unbounded cost. A **checkpoint** bounds recovery work by periodically recording a marker in the log that says, in effect, "everything before here is already reflected in a known-good on-disk state, so recovery need not go back further than this point." Checkpoints come in two styles. A **sharp (consistent) checkpoint** quiesces the system: it stops accepting new work, flushes *all* dirty buffers to disk, writes a checkpoint record, and resumes. It is simple and produces a clean line, but the stall (potentially seconds of frozen service) is often intolerable. A **fuzzy checkpoint** avoids the stall by *not* quiescing: it records metadata — which transactions are active and which pages are dirty — while the system keeps running, accepting that the on-disk image at checkpoint time is inconsistent, and relying on the subsequent redo/undo passes to reconcile it.

ARIES (Algorithms for Recovery and Isolation Exploiting Semantics, Mohan et al., 1992) is the industrial gold standard, and it runs recovery in **three phases**. **(1) Analysis** scans forward from the last checkpoint to reconstruct two structures: the *transaction table* (which transactions were in-flight at the crash, and thus are "losers" that must be undone) and the *dirty page table* (DPT: which pages had un-flushed changes, keyed by the earliest LSN — `recLSN` — that dirtied them, telling redo where to start). **(2) Redo** scans forward from the smallest `recLSN` in the DPT and *repeats history*: it reapplies *every* logged change (even those of losers) to any page whose on-disk `pageLSN` is less than the record's LSN, restoring the exact state as of the crash. **(3) Undo** scans backward, rolling back the losers, and — crucially — writes **Compensation Log Records (CLRs)** describing each undo action.

CLRs are one of ARIES's most elegant inventions. Naïvely, if you crash *during* undo, you might re-undo already-undone work on restart. A CLR is a redo-only log record that records the undo it just performed and carries an `UndoNextLSN` pointer to the next thing that still needs undoing. Because CLRs are themselves logged and never undone, a crash mid-undo simply resumes from where the CLRs left off — undo becomes idempotent and bounded. Every log record in ARIES carries a monotonically increasing **LSN**, every page stores the `pageLSN` of the last change applied to it (enabling the "is this change already applied?" test that makes redo idempotent), and the DPT's `recLSN` values keep the redo scan from starting further back than necessary. Together these give ARIES its defining properties: it *repeats history* to reach the crash state, then selectively undoes losers, and it is correct even across repeated crashes during recovery itself.

The "repeat history" principle deserves a moment of appreciation because it is counter-intuitive and profound. During redo, ARIES reapplies *every* logged change since the redo start point — including the changes of transactions that were *not* committed and will shortly be undone. Why redo work you are about to undo? Because it makes the on-disk state *exactly* match the state at the moment of the crash, which turns undo into a well-defined, uniform operation: instead of guessing which partial effects reached disk and which did not, redo first restores the precise crash state, and only then does undo peel back the losers cleanly using their before-images and CLRs. This uniformity is what lets ARIES support fine-grained locking, partial rollbacks (rolling back to a savepoint rather than the whole transaction), and nested rollbacks — all of which would be intractable if redo tried to be "smart" about skipping loser transactions. The mantra "repeat history, then undo losers" is the single sentence that captures the whole algorithm.

The `pageLSN` test is the quiet workhorse that makes all of this idempotent and therefore crash-safe *during recovery*. Before redo reapplies a logged change to a page, it compares the record's LSN against the page's stored `pageLSN`: if `record.LSN ≤ pageLSN`, the change is already reflected in the page (it reached disk before the crash) and redo skips it; otherwise redo applies it and stamps the page with the record's LSN. This one comparison means redo can be re-run any number of times and always converges to the correct state, so a crash in the middle of recovery is a non-event — restart, and redo simply skips the changes it already applied. The same idempotence-via-LSN idea appears in replicated logs (a follower skips entries it has already applied) and in the reference key-value store's overwrite semantics; it is one of the most transferable ideas in the entire chapter.

### 1.6 Snapshots

A **snapshot** is a self-contained, point-in-time copy of a system's state that recovery can load directly, without replaying the log that preceded it. Where a checkpoint is a *marker* in the log ("recovery may start here"), a snapshot is often the *full materialized state* at that point, so that recovery does not even need the pre-snapshot log to exist. In practice the two blur together: a "checkpoint" in Raft or Flink or Redis frequently *is* a full state snapshot plus a note of the log position it corresponds to. The essential value of a snapshot is that it lets you **truncate** (discard) all log entries older than the snapshot, because their cumulative effect is captured in the snapshot itself — this is what keeps the log from growing without bound.

Snapshots can be **synchronous** (stop the world, serialize state, resume) or **asynchronous / copy-on-write** (fork or mark pages copy-on-write so the live system keeps mutating while a consistent frozen image is written out in the background). The copy-on-write technique — used by Redis's `fork()`-based RDB save, by LSM-tree storage engines, and conceptually by fuzzy checkpoints — lets a system take a consistent snapshot with minimal pause: the child process (or the frozen page set) sees the state as it was at fork time, while the parent continues, and the OS lazily duplicates only the pages that get modified. This is the single-node analogue of the distributed challenge we hit later: *how do you photograph a moving target without stopping it?*

In the distributed setting, "snapshot" takes on a second, deeper meaning: a **consistent global snapshot** across many processes and the channels between them (§1.9). The word is the same, but the difficulty explodes, because there is no single machine, no single clock, and no way to freeze every node at one instant. Much of the rest of this chapter is about reconciling these two meanings: the local snapshot (easy, just serialize memory) and the global snapshot (hard, requires an algorithm like Chandy-Lamport to assemble local snapshots into a globally consistent whole).

A practical concern with any snapshot is *how you serialize the state without the snapshot itself becoming a torn-write hazard*. A large snapshot written naïvely over the previous one is at risk if a crash strikes mid-write: you could be left with a file that is neither the old snapshot nor the new one, but a corrupt hybrid — and if that file is the only durable record, you have lost everything. The universal remedy is the same atomic-install idiom used for any critical file replacement: write the new snapshot to a temporary file, `fsync` it, `fsync` its containing directory, and then `rename` it over the old snapshot (rename being atomic on POSIX filesystems). This guarantees that at every instant the authoritative snapshot file points at either the complete old image or the complete new one, never a torn mixture. The reference program in §7 uses exactly this pattern, and it is worth treating as a reflex: *never overwrite a critical file in place; always write-temp-then-rename.*

Snapshots also raise a consistency question even on a single node: if the state is mutating while you serialize it, you may capture a torn *logical* image (e.g., you copied key A after a transfer but key B before it, capturing money in neither or both). The single-node analogue of a consistent cut is to snapshot under a lock (stop-the-world, simple but pausing) or via copy-on-write (fork the address space or mark pages COW so the serializer sees a frozen logical instant while the live process continues). Redis's fork-based RDB save and LSM-tree immutable memtables are production examples of the copy-on-write approach; the fuzzy checkpoint of §1.5 is the database's answer to the same problem. In every case, the goal is identical: capture a *logically consistent* image, whether by pausing, by copy-on-write, or by reconciling an inconsistent raw image with subsequent redo/undo.

### 1.7 Log compaction and truncation

An append-only log grows forever unless something removes old entries, and unbounded growth eventually exhausts disk and makes recovery replay unbearably slow. Two related mechanisms tame it. **Truncation** discards a *prefix* of the log whose effects are already captured elsewhere — typically everything before the most recent snapshot/checkpoint, since replaying the snapshot plus the log *tail* reproduces the same state as replaying the whole log. Truncation is safe precisely because of the snapshot invariant: `state = load(snapshot) then replay(log entries after snapshot)`.

**Compaction** is a subtler operation that rewrites the log to retain only the *latest* value for each key, discarding superseded intermediate values. If a key `k` was set to `1`, then `2`, then `3`, a compacted log keeps only `k=3`; the earlier records are redundant because recovery only cares about the final state, not the history. Kafka's *log compaction* mode is the canonical example: it guarantees that the log retains at least the last known value for every key, turning an unbounded event log into a bounded changelog suitable for restoring state. Compaction must handle **deletions** carefully via **tombstones** — special records that say "key `k` was deleted." A tombstone must be retained long enough for all consumers/replicas to observe the deletion, then may itself be garbage-collected, otherwise a naïve compaction would simply drop the delete and the key would appear to resurrect.

The interplay between compaction, tombstones, and readers/replicas is a rich source of correctness bugs. Retain a tombstone too briefly and a lagging replica that missed the delete will forever believe the key still exists (a *zombie* record); retain everything forever and you have not compacted at all. Systems therefore define a tombstone-retention window (e.g., Kafka's `delete.retention.ms`) that must exceed the maximum tolerable replica lag. The general principle — *retain the minimum information sufficient to reconstruct the current state for the slowest legitimate reader* — recurs throughout distributed storage, and getting the retention window wrong is one of the most common operational footguns in log-structured systems.

Compaction interacts with the redo/replay model in a way that is worth making explicit: compaction is only sound when replay semantics are *last-write-wins per key*, because compaction discards all but the latest value and trusts that replaying only the survivors yields the same final state. If your operations are *not* last-write-wins — for example, "append to a list" or "increment a counter" — then naïvely keeping "only the latest record per key" would lose intermediate operations and corrupt the result. Such operations require either a different compaction strategy (fold the operations into a single materialized value, then store that value as a `SET`) or no compaction at all (rely on periodic snapshots instead). This is another instance of the recurring theme that *the compaction/recovery machinery you can use is dictated by the algebra of your operations*: idempotent overwrites permit the simplest, most aggressive compaction, while non-idempotent or order-dependent operations demand more care. The reference store's `SET`/`DEL` operations are last-write-wins by construction, which is exactly why its compaction (§5.4) is a simple fold.

### 1.8 Replay recovery: snapshot + log tail

The unifying recovery recipe across virtually all durable systems is: **load the latest snapshot, then replay the log entries recorded after that snapshot, in order, applying each to the in-memory state.** This single sentence describes how PostgreSQL performs crash recovery, how Raft restores a follower, how Flink restarts a failed job, and how Redis reloads after a restart. The snapshot provides a bounded starting point; the log tail provides the exact sequence of changes needed to roll forward from that point to the moment of the crash. Because the log is append-only and ordered, and because each apply is made idempotent (via LSN/`pageLSN` comparison or via operations that are naturally idempotent), replay is deterministic: given the same snapshot and the same log tail, recovery always reconstructs exactly the same state.

Idempotency of replay is what makes crashing *during* recovery survivable — a property easy to overlook. If the machine dies while replaying, restart begins again from the same snapshot and replays the same tail; any change already applied before the second crash is re-applied harmlessly because the LSN test skips it, and any change not yet applied is applied for the first time. This is the same insight that makes ARIES's "repeat history" phase safe and that makes CLRs work. The general rule is: **recovery must be a deterministic, idempotent function of durable state alone**, so that it converges to the correct answer no matter how many times it is interrupted and restarted. This property is so central that it is worth adopting as a design mantra: whenever you write recovery code, ask "if this is killed halfway and restarted, does it still reach the correct state?" — and if the answer is not an unqualified yes, the code is not yet correct.

There is a common trap here worth flagging: recovery that reads external, non-durable, or non-deterministic inputs violates the "function of durable state alone" rule and becomes unrepeatable. If your replay logic consults the current wall-clock time, queries a remote service, or depends on the order in which files happen to be listed by the OS, then two runs of recovery over the same durable state can diverge — and a crash mid-recovery can leave the system in a state neither run would have produced. The discipline is strict: recovery may read *only* the snapshot and the log, and every non-deterministic input that influenced the original execution must have been captured *in* the log (this is precisely the role determinants play in message logging). Keeping recovery a pure function of durable bytes is what makes it testable (feed it a fixed log, assert a fixed state) and trustworthy (it cannot surprise you at 3 a.m. by doing something different than it did in the drill).

Replay recovery also cleanly separates two concerns that beginners often conflate: *durability* (did the data reach stable storage?) and *recoverability* (can I reconstruct correct state from what reached stable storage?). You can have durable-but-unrecoverable data (bytes on disk with no way to interpret them into consistent state — e.g., a log with no checksums and a torn tail) and you can have recoverable-but-non-durable designs (a beautiful replay algorithm applied to a log that was never `fsync`ed). Correct systems need *both*: durably written, self-validating log records *and* a deterministic idempotent replay procedure. The rest of this chapter's code makes both concerns explicit.

### 1.9 Consistent global snapshot and the consistent cut

We now cross from one machine to many. Suppose a distributed system holds money in accounts spread across several processes, connected by message channels, and you want to answer a global question: *how much money exists in total right now?* On a single machine you would pause and sum. In a distributed system there is **no global clock and no way to photograph all nodes at one instant** — light-speed and independent clocks make "the same instant" undefinable. If each process reports its balance at a slightly different local time, and a transfer message is in flight between them, the mosaic can double-count the money (counted at both sender-after-send and receiver-after-receive) or lose it (sender recorded it as sent, receiver recorded before it arrived). We need a principled notion of a "valid global picture," and that is the **consistent cut**.

Model the execution as a **space-time diagram**: one horizontal timeline per process, with events (internal steps, sends, receives) as points, and messages as arrows from a send event to the corresponding receive event on another line. A **cut** is a set containing exactly one "frontier" point per process — informally, a jagged vertical line slicing across all timelines, dividing each process's events into "before the cut" (in the snapshot) and "after the cut" (not yet). A cut is **consistent** if it never slices an arrow *backward in time* — that is, if the cut includes a message's *receive* event, it must also include that message's *send* event. Equivalently: **no message may be received before the cut but sent after it.** Such a receive-without-send would record an effect (money arriving) with no recorded cause (money leaving) — an impossible, inconsistent state.

> **Formal definition (consistent cut).** Let `E` be the set of events in an execution and `→` Lamport's happened-before relation. A cut `C ⊆ E` (containing, for each process, a downward-closed prefix of its local events) is **consistent** iff for all events `e, f`: if `f ∈ C` and `e → f`, then `e ∈ C`. In words, a consistent cut is *left-closed under happened-before*: if an event is in the cut, every event that causally precedes it is also in the cut. A message's send causally precedes its receive (`send → receive`), so a consistent cut can never contain a receive without its matching send. The **global state** associated with a consistent cut — the collection of local states at the frontier plus the messages that were sent-before-but-received-after the cut (the *in-flight* messages) — is a **reachable global state**: a state the system either was in or *could have been in*, even if it was never in it at any single real instant.

That last italic clause is the profound and initially counter-intuitive heart of the theory. The snapshot Chandy-Lamport produces may correspond to *no actual instant of wall-clock time* — different processes recorded their states at different real times — and yet it is guaranteed to be a *consistent, reachable* global state, one that respects every causal dependency. For most global properties we care about (total money, deadlock detection, stable predicates like "computation has terminated"), a consistent reachable state is exactly as good as a true instantaneous one, because those properties are *stable* or *invariant* across the reorderings that distinguish reachable states from instantaneous ones. This is why a snapshot algorithm that never freezes the system can still give correct answers.

To make "reachable but never actual" concrete, consider that a distributed execution is not a single sequence of events but a *partial order* — many total orderings (linearizations) of the events are consistent with the observed causality. A consistent cut corresponds to a prefix of *some* valid linearization, even if it is not the particular linearization that "really happened." Think of it this way: the events truly occurred in some interleaving, but because independent (concurrent) events on different processes have no causal ordering between them, there are many equally-valid interleavings, and the snapshot captures a state reachable in one of them. Since the system could not tell — and does not care — which of the concurrent interleavings actually occurred, a state reachable in any of them is a perfectly legitimate answer. This is the deep reason consistency, not simultaneity, is the right correctness criterion for distributed snapshots: simultaneity is undefinable without a global clock, whereas consistency (causal closure) is definable purely in terms of the happened-before relation, which the system *can* observe.

The consistent-cut concept also generalizes far beyond snapshots for recovery. It underlies distributed *debugging* (a consistent cut is a valid global state to inspect), *stable-property detection* (deadlock, termination, garbage collection of distributed references), and *checkpointing for rollback recovery* (a recovery line is a consistent cut over checkpoints). Whenever you need to reason about "the global state of the system" without a global clock, the consistent cut is the rigorous substitute for the naïve notion of "everything right now." Internalizing it — especially the "no receive without its send" rule and its equivalence to causal left-closure — pays dividends across the entire field of distributed systems, not just in the specific recovery techniques of this chapter.

### 1.10 The Chandy-Lamport algorithm

Chandy and Lamport's 1985 **distributed snapshot algorithm** computes a consistent global snapshot *without stopping the computation*, under two assumptions: channels are **reliable and FIFO** (messages are neither lost, duplicated, nor reordered on a given channel), and the communication graph is strongly connected (so markers reach everyone). It works by injecting a special control message — a **marker** — that acts as a per-channel "the snapshot line passes *here*" signal, cleanly separating messages that belong *before* the cut from those that belong *after*.

The algorithm has just a few rules. **Initiation:** some process decides to start the snapshot; it *records its own local state* immediately, then *sends a marker on every one of its outgoing channels* before sending any further application messages. **On receiving a marker on channel `c`:** if this is the *first* marker the process has seen (it has not yet recorded its own state), the process (a) records its own local state, (b) records the state of channel `c` as *empty* (nothing was in flight on `c` before the cut, since the marker was the first thing to arrive), and (c) sends markers out on all *its* outgoing channels before sending further application messages, and (d) begins *recording* all messages that arrive on every *other* incoming channel. If this is *not* the first marker (the process already recorded its state), then the marker on `c` means "the cut line has now passed on channel `c`," so the process *stops recording `c`* and takes the messages it recorded on `c` since it began recording as that channel's captured in-flight state. **Termination:** the snapshot is complete when every process has received a marker on *every* incoming channel; the global snapshot is the union of all recorded process states plus all recorded channel states.

The genius is in the marker's role as a *flush boundary* on each FIFO channel. Because the channel is FIFO, every application message that was sent *before* the marker (and thus belongs before the cut) arrives *before* the marker, and every message sent *after* the marker arrives *after* it. So when a process records its state and then watches an incoming channel until that channel's marker arrives, the messages it captures in that window are *exactly* the messages that were in flight across the cut on that channel — sent before the cut, received after it. These captured in-flight messages are the essential ingredient that makes the snapshot consistent: they account for the "money in the armored truck" that a naïve balance-only snapshot would lose. The recorded state is a valid reachable global state precisely because the marker discipline plus FIFO ordering guarantees that no post-cut send is ever recorded and no pre-cut send is ever missed.

A few properties of the algorithm are worth stating explicitly because they are easy to overlook. First, *any* process may initiate a snapshot, and multiple processes may even initiate concurrently (with a snapshot identifier to disambiguate) — the algorithm is decentralized. Second, the algorithm *terminates* on any strongly connected graph with reliable channels, because markers propagate to every process along every channel and each channel receives exactly one marker per snapshot, so eventually every process has seen a marker on every incoming channel. Third, the recorded snapshot is *not* necessarily a state that occurred at any real instant; it is a *consistent, reachable* state, which for stable-predicate detection and conservation-law checking is exactly as useful as a real instant. Fourth, the algorithm imposes *no synchronization* on the underlying computation — application messages keep flowing throughout — which is precisely why it can run on a live production system without a stall. These four properties (decentralized initiation, guaranteed termination, reachable-not-instantaneous result, non-blocking operation) are what make Chandy-Lamport not just theoretically elegant but practically deployable, as Flink's use of its barrier-snapshot descendant demonstrates.

> **Worked micro-example.** Two processes `P` (balance 100) and `Q` (balance 0), one FIFO channel each way. `P` sends a `+30` transfer to `Q`, then immediately initiates a snapshot: it records its own state (`P=70`, because it already deducted the 30) and sends a marker on `P→Q` *after* the transfer message. On `Q→P`, `Q` has sent nothing, so when `Q`'s marker eventually arrives on `Q→P`, `P` records that channel as empty. Meanwhile the FIFO channel `P→Q` delivers the `+30` message *before* the marker (FIFO!). `Q` receives `+30` first (its balance is momentarily `30`), then receives the marker: this is `Q`'s first marker, so `Q` records its own state — but which value? If `Q` recorded *after* applying the +30, and the channel state also captured the +30, we'd double count. The algorithm avoids this: `Q` records its state on *first marker*, and the +30 arrived *before* the marker, so it is already reflected in `Q`'s recorded state (`Q=30`) and the channel `P→Q` is recorded as empty (marker was first thing after the message, nothing in flight *at* the cut on that channel). Total = `P(70) + Q(30) + channels(0) = 100`. Money conserved.

Now vary the timing to see when a message *is* captured as channel state. Suppose `P` initiates the snapshot (records `P=70`, sends the marker on `P→Q`) *and then* sends the `+30` transfer *after* the marker. FIFO now delivers the marker to `Q` first: it is `Q`'s first marker, so `Q` records `Q=0` and marks `P→Q` empty at that instant — but wait, the `+30` was sent *after* the marker, so it belongs *after* the cut and should not be in the snapshot at all. `Q` receives it later, after finalizing, and it is correctly excluded. Total = `P(70) + Q(0) + 0 = 70`? That cannot be right — money is not conserved! The resolution: in this timeline `P` recorded `P=70` *after already deducting for a transfer it had not yet sent at cut time* — which is impossible in a correct program; a process cannot record a debit for a send that happens after the cut. In a correct program `P` deducts only when it actually sends, so if the send is after the cut, `P`'s recorded state is still `100`, giving total `100`. The lesson is that consistency is a joint property of the *algorithm* and the *program's* respect for causality: record state and perform the corresponding side effect atomically, and the snapshot conserves invariants.

The truly important case is when the transfer straddles the cut: sent before the marker, received after it. Here FIFO ensures the message arrives at `Q` after `Q` has already recorded its state (because the message was sent before `P`'s marker, but `Q` records on `P`'s marker), so `Q` counts it as *channel state* on `P→Q`. Concretely: `P` records `P=70` and sends the marker after the transfer; `Q` receives the marker first (recording `Q=0`, and *starting to record* channel `P→Q`), then receives the `+30`, which it captures as in-flight channel state. Total = `P(70) + Q(0) + channel(30) = 100`. This is the scenario the in-flight capture exists for: the money is "in the truck," recorded exactly once as channel state, neither lost nor doubled. Walking these three timelines by hand is the fastest route to genuinely understanding why the algorithm is correct.

### 1.11 Coordinated vs. uncoordinated checkpointing and the domino effect

When many processes must be able to recover *together* to a consistent state, there are two broad strategies for *when* each process takes its local checkpoint. In **coordinated checkpointing**, processes synchronize (often via a variant of Chandy-Lamport or a two-phase protocol) so that their local checkpoints together form a consistent global checkpoint — a recovery line that is guaranteed consistent by construction. The upside is that recovery is trivial: everyone rolls back to the latest coordinated checkpoint and the result is consistent, so only one checkpoint per process need be retained. The downside is coordination overhead at checkpoint time and some loss of process autonomy.

In **uncoordinated checkpointing**, each process checkpoints independently on its own schedule, with no cross-process synchronization. This is cheap and autonomous at checkpoint time, but recovery becomes a nightmare because arbitrary local checkpoints do *not* generally form a consistent global state. Consider: if process `A` checkpoints, then sends a message `m` to `B`, then `B` receives `m` and checkpoints — `B`'s checkpoint reflects having received `m`, but `A`'s checkpoint predates sending it. If `A` later crashes and rolls back to its checkpoint, `A` "forgets" it ever sent `m`, yet `B` still remembers receiving it: `m` is now an **orphan message** (received but, in the recovered state, never sent). To restore consistency, `B` must also roll back to before it received `m`. But `B`'s rollback may orphan messages `B` sent to `C`, forcing `C` back, and so on.

This cascade is the dreaded **domino effect**: a single failure can force a chain of rollbacks that, in the worst case, unwinds *every* process all the way back to its *initial* state, discarding an unbounded amount of computation. The domino effect is the fundamental reason naïve uncoordinated checkpointing is dangerous, and it motivates two remedies. **Communication-induced checkpointing (CIC)** is a middle path: processes still checkpoint mostly independently, but the protocol piggybacks control information on application messages and *forces* an extra local checkpoint at strategically chosen moments to prevent useless (non-recoverable) checkpoints and bound or eliminate the domino effect — buying some of coordinated checkpointing's safety without a global synchronization phase. The other remedy is message logging, discussed next.

### 1.12 Message logging (pessimistic, optimistic, causal)

**Message logging** attacks the recovery problem from a different angle: instead of coordinating checkpoints, it logs the *non-deterministic events* each process experiences so that a crashed process can be *deterministically replayed* from its last checkpoint. The key enabler is the **piecewise-deterministic (PWD) assumption**: a process's execution is a deterministic sequence of state transitions *punctuated* by non-deterministic events (chiefly, message receptions, but also things like reading a clock or a random number). If we log enough about each non-deterministic event — its **determinant**: which message, its content, and its *delivery order/position* in the receive sequence — then re-executing the deterministic code between events, feeding it the logged determinants in the logged order, reproduces the exact same state and the exact same outgoing messages. Recovery = restore checkpoint + replay logged determinants.

The three flavors differ in *when* determinants are made stable, trading latency against recovery guarantees. **Pessimistic logging** synchronously logs each determinant to stable storage *before* the process acts on that message (before it can send any message influenced by it). This guarantees *no orphan processes ever exist* — any state a surviving process observed can always be recreated from stable logs — so recovery is simple and local (only the failed process rolls back, others are untouched), and no domino effect is possible. The price is a stable write on the critical path of every received message, adding latency. **Optimistic logging** buffers determinants in volatile memory and flushes them asynchronously in batches, so failure-free performance is excellent — but a crash can lose determinants that had not yet been flushed, potentially creating **orphan processes** (processes whose state causally depends on a lost, now-unrecreatable message). Recovery must then track dependencies and roll back orphans, reintroducing a (bounded) rollback cascade.

It is worth spelling out why the piecewise-deterministic assumption is both powerful and fragile. It is powerful because *most* of a real process's execution genuinely is deterministic: given the same inputs in the same order, the same code produces the same outputs. If we can identify and log the handful of non-deterministic inputs — message arrivals and their order, reads of the wall clock, random-number draws, thread-scheduling decisions that affect shared state — then replay reproduces everything else for free, which is enormously cheaper than checkpointing the full state after every step. It is fragile because *missing even one* source of non-determinism silently breaks replay: if your code reads `time.Now()` or `rand.Int()` or observes a data race and you did not log that value, the replayed execution diverges from the original, producing different outgoing messages and corrupting the recovered global state. Production message-logging systems therefore go to great lengths to intercept and log *every* non-deterministic input, and this completeness requirement is the main reason message logging is harder to deploy than checkpointing in practice.

The concept of a **determinant** is the crisp unit that makes this tractable. For the dominant source of non-determinism — message reception — the determinant is a small tuple: which message (source and a sequence number or content hash), and *where it fell in the receive order* relative to other messages. That ordering matters because a process that receives `A` then `B` may end up in a different state than one that receives `B` then `A`, even with identical message contents; replay must reproduce the exact interleaving. Logging determinants (rather than full state) is what keeps the overhead low, and the different logging protocols are, at bottom, just different answers to the question "how durable must a determinant be, and by when, before the process is allowed to act on it?"

**Causal logging** is the sophisticated compromise: it keeps determinants in volatile memory (like optimistic, for low latency) but *piggybacks* each process's not-yet-stable determinants onto the application messages it sends, so that the causal information needed to recreate any observed state is redundantly spread to every process that could have been affected by it. This preserves the "no orphans after recovery" guarantee of pessimistic logging (the causal history is never lost as long as *some* surviving process holds it) while avoiding a synchronous stable write on the critical path. The cost is larger messages and more complex bookkeeping (vector-clock-like dependency tracking). In all three schemes, the shared foundation is the same: **determinants + PWD + checkpoints = deterministic replay recovery**, and the design axis is simply how aggressively you make determinants durable versus how much recovery complexity you accept. Combined with the **rollback-dependency graph** (a graph whose nodes are checkpoint intervals and whose edges are message dependencies), these techniques let you compute a **recovery line** — the most recent consistent set of checkpoints to which the system can roll back — and thereby tame or eliminate the domino effect.

---

## 2. Why does it matter?

Having established *what* checkpointing, logging, and recovery are, we now motivate *why* they justify their considerable complexity. The reasons range from the visceral (acknowledged data must not vanish) to the strategic (these mechanisms are the substrate of consensus, replication, and exactly-once processing) to the operational (bounded recovery time, tunable durability). A recurring theme is that these techniques convert *implicit, accidental, silent* properties into *explicit, deliberate, guaranteed* ones — turning "we probably won't lose much" into "we lose exactly nothing acknowledged," and "recovery takes however long it takes" into "recovery is bounded by a knob we control." That conversion from hope to guarantee is the essence of why the effort is worthwhile.

### 2.1 Acknowledged data must not evaporate

The most basic reason logging and recovery matter is trust: when a system tells a client "your order is placed," "your payment cleared," or "your write succeeded," that promise must hold across a power failure that strikes one microsecond later. Without write-ahead logging and `fsync`, an acknowledgment is a lie waiting to be exposed — the data lived only in volatile buffers and vanished with the crash. Every durable system exists to close the gap between "acknowledged" and "truly safe on stable storage," and WAL is the mechanism that makes closing that gap both correct and affordable.

The business consequences of breaking this promise are severe and often silent. A dropped "payment received" is not merely a technical bug; it is a financial discrepancy, a compliance violation, and a shattered customer relationship. Because the loss is silent (nothing errors — the data just isn't there later), such bugs can persist undetected until an audit or an angry customer surfaces them. Rigorous logging and recovery turn "we might have lost some acknowledged data during that outage" into "we lost exactly nothing that we acknowledged," which is the difference between a resilient system and a liability.

The precise contract that durability establishes is a boundary between two worlds: the *tentative* world before acknowledgment, where loss is acceptable because the client has been told nothing and will retry, and the *committed* world after acknowledgment, where loss is intolerable because the client has moved on believing the operation is permanent. Everything in this chapter is, in a sense, machinery for drawing that boundary correctly and cheaply. The golden rule places the durability barrier *before* the acknowledgment; group commit makes crossing the barrier cheap; checkpoints and replay ensure that whatever crossed the barrier can be reconstructed after a crash. When you understand durability as "honoring the acknowledgment contract at an arbitrary crash instant," the disparate techniques snap into a single coherent purpose, and design decisions (when to fsync, when to snapshot, what to log) become answerable by asking "does this preserve the promise I made when I said 'done'?"

### 2.2 Bounded, predictable recovery time

Checkpoints and snapshots matter because they convert recovery time from *unbounded and growing* into *bounded and predictable*. Without checkpoints, a long-running system's recovery time grows linearly with its lifetime, because replay must start from the beginning of the log. A system that has run for a year could take hours to restart — a self-inflicted outage on top of the original crash. Checkpointing caps replay work to "since the last checkpoint," giving operators a recovery-time objective (RTO) they can reason about, tune, and guarantee to stakeholders.

This predictability compounds in distributed systems where many nodes may recover concurrently or where a leader's recovery time directly gates availability. If a Raft leader's restart takes bounded time because it loads a recent snapshot rather than replaying millions of log entries, the cluster's unavailability window is bounded too. Snapshot frequency thus becomes a tunable knob trading steady-state cost (taking snapshots) against worst-case recovery time — a classic engineering dial that only exists *because* the checkpoint machinery exists.

The interplay with service-level objectives makes this concrete and business-relevant. If your contract promises 99.95% availability, your total allowable downtime is roughly 4.4 hours per year, and every second of unbounded recovery eats into that budget. A system whose recovery time grows with age will silently violate its SLO as it matures — a latent, calendar-driven outage that no code review will catch. Checkpointing converts this from an open-ended risk into a bounded, measurable quantity you can test ("we snapshot every N minutes, so worst-case replay is N minutes of log, which we have measured to take T seconds"). That measurability is itself valuable: you can put recovery time on a dashboard, alert when it drifts, and reason about it in capacity planning, none of which is possible when recovery is "however long the whole log takes."

### 2.3 Consistent snapshots enable correct global reasoning

Distributed snapshots matter because an enormous class of operational and algorithmic tasks requires a *consistent global view* that no single node possesses: computing a total (money, inventory), detecting global deadlock, detecting termination of a distributed computation, garbage-collecting distributed references, or checkpointing an entire dataflow for exactly-once recovery. All of these give *wrong answers* on an inconsistent snapshot — money double-counted, deadlocks missed or falsely reported, computations declared finished while messages are still in flight. Chandy-Lamport and its descendants matter because they are the principled way to obtain a view on which such global reasoning is *sound*.

The subtle point that makes consistent snapshots indispensable rather than merely nice is that many of these global properties are *stable predicates* — once true, they stay true (a computation that has terminated stays terminated; a set of processes deadlocked stays deadlocked until intervention). For stable predicates, a consistent snapshot gives a definitive answer: if the predicate holds in the recorded consistent state, it held at some real point and continues to hold; if it does not hold in the recorded state, it did not hold at the snapshot's logical instant. An *inconsistent* snapshot destroys this guarantee — it can report a deadlock that never existed (a false positive that triggers needless recovery) or miss one that does (a false negative that lets the system hang). Because the cost of acting on a wrong global answer is often severe (aborting healthy transactions, or failing to break a real deadlock), the modest overhead of a proper snapshot algorithm is almost always justified whenever global reasoning drives an important decision.

### 2.4 Exactly-once semantics in stream processing

Modern stream processors (Flink, Kafka Streams, Spark Structured Streaming) promise **exactly-once** processing — each input event affects the output exactly once, even across failures. This seemingly magical guarantee is built directly on distributed checkpointing: the system periodically takes a consistent snapshot of all operator state and input positions, and on failure it rewinds every operator to the last snapshot and replays from the corresponding input offsets. Because the snapshot is *consistent* (via an asynchronous barrier-snapshotting variant of Chandy-Lamport), the replay neither drops nor duplicates effects. Without consistent distributed snapshots, "exactly-once" would be impossible; the entire competitive value proposition of these platforms rests on the theory in this chapter.

It is worth being precise about what "exactly-once" really means here, because it is often misunderstood. It does not mean each event is *physically processed* exactly once — on failure, events after the last checkpoint are genuinely re-processed. It means the *observable effect* on state (and, with transactional sinks, on outputs) is as if each event were processed exactly once, because re-processing starts from a consistent snapshot that already accounts for everything before it, and the input offsets are rewound in lockstep with the operator state. This "effectively-once" semantics is achievable *only* because the snapshot is a consistent cut: it captures each operator's state and the in-flight records together, so rewinding to it and replaying forward reproduces the identical output. If the snapshot were inconsistent — some operators ahead of others, in-flight records dropped — replay would either skip effects (records lost across the cut) or duplicate them (records counted on both sides), and the guarantee would collapse. The direct line from Chandy-Lamport's 1985 consistency proof to a modern data platform's marquee feature is one of the most satisfying theory-to-practice arcs in all of distributed systems.

### 2.5 The domino effect turns one failure into total loss

Understanding the domino effect matters because it explains why the *cheap* and *obvious* approach — let every process checkpoint whenever it wants — is a trap. A single crash under uncoordinated checkpointing can cascade into a rollback that discards *all* progress across *all* nodes, converting a minor local failure into a catastrophic global one. Knowing this, engineers choose coordinated checkpointing, communication-induced checkpointing, or message logging deliberately, accepting their costs to *guarantee* a bounded recovery. The chapter matters because it lets you recognize and avoid a failure mode that is invisible until it detonates.

### 2.6 Throughput vs. durability is a business-critical dial

The `fsync`/group-commit/no-force machinery matters because it exposes the fundamental durability-versus-throughput tradeoff as an explicit, tunable choice rather than an accidental one. Forcing an `fsync` per write gives maximum durability at low throughput; batching many writes into one `fsync` (group commit) trades a tiny window of potential loss for order-of-magnitude higher throughput. Systems like PostgreSQL (`synchronous_commit`), Redis (`appendfsync` policies), and Kafka (`acks`, `flush` settings) all surface this dial. Mastering the concepts here lets you set that dial *intentionally* to match a workload's real durability requirements instead of paying for guarantees you don't need or, worse, silently lacking guarantees you assumed you had.

The quantitative stakes are large enough that this dial often dominates a system's throughput. A single `fsync` to a spinning disk can take several milliseconds (a full rotation plus seek), capping per-`fsync` throughput at a few hundred operations per second; on SSDs it is faster but still far slower than a memory write. Group commit turns N concurrent writes into *one* `fsync`, so under load the effective durability cost per write approaches zero even while every write remains fully durable — this is not a durability compromise but a batching win, and it is why every serious log implementation does it. The genuine compromise dials are the ones that *reduce* durability: Redis `everysec` accepts up to one second of loss, PostgreSQL `synchronous_commit=off` accepts a small window, Kafka `acks=1` accepts loss if the leader dies before replication. The essential skill is knowing which knobs trade *latency for durability-free throughput* (safe, use freely) versus which trade *durability for throughput* (a real risk decision that belongs to the business, not accidentally to a default config value).

### 2.7 Foundation for consensus, replication, and commit protocols

Logging and snapshots matter because they are the *substrate* beneath nearly every higher-order distributed-systems technique. Raft is "a replicated log plus snapshots." Two-phase commit is "log your vote, log the decision, recover by re-reading the log." Primary-backup replication is "ship the log tail to the backup." State-machine replication is "apply the same deterministic log to identical state machines." A firm grasp of WAL, checkpoints, and replay is therefore not an isolated skill but the *foundation* on which consensus (file `02`), partitioning (file `04`), and resilience (file `01`) are all built.

This is why so many distributed-systems interviews and design documents begin with "let's put a durable log in the middle": once the log is there, correctness, recovery, replication, and integration all become variations on operating that log. The techniques in this chapter are the *how* of building and operating such a log correctly — how to make it durable (fsync), how to keep it bounded (checkpoints, compaction), how to recover from it (idempotent replay), and how to snapshot across many of them consistently (Chandy-Lamport). Master them and you hold the keys to the substrate beneath most of modern data infrastructure.

Seeing the log as a *shared primitive* rather than a per-system detail is a genuine conceptual upgrade. Once you internalize "an ordered, durable, replayable log," a startling number of distributed problems reveal themselves as variations on it: change-data-capture is "expose the log as a stream," event sourcing is "make the log the system of record and derive state from it," CQRS is "one log, many read-model projections," and even distributed tracing is "a log of spans." The log's three properties — *ordered* (a total or per-key order), *durable* (survives crashes), and *replayable* (deterministic apply) — compose to solve consistency, recovery, replication, and integration all at once, which is why Jay Kreps famously argued the log is *the* unifying abstraction of data infrastructure. This chapter teaches the log from its durability roots up; the higher-level files build the towering structures that stand on it.

### 2.8 Debuggability, auditability, and time travel

Finally, logs matter because a durable, ordered record of every change is not only a recovery tool but an *audit* and *debugging* tool. Point-in-time recovery (PITR) lets you restore a database to any moment (e.g., "just before the bad migration ran"). Event logs let you reconstruct exactly what happened and why. Change-data-capture pipelines turn the recovery log into a stream that downstream systems consume. The same append-only, ordered, durable structure that enables recovery also enables replay-based debugging, audit trails, and temporal queries — a powerful example of a mechanism whose secondary uses rival its primary one.

This "free" auditability is a genuine strategic advantage that often goes unappreciated at design time. Because the log records *every* change in order, it is a perfect, tamper-evident history: you can answer "who changed this record and when," "what did the system look like last Tuesday at noon," and "replay the exact sequence of events that led to this bug" — all without building any bespoke auditing infrastructure, because the recovery log already contains everything. Regulated industries (finance, healthcare) that must prove data lineage get much of that proof for free from a well-designed log. Debugging gets a superpower too: instead of trying to reproduce a heisenbug from a stack trace, you can replay the actual production event sequence into a test environment and watch it happen deterministically. The lesson for designers is to treat the log as a first-class product surface, not merely an implementation detail of recovery — its schema, retention, and accessibility deserve the same care as your public API, because downstream auditing, analytics, and integration will all come to depend on it.

---

## 3. What happens without it?

This section is the cautionary mirror of the previous one: for each protection the chapter provides, we examine the concrete disaster that unfolds in its absence. The failures share a chilling family resemblance — they are *silent, timing-dependent, and reproducible only under real crashes*, which makes them the hardest bugs in all of systems engineering to catch before production. A missing `fsync` loses acknowledged data with no error; an apply-before-log bug corrupts state with no trace; an inconsistent snapshot double-counts money with no warning; a domino cascade discards an afternoon of work triggered by one crash. Studying these failure modes is not morbid curiosity; it is how you learn to recognize, in a design review, the subtle omission that will one day detonate.

### 3.1 Torn writes and partial records

Without careful record framing, length prefixes, and checksums, a crash mid-write leaves a **torn write**: a record that is only partially on disk. On recovery, the replay loop reads the truncated bytes, misinterprets a fragment as a complete record (or reads past it into stale/garbage bytes), and either crashes, hangs, or — worst of all — silently applies corrupt state. The corruption is insidious because it looks like valid data. The remedy (length prefix + checksum + "stop at first invalid record") only exists because we anticipated the torn-write failure mode; systems that omit it discover it in production, usually during a real outage when recovery is most needed.

Torn writes are not exotic; they are the *normal* outcome of a crash during an append, because writes larger than the device's atomic-write unit (often 512 bytes or 4 KiB) are not atomic — the device may persist the first sector and not the second. This means any record larger than a sector, or any record that straddles a sector boundary, is a torn-write candidate on every single append. A robust log must therefore assume the *last* record is always suspect after a crash and validate it before trusting it. The elegant part of the length-prefix-plus-checksum scheme is that it degrades gracefully: a torn record fails validation and recovery treats the log as ending just before it, which is exactly correct because a torn record was, by definition, never acknowledged (the crash happened before `fsync` returned). The data you *did* acknowledge is intact; only the in-progress, un-acknowledged write is discarded — precisely the right behavior.

### 3.2 Lost updates from missing fsync

Without `fsync` (or an equivalent durability barrier), "written" data lingers in the OS page cache and disk write-back cache. A power loss or kernel panic evaporates it, and the system recovers to a state *older* than what it acknowledged — a **lost update**. The application believes the write happened (it got an ack); the storage disagrees. This divergence between application belief and storage reality is precisely what durable logging prevents, and its absence produces the hardest class of bugs: intermittent, timing-dependent, and only reproducible under real crashes.

The reason this bug is so pernicious is that it is *invisible in every test that does not involve a real crash at exactly the wrong microsecond*. Unit tests pass, integration tests pass, load tests pass, staging looks perfect — because in the absence of a crash, the OS eventually flushes the page cache and the data is fine. The bug only manifests when a crash strikes in the narrow window between "acknowledged" and "actually flushed," which under load can be a surprisingly wide window (hundreds of milliseconds of dirty page cache is common). When it finally fires in production, the symptom is maddening: a customer swears they placed an order, the logs show a success response was sent, and yet the order is simply not in the database. Because there is no error and no stack trace — just missing data — teams often chase the wrong culprit for weeks. The fix is trivial (fsync before ack) but only if you knew to worry about it in the first place, which is exactly why this failure mode is worth naming and internalizing.

### 3.3 Corruption from apply-before-log

Reverse the golden rule — apply the change to the data files *before* logging it — and a crash in the gap leaves a mutation the log knows nothing about. Recovery cannot redo it (no record) and cannot undo it (no before-image). The data files now contain an orphaned, unexplained change that violates whatever invariant the transaction was maintaining (a debit with no credit, an index entry with no row). This is the exact catastrophe the WAL invariant forbids, and it is why "log before apply" is stated as a *rule*, not a suggestion.

The insidious quality of apply-before-log corruption is that it produces *inconsistent* rather than *stale* state, which is far worse. A missing-fsync bug (§3.2) loses recent data but leaves what remains internally consistent — the system is simply "older," which is recoverable and reasoned-about. Apply-before-log, by contrast, can leave the data structures *self-contradictory*: an index pointing at a row that does not exist, a secondary copy disagreeing with the primary, a balance that does not match the sum of its transactions. Such contradictions can crash queries, return wrong answers, or silently propagate corruption to backups and replicas before anyone notices. And because there is no log record of the offending change, forensic recovery is nearly impossible — you cannot even reconstruct what went wrong. This is why the ordering is inviolable: it is not an optimization to skip under time pressure but the load-bearing invariant that keeps durable state *interpretable* after a crash.

### 3.4 Unbounded recovery time

Skip checkpointing and your log grows without bound; recovery must replay from the dawn of the system, so restart time grows with age. A young system recovers in seconds; the same system a year later takes hours, transforming a brief crash into a prolonged outage. Worse, the behavior is *non-obvious in testing* (test systems are young and have short logs) and only bites in long-lived production deployments — a latent scalability landmine that checkpointing defuses.

The failure mode is particularly cruel because it compounds with the very event that triggers it. Recovery happens precisely when you are already in trouble — a crash just occurred, users are affected, on-call has been paged — and an unbounded log turns "we'll be back in thirty seconds" into "we'll be back in three hours." The pressure of a growing recovery time also creates a perverse incentive to skip recovery entirely ("just start fresh and hope"), which risks data loss and inconsistency. And disk exhaustion from the ever-growing log is a second, independent time bomb: when the log finally fills the volume, *writes* stop, and the system fails in a new way on top of the original problem. Checkpointing plus truncation defuses both bombs at once — bounding recovery time and bounding disk usage — which is why "an unbounded log" should be treated as a design defect, flagged in review, and monitored in production as an early-warning metric.

### 3.5 Inconsistent snapshots: money in two places

Take a distributed snapshot naïvely — poll each node's balance at a slightly different moment, ignore in-flight messages — and you get an **inconsistent cut**. A transfer message in flight can be counted at *both* endpoints (sender already deducted and recorded, receiver already credited and recorded, or the reverse ordering captures it twice), so the global total is *too high*: money exists "in two places at once." Any audit, reconciliation, or invariant check built on this snapshot is wrong, and the error is systematic, not random.

The double-count arises specifically when the cut slices a message's send to the *post-cut* side while placing its receive on the *pre-cut* side — impossible for a real execution, but easy to construct by naïve polling. Concretely, poll the *receiver* after it credited the money (so its recorded balance includes the transfer) but poll the *sender* before it debited (so its recorded balance also still includes the transfer): the same money now appears in both recorded balances. Because polling order is arbitrary and uncoordinated, whether you double-count, under-count, or (by luck) count correctly depends on unrepeatable timing — which means your audit is non-deterministic and untrustworthy. A consistent cut eliminates the possibility by construction: it guarantees that if the receive is in the snapshot, so is the send, so the transfer is reflected as *leaving* the sender and either *arriving* at the receiver or *captured as channel state* — counted exactly once in every case. The difference between "sometimes right by luck" and "provably always right" is exactly the difference the consistent-cut discipline buys.

### 3.6 Inconsistent snapshots: money in none

The dual failure is equally destructive: a transfer recorded as *sent* by the sender (deducted) but the receiver's snapshot taken *before* the credit arrives, with the in-flight message uncaptured. Now the money exists in *neither* place — the global total is *too low*. Both this and §3.5 are impossible under a consistent cut, which by construction captures each in-flight message exactly once (as channel state), conserving the total. Without the consistent-cut discipline, every global aggregate is untrustworthy.

The "money in none" case is, if anything, more dangerous than "money in two places," because a shortfall in a conserved quantity can look like *legitimate loss* rather than a measurement artifact. If your inventory count comes up short, you may launch an investigation into theft or spoilage; if your token count comes up short in a distributed ledger, you may suspect a bug in the transfer logic — when in reality the "missing" units are simply riding in an uncaptured in-flight message and were never lost at all. The remedy is the same in both directions: the consistent cut treats an in-flight message as a first-class part of the global state (channel state), not as an oversight to be ignored. This is the single most important thing a naïve snapshot gets wrong, and it is precisely what Chandy-Lamport's marker-and-record-channels machinery exists to fix. The takeaway is blunt: *a distributed snapshot that ignores in-flight messages is not a snapshot; it is a guess.*

### 3.7 The domino rollback

Under uncoordinated checkpointing with no message logging, a single crash can trigger the **domino effect**: rolling back the failed process orphans messages, forcing its communication partners to roll back, which orphans *their* messages, cascading until the whole system unwinds to its initial state. Months of computation can vanish because of one crash and a lack of coordination. This is not a hypothetical — it is the documented, definitional risk of naïve independent checkpointing, and it is why coordinated or communication-induced schemes exist.

What makes the domino effect especially treacherous is that its severity depends on the *communication pattern*, not the checkpoint frequency, so intuition about "checkpoint often to be safe" actively misleads. Two processes that exchange messages constantly create a dense web of dependencies; a single rollback can pull the entire web backward because almost every checkpoint on one process depends on some recent message from the other. Conversely, processes that rarely communicate are nearly immune, because there are few dependency edges to cascade along. This means the domino risk is a property of your *application's* messaging topology, and it can lurk undetected in a system that has never happened to crash at the wrong moment — until one day it does, and an operator watches, horrified, as a rollback ripples across the fleet and discards an afternoon of work. The only robust defenses are structural (coordinate the checkpoints, or log the messages), not operational (checkpoint more often), which is why understanding the mechanism is the prerequisite to choosing the right architecture.

### 3.8 Orphan processes and impossible states

Without message logging (or with lossy optimistic logging that dropped unflushed determinants), a crashed process replayed non-deterministically may fail to regenerate a message that a surviving process already acted upon — creating an **orphan process** whose state reflects an effect with no reproducible cause. The global state is now *unreachable* and *inconsistent*: it could never have arisen in a correct execution. Surviving processes must be rolled back to erase the orphaned dependency, again risking cascades. The piecewise-deterministic replay discipline exists precisely to make every observed state reproducible, so that no orphans ever arise.

The concept of an "unreachable" state is worth dwelling on because it is the precise formal statement of what has gone wrong. In a correct execution, the global state always respects causality: every effect has a cause that precedes it. An orphan process holds an effect (it received and acted on message `m`) whose cause has been erased (the sender, after replay, never regenerated `m`). No sequence of correct steps could ever produce this combination, so the state is *unreachable* — it lies outside the set of states the system's own rules permit. Continuing to run from an unreachable state is undefined behavior in the deepest sense: invariants that the code assumes (and never checks, because they are supposed to be guaranteed) are violated, so anything can happen. This is why orphans cannot simply be tolerated; they must be eliminated by rolling survivors back until the state is reachable again. And it is why the whole point of pessimistic and causal logging is to make orphans *structurally impossible* — because the cheapest orphan to handle is the one that can never exist.

---

## 4. Side-by-side comparison

The tables below place the chapter's key design choices side by side so their tradeoffs are visible at a glance. A crucial framing to carry into them: most of these "versus" pairings are not mutually-exclusive alternatives but *points on a spectrum* or *complementary layers*. Redo and undo are combined in real systems; WAL, snapshot, and replication are used together; the buffer-policy matrix is a 2×2 of independent choices; the message-logging trio share a common foundation and differ only in durability aggressiveness. Read each table not as "pick one" but as "understand what each choice costs and buys, so you can compose them correctly." The prose after each table draws out the decision principle the table encodes.

### 4.1 Redo vs. undo logging

| Dimension                | Redo logging                              | Undo logging                                |
| ------------------------ | ----------------------------------------- | ------------------------------------------- |
| Records                  | New values (after-images)                 | Old values (before-images)                  |
| Recovery direction       | Forward (reapply committed)               | Backward (roll back uncommitted)            |
| Fixes                    | Committed changes not yet on disk         | Uncommitted changes already on disk         |
| Pairs with buffer policy | No-force (committed may be unflushed)     | Steal (uncommitted may be flushed)          |
| Commit-time requirement  | Commit record durable before ack          | All data forced before commit (if pure)     |
| Can crash lose committed data? | No — redo restores it                | N/A (force ensures it)                       |

Redo and undo are duals: redo protects *committed-but-unflushed* data by moving forward, undo protects against *uncommitted-but-flushed* data by moving backward. Which you need is dictated entirely by the buffer policy (§4.2), not chosen freely. In practice, industrial systems log *both* directions in each record so they can adopt the highest-performance buffer policy (steal + no-force) that demands both — this is the ARIES combined-logging approach and is why the "vs." here is somewhat academic: real systems use *and*, not *or*.

A helpful mnemonic: *redo looks to the future of committed work; undo looks to the past of uncommitted work.* Redo asks "what committed change might not have made it to disk?" and reapplies it. Undo asks "what uncommitted change might have leaked to disk?" and reverses it. The two scans in ARIES literally run in opposite directions — redo forward from the earliest dirty page, undo backward from the end — which physically embodies the duality. When you find yourself unsure which logging you need for a given design, do not reason about redo and undo directly; instead ask the two buffer-policy questions ("can committed data be unflushed at commit?" and "can uncommitted data reach disk?") and the logging requirement falls out mechanically.

### 4.2 Buffer-management policy matrix (steal/no-steal × force/no-force)

| Policy               | Undo? | Redo? | Runtime commit cost              | Buffer pressure               | Used by                          |
| -------------------- | ----- | ----- | -------------------------------- | ----------------------------- | -------------------------------- |
| No-steal + Force     | No    | No    | High (force all pages on commit) | High (pin uncommitted pages)  | Toy/teaching systems             |
| No-steal + No-force  | No    | Yes   | Low (log flush only)             | High (pin uncommitted pages)  | Some in-memory DBs               |
| Steal + Force        | Yes   | No    | High (force all pages on commit) | Low (can evict freely)        | Rare                             |
| Steal + No-force     | Yes   | Yes   | Low (log flush only)             | Low (can evict freely)        | PostgreSQL, MySQL/InnoDB (ARIES-like) |

This is the single most important table in single-node recovery. The bottom row (steal + no-force) wins on *both* runtime axes — cheap commits *and* free eviction — at the cost of needing *both* undo and redo, which is exactly why the dominant production databases pay the combined-logging complexity to sit there. The top row is the simplest to implement and the easiest to reason about, which is why teaching systems and the reference code in §5–§7 often start there (no-force redo-only, or the WAL redo model) before graduating to the full matrix.

Where does the reference key-value store in §7 sit in this matrix? It is effectively *no-steal + no-force with redo-only logging*: it never writes uncommitted data to disk (each `Put` is atomic — log then apply, no notion of a multi-op uncommitted transaction leaking pages), so it needs no undo; and it does *not* force the in-memory map to a data file on every write, relying instead on redo (log replay) to reconstruct the map after a crash — so it needs redo. This is the pedagogically clean corner: redo-only, no undo, cheap "commits" (one log append + fsync). Extending it toward the full steal + no-force ARIES corner would mean adding multi-operation transactions, a page-based data file, before-images for undo, and an LSN-per-page skip test — a substantial jump in complexity that the exercises in §13 gesture toward. Locating your own designs in this matrix is a fast way to know exactly which logging machinery you must build.

### 4.3 WAL vs. snapshot vs. replication

| Property                | Write-ahead log            | Snapshot / checkpoint         | Replication                        |
| ----------------------- | -------------------------- | ----------------------------- | ---------------------------------- |
| Granularity             | Per-change record          | Whole-state image             | Per-change stream to peers         |
| Recovery role           | Roll forward from a point  | Bounded starting point        | Failover to a live copy            |
| Storage growth          | Unbounded without truncation | Periodic, large               | Proportional to replica count      |
| Recovery speed          | Slow if long tail          | Fast (load image)             | Instant (peer already has state)   |
| Protects against        | Process/OS crash           | Long replay times             | Node loss / hardware death         |
| Typically combined?     | Yes (with snapshots)       | Yes (with WAL tail)           | Yes (ships the WAL)                |

These three are complementary layers, not competitors. WAL gives fine-grained roll-forward; snapshots bound how far back roll-forward must start; replication protects against losing the machine entirely (which neither WAL nor snapshot survives if the disk dies). A production system uses all three: it writes a WAL, periodically snapshots to truncate the WAL, and ships the WAL to replicas so a peer can take over on hardware failure. Understanding their distinct roles prevents the common mistake of assuming one substitutes for another (e.g., "we have replicas, so we don't need `fsync`" — false, because a correlated power loss can crash all replicas mid-write).

Notice how neatly the three layers correspond to the three "levels of stable storage" from §1.1. WAL + `fsync` provides stable-against-OS-crash-and-power-loss on a single node. Snapshots do not add durability per se but make that single-node recovery *fast and bounded*. Replication is the only one of the three that provides stable-against-disk-destruction, because it puts the data on a physically separate machine. Seen this way, "which do I need?" becomes "which failures am I defending against?": defend against process/OS crashes with WAL+fsync, against slow recovery with snapshots, and against losing the whole machine with replication. Most systems of record need all three because they must survive all three classes of failure — and crucially, replication ships the WAL, so the layers reinforce rather than duplicate each other.

### 4.4 Coordinated vs. uncoordinated vs. communication-induced checkpointing

| Dimension              | Coordinated                        | Uncoordinated                     | Communication-induced (CIC)          |
| ---------------------- | ---------------------------------- | --------------------------------- | ------------------------------------- |
| Checkpoint sync        | Global coordination                | Fully independent                 | Independent + forced checkpoints      |
| Recovery line          | Always consistent by construction  | Must be computed; may not exist   | Bounded; domino avoided               |
| Domino effect risk     | None                               | High (up to total rollback)       | Eliminated/bounded                    |
| Checkpoints retained   | One per process                    | Many (garbage collection needed)  | Moderate                              |
| Runtime overhead       | Sync barrier at checkpoint         | Minimal                           | Piggybacked control info + extra ckpts |
| Autonomy               | Low                                | High                              | Medium                                |

The core trade is *coordination cost now* versus *recovery complexity and risk later*. Coordinated checkpointing pays a synchronization cost at checkpoint time to make recovery trivial and domino-free; uncoordinated pays nothing at checkpoint time but risks the domino effect and needs complex recovery-line computation and multi-checkpoint retention. CIC is the engineered middle ground, using message-piggybacked hints to force just enough extra checkpoints to keep recovery bounded without a global barrier. Most modern systems favor coordinated checkpointing (e.g., Flink's barrier snapshots) precisely because domino-free recovery is worth the coordination cost.

A subtle cost of uncoordinated checkpointing that the table understates is *garbage collection of useless checkpoints*. Because you cannot know in advance which local checkpoints will end up on a valid recovery line, you must retain *multiple* checkpoints per process and periodically compute which old ones are no longer reachable by any possible recovery line so they can be deleted. This bookkeeping — tracking dependencies, computing recovery lines, garbage-collecting — is real ongoing complexity that offsets the "free at checkpoint time" appeal. Coordinated checkpointing sidesteps it entirely: one consistent global checkpoint at a time, so each process retains exactly one, and the previous one can be discarded the moment a new global checkpoint completes. This asymmetry in *storage and bookkeeping* overhead, on top of the domino risk, is why the industry has largely converged on coordinated (barrier-based) checkpointing for new systems, reserving uncoordinated and CIC schemes for specialized settings where checkpoint-time coordination is genuinely prohibitive.

### 4.5 Pessimistic vs. optimistic vs. causal message logging

| Dimension                  | Pessimistic                 | Optimistic                     | Causal                              |
| -------------------------- | --------------------------- | ------------------------------ | ----------------------------------- |
| Determinant durability     | Synchronous, before acting  | Async, batched (volatile first)| Volatile + piggybacked on messages  |
| Failure-free latency       | Higher (stable write on path)| Lowest                        | Low (no stable write on path)       |
| Orphan processes possible? | Never                       | Yes (on unflushed loss)        | Never (causally replicated)         |
| Recovery scope             | Local (only failed process) | May cascade (bounded)          | Local (reconstruct from peers)      |
| Bookkeeping complexity     | Low                         | Medium (dependency tracking)   | High (vector-clock-like)            |
| Message size overhead      | None                        | None                           | Higher (piggybacked determinants)   |

The axis is *how aggressively determinants are made durable* versus *how much recovery complexity you tolerate*. Pessimistic buys the simplest, orphan-free recovery with per-message latency; optimistic buys the best failure-free speed at the cost of possible orphans and cascading rollback; causal cleverly gets orphan-free recovery *without* a synchronous stable write by spreading determinants causally through messages, paying instead in message size and bookkeeping. All three rest on the piecewise-deterministic assumption and the notion of determinants; they differ only in durability strategy.

Message logging and checkpointing are not mutually exclusive; the strongest systems combine them. Even pessimistic logging still needs *checkpoints* — otherwise replay from process birth would be unbounded, exactly the §3.4 problem — so message-logging schemes always pair per-process checkpoints (to bound replay length) with determinant logging (to make the replay deterministic). The division of labor is clean: checkpoints answer "where do I restart from?" and determinants answer "how do I replay deterministically from there?" This is why message logging is best understood as *checkpointing plus a mechanism to avoid coordinating those checkpoints*: instead of coordinating checkpoints to guarantee a consistent recovery line (the coordinated-checkpointing approach), you let checkpoints be uncoordinated and use logged determinants to reconstruct consistency by replay. The two families — coordinated checkpointing and message logging — are thus alternative solutions to the *same* problem (consistent, domino-free distributed recovery), and a given system picks the one whose costs (coordination overhead vs. per-message logging overhead) best fit its workload.

There is a nice way to see causal logging as "having your cake and eating it too," which also clarifies its cost. Pessimistic logging achieves orphan-freedom by making determinants durable on *stable storage* before acting — a synchronous disk write on the hot path. Causal logging achieves the same orphan-freedom by making determinants durable in the *distributed memory of other processes* before their effects can propagate — it piggybacks a process's not-yet-stable determinants onto every message it sends, so any process that could be affected by an event also holds the information needed to recreate it. Since a single simultaneous crash of *all* holders is required to lose a determinant (and that is the same assumption under which no recovery scheme works), causal logging is orphan-free without touching the disk on the critical path. The price is paid in the network and in bookkeeping: messages grow to carry piggybacked determinants, and processes maintain vector-clock-like structures to know which determinants each peer already has (so they can stop piggybacking them). It is a beautiful trade of *disk latency* for *network bandwidth and CPU*, and which side of that trade wins depends entirely on your hardware and message rates.

### 4.6 Sharp vs. fuzzy checkpoint

| Dimension               | Sharp (consistent) checkpoint         | Fuzzy checkpoint                          |
| ----------------------- | ------------------------------------- | ----------------------------------------- |
| System pause            | Yes — quiesce and flush all           | No — runs concurrently                    |
| On-disk image at ckpt   | Fully consistent                      | Inconsistent; reconciled by redo/undo     |
| Records                 | "Everything is flushed here"          | Active txns + dirty page table            |
| Latency impact          | High (stall)                          | Low                                       |
| Recovery complexity     | Low (start clean at checkpoint)       | Higher (analysis + redo from dirty pages) |
| Used by                 | Simple systems                        | ARIES / production databases              |

Sharp checkpoints trade a service stall for simple recovery; fuzzy checkpoints trade recovery complexity for zero stall. Production databases universally choose fuzzy checkpointing because a multi-second stall on a busy server is unacceptable, and ARIES's analysis/redo/undo machinery exists precisely to make fuzzy checkpoints correct. Teaching systems often start with sharp checkpoints because they are far easier to reason about, then explain fuzzy checkpoints as the performance-driven refinement — which is the pedagogical path this chapter follows.

The distributed analogue of this sharp-versus-fuzzy tension is exactly the difference between a stop-the-world global snapshot and Chandy-Lamport. A "sharp" global snapshot would require pausing every process at one instant (impossible without a global clock, and disruptive even if approximated), whereas Chandy-Lamport is the "fuzzy" approach: it never stops the computation, records local states at different real times, and relies on marker discipline plus in-flight capture to make the assembled snapshot consistent. In both the single-node and distributed cases, the pattern is identical — avoid the stall by capturing a *logically* consistent image from a *physically* running system, and pay for it with a more sophisticated reconciliation mechanism (redo/undo on one node, markers-and-channel-recording across many). Recognizing this parallel is one of the payoffs of studying single-node and distributed recovery together: they are two instances of the same "snapshot a moving target" problem.

---

## 5. How it works — step by step

This section builds the mechanisms of the chapter from the ground up, starting with the single-node durability primitives (WAL, redo, snapshot, compaction) and progressing to the distributed protocols (Chandy-Lamport, consistent-cut checking, domino illustration, message-logging determinants) and finally the throughput optimization (group commit). The primary language is idiomatic, race-free Go — using `sync.Mutex` for shared state, `context.Context` for lifecycle, `os.File.Sync` for the durability barrier, and Go's FIFO channels for message passing — with Python and pseudocode where they express an idea more clearly. Each example is preceded by prose explaining not just *what* the code does but *why* each ordering and synchronization choice is required for correctness under arbitrary crash timing. Read the examples in order; later ones assume the concepts established by earlier ones.

### 5.1 A minimal append-only WAL with fsync (Go)

The heart of durability is an append-only log where each record is framed (length-prefixed), checksummed, and forced to stable storage with `File.Sync()` before the write is acknowledged. The framing lets recovery walk the log record by record; the checksum lets recovery detect a torn trailing record and stop cleanly; the `Sync()` is the actual durability barrier that pushes bytes past the OS page cache and (ideally) the disk's write cache. The three paragraphs of theory in §1.2 collapse into a handful of lines of disciplined I/O: encode, checksum, append, sync, *then* acknowledge.

Note the ordering carefully. We `Write` the framed bytes, then `Sync`, and only after `Sync` returns do we consider the record durable. If we crash before `Sync` returns, the record may or may not be present — but because we have not yet acknowledged, that is acceptable (the client will retry). If we crash after `Sync`, the record is guaranteed present. This is the golden rule made concrete: the log record is durable *before* we act on it or tell anyone it succeeded.

The `bufio.Writer` layer deserves a word, because it introduces a second buffering layer that must be managed correctly. Bytes written to the `bufio.Writer` sit in the *application's* buffer until `Flush` pushes them to the OS, and then sit in the *OS page cache* until `Sync` pushes them to the device. Both hops are required for durability: `Flush` alone leaves the data in the OS cache (lost on OS crash or power loss), and `Sync` without a preceding `Flush` would sync only whatever had already left the application buffer. The code therefore always does `Flush` then `Sync`, in that order, before returning. Getting this two-layer ordering wrong is a subtle and common source of durability bugs — a program that calls `Sync` but forgets `Flush` (or uses a buffered writer without flushing) will `fsync` an empty or partial view and silently lose the buffered data on a crash.

The checksum (CRC32C via `crc32.Castagnoli`) is computed over the record payload and stored alongside the length prefix. On read, we recompute and compare; a mismatch means a torn or corrupt record, at which point recovery treats the log as ending at the last valid record. This "truncate at first bad record" policy is exactly how PostgreSQL, etcd, and Kafka handle a partially written trailing record after a crash.

Two design choices in the code deserve extra comment. First, the mutex around `Append` serializes writers so that framed records never interleave on disk — two concurrent `Append` calls must not braid their bytes together, which would corrupt the framing irreparably. In a higher-throughput design you would replace this coarse lock with a group-commit pipeline (§5.9), but the correctness requirement is the same: records are written atomically with respect to one another. Second, note that `Replay` returns `nil` (success) rather than an error when it hits a torn or corrupt trailing record; this is deliberate, because a torn *trailing* record is the *expected* result of a crash mid-append, not a fault. A corrupt record in the *middle* of the log (with valid records after it) would be a genuinely alarming sign of media corruption, and a production implementation would distinguish these cases — e.g., by verifying the log tail on a clean shutdown so that any mid-log corruption is unambiguously a hardware problem.

```go
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Record framing on disk:  [len:uint32][crc:uint32][payload:len bytes]
type WAL struct {
	mu   sync.Mutex
	f    *os.File
	w    *bufio.Writer
}

func Open(path string) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644)
	if err \!= nil {
		return nil, err
	}
	return &WAL{f: f, w: bufio.NewWriter(f)}, nil
}

// Append frames, buffers, flushes, and fsyncs a record, then returns.
// Only after Sync succeeds is the record considered durable.
func (l *WAL) Append(payload []byte) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, castagnoli))

	if _, err := l.w.Write(hdr[:]); err \!= nil {
		return err
	}
	if _, err := l.w.Write(payload); err \!= nil {
		return err
	}
	if err := l.w.Flush(); err \!= nil { // flush bufio -> OS
		return err
	}
	return l.f.Sync() // fsync: OS page cache -> stable storage (durability barrier)
}

// Replay walks the log, yielding each intact record. It stops silently at the
// first torn/corrupt record (crash during a partial append).
func (l *WAL) Replay(apply func(payload []byte) error) error {
	if _, err := l.f.Seek(0, io.SeekStart); err \!= nil {
		return err
	}
	r := bufio.NewReader(l.f)
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err \!= nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil // clean end (or torn header) -> stop
			}
			return err
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		want := binary.LittleEndian.Uint32(hdr[4:8])
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err \!= nil {
			return nil // torn payload -> treat as end of log
		}
		if crc32.Checksum(buf, castagnoli) \!= want {
			return nil // corrupt record -> stop replay here
		}
		if err := apply(buf); err \!= nil {
			return err
		}
	}
}

func (l *WAL) Close() error { return l.f.Close() }
```

### 5.2 A redo-log apply loop (Go)

A redo log stores after-images; recovery replays them forward, applying each to the in-memory state, and idempotency is preserved because re-applying the same "set key to value" is harmless. The loop below decodes each record into a key/value pair and applies it to a map. Because "last write wins" for a given key, replaying the whole log leaves the map in exactly the state implied by the log's final values — this is the essence of redo recovery and, not coincidentally, of log-compacted changelogs.

The subtlety worth internalizing is *why* redo can safely reapply changes that may already be present in a checkpoint: each apply is a total overwrite of a key, so applying it twice equals applying it once. In systems where operations are *not* naturally idempotent (e.g., "increment counter"), redo must instead compare an LSN stored with the data against the record's LSN and skip already-applied changes — the `pageLSN` trick from ARIES (§1.5). The map version here relies on operation idempotency; the §7 program uses the same principle.

It is instructive to contrast this redo loop with the general ARIES redo phase to see what has been simplified away. ARIES must handle *page-granular* redo with an LSN test per page, because its data lives in fixed-size pages that are flushed independently and may each be at a different point in the log. Our map-based store has no pages — the entire state is in memory and reconstructed wholesale from the log — so there is no per-page LSN to track and no "start redo from the minimum recLSN" optimization; we simply replay the whole tail. This is the luxury of an in-memory state machine: recovery is "load snapshot, replay tail," full stop. The price is that the entire state must fit in memory and must be reconstructable from the log, which is exactly the model of Redis, of Raft state machines, and of many stream-processing operators — a large and important class of systems for which the simple redo loop, not the full page-based ARIES machinery, is the right tool.

```go
type kv struct{ key, val string }

func decode(rec []byte) kv { /* ...parse "SET key val"... */ return kv{} }

func redoApply(records [][]byte, state map[string]string) {
	for _, rec := range records {
		e := decode(rec)
		state[e.key] = e.val // idempotent overwrite: safe to repeat
	}
}
```

### 5.3 Snapshot + truncate routine (Go)

Snapshotting serializes the current in-memory state to a durable file and records the log position it corresponds to; truncation then discards log records older than that position, bounding growth. The routine below writes the snapshot to a temp file, `fsync`s it, atomically renames it into place (so a crash never leaves a half-written snapshot as the "current" one), and only *then* truncates the log. Ordering matters: snapshot must be durable *before* the log is truncated, or a crash between the two loses data that lived only in the not-yet-durable snapshot and the now-deleted log.

Observe the concurrency choice of copying the state and noting the log offset *under the lock*, then releasing the lock before the slow serialization and `fsync`. This keeps the critical section short — foreground writes are blocked only for the quick copy, not for the entire (potentially large and slow) snapshot write — while still capturing a consistent logical image, because the copy and the offset are taken atomically together. Taking the state copy and the offset *without* holding the lock would risk capturing a torn logical image (state from one instant, offset from another), which could cause replay to skip or double-apply records. The pattern "capture a consistent point under a brief lock, do the slow durable write unlocked" is the single-node echo of the distributed snapshot's central goal — grab a consistent instant without stalling the system — and it recurs in every low-pause snapshotting design.

The atomic-rename pattern (`write temp` → `fsync temp` → `rename` → `fsync dir`) is the standard idiom for crash-safe file replacement on POSIX systems, because `rename` is atomic: the snapshot file either points at the old or the new content, never a torn mixture. This is the file-level analogue of the WAL invariant — make the new thing fully durable before you make it the authoritative thing.

One easily-forgotten detail is the final `fsync` of the *directory* after the rename. On POSIX, `rename` updates the directory entry, and that directory metadata change is itself buffered in the page cache; a crash after `rename` returns but before the directory is `fsync`ed can leave the directory still pointing at the old name. Forgetting the directory `fsync` is a classic subtle durability bug that only surfaces under power loss, and it has bitten many production systems. The complete, correct idiom is therefore: write temp, `fsync` temp (durable content), `rename` (atomic swap), `fsync` the containing directory (durable name). The reference code in §5.3 and §7 focuses on the content `fsync` for brevity, but a hardened implementation must add the directory `fsync` — a good reminder that "durable" requires forcing *every* layer that a crash could lose, including the humble directory entry.

```go
func (s *Store) Snapshot(dir string) error {
	s.mu.Lock()
	// copy state + note the log offset under the lock, then release
	stateCopy := s.cloneState()
	logPos := s.wal.Offset()
	s.mu.Unlock()

	tmp := dir + "/snapshot.tmp"
	f, err := os.Create(tmp)
	if err \!= nil {
		return err
	}
	if err := writeState(f, stateCopy, logPos); err \!= nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err \!= nil { // snapshot durable...
		f.Close()
		return err
	}
	f.Close()
	if err := os.Rename(tmp, dir+"/snapshot"); err \!= nil { // ...then atomically install
		return err
	}
	return s.wal.TruncateBefore(logPos) // only now safe to discard old log
}
```

### 5.4 Log compaction (Python)

Compaction rewrites the log to keep only the latest value per key, discarding superseded records, and handles deletes via tombstones. The Python routine below reads all records, folds them into a dict keeping last-write-wins, then writes out one record per surviving key; tombstoned keys are dropped from the output (assuming the retention window has elapsed). This transforms an unbounded event log into a bounded changelog whose replay reproduces the identical final state.

The correctness hinge is tombstone handling: a delete must *survive compaction long enough* for every replica/reader to observe it, or a lagging reader that missed the delete will keep the stale value forever. Production systems (Kafka) attach a retention timestamp to tombstones and only drop them after `delete.retention.ms`; the simplified version here assumes single-reader semantics and drops immediately.

Note the order-preservation subtlety in the fold: because Python dicts preserve insertion order and we iterate `records` in log order, the fold naturally implements last-write-wins, and the output dict's iteration order reflects first-insertion order — which is usually fine for a changelog but is *not* guaranteed to reproduce the original log's ordering of interleaved keys. If your recovery depends on cross-key ordering (it should not, for a key-value store, but might for other structures), compaction that reorders records would be unsound. This is a reminder that compaction is only safe when the *final state* is a pure function of the *set* of latest per-key values, independent of their order — the last-write-wins-per-key property again. For a flat key-value map this holds trivially; for richer structures, verify it before compacting, because a compaction that silently reorders can introduce bugs that only appear after recovery, long after the compaction ran.

```python
def compact(records):
    latest = {}          # key -> value, or TOMBSTONE
    for rec in records:  # fold in log order: last write wins
        if rec.op == "SET":
            latest[rec.key] = rec.value
        elif rec.op == "DEL":
            latest[rec.key] = TOMBSTONE
    out = []
    for key, value in latest.items():
        if value is TOMBSTONE:
            continue     # (real systems: keep until retention window passes)
        out.append(Record("SET", key, value))
    return out
```

### 5.5 Chandy-Lamport marker handling (Go, channels)

The Chandy-Lamport core is a per-process handler for markers and application messages that records local state on the *first* marker and records in-flight channel contents *between* markers. The Go sketch below models each process as a goroutine reading a merged input; on the first marker it snapshots its own state, marks itself recording on all *other* channels, and forwards markers; on a subsequent marker for a channel it stops recording that channel and finalizes its captured messages.

The invariant the code enforces mirrors §1.10 exactly: recording starts the moment local state is captured and stops, per channel, when that channel's marker arrives. Because channels are FIFO, everything captured in that window is precisely the set of messages sent-before-but-received-after the cut on that channel — the in-flight state that makes the snapshot consistent.

In a real Go implementation, the FIFO-channel assumption maps beautifully onto Go's own channels, which are FIFO by construction — a happy accident that makes Go an unusually pleasant language for prototyping Chandy-Lamport. Each directed communication link becomes a `chan any` carrying an interface value that is either an application message or a `Marker`, and a per-process goroutine selects over its incoming channels, dispatching to `onMarker` or `onAppMessage`. The one piece the sketch elides for brevity is the merge of multiple incoming channels into the process's event loop and the termination detection (every process has seen a marker on every incoming channel); Exercise 2 in §13 asks you to fill these in. Building this end-to-end and asserting that the recorded total is conserved across many randomized runs is the single most effective way to move from "I can recite the marker rules" to "I understand why they are correct," which is why it is the flagship hands-on exercise of the chapter.

```go
type Marker struct{ from int }

type Process struct {
	id         int
	state      int                 // local state (e.g., balance)
	recorded   bool                // have we recorded our own state?
	snapState  int                 // captured local state
	recording  map[int]bool        // channel -> currently recording in-flight?
	channelMsg map[int][]int       // channel -> captured in-flight messages
	out        map[int]chan any    // outgoing channels to neighbors
}

// onMarker implements the two Chandy-Lamport rules.
func (p *Process) onMarker(m Marker) {
	if \!p.recorded {
		p.snapState = p.state       // rule 1a: record own state
		p.recorded = true
		p.channelMsg[m.from] = nil  // rule 1b: channel we got marker on is empty
		for peer, ch := range p.out { // rule 1c: send markers before more app msgs
			ch <- Marker{from: p.id}
			_ = peer
		}
		for peer := range p.out {   // rule 1d: start recording all OTHER in-channels
			if peer \!= m.from {
				p.recording[peer] = true
			}
		}
	} else {
		p.recording[m.from] = false // rule 2: stop recording this channel; it is final
	}
}

// onAppMessage records the message as in-flight iff we are recording that channel.
func (p *Process) onAppMessage(from, val int) {
	p.state += val
	if p.recording[from] {
		p.channelMsg[from] = append(p.channelMsg[from], val)
	}
}
```

### 5.6 A consistent-cut check (pseudocode)

Given a cut (one frontier event per process) we can verify consistency by checking that no message crosses the cut *backward* — i.e., no received-before-cut message was sent-after-cut. The check iterates over all delivered messages and rejects the cut if any receive is included while its send is excluded.

This is the operational form of the formal definition in §1.9: left-closure under happened-before. In practice, snapshot algorithms *construct* consistent cuts rather than testing arbitrary ones, but the checker is invaluable for validating a snapshot implementation in tests (see §13).

Note that the checker treats a *forward-crossing* message (send in the cut, receive outside) as perfectly consistent — it is simply an in-flight message, exactly the kind Chandy-Lamport captures as channel state. Only the *backward-crossing* case (receive in the cut, send outside) is rejected. This asymmetry is the algorithmic expression of causality's one-directionality: causes precede effects, never the reverse, so a snapshot may legitimately contain a cause whose effect has not yet happened (a message sent but not yet received) but never an effect whose cause has not yet happened (a message received but not yet sent). Keeping this asymmetry straight is the crux of reasoning correctly about cuts, and the four-line checker encodes it precisely.

The checker embodies a valuable testing philosophy: rather than trusting that your Chandy-Lamport implementation produces consistent cuts, *verify* it by feeding the recorded cut and the full message trace into `isConsistent` and asserting it returns true. Property-based testing pairs beautifully with this — generate random valid executions, run your snapshot algorithm at random points, and assert both that the cut is consistent and that any conserved quantity (total tokens/money) is preserved in the recorded state. Because these two properties (consistency and conservation) are exactly what the algorithm promises, an implementation bug will almost certainly violate one of them on some random input, and the checker catches it automatically. This is far more effective than hand-picking a few example runs, and it is the recommended way to validate the Exercise 2 implementation.

```pseudocode
function isConsistent(cut, messages):
    for each m in messages:
        sendInCut = (m.sendEvent  <= cut[m.sender])    # send before/at frontier?
        recvInCut = (m.recvEvent  <= cut[m.receiver])  # recv before/at frontier?
        if recvInCut and not sendInCut:
            return false   # received before cut but sent after -> inconsistent
    return true            # every recv-in-cut has its send-in-cut
```

### 5.7 Uncoordinated-checkpoint domino illustration (pseudocode)

To make the domino effect concrete, the pseudocode below models three processes taking independent checkpoints and exchanging messages, then simulates a crash and computes the cascade of forced rollbacks. Rolling back a process discards messages it sent after its restored checkpoint; any receiver of such a message must roll back to before that receive, and the process repeats until a fixpoint — the recovery line.

Running this on adversarially interleaved checkpoints/messages shows the cascade unwinding potentially to the initial state — the domino effect in miniature. The same routine, given *coordinated* checkpoints, terminates immediately with no cascade, illustrating why coordination is worth its cost.

Notice that this illustration deliberately uses uncoordinated checkpoints so that the domino can arise; the same processes and messages under *coordinated* checkpoints would never produce orphans, because coordination guarantees the local checkpoints already form a consistent cut. Running both configurations side by side — uncoordinated (dominoes) versus coordinated (no cascade) — over the identical message trace is the most convincing demonstration of why coordination is worth its cost, and it is exactly what Exercise 4 in §13 asks you to build. Seeing the cascade appear and then vanish with a single change of checkpointing strategy converts the abstract warning into a lived understanding.

The `while changed` loop computing the recovery line is worth recognizing as a standard *fixpoint iteration*: keep forcing rollbacks as long as any orphan remains, and stop when a full pass finds none. This is guaranteed to terminate because each rollback moves a process *strictly earlier* and there are finitely many checkpoints, so the process cannot roll back forever — in the worst case it reaches its initial checkpoint (the domino bottoming out). The resulting `rolledBack` map is the recovery line: the latest set of checkpoints, one per process, that is jointly consistent (no orphan messages between them). Implementing this fixpoint and watching how the *number of iterations* and the *final recovery line* change as you vary the checkpoint/message schedule builds a concrete, quantitative feel for how communication density drives domino severity — the abstract warning of §2.5 becomes a number you can watch grow.

```pseudocode
function recoveryLine(checkpoints, messages, crashedProc):
    rolledBack = { crashedProc -> latestCheckpoint(crashedProc) }
    changed = true
    while changed:
        changed = false
        for m in messages:
            if isOrphan(m, rolledBack):        # sent after sender's restored ckpt,
                r = m.receiver                 # but received before receiver's ckpt
                earlier = checkpointBefore(r, m.recvEvent)
                if earlier < rolledBack[r]:
                    rolledBack[r] = earlier    # force receiver further back
                    changed = true             # cascade continues (domino\!)
    return rolledBack                          # fixpoint = the recovery line
```

### 5.8 Message-logging determinant capture (pseudocode)

Message logging captures, for each received message, a **determinant**: enough to replay the reception deterministically — the message content and its position in the receive order. Pessimistic logging forces the determinant to stable storage *before* the process acts on the message; the pseudocode below shows that critical ordering.

Because the determinant is durable before any influenced action, a crash-and-replay regenerates the identical message sequence and hence identical outgoing messages, so no surviving process ever observes an effect that cannot be recreated — the orphan-free guarantee. Optimistic logging removes the synchronous `flush` (buffering determinants), trading that guarantee for speed.

Notice that the determinant captures both the *content* and the *order* (`seq`) of the reception, and that both are essential. Content alone is insufficient because a process that receives the same two messages in a different order can reach a different state (imagine "set x=1" and "set x=2" — order determines the final value); the `order` field pins down the interleaving so replay reproduces the exact sequence. In a system with multiple incoming channels, the determinant must record the *global* receive order across all channels, not just per-channel order, because the application's behavior depends on the merged sequence it actually observed. Getting this ordering capture complete and correct is the crux of a real message-logging implementation, and it is why the piecewise-deterministic assumption specifically calls out "message receptions *and their order*" as the non-deterministic events to be logged.

The single line that separates pessimistic from optimistic logging — whether `stableLog.flush()` runs *before* or *after* `deliverToApplication(msg)` — is one of the highest-leverage one-line design decisions in all of rollback recovery. Move the flush before delivery and you get orphan-freedom at the cost of a synchronous durability barrier on every message receive; move it after (or make it periodic/asynchronous) and you get low latency at the risk of orphans on crash. This is a beautiful illustration of how a subtle ordering choice — the *same* kind of ordering choice as the WAL golden rule (log before act) — governs a system-wide correctness property. Indeed, pessimistic message logging *is* the WAL golden rule applied to non-deterministic events: make the determinant durable before you act on it, just as you make the change durable before you apply it. Seeing this unity across the single-node and distributed halves of the chapter is deeply satisfying and a sign that you have grasped the underlying principle rather than memorized two separate rules.

```pseudocode
receiveSequence = 0
on receive(msg):
    receiveSequence += 1
    det = Determinant(source=msg.src, seq=receiveSequence,
                      content=msg.payload, order=receiveSequence)
    stableLog.append(det)
    stableLog.flush()          # PESSIMISTIC: durable BEFORE acting
    deliverToApplication(msg)  # only now may the app act / send influenced msgs
```

### 5.9 Group commit (Go)

Group commit amortizes the expensive `fsync` across many concurrent writers by collecting a batch of pending appends and issuing a single `Sync` for all of them, dramatically raising throughput at the cost of a small added latency (each writer waits for the batch). The sketch coordinates writers via a shared buffer and a single flusher that syncs and then releases everyone waiting.

This is the concrete expression of the durability-vs-throughput dial from §2.6: one `fsync` per write is maximally durable but slow; one `fsync` per *batch* is nearly as durable (the only loss window is un-batched in-flight writes, which were never acknowledged) and vastly faster. PostgreSQL, etcd, and Kafka all implement variants of this.

The correctness invariant that makes group commit safe rather than a durability compromise is precisely that *no writer's result channel is signaled until the shared `fsync` returns*. In the sketch, every `results[i]` receives its error only *after* `l.f.Sync()` completes, so every acknowledged write is genuinely durable — group commit trades *latency* (each writer waits for the batch) for *throughput* (one `fsync` amortized over many writes), but it does **not** trade away durability. This is the good kind of batching: it makes durable writes cheaper without weakening the guarantee. Contrast this with the *bad* kind of batching some systems offer — acknowledging before the flush and flushing periodically — which genuinely weakens durability by opening a loss window for acknowledged data. When you evaluate a system's "commit batching" feature, the crucial question is exactly this: does it ack before or after the shared flush? Before is a durability compromise you must consciously accept; after is a free lunch you should always take.

```go
func (l *WAL) groupCommit(payloads [][]byte, results []chan error) {
	l.mu.Lock()
	for _, p := range payloads {
		_ = l.writeFramed(p) // buffer all records first
	}
	err := l.f.Sync()        // ONE fsync for the whole batch
	l.mu.Unlock()
	for _, ch := range results {
		ch <- err            // release all waiting writers together
	}
}
```

---

## 6. Mental models / diagrams

The diagrams below are the visual counterparts to the prose and code, and several of them are worth committing to memory because they compress a whole argument into a picture. The WAL ordering timeline captures the golden rule and its crash-safety proof; the snapshot-plus-tail diagram captures bounded recovery; the Chandy-Lamport space-time diagram captures how markers sweep a consistent cut across a running system; the consistent-vs-inconsistent cut pair captures the single visual test for snapshot validity (no backward-pointing arrow); and the domino diagram captures why uncoordinated checkpointing is fragile. Space-time diagrams in particular are the lingua franca of distributed-systems reasoning, and fluency in reading them — timelines per process, arrows for messages, jagged lines for cuts — pays dividends far beyond this chapter.

### 6.1 WAL write-ordering timeline

The diagram below shows the mandatory ordering for a single durable write: the log record is framed, written, and `fsync`ed to stable storage *before* the change touches the data pages or the client is acknowledged. Reading left to right is reading forward in time; the dashed "crash line" can fall anywhere, and the invariant guarantees recovery can always cope.

```text
 time ─────────────────────────────────────────────────────────────────▶

 [1] encode+crc   [2] write to    [3] FSYNC          [4] apply to      [5] ACK
     record   ──▶  OS buffer  ──▶  (durable\!)  ──▶    data pages  ──▶   client
                                     │
              log is safe here ──────┘  (golden rule: durable BEFORE apply/ack)

 crash before [3] : record maybe absent, but NOT acked -> client retries : OK
 crash after  [3] : record present -> recovery REDOes [4] if it was lost  : OK
 crash between[3],[4]: log has intention, data doesn't -> redo fixes it    : OK
 (apply-before-log would allow: data changed, log knows nothing -> CORRUPT)
```

The key reading is the bottom block: *every* crash position is survivable because the durable log always holds at least as much information as the data files. The only unsurvivable scenario — data changed with no log record — is precisely the one the ordering forbids. This is why WAL turns arbitrary crash timing from an unbounded hazard into a bounded, redoable cleanup.

Trace the diagram with a specific crash in mind to feel its power. Imagine the guillotine falls between steps [3] and [4]: the log record is durable, but the data page was never updated and the client was never acked. On recovery, replay finds the durable record, sees the data page lacks the change (its `pageLSN` is behind), and redoes it — the system converges to the state it *would* have reached had it not crashed, and the client's eventual retry (it got no ack) is harmlessly idempotent. Now imagine the guillotine falls between [4] and [5]: both log and data reflect the change, but no ack was sent. Recovery finds the change already applied (pageLSN is current), skips the redo, and again the client retries harmlessly. In *every* position, the outcome is a consistent state plus at most a client retry — never corruption, never a silently lost ack. That uniform, boring outcome across all crash timings is the whole point of the ordering, and it is worth internalizing that the diagram is not describing one scenario but a *proof sketch* covering all of them.

### 6.2 Snapshot + log-tail recovery

Recovery loads the latest durable snapshot, then replays only the log records appended after the snapshot's position, rolling the state forward to the moment of the crash. The diagram shows the log with a snapshot boundary and the bounded "tail" that replay must process.

```text
  LOG (append-only, oldest ── newest):

  |=== truncated (captured in snapshot) ===|===== log tail =====|
  r1  r2  r3  r4  r5  r6  r7  r8 [SNAPSHOT@r8] r9  r10  r11  r12 ✗crash
                                     │                          │
                                     ▼                          ▼
                              load snapshot            replay r9..r12
                              (bounded start)          (bounded work)

  recovered_state = load(SNAPSHOT@r8) ; for r in [r9..r12]: apply(r)
```

Because the snapshot captures the cumulative effect of `r1..r8`, replay never needs those records, so they can be truncated. Recovery time is bounded by the *tail* length (r9..r12), not the log's total age — which is exactly the property that makes long-lived systems restart quickly. Snapshot frequency tunes the tail length and thus the recovery-time objective.

The diagram also makes vivid why the *ordering* of snapshot-then-truncate is non-negotiable (pitfall §8.8). The snapshot at `r8` must be fully durable before the prefix `r1..r8` is discarded; if you truncate first and crash before the snapshot is durable, you have destroyed both the log records and the not-yet-durable snapshot that was supposed to replace them — an unrecoverable hole. Read left to right, the safe sequence is: capture state and note position `r8`, write and `fsync` the snapshot, atomically install it, and only then delete `r1..r8`. Notice too that the snapshot must record its position (`r8`) so recovery knows where to resume replay; a snapshot with an unknown or wrong position would cause replay to skip records (data loss) or re-apply pre-snapshot records (harmless only if idempotent, corrupting otherwise). The tidy picture of "snapshot boundary plus tail" hides these ordering and metadata requirements, which is why the reference implementation is careful about all of them.

### 6.3 Chandy-Lamport markers capturing a cut (space-time)

This space-time diagram shows three processes with FIFO channels. P1 initiates: it records state and emits markers (`◆`). Each process, on its first marker, records its state and starts recording other channels; a channel's captured in-flight messages are those application messages (`→`) that arrive after the process started recording but before that channel's marker.

```text
 P1  ●S1───◆──────────────────────────────────────────▶  (records S1, sends markers)
       \     \
        \ m1  ◆ (P1→P2 marker)
         \      \
 P2  ●────▼──────●S2──◆────────────────────────────────▶  (m1 arrives, then marker:
              records S2, channel P1→P2 in-flight = {m1 if pre-marker})
                    \
                     ◆ (P2→P3 marker)
                      \
 P3  ●─────────────────●S3──◆──────────────────────────▶  (records S3 on first marker)

 Recorded global snapshot = { S1, S2, S3 } ∪ { in-flight msgs per channel }
 The cut is the jagged line through S1, S2, S3 — a CONSISTENT, reachable state.
```

The markers act as a per-channel "cut line has passed here" signal; FIFO ordering guarantees every pre-cut message precedes the marker and every post-cut message follows it, so the captured in-flight set is exactly right. The assembled `{S1, S2, S3}` plus channel contents is a consistent global state — reachable, causally sound, even though the three states were recorded at different real times.

Follow the marker `◆` symbols through the diagram to see the wave of recording sweep across the system. P1's markers reach P2 and P3, triggering *them* to record and emit their own markers, which in turn reach every other process — a flood fill of the communication graph. The recording "front" is exactly the cut: behind it (already recorded) is the snapshot, ahead of it is the future. Because markers travel on the same FIFO channels as application messages, this front cannot "leak" — no application message can sneak from the future side to the past side without being properly accounted for, because it would have to overtake a marker on a FIFO channel, which is impossible. The space-time diagram is the best way to *see* that the jagged recording front is a legitimate cut and that the markers are precisely the mechanism enforcing its consistency; staring at it until the flood-fill intuition clicks is one of the highest-leverage things you can do to understand the algorithm.

### 6.4 Consistent vs. inconsistent cut

The two diagrams contrast a consistent cut (no message crosses backward) with an inconsistent one (a message is received before the cut but sent after it). The backward-crossing arrow in the second is the signature of inconsistency — an effect recorded without its cause.

```text
 CONSISTENT cut (│ = cut line):        INCONSISTENT cut:
 P1 ──●────────│───────▶              P1 ──────────│──●─────▶
        \       │                                  │ /  (send AFTER cut)
     m   \      │                              m  /│
          \     │                              ◀─/ │  (recv BEFORE cut) BAD\!
 P2 ───────●───│───────▶              P2 ──●───────│───────▶
        (send & recv both              (recv is in cut, send is not:
         left of cut: OK)               effect without cause -> invalid)
```

In the left diagram, message `m`'s send and receive are both left of the cut — the cut is left-closed under happened-before, hence consistent. In the right diagram, `m` is *received* left of the cut but *sent* right of it: the snapshot records the receiver having gotten money that the sender's recorded state never sent. This is money-in-two-places (or none) — the inconsistency §3.5/§3.6 warned about, and exactly what Chandy-Lamport's marker discipline prevents.

The visual test is simple and worth memorizing: *an arrow pointing backward across the cut line (from right to left) means the cut is inconsistent.* An arrow that goes forward across the cut (send on the left, receive on the right) is fine — that is just a message in flight, captured as channel state. An arrow entirely on one side of the cut is fine — it is a message wholly before or wholly after the snapshot. Only the backward-pointing arrow is fatal, because it encodes an effect recorded without its cause. When you sketch a space-time diagram to validate a snapshot design, drawing the cut line and scanning for any right-to-left arrow is a five-second consistency check. This same visual intuition is what the `isConsistent` checker in §5.6 implements algorithmically: for every message, reject the cut if the receive is inside but the send is outside.

### 6.5 The domino effect

The diagram traces a cascade under uncoordinated checkpointing: process C crashes and rolls back, orphaning a message to B, forcing B back, which orphans a message to A, forcing A back — potentially to the start. Each `[c]` is a checkpoint; the crash triggers a chain of forced rollbacks.

```text
 A  [a0]────────[a1]────m3───────▶     crash of C forces:
                          \             C -> c1 (roll back)
 B  [b0]───[b1]───m2──────▼──[b2]──▶    C lost send of m1 -> B rolls back past recv(m1)
              \            recv(m3)     B -> b1
 C  [c0]──────▼──[c1]────m1─────────▶✗  B lost send of m2 -> A rolls back past recv(m2)
           recv(m2)        \            A -> a0   ... cascade toward initial state
                            (m1 sent after c1, lost on rollback -> orphan at B)

 Result: one crash unwinds B and A too — the DOMINO EFFECT.
```

The lesson is visceral: independent checkpoints are individually cheap but collectively fragile, because a single rollback can propagate along message dependencies until an unbounded amount of work is discarded. Coordinated checkpointing prevents this by making all local checkpoints jointly consistent; message logging prevents it by making lost messages replayable. The domino diagram is the single best argument for why "just let everyone checkpoint whenever" is a dangerous default.

Trace the cascade edge by edge to internalize the mechanism. C crashes and restores to `c1`; but C had sent `m1` *after* `c1`, so in the restored world C never sent `m1`, yet B (at `b2`) remembers receiving it — `m1` is now an orphan, so B must roll back to before it received `m1`, landing at `b1`. But B, between `b1` and `b2`, had sent `m2` to A; rolling B back to `b1` un-sends `m2`, orphaning A's receipt of it, so A must roll back past its receive of `m2` — toward `a0`. Each rollback un-sends messages, each un-sent message orphans a receiver, each orphaned receiver rolls back further: the cascade is driven entirely by the *dependency edges* (send→receive relationships) between checkpoint intervals. This is exactly what the rollback-dependency graph formalizes and what the §5.7 recovery-line computation traverses to a fixpoint. Seeing that the domino is not random but a deterministic consequence of the message-dependency structure is what turns fear of it into the ability to prevent it — by cutting the dependency edges (coordinate checkpoints) or by making un-sent messages replayable (log determinants).

---

## 7. Code snippet

This section presents a **complete, runnable Go program**: a durable key-value store backed by a write-ahead log. Every mutation is first framed with a checksum, appended to the log, and `fsync`ed to stable storage *before* the in-memory map is updated and the caller is acknowledged — the golden rule in action. On startup, `recover()` loads the latest snapshot (if any) and replays the log tail to reconstruct the exact pre-crash state. A `snapshot()` routine serializes the map, installs it atomically, and truncates the log to bound growth. The store is guarded by a `sync.Mutex` for race-freedom and uses a `context.Context` for lifecycle control of the background snapshotter.

The program is deliberately self-contained and idempotent on replay: because each record is a full "set key to value" overwrite, replaying the log any number of times converges to the same map, so crashing during recovery is harmless. The checksum on each record lets replay stop cleanly at a torn trailing record (a crash mid-append), so a partial last write never corrupts the recovered state. These two properties — idempotent replay and torn-write detection — are what make the recovery path robust against arbitrary crash timing.

Read the program as the synthesis of §5.1 (WAL), §5.2 (redo apply), and §5.3 (snapshot+truncate) into one coherent artifact. It compiles and runs with a standard Go toolchain; a `main` demonstrates putting keys, "crashing" by dropping the in-memory state, and recovering from disk.

Trace the durability contract through `Put`: it takes the mutex, calls `appendRecord` (which frames, buffers, flushes to the OS, and `Sync`s to stable storage), and only *after* `appendRecord` returns without error does it mutate `s.data` and return `nil` to the caller. The `return nil` is the acknowledgment, and by that point the record is durable — the golden rule, enforced by code structure rather than convention. If `appendRecord` fails (disk full, I/O error), `Put` returns the error *without* mutating the map, so the in-memory state never diverges from the durable log: either both reflect the change or neither does. This tight coupling of "durable" and "acknowledged and applied" is the heart of correctness, and it is worth reading the three lines of `Put` several times until the ordering is second nature.

Also observe how the concurrency design keeps the program race-free. All access to `s.data`, `s.w`, and `s.log` goes through methods that hold `s.mu`, so there is no data race even though the background snapshotter goroutine runs concurrently with foreground `Put`/`Get`/`Delete` calls. The snapshotter copies the state under the lock, releases the lock to do the slow serialization and `fsync` outside the critical section (so it does not block foreground writes for the whole snapshot duration), and re-acquires the lock only briefly to truncate the log. This "copy under lock, do slow work unlocked, finalize under lock" pattern is a common and important idiom for concurrent snapshotting; running the program under Go's race detector (`go run -race`) should report no races, which is a good sanity check when you extend it.

```go
package main

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"time"
)

var crcTab = crc32.MakeTable(crc32.Castagnoli)

// ---- record types -----------------------------------------------------------

type opType uint8

const (
	opSet opType = 1
	opDel opType = 2
)

type record struct {
	Op    opType `json:"op"`
	Key   string `json:"k"`
	Value string `json:"v"`
}

// ---- durable KV store -------------------------------------------------------

type Store struct {
	mu       sync.Mutex
	data     map[string]string
	logPath  string
	snapPath string
	log      *os.File
	w        *bufio.Writer
}

func OpenStore(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o755); err \!= nil {
		return nil, err
	}
	s := &Store{
		data:     make(map[string]string),
		logPath:  dir + "/wal.log",
		snapPath: dir + "/snapshot.json",
	}
	if err := s.recover(); err \!= nil {
		return nil, err
	}
	f, err := os.OpenFile(s.logPath, os.O_CREATE|os.O_APPEND|os.O_RDWR, 0o644)
	if err \!= nil {
		return nil, err
	}
	s.log = f
	s.w = bufio.NewWriter(f)
	return s, nil
}

// appendRecord frames [len][crc][json], flushes, and fsyncs BEFORE returning.
func (s *Store) appendRecord(r record) error {
	payload, err := json.Marshal(r)
	if err \!= nil {
		return err
	}
	var hdr [8]byte
	binary.LittleEndian.PutUint32(hdr[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(hdr[4:8], crc32.Checksum(payload, crcTab))
	if _, err := s.w.Write(hdr[:]); err \!= nil {
		return err
	}
	if _, err := s.w.Write(payload); err \!= nil {
		return err
	}
	if err := s.w.Flush(); err \!= nil {
		return err
	}
	return s.log.Sync() // durability barrier
}

// Put: log-before-apply. Durable, then in-memory, then ack (return nil).
func (s *Store) Put(key, value string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.appendRecord(record{Op: opSet, Key: key, Value: value}); err \!= nil {
		return err
	}
	s.data[key] = value
	return nil
}

func (s *Store) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.appendRecord(record{Op: opDel, Key: key}); err \!= nil {
		return err
	}
	delete(s.data, key)
	return nil
}

func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

// recover loads the snapshot (if present) then replays the log tail.
func (s *Store) recover() error {
	if b, err := os.ReadFile(s.snapPath); err == nil {
		if err := json.Unmarshal(b, &s.data); err \!= nil {
			return err
		}
	} else if \!errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := os.Open(s.logPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil // no log yet
	}
	if err \!= nil {
		return err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err \!= nil {
			return nil // clean EOF or torn header -> stop
		}
		n := binary.LittleEndian.Uint32(hdr[0:4])
		want := binary.LittleEndian.Uint32(hdr[4:8])
		buf := make([]byte, n)
		if _, err := io.ReadFull(r, buf); err \!= nil {
			return nil // torn payload -> stop
		}
		if crc32.Checksum(buf, crcTab) \!= want {
			return nil // corrupt -> stop replay
		}
		var rec record
		if err := json.Unmarshal(buf, &rec); err \!= nil {
			return nil
		}
		switch rec.Op { // idempotent apply
		case opSet:
			s.data[rec.Key] = rec.Value
		case opDel:
			delete(s.data, rec.Key)
		}
	}
}

// snapshot serializes state, installs atomically, then truncates the log.
func (s *Store) snapshot() error {
	s.mu.Lock()
	b, err := json.Marshal(s.data)
	s.mu.Unlock()
	if err \!= nil {
		return err
	}
	tmp := s.snapPath + ".tmp"
	f, err := os.Create(tmp)
	if err \!= nil {
		return err
	}
	if _, err := f.Write(b); err \!= nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err \!= nil { // snapshot durable...
		f.Close()
		return err
	}
	f.Close()
	if err := os.Rename(tmp, s.snapPath); err \!= nil { // ...then install atomically
		return err
	}
	// truncate log now that snapshot captures all prior state
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.w.Flush(); err \!= nil {
		return err
	}
	if err := s.log.Truncate(0); err \!= nil {
		return err
	}
	_, err = s.log.Seek(0, io.SeekStart)
	return err
}

// snapshotter runs periodic snapshots until the context is cancelled.
func (s *Store) snapshotter(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = s.snapshot()
		}
	}
}

func (s *Store) Close() error {
	if err := s.w.Flush(); err \!= nil {
		return err
	}
	return s.log.Close()
}

func main() {
	dir := "./kvdata"
	s, err := OpenStore(dir)
	if err \!= nil {
		panic(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	go s.snapshotter(ctx, 5*time.Second)

	_ = s.Put("alice", "100")
	_ = s.Put("bob", "50")
	_ = s.Put("alice", "70") // last write wins on replay
	if v, ok := s.Get("alice"); ok {
		fmt.Println("alice =", v) // 70
	}

	cancel()
	_ = s.Close()

	// Simulate a crash + restart: reopen from disk only.
	s2, err := OpenStore(dir)
	if err \!= nil {
		panic(err)
	}
	defer s2.Close()
	v, _ := s2.Get("alice")
	fmt.Println("after recovery, alice =", v) // 70, reconstructed from disk
}
```

---

## 7b. Worked example (trace, step by step)

Two traces follow: a full Chandy-Lamport run across three processes (the distributed centerpiece) and a short WAL recovery trace (the single-node centerpiece). Work through each with pen and paper if you can, tracking the state of every process and channel at each step; the distributed trace in particular only truly clicks once you have watched the in-flight message get captured exactly once and the total conserve. These traces are the concrete payoff of all the preceding theory — the moment where "markers separate pre-cut from post-cut messages" becomes a specific sequence of steps producing a specific, conserved answer.

### Chandy-Lamport run on P1, P2, P3

We trace a snapshot over three processes holding a conserved quantity (say, tokens), fully connected by reliable **FIFO** channels. Initial states: `P1=5`, `P2=3`, `P3=2` (total `10`). Just before the snapshot, `P1` sends `2` tokens to `P2` (a message `m` in flight), so `P1` has already debited to `3`. We follow the marker discipline of §1.10 step by step.

1. **P1 initiates.** `P1` records its own state: `S1 = 3` (it already sent `m=2`). It then sends a **marker** on every outgoing channel: on `P1→P2` (after `m`, because FIFO preserves order) and on `P1→P3`. `P1` begins recording its other incoming channels (`P2→P1`, `P3→P1`).
2. **The in-flight message `m` travels on `P1→P2` ahead of the marker** (FIFO guarantees `m` precedes the marker on that channel).
3. **P2 receives `m` first**, before any marker. It applies it: `P2 = 3 + 2 = 5`. (P2 has not yet recorded its state, so nothing is recorded about `m` as a channel message yet.)
4. **P2 receives the marker on `P1→P2`.** This is P2's *first* marker, so it records its own state now: `S2 = 5`. It records channel `P1→P2` as **empty** (the marker was the boundary; `m` already arrived and is folded into `S2`, and nothing sits between the state-recording instant and the marker). P2 sends markers on all its outgoing channels (`P2→P1`, `P2→P3`) and begins recording its other incoming channels (`P2`'s channels from P1 already done via first marker; it records `P3→P2`).
5. **P3 receives the marker on `P1→P3`** (its first marker). It records `S3 = 2`, records channel `P1→P3` as **empty**, sends markers on `P3→P1`, `P3→P2`, and begins recording `P2→P3`.
6. **Remaining markers flow and are received as "subsequent" markers.** For example, `P1` receives markers on `P2→P1` and `P3→P1`; each is a subsequent marker, so `P1` stops recording that channel and finalizes it as whatever it captured (here, empty — no application messages were sent on those channels during the window). Likewise `P2` receives the marker on `P3→P2` (finalizes `P3→P2` = empty) and `P3` receives the marker on `P2→P3` (finalizes `P2→P3` = empty).
7. **Termination.** Every process has now received a marker on *every* incoming channel. The snapshot is complete.
8. **Assemble the recorded global state.** Process states: `S1=3, S2=5, S3=2`. Channel states: all recorded channels empty (the only in-flight message `m` was folded into `S2` before P2's marker). **Total = 3 + 5 + 2 + 0 = 10** — tokens conserved, no double count, no loss. The recorded cut `{S1=3, S2=5, S3=2}` is a *consistent, reachable* global state even though the three states were recorded at different real instants.

The critical takeaway from step 4: because the channel is FIFO, the in-flight `m` provably arrives *before* P2's first marker, so it is captured in P2's recorded state and the channel is correctly recorded as empty — the algorithm counts `m` exactly once. Had the channel been non-FIFO, the marker could overtake `m`, P2 would record `S2=3` *and* later capture `m=2` as channel state, double-counting to `12`. This is the concrete reason Chandy-Lamport *requires* FIFO channels.

It is worth restating the termination and consistency arguments in the context of this specific trace. Termination is guaranteed because every channel carries exactly one marker per snapshot and there are finitely many channels, so after a bounded number of message deliveries every process has received a marker on every incoming channel (step 7). Consistency is guaranteed because the recorded cut — the set of local states `{S1, S2, S3}` together with the captured channel contents — is left-closed under happened-before: no process recorded a state reflecting a message whose send is not also in the snapshot, precisely because the marker discipline plus FIFO ordering ensures every pre-cut send is accounted for (either folded into a recorded state or captured as channel state) and no post-cut send is ever recorded. The conserved total of `10` in step 8 is the observable *consequence* of this consistency: a conserved quantity is conserved in the recorded state exactly when that state is a consistent, reachable one. If you ever implement the algorithm and find the total *not* conserved, you have a consistency bug — most likely a violated FIFO assumption or a mistake in when you start or stop recording a channel.

### WAL recovery trace

Now a short single-node WAL trace using the §7 store. Suppose the log on disk (after a crash) contains, in order, valid records: `SET alice=100`, `SET bob=50`, `SET alice=70`, then a *torn* trailing fragment `SET ali` (a crash mid-append) whose checksum will not validate.

1. **Startup:** no snapshot exists, so `data = {}`.
2. **Replay r1** `SET alice=100`: checksum OK → `data = {alice:100}`.
3. **Replay r2** `SET bob=50`: checksum OK → `data = {alice:100, bob:50}`.
4. **Replay r3** `SET alice=70`: checksum OK → `data = {alice:70, bob:50}` (last write wins).
5. **Replay r4** torn fragment: `io.ReadFull` returns short (or the CRC mismatches) → replay **stops cleanly**, discarding the partial record.
6. **Recovered state** = `{alice:70, bob:50}` — exactly the last acknowledged state, with the un-acknowledged torn write correctly ignored. Replaying the same log again yields the identical map (idempotent), so a crash *during* this recovery is harmless.

This trace demonstrates all three of the WAL's crash-safety properties in one small example. *Durability*: every acknowledged write (`alice=100`, `bob=50`, `alice=70`) survived, because each was `fsync`ed before its acknowledgment. *Torn-write safety*: the partial `SET ali` fragment was correctly discarded rather than corrupting state, because its checksum failed validation (or its read came up short). *Idempotent recoverability*: replaying the intact records in order reconstructs exactly the last acknowledged state, and doing so again would produce the identical result. Notice also what did *not* happen: no acknowledged write was lost, and no un-acknowledged write was retained — the recovery drew the durability boundary in exactly the right place. Extend this trace mentally with a snapshot: if the store had snapshotted after `bob=50` (position after r2) and truncated, recovery would load `{alice:100, bob:50}` from the snapshot and replay only `alice=70` from the tail, reaching the same `{alice:70, bob:50}` — the snapshot-plus-tail recipe of §1.8 producing an identical, but faster, recovery.

---

## 7c. Real-world case studies

The five systems below were chosen because each is a widely-deployed, production-hardened embodiment of the chapter's concepts, and together they cover the full span of the material: single-node WAL and PITR (PostgreSQL), the log as a first-class distributed product with compaction (Kafka), the Chandy-Lamport idea in modern stream processing (Flink), snapshot-plus-log in an in-memory store (Redis), and log-plus-snapshot beneath consensus (etcd/ZooKeeper). Reading them with the earlier sections in mind is the fastest way to see that this is not academic theory but the daily reality of the infrastructure the world runs on — and each case study deliberately calls out which specific section's concept it instantiates, so you can trace theory to practice.

### Case study 1 — PostgreSQL WAL and point-in-time recovery

PostgreSQL is the natural first case study because it is a mature, open-source, single-node-plus-replication database whose recovery machinery you can read, configure, and observe directly, making it an ideal bridge from the chapter's theory to production reality.

PostgreSQL is a textbook production embodiment of the WAL discipline described in this chapter. Every modification is first written to the WAL (in `pg_wal/`) as a sequence of records identified by a monotonically increasing LSN, and the golden rule is enforced: a dirty data page may not be flushed to the heap before the WAL record describing its change is durable. PostgreSQL uses a *no-force* (data pages are flushed lazily by the checkpointer and background writer) plus *steal* (dirty uncommitted pages can be evicted) policy, so it requires both redo (crash recovery replays WAL from the last checkpoint) and, via multi-version concurrency, effectively handles undo of aborted work. The `synchronous_commit` setting is the durability-vs-throughput dial (§2.6): `on` forces a WAL flush per commit, `off` allows a small loss window for higher throughput. Crucially, by *archiving* WAL segments continuously, PostgreSQL supports **point-in-time recovery (PITR)** — restore a base backup (a snapshot) and replay archived WAL up to any chosen moment, e.g., "the instant before the erroneous `DELETE`." This is the snapshot-plus-log-tail recovery model (§1.8) elevated to an operational superpower, and it is the same mechanism that feeds streaming replication (the WAL is shipped to replicas).

PostgreSQL's *checkpoints* map directly onto §1.5: they are fuzzy checkpoints (the server keeps serving during them), they write a checkpoint record noting the redo start point, and they bound crash recovery to "replay WAL from the last checkpoint's redo point forward." The tunables `checkpoint_timeout` and `max_wal_size` are exactly the knobs that trade steady-state I/O (frequent checkpoints spread out writes) against recovery time (infrequent checkpoints mean longer replay) — the §2.2 tradeoff made operational. PostgreSQL also demonstrates the torn-write concern (§3.1) with its `full_page_writes` setting, which logs a full copy of a page the first time it is modified after a checkpoint, precisely so that a torn page write during a crash can be repaired from the WAL. That a single mature database exhibits WAL, LSNs, fuzzy checkpoints, redo recovery, torn-write protection, the durability dial, PITR, and log shipping for replication makes it perhaps the best single case study for this entire chapter — reading its documentation with these concepts in hand is enormously clarifying.

### Case study 2 — Apache Kafka log and log compaction

Kafka is perhaps the purest example in this list, because it does not merely *use* a log internally — the log *is* the product, exposed directly to users. Kafka is, at its core, a distributed, partitioned, durably-persisted append-only log — the very data structure this chapter studies, promoted to a first-class product. Each partition is an ordered, immutable sequence of records identified by an offset (Kafka's LSN analogue), persisted to disk and replicated across brokers; producers can tune the durability-vs-throughput dial via `acks` (`0`, `1`, or `all`) and broker flush settings, exactly the group-commit tradeoff of §5.9. Kafka's **log compaction** mode is a direct implementation of §1.7: for compacted topics, the log is periodically rewritten to retain at least the *latest* value per key, discarding superseded records, which turns an unbounded event stream into a bounded changelog suitable for restoring downstream state (the pattern behind Kafka Streams' state stores and Kafka Connect). **Tombstones** (records with a null value) mark deletions and are retained for `delete.retention.ms` before being garbage-collected — the retention-window subtlety that prevents zombie resurrection on lagging consumers. Kafka thus operationalizes nearly every single-node concept here (append-only log, checksums, compaction, tombstones, durability tuning) at massive distributed scale.

Kafka also illustrates the *consumer-offset* side of replay recovery, which is the distributed analogue of "resume from a log position." A consumer periodically commits the offset up to which it has processed; on restart (or rebalance to a new consumer), it resumes from the committed offset, replaying the log tail it had not yet acknowledged — precisely "load checkpoint (offset), replay tail (records after it)." The interplay of offset-commit timing and processing produces the familiar delivery-semantics spectrum: commit *before* processing risks losing records (at-most-once), commit *after* processing risks reprocessing on crash (at-least-once), and only by making processing-plus-offset-commit atomic (via transactions) do you achieve exactly-once. This is the same "when do you make the position durable relative to acting on it?" ordering question that pervades the chapter — pessimistic vs. optimistic logging, log-before-apply, ack-after-fsync — now appearing as the consumer's offset-commit discipline. Kafka is thus not just a durable log but a live demonstration that *where you place the durability barrier relative to the side effect* determines your correctness guarantee, at every layer.

### Case study 3 — Apache Flink distributed snapshots (asynchronous barrier snapshotting)

Flink is the case study that most directly validates the distributed half of this chapter, taking a 1985 theorem straight into a marquee production feature. Flink's exactly-once guarantee is a direct industrial descendant of Chandy-Lamport, adapted for dataflow graphs and known as **asynchronous barrier snapshotting** (Carbone et al.). Instead of Chandy-Lamport's markers, Flink injects **checkpoint barriers** into the source streams; each barrier flows through the operator graph exactly like a marker, and when an operator has received the barrier on *all* its input channels (barrier alignment), it snapshots its own state and forwards the barrier downstream — precisely the "record state on markers, capture in-flight per channel" discipline of §1.10, specialized to a DAG with (logically) FIFO channels. The captured snapshot (operator states plus in-flight records for the aligned barrier) is a *consistent global snapshot* of the entire distributed job, written asynchronously to durable storage (e.g., S3/HDFS) so the pipeline barely pauses. On failure, Flink rolls every operator back to the last completed snapshot and rewinds the sources to the corresponding offsets, replaying deterministically — a coordinated-checkpointing scheme (§1.11) that is domino-free by construction and delivers exactly-once semantics (§2.4). It is arguably the most prominent modern deployment of the Chandy-Lamport idea.

The "barrier alignment" step is the direct analogue of "wait for a marker on every incoming channel before finalizing," and it carries a real cost that illuminates the theory: an operator with fast and slow inputs must *stall the fast input* while waiting for the barrier on the slow one, buffering the fast input's post-barrier records so they are correctly attributed to *after* the cut. This alignment stall is the price of a consistent cut in a DAG, and Flink even offers an "unaligned checkpoint" mode that captures the in-flight buffers as channel state instead of stalling — which is, remarkably, *even closer* to textbook Chandy-Lamport, since it explicitly records the in-flight messages rather than draining them. Watching Flink's engineers rediscover and re-implement the exact tradeoffs Chandy and Lamport analyzed in 1985 — align-and-drain versus record-channel-state — is a vivid demonstration that this chapter's theory is not academic history but live, load-bearing engineering in one of the most widely deployed stream processors in the world.

### Case study 4 — Redis RDB snapshots and AOF

Redis is a valuable case study precisely because, as a cache first and a database second, it exposes the durability spectrum as explicit configuration rather than hiding it behind a single opinionated default. Redis, an in-memory data store, offers two complementary durability mechanisms that map cleanly onto this chapter's snapshot and log concepts. **RDB** produces point-in-time **snapshots** of the dataset by leveraging `fork()` and copy-on-write (§1.6): the child process serializes a consistent frozen image of memory to disk while the parent keeps serving, and the OS lazily duplicates only mutated pages — a low-pause asynchronous snapshot. **AOF (Append-Only File)** is a write-ahead-style **log** of every mutating command, replayed on restart to reconstruct state; its `appendfsync` setting (`always`, `everysec`, `no`) is the durability-vs-throughput dial (§2.6) in its most explicit form — `always` fsyncs per command (maximal durability, lowest throughput), `everysec` batches (group-commit-like, ~1s loss window), `no` defers entirely to the OS. AOF also supports **rewrite** (compaction, §1.7): the log is periodically rewritten to the minimal set of commands that reproduce the current state, bounding its growth. Running RDB + AOF together is the classic snapshot-plus-log-tail recovery (§1.8): load the RDB snapshot, then replay the AOF tail written since.

One subtlety Redis surfaces beautifully is that AOF is a *redo-style command log*, not a data-image log, which means correctness depends on command replay being deterministic. Redis handles non-deterministic commands (e.g., `SPOP`, which removes a random element, or commands that read the clock) by rewriting them into deterministic equivalents in the AOF *at write time* — for instance, translating a random pop into an explicit `SREM` of the specific element that was actually chosen. This is exactly the *determinant* idea from message logging (§1.12) applied to command logging: capture the non-deterministic choice at execution time so that replay reproduces the identical result. Without this translation, replaying the AOF could pop a *different* random element and diverge from the original state — the piecewise-deterministic assumption violated. That a mainstream, widely-used cache implements determinant capture (under a different name) to make its redo log deterministic is a compelling demonstration that the theoretical concepts of this chapter are not confined to exotic distributed systems; they show up wherever a log must be replayed to reconstruct state.

### Case study 5 — ZooKeeper and etcd: snapshot plus log (Raft/ZAB snapshotting)

Consensus-backed coordination services like ZooKeeper (using ZAB) and etcd (using Raft) rely on the snapshot-plus-log architecture to keep their replicated state machines both durable and bounded. Each server appends every state-machine command to a durable, `fsync`ed transaction log before applying it (WAL golden rule), so a crashed server recovers by replaying its log; this is what makes the consensus layer's "the log is the source of truth" guarantee concrete. Because that log would grow without bound, both systems periodically write a **snapshot** of the state machine and then **truncate/compact** the log prefix captured by the snapshot — Raft calls this *log compaction via snapshotting*, and it also serves to bring up lagging or newly-added followers quickly by shipping the snapshot instead of the entire log history (the snapshot-transfer pattern that reappears in partitioning, file `04`). etcd's use of a bounded, `fsync`ed WAL plus periodic snapshots is a near-textbook realization of §1.5–§1.8, and it is the storage foundation beneath Kubernetes' entire control plane — a striking example of how the humble log-plus-snapshot pattern underpins some of the most critical infrastructure in production today.

This case study also highlights a distributed twist on snapshotting: in a replicated state machine, the snapshot is of the *deterministic application of a consensus log*, so any follower can independently produce a byte-identical snapshot from the same log prefix — determinism (the piecewise-deterministic idea applied to the whole state machine) is what makes this work. The `InstallSnapshot` RPC in Raft exists precisely for the case where a follower has fallen so far behind that the leader has already truncated the log entries the follower needs; rather than being unable to catch it up, the leader ships a snapshot plus the log tail after it — the same "load snapshot, replay tail" recipe of §1.8, now used for *replica synchronization* rather than crash recovery. The unification is elegant: crash recovery and replica catch-up are the *same operation* (reconstruct state from a snapshot plus a log tail), differing only in whether the snapshot and tail come from local disk or from a peer over the network. Recognizing this equivalence is a hallmark of deeply understanding the material, and it is why the log-plus-snapshot pattern is the connective tissue linking this chapter to consensus (file `02`) and partitioning (file `04`).

---

## 8. Common pitfalls & gotchas

The failure modes below cluster into two families that mirror the two halves of the chapter. The single-node pitfalls (missing `fsync`, apply-before-log, torn writes, unbounded logs, non-atomic snapshot installation) are about *durability and recoverability on one machine*, and they share a common root: a durability barrier or ordering constraint that was skipped for speed or overlooked in a rare code path. The distributed pitfalls (non-FIFO channels, uncaptured in-flight messages, domino-unaware uncoordinated checkpointing, mis-assumed optimistic-logging guarantees) are about *consistency across machines*, and they share the root of underestimating how much the correctness of a global snapshot depends on subtle assumptions (FIFO, in-flight capture, coordination). Almost every item here has bitten a real production system, usually during a crash when recovery mattered most, which is precisely why they are worth studying before you ship.

1. **Forgetting `fsync` (or trusting `write`).** A successful `write()` only copies bytes into the OS page cache; they are *not* durable until `fsync`/`File.Sync` returns. Acknowledging a write before `fsync` completes silently breaks durability, and the bug only manifests under real power loss or kernel panic — never in ordinary tests. Always establish the durability barrier before acknowledging.

2. **Apply-before-log (violating the golden rule).** Mutating data files or in-memory authoritative state before the log record is durable creates changes recovery cannot see. On crash, the data reflects a mutation with no log record — impossible to redo (no record) or undo (no before-image) — yielding silent corruption. Log first, always.

3. **Non-FIFO channels breaking Chandy-Lamport.** The algorithm's correctness *depends* on FIFO channels so that markers cleanly separate pre-cut from post-cut messages. Run it over a non-FIFO transport (e.g., UDP without ordering, or multiple TCP connections striped per message) and a marker can overtake an application message, causing double-counting or loss. Enforce per-channel FIFO or use a variant designed for non-FIFO channels.

4. **Snapshotting without capturing in-flight messages.** A distributed snapshot that records only process states and ignores channel (in-flight) state produces an inconsistent cut — money in two places or none (§3.5/§3.6). The in-flight message capture is not optional; it is the ingredient that makes the snapshot consistent.

5. **Unbounded log growth.** Omitting snapshots and truncation lets the log grow forever, exhausting disk and making recovery replay time grow with system age (§3.4). Always pair the log with periodic snapshots and truncation, and monitor log size as a first-class metric.

6. **Torn writes with no framing/checksum.** Without a length prefix and checksum per record, a crash mid-append leaves a partial record that recovery may misread as valid, corrupting state. Frame every record and validate its checksum on replay; stop at the first invalid record.

7. **Omitting checksums entirely.** Even complete records can be corrupted by bit-rot, misdirected writes, or firmware bugs. A per-record checksum turns silent corruption into a detectable error at recovery time. Never trust on-disk bytes without validation.

8. **Truncating the log before the snapshot is durable.** If you delete old log records before the snapshot capturing them has been `fsync`ed and atomically installed, a crash in the gap loses that data permanently. Order strictly: snapshot durable → snapshot installed (atomic rename) → *then* truncate.

9. **Non-atomic snapshot installation.** Writing the snapshot directly over the previous one (instead of write-temp-then-rename) risks a crash leaving a half-written, unusable "current" snapshot. Use the atomic-rename idiom so the authoritative snapshot is always either fully old or fully new.

10. **Assuming replication removes the need for `fsync`.** Replicas protect against losing one machine, but a *correlated* failure (data-center power loss, a bad deploy crashing all nodes) can hit every replica mid-write. If none `fsync`ed, all lose the same acknowledged data. Replication and durability are complementary, not substitutes.

11. **Non-idempotent replay.** If applying a log record twice differs from applying it once (e.g., "increment" without an LSN guard), crashing during recovery corrupts state. Make apply idempotent — via full-overwrite semantics or an LSN/`pageLSN` skip test — so replay converges regardless of interruptions.

12. **Uncoordinated checkpointing without domino awareness.** Letting every process checkpoint independently, with no message logging or recovery-line computation, invites the domino effect — one crash cascading to total rollback (§3.7). Choose coordinated or communication-induced checkpointing, or add message logging.

13. **Optimistic message logging assumed orphan-free.** Optimistic logging buffers determinants in volatile memory; a crash loses unflushed ones, creating orphan processes and forcing cascading rollback. If you need local, orphan-free recovery, use pessimistic or causal logging — do not assume optimistic gives the same guarantee.

14. **Group commit that acknowledges before the batch `fsync`.** Group commit is only correct if each writer waits for the *shared* `fsync` before its acknowledgment. Acknowledging when the record is merely buffered (before the batch flush) reintroduces the lost-update bug at higher throughput — the worst of both worlds.

15. **Ignoring disk write-cache and `fsync` lies.** Some devices/filesystems buffer in a volatile on-disk cache and return from `fsync` before data is truly on stable media (or lie without a barrier/FUA). Verify durability on your actual hardware (e.g., with power-cut testing) and enable write barriers; do not assume `fsync` alone suffices on every device.

16. **Tombstones dropped too early.** Compacting away a deletion before all replicas/consumers have observed it resurrects the deleted key on lagging readers (a zombie). Set the tombstone retention window to exceed maximum tolerable replica/consumer lag.

17. **Recording checkpoint metadata inconsistently with the log offset.** A snapshot must record the *exact* log position it corresponds to; an off-by-one or stale offset causes replay to skip or double-apply records. Capture state and log offset atomically under the same lock.

18. **Long fuzzy-checkpoint analysis due to a huge dirty-page table.** If checkpoints are too infrequent, the dirty page table and redo start point drift far back, lengthening recovery despite fuzzy checkpointing. Tune checkpoint frequency against the recovery-time objective, not just steady-state overhead.

---

## 9. Best practices & when to use vs. not

The guidance below distills the chapter into actionable judgment: when the full durability-and-recovery apparatus earns its complexity, when it is overkill, and how to apply it well when you do. The overarching principle is *match the mechanism to the failure you are actually defending against and the guarantee you actually owe your users* — neither paying for durability you do not need nor, far worse, silently lacking durability you assumed you had. Use the decision checklist in §9.4 as a fast triage, and the tips in §9.3 as a pre-ship review of any system that must survive crashes.

### 9.1 Use when...

- **You must never lose acknowledged data.** Any system that tells clients "done" (payments, orders, ledgers, config stores) needs write-ahead logging with `fsync` before acknowledgment. This is the default posture for systems of record.
- **Recovery time must be bounded and predictable.** Long-lived services with recovery-time objectives should combine the log with periodic snapshots and truncation so restart cost depends on the log *tail*, not the system's age.
- **You need a consistent global view across processes.** Computing distributed aggregates, detecting termination or deadlock, or checkpointing a distributed dataflow for exactly-once recovery requires a consistent global snapshot — use Chandy-Lamport or a barrier-snapshot variant over FIFO channels.
- **You want domino-free distributed recovery.** When many processes must recover together, prefer coordinated (or communication-induced) checkpointing so the recovery line is consistent by construction and no cascade can occur.
- **You need audit, PITR, or change-data-capture.** The durable, ordered log doubles as an audit trail and a source for point-in-time recovery and downstream streaming — lean into it.

### 9.2 Avoid when...

- **The data is trivially reconstructible or purely ephemeral.** A read-through cache that can always refetch from the source needs neither WAL nor snapshots; adding them is wasted complexity and latency.
- **Latency budgets cannot tolerate any `fsync`.** For ultra-low-latency, loss-tolerant workloads (best-effort telemetry, some real-time analytics), synchronous durability may be inappropriate; use asynchronous/loss-tolerant designs consciously, documenting the loss window.
- **A simpler consistency mechanism suffices.** If a single durable node with a WAL meets your needs, do not reach for distributed snapshots and message logging — that machinery earns its complexity only when you genuinely need cross-process consistent recovery.
- **Channels cannot be made FIFO and you cannot use a suitable variant.** Naïve Chandy-Lamport over non-FIFO transport is incorrect; if FIFO is impossible, choose an algorithm designed for non-FIFO channels rather than applying the vanilla version.
- **Uncoordinated checkpointing without safeguards is your only option under tight coupling.** Highly interactive processes exchanging many messages are exactly where the domino effect bites hardest — avoid naïve uncoordinated checkpointing there.

### 9.3 Tips

- **Make replay idempotent from day one.** Design records so that re-applying is a no-op or an overwrite; it is far easier than retrofitting idempotency after a corruption incident.
- **Checksum every record and stop replay at the first invalid one.** This single habit prevents an entire class of torn-write corruption bugs.
- **Use the atomic write-temp-then-rename idiom** for snapshots and any file you replace, and `fsync` the containing directory after rename so the new name is durable.
- **Batch `fsync` with group commit** to reclaim throughput, but always acknowledge only after the batch's `fsync` returns.
- **Tune snapshot frequency against RTO,** and treat log size and recovery-replay duration as monitored, alertable metrics.
- **Test recovery with real crash injection** (kill -9, power-cut simulators, fault injection at the storage layer), because recovery paths that are never exercised are recovery paths that do not work.
- **Prefer coordinated / barrier snapshots** for distributed checkpointing unless you have measured a reason not to.

### 9.4 Decision checklist

- Do I acknowledge writes to clients? → If yes, WAL + `fsync` before ack is mandatory.
- Is my log bounded? → If not, add snapshots + truncation (and compaction if key-value).
- Is my replay idempotent and torn-write-safe? → If not, add LSN/overwrite semantics + checksums.
- Do I need a cross-process consistent view? → If yes, use Chandy-Lamport / barrier snapshots over FIFO channels, capturing in-flight messages.
- Do multiple processes recover together? → If yes, prefer coordinated/CIC checkpointing to avoid the domino effect.
- Have I chosen my durability-vs-throughput point deliberately? → If not, decide `fsync`/group-commit policy against real requirements.
- Have I tested recovery under real crashes? → If not, do so before trusting it.

### 9.5 Operational maturity: from "it recovers in dev" to "it recovers in production"

A recovery mechanism is not real until it has survived adversarial, production-representative failure testing, because the crash timings that break recovery are exactly the ones ordinary testing never produces. Mature teams treat recovery as a continuously exercised path: they run periodic *restore drills* (actually restoring from snapshot+log into a scratch environment and validating correctness), inject faults at the storage layer (delayed/dropped/torn writes, `fsync` failures), and power-cut test on representative hardware to expose `fsync` lies and missing write barriers. They also monitor the leading indicators — log growth rate, snapshot age, replay duration, and dirty-page-table size — so that a drift toward unbounded recovery time is caught before it becomes an outage. The cultural principle is that *untested recovery code is presumed broken*; the operational principle is that recovery metrics deserve the same alerting rigor as request latency and error rate. Investing here converts recovery from a terrifying, rarely-exercised emergency procedure into a routine, trusted, boring operation — which is exactly what you want at 3 a.m. during a real incident.

A complementary practice is *chaos engineering* for the recovery path specifically: deliberately and regularly killing processes (with `SIGKILL`, not graceful shutdown), pulling power, and partitioning networks in production or production-like environments, then verifying that the system recovers with zero acknowledged-data loss and within its recovery-time objective. The discipline of doing this on a schedule — rather than waiting for a real incident to test recovery for the first time — is what separates systems that *claim* durability from systems that *demonstrably have* it. It also builds organizational muscle memory: the on-call engineer who has watched recovery succeed a hundred times in game-days responds calmly to the real thing, whereas one who has never seen it may panic and make the outage worse. Treat every recovery mechanism as a promise, and treat regular failure injection as the way you keep that promise honest.

---

## 10. Glossary

The terms below are collected for quick reference; each is defined in context in the sections above. Terms cluster into single-node durability vocabulary (WAL, LSN, ARIES, steal/force, checkpoint), distributed-snapshot vocabulary (consistent cut, marker, in-flight state, reachable global state), and rollback-recovery vocabulary (coordinated/uncoordinated checkpointing, domino effect, determinant, orphan process, recovery line). Keeping the two vocabularies straight — and noticing where they connect (both use "snapshot," both use "replay") — is a good measure of having absorbed the chapter.

| Term                          | Definition                                                                                          |
| ----------------------------- | -------------------------------------------------------------------------------------------------- |
| Durability                    | Guarantee that acknowledged changes survive subsequent crashes.                                     |
| Stable storage                | Medium that survives the failures you care about (e.g., disk after `fsync`).                        |
| Crash-recovery model          | Failure model: process halts abruptly (losing volatile state) and later restarts with durable state.|
| Write-ahead logging (WAL)     | Discipline of logging an intended change durably before applying it.                                |
| WAL invariant                 | A page may reach disk only after the log records of all its changes are durable.                    |
| Redo logging                  | Records new values; recovery replays forward to reapply committed-but-unflushed changes.            |
| Undo logging                  | Records old values; recovery rolls back uncommitted changes that reached disk.                      |
| Steal policy                  | Buffer manager may evict dirty pages of uncommitted transactions (requires undo).                  |
| No-steal policy               | Uncommitted dirty pages are pinned until commit (no undo needed).                                   |
| Force policy                  | All of a transaction's pages are flushed before commit is acknowledged (no redo needed).            |
| No-force policy               | Committed changes may live only in the log at commit (requires redo).                               |
| Checkpoint                    | A log marker bounding how far back recovery must replay.                                            |
| Sharp checkpoint              | Consistent checkpoint taken by quiescing and flushing all dirty pages.                              |
| Fuzzy checkpoint              | Non-blocking checkpoint recording metadata while the system runs; reconciled by redo/undo.          |
| ARIES                         | Industrial recovery algorithm: analysis, redo (repeat history), undo (with CLRs).                   |
| LSN                           | Log Sequence Number: monotonically increasing identifier of a log record.                          |
| pageLSN                       | LSN of the last change applied to a page; enables idempotent redo.                                  |
| Dirty page table (DPT)        | Set of pages with un-flushed changes; `recLSN` per page tells redo where to start.                 |
| CLR                           | Compensation Log Record: a redo-only record of an undo action, making undo idempotent.              |
| Snapshot                      | Self-contained point-in-time copy of state that recovery can load directly.                         |
| Truncation                    | Discarding a log prefix already captured by a snapshot.                                             |
| Compaction                    | Rewriting a log to retain only the latest value per key.                                            |
| Tombstone                     | A record marking a key as deleted, retained until all readers observe it.                           |
| Consistent cut                | A cut left-closed under happened-before; no receive without its send.                               |
| Reachable global state        | A global state the system was or could have been in; respects causality.                            |
| Chandy-Lamport algorithm      | Distributed snapshot algorithm using markers over FIFO channels.                                    |
| Marker                        | Control message separating pre-cut from post-cut messages on a channel.                             |
| In-flight (channel) state     | Messages sent before but received after the cut; captured as channel state.                         |
| Coordinated checkpointing     | Processes synchronize so local checkpoints form a consistent global checkpoint.                     |
| Uncoordinated checkpointing   | Processes checkpoint independently; recovery must compute a consistent recovery line.               |
| Domino effect                 | Cascading rollbacks from uncoordinated checkpointing, potentially to the initial state.            |
| Communication-induced checkpointing | Independent checkpointing plus forced checkpoints (via piggybacked info) to bound the domino.  |
| Message logging               | Logging non-deterministic events (determinants) to enable deterministic replay recovery.           |
| Determinant                   | Record of a non-deterministic event (message, order) sufficient to replay it.                       |
| Piecewise-deterministic (PWD) | Assumption that execution is deterministic between non-deterministic events.                        |
| Orphan process                | A process whose state depends on a message that cannot be recreated after a crash.                  |
| Recovery line                 | The most recent consistent set of checkpoints to which the system can roll back.                    |
| Group commit                  | Amortizing one `fsync` across many concurrent writes for throughput.                                |

---

## 11. Further reading

The literature on checkpointing, logging, and recovery spans four decades and two research communities (databases and distributed systems), so the selection below is curated to give you the foundational papers plus the most accessible modern syntheses rather than an exhaustive bibliography. Each entry notes what it best teaches, so you can choose based on which half of the chapter you want to deepen.

- **K. Mani Chandy and Leslie Lamport, "Distributed Snapshots: Determining Global States of Distributed Systems" (ACM TOCS, 1985).** The founding paper of distributed snapshots; introduces markers, the FIFO assumption, and the proof that the recorded state is a consistent reachable global state. Essential and surprisingly readable.
- **C. Mohan, D. Haderle, B. Lindsay, H. Pirahesh, P. Schwarz, "ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging" (ACM TODS, 1992).** The definitive single-node recovery algorithm; analysis/redo/undo, LSNs, DPT, CLRs, repeat-history.
- **E. N. Elnozahy, L. Alvisi, Y.-M. Wang, D. B. Johnson, "A Survey of Rollback-Recovery Protocols in Message-Passing Systems" (ACM Computing Surveys, 2002).** The canonical survey of checkpointing (coordinated/uncoordinated/CIC) and message logging (pessimistic/optimistic/causal), determinants, PWD, orphans, and recovery lines.
- **Martin Kleppmann, *Designing Data-Intensive Applications* (O'Reilly, 2017), chapters 3 and 8.** Chapter 3 covers log-structured storage, WAL, compaction, and tombstones with excellent intuition; chapter 8 covers the troubles of distributed systems (clocks, message delays) underpinning why consistent snapshots are hard.
- **Paris Carbone et al., "Lightweight Asynchronous Snapshots for Distributed Dataflows" (2015) / "State Management in Apache Flink."** The asynchronous barrier snapshotting algorithm — the modern Chandy-Lamport descendant enabling Flink's exactly-once processing.

These works span the two halves of the chapter: Mohan et al. and Kleppmann ch.3 anchor the single-node durability/logging story, while Chandy-Lamport, Elnozahy et al., and Carbone et al. anchor the distributed snapshot and rollback-recovery story. Reading the Chandy-Lamport paper alongside the Flink papers is especially illuminating, because it shows a 1985 theoretical result becoming, three decades later, the production foundation of exactly-once stream processing. For hands-on grounding, pair any of these with the source or documentation of PostgreSQL WAL, Kafka log compaction, or etcd/Raft snapshotting — seeing the theory instantiated in shipping code cements it far better than the papers alone.

A suggested reading order for someone new to the material: start with Kleppmann chapter 3 for accessible intuition on logs, WAL, and compaction; then read the Chandy-Lamport paper, which is short and self-contained, to get the distributed-snapshot foundation; then the Elnozahy et al. survey to systematize the checkpointing and message-logging landscape; and finally the ARIES and Flink papers, which are denser and reward the context the earlier readings provide. Diskill's and Bernstein's classic transaction-processing texts are excellent deeper dives on the buffer-management policy matrix if you want the full treatment of steal/no-steal and force/no-force. Whichever path you take, the single most valuable exercise is to implement — a small WAL, a toy Chandy-Lamport simulator — because these ideas resist being fully understood by reading alone and yield readily to being built.

---

## 12. Test your understanding

The questions below are grouped by cognitive demand, from conceptual recall through applied reasoning to interview-style synthesis and advanced design judgment. Try to answer each before expanding the solution; the value is in the attempt, especially for the applied and advanced questions where the reasoning matters more than the final answer. If a question stumps you, the referenced section numbers point back to the relevant material.

### Conceptual

**Q1.** State the WAL golden rule and explain precisely why applying a change to the data files *before* logging it can cause unrecoverable corruption.

<details><summary>Answer</summary>
The golden rule is *log the intended change durably before applying it (and before acknowledging)*. If you apply before logging and crash in the gap, the data files contain a mutation the log has no record of: recovery cannot redo it (there is no record describing it) and cannot undo it (there is no before-image), so the change is orphaned and any invariant it was maintaining (e.g., a debit paired with a credit) is silently violated. WAL guarantees the log always holds at least as much information as the data files, which is what makes every crash position recoverable.
</details>

**Q2.** Why does the steal + no-force buffer policy require *both* undo and redo logging?

<details><summary>Answer</summary>
*Steal* lets uncommitted dirty pages be evicted to disk, so a crash can leave uncommitted changes on disk that must be *undone* (needs before-images → undo logging). *No-force* means committed changes may not have been flushed at commit time, so a crash can lose committed changes that must be *redone* from the log (needs after-images → redo logging). Since both hazards are present, both logging directions are required — which is exactly why ARIES uses combined redo/undo records.
</details>

### Applied

**Q3.** In the §7 store, why is `recover()` safe to run repeatedly (e.g., if the machine crashes *during* recovery)?

<details><summary>Answer</summary>
Because every applied record is a full overwrite (`SET key=value`) or a delete, applying a record twice equals applying it once — replay is idempotent. Recovery always starts from the same durable snapshot and replays the same log tail, so any change applied before a second crash is harmlessly re-applied, and any not-yet-applied change is applied for the first time. Recovery is thus a deterministic, idempotent function of durable state and converges regardless of interruptions.
</details>

**Q4.** You take a distributed snapshot by asking each of three bank nodes for its balance over RPC, at slightly different times, and sum them. Give a concrete interleaving that makes the total *wrong*, and explain what the correct algorithm does differently.

<details><summary>Answer</summary>
Suppose node A sends $30 to B. If you poll A *after* it debited (A reports its lower balance) but poll B *before* the $30 arrives, and you ignore the in-flight message, the $30 is in neither snapshot → total too low. Conversely, poll A *before* the debit and B *after* the credit → $30 counted twice → total too high. Chandy-Lamport fixes this by using markers over FIFO channels to define a consistent cut and by explicitly capturing the in-flight message as channel state, so the $30 is counted exactly once and the total is conserved.
</details>

### Interview

**Q5.** Explain the domino effect and two distinct techniques that prevent it.

<details><summary>Answer</summary>
Under uncoordinated checkpointing, rolling a crashed process back to its last independent checkpoint can orphan messages it had sent, forcing receivers to roll back, which orphans *their* messages, cascading — in the worst case unwinding every process to its initial state (the domino effect). Two preventions: (1) **Coordinated checkpointing** — processes synchronize so their local checkpoints jointly form a consistent global checkpoint, making recovery a single consistent rollback with no cascade. (2) **Message logging** (pessimistic or causal) — log determinants so lost messages can be deterministically replayed, so a crashed process re-generates the same messages and no surviving process is orphaned; recovery stays local. (Communication-induced checkpointing is a third, hybrid, answer.)
</details>

**Q6.** Why does Chandy-Lamport require FIFO channels? What breaks without them?

<details><summary>Answer</summary>
The marker's role is to be a clean per-channel boundary: everything sent before the marker (pre-cut) must arrive before it, and everything sent after (post-cut) must arrive after it. FIFO guarantees exactly this ordering. Without FIFO, a marker can overtake an application message sent before it: the receiver records its state on the marker *without* having seen that pre-cut message, then later receives the message and either records it as channel state (double-count with wherever it's also reflected) or applies it into a post-cut state, corrupting the snapshot. FIFO is what makes "captured between state-recording and the channel's marker = exactly the in-flight set" true.
</details>

### Advanced

**Q7.** Contrast pessimistic, optimistic, and causal message logging in terms of the guarantee "no orphan processes after recovery" and the runtime cost that buys it.

<details><summary>Answer</summary>
**Pessimistic** flushes each determinant to stable storage *before* the process acts on the message, so every observed effect is always recreatable → never any orphans, local recovery — at the cost of a synchronous stable write on the critical path of every reception. **Optimistic** buffers determinants and flushes asynchronously → best failure-free latency, but a crash can lose unflushed determinants → orphan processes possible → cascading rollback on recovery. **Causal** keeps determinants volatile (low latency, no synchronous write) but piggybacks not-yet-stable determinants onto outgoing messages, so the causal history needed to recreate any observed state is redundantly held by every affected process → orphan-free like pessimistic, but paying in larger messages and vector-clock-like bookkeeping instead of a synchronous write. All three rest on the piecewise-deterministic assumption.
</details>

**Q8.** A colleague proposes replacing your WAL+`fsync` with "just keep three in-memory replicas; if one dies the others have the data." Under what failure does this lose acknowledged data, and how do you fix it while keeping most of the performance?

<details><summary>Answer</summary>
A *correlated* failure that hits all replicas before any wrote to stable storage — e.g., a data-center-wide power loss, or a bad deploy that crashes all three processes — loses the acknowledged data, because it lived only in volatile memory on every node. Replication protects against *independent* node loss, not correlated volatile-state loss. Fix: require that at least a durable quorum has `fsync`ed the change (or the log record) to stable storage before acknowledging, combined with **group commit** to amortize the `fsync` cost across many concurrent writes so throughput stays high. This keeps most of the performance of the in-memory design while restoring the durability guarantee.
</details>

---

## 13. Hands-on exercises

These exercises are ordered from most foundational to most conceptually demanding, and each builds directly on the code and ideas from earlier sections. The strong recommendation is to *actually run them*, because — as noted throughout — the material in this chapter resists being understood by reading alone and yields readily to being built. Where an exercise involves a failure (a torn write, a domino cascade), inject the failure deliberately and watch recovery handle it; the "aha" moment of seeing recovery do the right thing on a real fault is worth more than any amount of prose. Each exercise includes a "Why this matters" note connecting it to the production concerns the chapter discussed.

### Exercise 1 — Extend the WAL with a checksum-verified batch API

Add a `PutBatch([]record)` method to the §7 store that writes several records and issues a *single* `fsync` for the whole batch (group commit), returning success to all callers only after the shared `fsync`. **Why this matters:** this is the exact durability-vs-throughput lever real systems expose; implementing it teaches you why batching is safe (the only loss window is un-acknowledged in-flight writes) and where the correctness line sits (never ack before the batch `fsync`).

```go
func (s *Store) PutBatch(items []record) error {
	// TODO: acquire lock; write+frame all records; ONE Flush + Sync;
	//       apply all to s.data; return only after Sync succeeds.
	return nil
}
```

### Exercise 2 — Implement Chandy-Lamport in a channel-based simulator

Build a small simulator of N processes connected by Go channels (FIFO by construction) exchanging integer "token transfer" messages, and implement the marker rules of §5.5 so that any process can initiate a snapshot and the simulator prints the recorded global state (process states + per-channel in-flight messages). **Why this matters:** implementing the two marker rules yourself, and watching the captured in-flight set make the total conserve, converts the algorithm from a memorized recipe into genuine understanding.

```pseudocode
// TODO: goroutine per process; on first marker record state + start recording;
//       on subsequent marker stop recording that channel; assert sum conserved.
```

### Exercise 3 — Add per-record checksums and a torn-write test

If starting from a WAL without checksums, add CRC32C framing, then write a test that appends several records, truncates the file mid-record to simulate a torn write, and asserts that recovery stops cleanly at the last intact record with correct state. **Why this matters:** torn-write handling is the single most common gap in home-grown logs, and a deliberate torn-write test is the cheapest insurance against a whole class of corruption bugs.

```go
func TestRecoveryStopsAtTornRecord(t *testing.T) {
	// TODO: append 3 records; truncate file to cut record 3 in half;
	//       recover; assert only records 1 and 2 applied.
}
```

### Exercise 4 — Trigger and then fix a domino effect

Extend the §5.7 pseudocode into a runnable simulator with uncoordinated checkpoints and adversarial message interleavings; produce an input where a single crash cascades all processes back to their initial state. Then add coordinated checkpointing (a simple barrier) and show the cascade disappears. **Why this matters:** seeing the domino effect actually unwind an entire computation — and then vanish under coordination — is the most convincing possible argument for why checkpoint coordination is worth its cost.

```pseudocode
// TODO: (a) craft ckpt/msg schedule that dominoes to the start;
//       (b) add a global barrier; (c) show recovery line = latest coordinated ckpt.
```

### Exercise 5 — Snapshot + compaction with tombstone retention

Add a `compact()` routine to the §7 store that rewrites the log to the minimal set of `SET`/`DEL` records reproducing current state, retaining tombstones for a configurable window, and verify via a simulated "lagging reader" that a delete is not lost if the reader is behind by less than the window. **Why this matters:** tombstone retention is a subtle, high-consequence detail (zombie resurrection) that you only truly internalize by building the lagging-reader scenario and watching it succeed or fail as you vary the window.

```go
func (s *Store) compact(tombstoneRetention time.Duration) error {
	// TODO: fold log to latest-per-key; keep tombstones within window;
	//       rewrite log atomically; verify a lagging reader still sees the delete.
	return nil
}
```

---

## 14. Common misconceptions

The misconceptions below are not beginner mistakes so much as *plausible-sounding intuitions that happen to be wrong* — the kind that even experienced engineers hold until a production incident corrects them. Each one is dangerous precisely because it is reasonable on its surface: durability *feels* like it should follow from a successful write, replication *feels* like it should subsume local durability, and frequent checkpointing *feels* like it should keep recovery safe. The corrections require understanding a mechanism (the OS cache, correlated failure, message-dependency cascades) that the naïve intuition overlooks. Reading these with the earlier sections in mind should make each correction feel not just memorized but *inevitable*.

### Misconception 1: "A successful write() means my data is durable."

- ❌ **Wrong:** Once `write()` (or a buffered writer's `Flush`) returns without error, the data is safely on disk.
- ✅ **Right:** `write()` only moves bytes into the OS page cache; they can still be lost on power failure until `fsync`/`File.Sync` returns (and even then, only if the device honors the barrier). Durability requires an explicit `fsync` before you acknowledge, and verification that your hardware doesn't lie about it.

### Misconception 2: "Chandy-Lamport freezes the system to take the snapshot."

- ❌ **Wrong:** To get a consistent global state you must stop all processes at one instant and photograph them.
- ✅ **Right:** Chandy-Lamport takes a consistent snapshot *without stopping* the computation; processes record their states at different real times, and marker messages plus FIFO channels ensure the assembled state is consistent and *reachable* — a state the system could have been in — even if it was never actually frozen at any single moment.

### Misconception 3: "Replication makes fsync unnecessary."

- ❌ **Wrong:** If several replicas hold the data, we don't need to force it to stable storage.
- ✅ **Right:** Replication protects against *independent* node loss but not *correlated* volatile-state loss (data-center power failure, a crash-inducing deploy hitting all replicas). Without a durable (fsynced) quorum, a correlated failure loses acknowledged data on every replica simultaneously. Replication and durability are complementary layers.

### Misconception 4: "Uncoordinated checkpointing is fine as long as each process checkpoints often."

- ❌ **Wrong:** Frequent independent checkpoints keep recovery cheap and safe.
- ✅ **Right:** Frequency doesn't prevent the *domino effect*: independent checkpoints are not jointly consistent, so a single crash can cascade rollbacks along message dependencies, potentially unwinding all processes to their initial state regardless of how often they checkpointed. Coordination, communication-induced checkpointing, or message logging is required to bound recovery.

### Misconception 5: "A snapshot alone is enough for recovery, so I can delete the log."

- ❌ **Wrong:** Once I have a snapshot, the log is redundant and can be discarded entirely.
- ✅ **Right:** A snapshot captures state only *up to its point*; changes after the snapshot live in the log tail. Recovery is *snapshot + log-tail replay*. You may truncate the log *prefix* the snapshot captured, but never the tail written since — and only after the snapshot is durably installed. Deleting the whole log loses everything acknowledged after the last snapshot.

---

## 15. Summary and connections

This chapter unified two traditionally separate disciplines under one goal — *capture enough durable, consistent state to reconstruct a valid past after failure*. On the single-node side, we built durability from the ground up: the crash-recovery model, the write-ahead logging golden rule (log before apply), the redo/undo duality and how the steal/force buffer-policy matrix *dictates* which you need, ARIES's analysis-redo-undo recovery with LSNs, dirty page tables, and CLRs, and the snapshot-plus-log-tail recovery recipe with compaction and tombstones keeping the log bounded. On the distributed side, we confronted the impossibility of a global instant, defined the consistent cut (left-closure under happened-before) and the reachable global state, and worked through the Chandy-Lamport algorithm — markers over FIFO channels capturing in-flight messages exactly once — before surveying coordinated vs. uncoordinated checkpointing, the domino effect, communication-induced checkpointing, and the pessimistic/optimistic/causal message-logging spectrum built on the piecewise-deterministic assumption and determinants.

The connections radiate outward to the rest of the fault-tolerance material. The write-ahead log you built here is the *same* log that consensus and atomic-commit protocols depend on (file `02`): Raft and Multi-Paxos are "a durable replicated log plus snapshots," and two-phase commit is "log your vote, log the decision, recover by re-reading the log" — every durability property established here is a precondition for those agreement protocols to be correct across crashes. The bounded-recovery and idempotent-replay properties feed directly into the resilience patterns of file `01`: retries and at-least-once delivery are only safe because replay and application are idempotent, and recovery-time objectives are only achievable because checkpoints bound replay work. And the snapshot-transfer-plus-log-tail mechanism reappears at the heart of partitioning and rebalancing (file `04`), where moving a shard between nodes is precisely "ship the snapshot, then replay the log tail to catch up." Mastering checkpointing, logging, and recovery therefore is not a detour — it is the storage and consistency substrate on which every other fault-tolerance and distributed-coordination technique in this repository is constructed.

Perhaps the deepest through-line is the recurring pattern of *making the new thing fully durable and validated before you make it authoritative*: log before apply, snapshot before truncate, `fsync` before acknowledge, record state before recording channels. The same discipline that keeps a single file crash-safe (write-temp-then-rename) scales up to keeping a distributed dataflow exactly-once (barrier-align before committing a checkpoint). Once you see this pattern, the whole field of recovery stops being a grab-bag of tricks and becomes a single, coherent principle applied at every scale.

A second through-line worth carrying forward is the primacy of *idempotent, deterministic replay from durable state*. Every recovery mechanism in this chapter — ARIES redo with its pageLSN test, the reference store's overwrite semantics, message-logging's determinant replay, Flink's rewind-and-reprocess, Raft's log application — works because applying the durable record twice is safe and applying it produces the same result every time. This is what lets recovery be interrupted and restarted arbitrarily, catch up a lagging replica, and reprocess a stream tail without duplicating effects. If you internalize just two principles from this chapter, let them be these: *durable-and-validated before authoritative*, and *idempotent-deterministic replay from durable state alone*. Between them they explain, or at least motivate, essentially every technique here and most of what you will meet in consensus, replication, and stream processing beyond it.

Finally, remember that all of this machinery exists in service of a human-scale promise: when the system says "done," it means it, and when the system comes back after a crash, it remembers exactly what it promised — no more, no less. The elaborate apparatus of logs, checkpoints, snapshots, markers, and determinants is ultimately about keeping faith with that promise under the harsh reality that any component can fail at any instant. Mastering it is what lets you build systems people can *trust*, which is, in the end, the whole point of engineering reliable software.

---

## 16. Notation / quick reference

This final table is a compact cheat sheet for the chapter's core notation and rules — the LSN family, the WAL invariant, the consistent-cut definition, the two Chandy-Lamport marker rules, the buffer-policy summary, and the recovery recipe. Keep it handy when reading production code or papers: most implementations use exactly this vocabulary, and being able to map a system's terminology onto these rows is a fast way to understand its recovery design. If any row looks unfamiliar, the referenced concept is defined in full earlier in the chapter.

| Symbol / concept          | Meaning / rule                                                                              |
| ------------------------- | ------------------------------------------------------------------------------------------ |
| `LSN`                     | Log Sequence Number; monotonically increasing per log record.                              |
| `pageLSN`                 | LSN of last change applied to a page; redo skips if `record.LSN ≤ pageLSN` (idempotent).   |
| `flushLSN`                | Highest LSN forced to stable storage.                                                      |
| WAL invariant             | Page `p` to disk only if `flushLSN ≥ LSN(u)` for every update `u` reflected in `p`.        |
| `recLSN`                  | Per dirty page: earliest LSN that dirtied it; redo starts at `min(recLSN)` over the DPT.   |
| `→` (happened-before)     | Lamport's partial order; `send(m) → recv(m)` always.                                        |
| Consistent cut            | Cut `C` with: `f ∈ C ∧ e → f ⇒ e ∈ C` (left-closed under `→`); no recv without its send.   |
| Marker rule 1 (first)     | Record own state; record arrival channel empty; send markers on all out-channels; start recording other in-channels. |
| Marker rule 2 (subsequent)| Stop recording that channel; its captured messages = its in-flight state.                  |
| CL termination            | Every process has received a marker on every incoming channel.                             |
| CL requirement            | Reliable, FIFO channels; strongly connected graph.                                          |
| Policy matrix             | steal ⇒ need undo; no-force ⇒ need redo; steal+no-force ⇒ need both (ARIES).                |
| Recovery recipe           | `state = load(latest snapshot); for r in log-tail-after-snapshot: apply(r)` (idempotent).  |
| Determinant               | `(source, receive-order/position, content)` for a non-deterministic reception.             |
| PWD assumption            | Execution deterministic between logged non-deterministic events.                            |
| Recovery line             | Most recent consistent set of checkpoints reachable by rollback (fixpoint of dependencies).|
| Durability barrier        | `File.Sync()` / `fsync`; must return *before* acknowledging a write.                        |
| Group commit              | One `fsync` per batch of writes; ack each only after the shared `fsync` returns.           |

