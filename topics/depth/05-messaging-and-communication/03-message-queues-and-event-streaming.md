# 03 — Message Queues and Event Streaming

> **Mental model:** Think of a **message queue** as a *shared to-do list pinned to the office wall*. Anyone can add a task card to the pile; workers walk up, take one card each, do the work, and throw the card away. Once a card is taken and completed, it is gone — no one else will ever see it, and there is no record it existed. The queue's whole job is to hand out work fairly and exactly to whoever is free, absorbing bursts (the pile can grow when work arrives faster than workers can take it) and smoothing them out (workers drain the pile at their own pace). Now contrast this with an **event log** (like Kafka), which is not a to-do list at all but a *tamper-evident diary that is never erased*. Every event is appended as a new dated line; nothing is ever crossed out or removed. Many different readers can each keep their own bookmark in the diary and read at their own speed — the accountant reads for one purpose, the auditor for another, a new analyst can start from page one months later — and because the diary is never erased, any reader can rewind their bookmark and re-read the past. The queue *distributes and forgets*; the log *records and remembers*. Almost every confusion about modern messaging dissolves once you know which of these two things you are holding.

> **A second analogy:** Picture a busy restaurant kitchen. The **queue** is the rail of order tickets: the expediter clips each new ticket to the rail, and whichever cook is free grabs the next ticket, makes that dish, and bins the ticket. One ticket, one cook, then gone — this is a work queue distributing tasks to a pool of workers. The **log with partitions** is instead like a bank of numbered conveyor belts feeding stations. Every order for table 7 always goes on belt 3 (chosen by a hash of the table number), so all of table 7's courses arrive at the same station *in the order they were placed* — appetizer before entrée before dessert — while table 8's orders stream down belt 5 in parallel. Adding more belts (partitions) lets more stations work at once, buying throughput; but ordering is guaranteed only *along a single belt*, never across belts. Each station keeps a little clip marking how far down its belt it has gotten — its **offset** — and if a station is replaced mid-shift, the new cook resumes from the clip rather than starting over or skipping ahead. Retention is the rule that belts are wiped clean only after, say, a week, so you can replay a slow afternoon's orders if you need to; compaction is the rule that for belts carrying "current state" tickets (table 7's *latest* bill), you keep only the most recent ticket per table and discard the superseded ones. This single picture — belts, hashing to belts, per-belt order, per-station clips, wipe-after-a-week — is nearly the whole of Kafka.

### Prerequisites
- Message passing and RPC: synchronous vs. asynchronous, temporal decoupling (file 01)
- Delivery semantics: at-most-once, at-least-once, effectively-once, acks, dedup, ordering (file 02)
- Time and ordering: FIFO vs. per-key vs. total order; why global order is expensive (Phase 2, file 02 §1.8)
- Basic Go (`context`, channels, goroutines) and comfort reading system diagrams
- A working notion of backpressure and bounded buffers (a bounded channel is the simplest example)

### Builds toward
- **Publish-subscribe and broadcast** (file 04) — pub/sub is what topics enable; broadcast strengthens ordering guarantees
- **Fault tolerance and recovery** (Phase 6) — dead-letter queues, replay, and offset management are recovery tools
- **Applied distributed systems** (Phase 7) — event-driven data pipelines, CQRS, event sourcing, stream processing
- **Consistency and replication** (Phase 3) — the log is the same abstraction that underlies replicated state machines
- **Consensus** (Phase 4) — a partition's replicated log is kept consistent by a consensus-like protocol
- **Backpressure and flow control** — bounded queues are the concrete mechanism for the "never buffer unbounded" rule

The "builds toward" list reflects a deep truth: **the log is one of the most important abstractions in all of distributed systems**, not merely a messaging tool. A replicated state machine (the heart of consensus) is a log of commands applied in order. A database's write-ahead log, a filesystem's journal, a blockchain, an event-sourced application, and Kafka are all the *same idea* — an append-only, ordered sequence that is the source of truth, from which everything else is derived. Understanding queues and logs here is therefore not a narrow skill for "doing messaging"; it is understanding the abstraction that unifies replication, recovery, event sourcing, and stream processing. Time invested here pays off across the entire remainder of the curriculum, because once you see the log everywhere, a dozen seemingly-separate mechanisms reveal themselves as variations on one theme.

---

## 1. What is it?

### 1.1 Definition and scope

A **message queue** and an **event streaming log** are both *intermediaries* that sit between producers (who send messages) and consumers (who receive them), decoupling the two so they need not be alive, available, or running at the same speed simultaneously. This intermediation is the shared purpose: instead of a producer calling a consumer directly (synchronous RPC, tight coupling, file 01), the producer hands its message to the broker and moves on, and the consumer takes it from the broker whenever it is ready. But *how* the two kinds of broker manage those messages differs profoundly, and that difference — consume-and-delete versus append-and-retain — governs everything about how you use them.

To situate the subject: file 01 established message passing as the substrate and RPC as the synchronous, tightly-coupled pattern; file 02 established the delivery guarantees any messaging channel must reason about. This file is about the *durable, decoupling intermediaries* that most real systems put between services — the brokers that absorb load, survive restarts, enable multiple consumers, and (for logs) permit replay. It answers the questions "should I use a queue or a log?", "how do partitions and offsets work?", "what ordering do I actually get?", and "how do I handle backpressure, poison messages, and rebalancing?" These are among the most consequential and most frequently-botched decisions in building event-driven systems.

The reason these decisions are so frequently botched is that queues and logs *look* superficially similar — both are "message brokers you send to and receive from" — so engineers often treat them as interchangeable and pick by familiarity rather than fit. But their models differ at the root (consume-and-delete vs. append-and-retain), and that root difference propagates into every capability and every failure mode. The frequent botching is thus a *category error*: applying queue reasoning to a log (expecting consumption to delete, missing replay) or log reasoning to a queue (expecting replay that does not exist). This file's central goal is to make the category distinction so clear that you never make that error — so that you reach for the right model, and reason about it with the right mental model, every time.

A **message queue** (exemplified by RabbitMQ, ActiveMQ, and the classic AMQP model) delivers each message to *one* consumer and typically *removes* it once acknowledged. Its mental model is a *work queue*: a pile of tasks, each claimed by exactly one worker, then discarded. Queues excel at *distributing work* across a pool of interchangeable consumers (competing consumers), at *load leveling* (absorbing bursts so downstream is not overwhelmed), and at *routing* (AMQP's exchanges route messages to queues by rules). The defining property is *consume-and-delete*: once a message is successfully processed and acked, it is gone; there is no history, no replay, and no second consumer can process it.

An **event streaming log** (exemplified by Apache Kafka, and by AWS Kinesis, Apache Pulsar, and Redpanda) is an *append-only, ordered, durable sequence of records* that is *retained* for a configured period regardless of whether it has been consumed. Its mental model is a *commit log* or *journal*: events are appended, never removed on consumption, and *multiple independent consumers* can each read the whole sequence at their own pace, tracking their position with an *offset*. The defining properties are *append-and-retain* and *replayability*: because records are kept and consumers track their own offset, any consumer can rewind and re-read, and a brand-new consumer can start from the beginning. This unlocks event sourcing, multiple independent downstream systems, and reprocessing — capabilities a consume-and-delete queue fundamentally cannot offer.

It helps to distinguish these from three neighbors. A raw *RPC* (file 01) is synchronous and point-to-point with no intermediary — no decoupling, no buffering. A *database* is a store you query by key or predicate, optimized for random access to current state, not for consuming a stream of changes in order. A *pub/sub topic* (file 04) is a delivery pattern (one-to-many fan-out) that both queues and logs can implement — pub/sub is orthogonal to the queue/log distinction, though logs make it especially natural. Seeing queues and logs as *durable decoupling intermediaries with different retention models* — one forgetting, one remembering — locates them precisely on the map and clarifies why you would reach for each.

A recurring theme is that the queue-versus-log choice is really a choice about *who owns the messages after production* and *how long they live*. In a queue, the broker owns each message and destroys it on consumption; there is one logical copy of the work, and once done it is gone. In a log, the *log* owns the messages for the retention period and consumers own only their *offsets* (bookmarks); the messages outlive any single consumption and can be re-read. This ownership-and-lifetime difference is the root from which every other distinction (replay, multiple consumers, ordering model, operational behavior) springs, and keeping it front of mind is the fastest way to reason correctly about which tool fits a given problem.

It is worth stating plainly what these intermediaries are *not*, to avoid category errors. They are not databases: you do not query them by arbitrary predicate for current state; you consume them as a stream. They are not a substitute for idempotency: both models are at-least-once by default, so consumers must still be idempotent (files 02 applies directly). And they are not a way to make the network reliable — the broker itself is a distributed system that can fail, partition, and lose in-flight data, which is why brokers replicate their own state (a partition is copied across brokers). The intermediary shifts *where* the reliability work happens and *what* guarantees you can lean on, but it does not repeal the fundamentals of files 01 and 02; it builds on them.

There is also an important asymmetry in reversibility worth flagging early. Choosing a *log* when a queue would have sufficed costs some extra operational complexity (partitions, offsets, retention to manage) but loses you nothing — you can always ignore the replay and multi-consumer features. Choosing a *queue* when you later need a log's capabilities is far more painful: the history you would want to replay was consumed and deleted, and it cannot be recovered. This asymmetry argues for a mild default toward logs when in doubt about future needs, since the log's extra capabilities are optional but its retained history cannot be retrofitted. Many teams that started with queues for "simple" event distribution later regretted the lost history when a new consumer or a reprocessing need arose.

### 1.2 Queues: consume-and-delete work distribution

A **message queue** is, at its core, a mechanism for distributing units of work to a pool of consumers such that each unit is processed by exactly one of them. The canonical model, from AMQP/RabbitMQ, has producers publishing messages to *exchanges*, which route them (by binding rules) into *queues*, from which *competing consumers* each pull messages. When multiple consumers are attached to one queue, the broker load-balances messages across them — each message goes to one consumer — which is precisely how you scale out work processing: add more consumers and the broker spreads the load.

The consume-and-delete lifecycle is the defining behavior. A consumer receives a message, processes it, and sends an *ack*; on receiving the ack, the broker *removes* the message permanently. If the consumer *nacks* (or dies without acking), the broker *redelivers* the message — to the same or a different consumer — which is exactly the at-least-once mechanism of file 02. The message exists only until it is successfully processed once; there is no retained history. This makes queues memory- and storage-efficient for their purpose (the pile shrinks as work is done) but means a queue is *not* a system of record — once a message is processed, its content is gone unless the consumer stored it somewhere.

Notice that the queue's ack mechanism is exactly file 02's ack discipline applied here: ack after durable processing to get at-least-once, and because at-least-once means duplicates on redelivery, the consumer must be idempotent. The queue does not change these fundamentals; it *implements* them. What is distinctive about the queue is only *what happens after the ack* — the broker deletes the message — which is the consume-and-delete behavior that distinguishes it from a log (where the "ack" is an offset commit and the record is retained). So the queue is file 02's at-least-once channel plus a deletion-on-ack policy, and understanding it is mostly a matter of combining the delivery-semantics discipline you already have with the specific fact that consumption deletes.

Queues shine at three things. First, *work distribution* (competing consumers): interchangeable workers each take the next task, so throughput scales with worker count. Second, *load leveling*: a burst of incoming work piles up in the queue rather than overwhelming the consumers, which drain it at a sustainable rate — the queue acts as a shock absorber. Third, *routing and topology*: AMQP's exchanges (direct, topic, fanout, headers) route messages to queues by flexible rules, so one publish can be directed to the right worker pool by content. These strengths make queues the natural choice for task processing — image resizing, email sending, order fulfillment steps — where each task must be done once by some worker and history is not needed.

Queues also have characteristic limitations that flow from consume-and-delete. There is *no replay*: once a message is acked and deleted, you cannot reprocess it, so you cannot add a new consumer that needs the historical stream, nor recover from a consumer bug by re-running old messages. There is typically *no multi-consumer independence*: attaching two consumer *groups* that each need *all* messages is awkward in the pure work-queue model (though AMQP's fanout exchange approximates it by copying into multiple queues). And *ordering* under competing consumers is weak: with multiple workers pulling in parallel and retries reordering, strict order is not preserved. When these limitations bite — when you need replay, multiple independent consumers, or a durable event history — you have outgrown the queue and want a log.

It is worth noting that AMQP's fanout exchange *approximating* multi-consumer independence highlights the difference rather than erasing it. With a fanout exchange, a published message is *copied* into multiple queues, one per consumer type, so each type gets its own copy. This does provide fan-out — but each copy is still consume-and-delete within its queue, so there is still no replay, no historical bootstrap for a new consumer, and no shared retained history. The fanout exchange gives you *concurrent* independent consumers of *new* messages, but not the log's *temporal* independence (consume history, replay, add a consumer that reads the past). This is a good illustration that the queue and log models are genuinely different in kind: you can approximate some log features on a queue, but the retained, replayable history is fundamental to the log and cannot be bolted onto consume-and-delete.

### 1.3 Logs: append-and-retain, the replayable stream

An **event streaming log** flips the queue's model on its head: instead of consume-and-delete, it is *append-and-retain*. Records are appended to the end of an ordered, immutable sequence and are kept for a configured *retention* period — days, weeks, or forever — regardless of consumption. Consumers do not remove records; they merely *read* them and advance their own *offset* (a bookmark: "I have read up to position N"). Because the records persist and each consumer tracks its own offset independently, the log supports capabilities a queue cannot: multiple independent consumers each reading the whole stream, replay (rewind the offset), and cold-start (a new consumer reads from offset zero).

This design makes the log a *system of record*, not merely a transport. The sequence of events *is* durable, ordered truth, and downstream state is *derived* from it by consuming and applying events. This is the event-sourcing insight (file 02 §7c): keep the log of what happened, and rebuild any view by replaying it. It is also the replicated-state-machine insight of consensus (Phase 4): agree on an ordered log of commands, apply them in order, and every replica reaches the same state. The log is thus not a niche messaging tool but *the* abstraction for ordered, durable, replayable truth, which is why Jay Kreps titled his famous essay "The Log: What every software engineer should know about real-time data's unifying abstraction."

The log's power comes at the cost of new concepts that a simple queue lacks, and the rest of §1 develops them: *partitions* (the log is split into parallel sub-logs for scalability), *offsets* (per-consumer, per-partition bookmarks), *consumer groups* (sets of consumers that share the partitions of a topic), *retention* (how long records are kept), *compaction* (keeping only the latest record per key), and *replication* (each partition is copied across brokers for durability). These are what make a log scalable and fault-tolerant, and they are also where most of the subtlety — and most of the bugs — live. A log is more powerful than a queue but demands more understanding to use correctly.

The log also changes the operational and mental posture. In a queue, "how many messages are left?" is the queue depth, a shrinking pile. In a log, that question does not even make sense the same way — the log only grows (until retention prunes the old tail), and each consumer has its own *lag* (how far its offset trails the end). Monitoring shifts from "queue depth" to "consumer lag per partition." Reasoning shifts from "is the work done?" to "how far has each consumer gotten, and could it fall behind or need to catch up by replaying?" This posture shift — from managing a shrinking work pile to tracking multiple readers' positions in an ever-growing journal — is part of what it means to think in logs rather than queues.

This posture shift also changes how you think about *correctness over time*. In a queue, once a message is processed and deleted, it is out of the system — the question of "did we handle it right?" is closed. In a log, because the record persists and consumers can replay, "did we handle it right?" stays *open*: if you later discover a bug, you can go back and reprocess. This means the log lets you separate *what happened* (the immutable, retained events — settled and trustworthy) from *how you interpreted it* (the derived state — revisable by replay). That separation is the essence of event sourcing and one of the log's most powerful properties: the facts are fixed, but your interpretation of them can improve over time without losing the ability to recompute from the fixed facts.

### 1.4 Partitions: parallelism and per-partition ordering

A single append-only log has a throughput ceiling: all writes go to one place, and one consumer reads them in order. To scale beyond that, a log is split into **partitions** — multiple independent sub-logs that together make up a *topic*. Each partition is itself a strictly-ordered, append-only sequence; the topic as a whole is the union of its partitions. When a producer sends a record, it is assigned to *one* partition (by a partition key or round-robin), and that record is appended to that partition's tail. Partitions are the unit of parallelism: with *P* partitions, you can have up to *P* consumers in a group reading in parallel, and producers can write to all *P* concurrently.

The single most important consequence of partitioning is the **ordering guarantee**: records are strictly ordered *within a partition*, but there is *no ordering across partitions*. If you send events e1, e2, e3 to the same partition, a consumer reads them in exactly that order, always. But if e1 goes to partition 0 and e2 to partition 1, there is *no* guarantee about their relative order — a consumer reading both partitions may see e2 before e1. This is precisely the *scoped ordering* of file 02 §1.8, made concrete: the ordering scope is the partition. Assuming global (topic-wide) ordering from a partitioned log is one of the most common and damaging mistakes in stream processing.

The reason for this limitation is fundamental, not incidental: providing global order across partitions would require *coordinating* the partitions into a single total sequence, which is exactly total-order broadcast — and total-order broadcast is equivalent to consensus (file 04), carrying consensus's cost and scalability limits. In other words, the log deliberately *gives up* global order precisely to *gain* scalability: by letting partitions be independent, it avoids the coordination that would bottleneck throughput. Per-partition order is the sweet spot — enough ordering for most needs (order per entity), cheap enough to scale to millions of records per second. Understanding that global order is expensive by nature (it is consensus) explains why no log offers it for free and why you should design your keys to need only per-partition order.

The partitioning model also has a subtle implication for *consumer* parallelism that mirrors the producer side. Because each partition is consumed in order by one consumer within a group (§1.6), the partition is simultaneously the unit of *write* parallelism (producers write to all partitions concurrently) and *read* parallelism (consumers read partitions concurrently). This symmetry is elegant: the same structure that lets you scale writes also lets you scale reads, and both are bounded by the partition count. It also means the partition is the atomic unit of ordering *end to end* — from produce to consume — which is why the partition-key choice is such a consequential decision: it fixes the ordering granularity for the entire lifecycle of the data.

The practical craft, therefore, is choosing the **partition key** so that records which *must* be ordered relative to each other land in the *same* partition. Kafka assigns a record to a partition by hashing its key: `partition = hash(key) % num_partitions`. So if you key every event by `account_id`, all events for a given account hash to the same partition and are strictly ordered relative to each other, while different accounts spread across partitions for parallelism. Choosing the key is a balance: too coarse (few distinct keys) creates hot partitions and limits parallelism; too fine (unique per event) gives no useful ordering. The key selection is the direct lever on the ordering-versus-parallelism trade-off, and getting it right is central to using a log well.

A concrete way to reason about key choice is to ask two questions: *what must be ordered together?* and *is the load across keys balanced?* The first question sets the *minimum* granularity — the key must be at least as fine as the ordering requirement (if all of one account's events must be ordered, the key must include the account). The second question guards against hot partitions — if one key (say, a "system" account or a celebrity user) carries vastly more traffic than others, its partition becomes a bottleneck while others idle, so you may need a compound key or special handling for hot keys. The ideal key is the *coarsest* one that still satisfies the ordering requirement *and* spreads load evenly, maximizing parallelism without sacrificing the order you need. Balancing these two forces — order requirement and load distribution — is the essence of partition-key design.

Partition count is a consequential and semi-permanent decision. It caps the maximum consumer parallelism in a group (you cannot have more active consumers than partitions — extras sit idle). It affects ordering (adding partitions later changes the `hash(key) % num` mapping, so a key that used to go to partition 3 may now go to partition 7, breaking the "same key, same partition" guarantee for the historical data unless you use sticky/custom partitioning). And it affects per-partition throughput and rebalancing cost. The rule of thumb is to provision enough partitions for your *future* peak parallelism, because increasing them later is disruptive — a real illustration of how a log's flexibility demands more up-front design than a queue's.

### 1.5 Offsets and replay: consumers own their position

In a log, the broker does *not* track which records a consumer has processed; instead, each consumer (group) tracks its own **offset** per partition — the position of the next record to read. An offset is just a monotonically increasing integer index into the partition's sequence. The consumer reads the record at its current offset, processes it, and *commits* a new offset ("I have now processed up to N"). This inversion — *the consumer owns its position, not the broker* — is the source of the log's replayability and multi-consumer independence, and it is the deepest conceptual difference from a queue (where the broker owns per-message state and deletes on ack).

Because the consumer owns the offset, **replay** is trivial: to reprocess the last hour of events, the consumer simply *resets its offset backward* and reads again. This is impossible in a consume-and-delete queue, and it is one of the log's superpowers. Replay enables recovering from a consumer bug (fix the code, rewind, reprocess), bootstrapping a new downstream system (start from offset zero, catch up to the present), A/B-testing a new processing algorithm against historical data, and rebuilding a corrupted derived view from the source-of-truth log. The log's retention period bounds how far back you can replay — you can only rewind to records that have not yet been pruned.

Replay reframes what "recovery" means in a log-based system, and the reframing is profound. In a traditional system, a bug that corrupts derived data is a disaster — the corruption is baked in, and repairing it requires painstaking, error-prone manual surgery. In a log-based system where derived state is a *pure function of the retained event log*, the same bug is a minor inconvenience: fix the code, delete the corrupted derived state, replay the log, and the correct state is rebuilt from scratch. The event log is the source of truth; everything else is a cache that can be regenerated. This is the deepest practical payoff of event sourcing, and it depends entirely on the log's retain-and-replay model. Once you have experienced fixing a bug by replay, the consume-and-delete queue's inability to do so feels like a serious limitation.

The consumer-owns-the-offset inversion also has a scaling and simplicity benefit for the broker. Because the broker does not track per-consumer, per-message acknowledgement state (as a queue must), it can serve enormous numbers of consumers cheaply — the broker just stores the log and serves reads; the consumers do the bookkeeping. This is part of why logs scale to so many consumers and so much throughput: the expensive per-message, per-consumer state is pushed to the consumers (a small offset per partition per group) rather than centralized in the broker. The inversion is not just a feature; it is a scalability enabler, and it is a nice example of how moving state to the right place (the consumer's offset rather than the broker's per-message tracking) unlocks scale.

The timing of the offset commit, like the ack timing of file 02, *determines the delivery semantic*. If a consumer commits the offset *before* processing (or commits automatically on read), a crash after commit but before processing *loses* the record (at-most-once) — the offset moved past it, so it will not be re-read. If the consumer commits *after* durably processing, a crash before commit causes the record to be *re-read* (at-least-once) — the offset never advanced, so on restart the consumer re-reads and reprocesses it. As in file 02, the safe choice is *commit after durable processing*, accepting the resulting reprocessing and neutralizing it with idempotency. Offset commit timing is the log's version of ack timing, and the same discipline applies.

A subtle offset concept is the distinction between the *committed* offset (durably recorded, survives restart) and the *current* read position (in-memory, may be ahead of the committed offset). A consumer typically reads ahead in batches for efficiency but only commits periodically; a crash rewinds to the last *committed* offset, re-reading everything between it and where the consumer had actually gotten — hence the reprocessing and the need for idempotency. Committing more frequently reduces reprocessing on crash but costs more commit overhead; committing less frequently is cheaper but replays more on crash. This trade-off — commit frequency versus reprocessing amount — is a routine tuning knob, and understanding it is part of understanding offsets.

Where offsets are *stored* is itself an interesting design point that reflects the log-as-unifying-abstraction theme. Kafka stores consumer offsets in a special internal Kafka topic (`__consumer_offsets`) — that is, offsets are themselves committed as log records, in a compacted topic keyed by group-and-partition so only the latest offset per consumer survives. This is a lovely self-referential use of the log: the mechanism that tracks consumer progress *through* the log is itself *stored in* the log, using compaction to keep only the current position. It also means offset commits are durable and replicated with the same guarantees as any other Kafka records. Recognizing that even the offset-tracking machinery is "just another compacted log" is a small but satisfying confirmation that the log abstraction genuinely underlies everything, including its own bookkeeping.

### 1.6 Consumer groups and rebalancing

A **consumer group** is a set of consumers that cooperate to consume a topic's partitions, with the broker ensuring that *each partition is assigned to exactly one consumer in the group at a time*. This is how a log provides both *scale-out* (add consumers to a group to process more partitions in parallel) and *per-partition ordering* (since one consumer owns a partition, it processes that partition's records sequentially in order). Different consumer *groups* are independent: each group has its own offsets and each receives *all* the topic's records, which is how a log serves multiple downstream systems (analytics, search indexing, notifications) from one stream — a capability queues lack.

The group model creates a clean scaling story. With *P* partitions and a group of *C* consumers: if *C* < *P*, some consumers own multiple partitions; if *C* = *P*, each consumer owns exactly one (maximum parallelism); if *C* > *P*, the extra consumers sit *idle* (there are no free partitions to assign them). This is why partition count caps parallelism (§1.4): the group cannot usefully have more active consumers than partitions. It also means adding capacity is as simple as adding consumers up to the partition count, and the broker automatically redistributes partitions — a process called *rebalancing*.

**Rebalancing** is the redistribution of partitions among a group's consumers when membership changes — a consumer joins, leaves, or crashes. The broker (or group coordinator) reassigns partitions so every partition is owned by exactly one live consumer. Rebalancing is essential for fault tolerance (a crashed consumer's partitions are reassigned to survivors, so processing continues) and elasticity (adding consumers spreads load). But rebalancing is also a source of operational pain: during a rebalance, consumers typically *stop processing* (a "stop-the-world" pause) while partitions are reassigned, causing a latency blip; and partition *ownership changes* mean the new owner resumes from the last *committed* offset, potentially reprocessing records the previous owner processed but had not yet committed — the at-least-once reprocessing of §1.5, triggered by rebalancing.

Rebalancing interacts subtly with correctness and must be designed around. Because ownership can move mid-processing, a consumer must not assume it exclusively owns a partition forever; it may be revoked at any rebalance. This is why offset commits and idempotency matter so much: after a rebalance, the new owner reprocesses from the committed offset, so processing *must* be idempotent to avoid double effects (exactly file 02's discipline). Frequent rebalances (from flaky consumers or aggressive timeouts) can cause "rebalance storms" that stall the group; modern brokers offer *cooperative* (incremental) rebalancing to reduce the stop-the-world impact. Understanding rebalancing — when it happens, what it pauses, and why it triggers reprocessing — is essential to running a log-based system reliably.

The evolution from *eager* (stop-the-world) to *cooperative* (incremental) rebalancing is worth understanding because it directly addresses one of the log's biggest operational pain points. In eager rebalancing, *every* consumer releases *all* its partitions, the coordinator computes a fresh assignment, and everyone re-acquires — a full stop-the-world pause during which no processing happens, painful especially in large groups. Cooperative rebalancing instead moves only the *minimum* set of partitions needed to rebalance, letting consumers keep processing the partitions they retain. This dramatically reduces the pause and the reprocessing, and it is the modern default. The lesson is that even a well-understood mechanism like rebalancing keeps being refined to reduce its cost, and choosing the cooperative protocol is a concrete way to make a log-based system more resilient to the churn of scaling and deploys.

There is also a design tension between *fast failure detection* and *rebalance stability* that every operator must navigate. Detecting a truly dead consumer quickly (short session timeout) means its partitions get reassigned fast, minimizing the downtime of those partitions. But a short timeout also means a merely-slow consumer (a long GC pause, a brief network hiccup) is falsely declared dead, triggering an unnecessary rebalance — and if this happens repeatedly, a rebalance storm. Longer timeouts avoid spurious rebalances but delay recovery from genuine failures. The right setting balances these, typically erring toward tolerating normal jitter (GC pauses, brief slowness) to avoid storms, accepting slightly slower detection of real failures. This tuning decision is a routine but consequential part of operating a consumer group.

### 1.7 Retention, log compaction, and tiered storage

Because a log retains records rather than deleting on consumption, it needs a policy for *when to remove old records*, or it would grow forever. The two main policies are **time/size-based retention** and **log compaction**, and they serve different purposes. Time/size-based retention keeps records for a configured window (e.g., 7 days) or up to a size cap, then deletes the oldest — appropriate for event streams where old events are no longer useful (yesterday's clickstream). This bounds storage and bounds how far back you can replay: you can rewind only to records still within retention.

**Log compaction** is a cleverer, key-aware retention policy: instead of deleting by age, it keeps *the most recent record for each key* and discards older records with the same key. This turns the log into a compact "latest value per key" store while preserving the append-only, replayable nature for the *current* state. The classic use is a *changelog* of entity state: if you log "user 7's email changed to X," then later "user 7's email changed to Y," compaction eventually discards the first and keeps only the second — so a consumer replaying the compacted log sees each user's *latest* email exactly once, rather than the full history. Compaction is what lets a log serve as a durable, replayable key-value snapshot (Kafka uses it for its own consumer-offset and metadata topics).

The distinction between the two retention modes maps to a distinction in what the log *represents*. Time-based retention suits an *event log* — a stream of things that happened, each independently meaningful, where old events age out (telemetry, orders, clicks). Compaction suits a *changelog* or *state log* — a stream of updates to keyed entities, where only the latest value per key matters (current user profiles, current inventory levels, current configuration). Many systems use both: a full-history event topic with time retention for auditing and reprocessing, plus a compacted "current state" topic derived from it for fast bootstrapping. Choosing the right retention mode per topic is part of designing a log-based system.

A newer development is **tiered storage**, which addresses the tension between long retention (for replay and compliance) and the cost of keeping everything on fast broker disks. Tiered storage moves older log segments from local broker disk to cheaper object storage (like S3) while keeping them consumable — recent data is fast (local disk), old data is cheap (object store), and both are replayable. This effectively makes near-infinite retention affordable, strengthening the log's role as a long-lived system of record. It is a reminder that the log abstraction keeps evolving to lean into its core strength — durable, replayable history — by making that history cheaper to keep.

It is worth appreciating *why* logs are so efficient at retention in the first place, because it explains a lot about their design. A log is written and read almost entirely *sequentially* — appends go to the end, and consumers read forward — which is the access pattern spinning disks and even SSDs handle fastest, and which the operating system's page cache serves extremely well. There are no random updates, no in-place modifications, no fragmentation from deletions (retention drops whole old segments rather than punching holes). This sequential-access design is why a log can sustain enormous throughput on commodity hardware and retain vast history cheaply. The append-only, immutable structure is not just conceptually clean; it is a performance and cost advantage, which is part of why the log abstraction has proven so durable across four decades of systems (WALs, journals, Kafka, and beyond).

Retention is also a *security and compliance* lever, not only a cost one. Some data must be retained for a legally-mandated period (financial records, audit trails); other data must be *deleted* by a deadline (GDPR "right to be forgotten"). Retention policies encode these requirements: a compliance topic might retain for seven years; a personal-data topic might use compaction with tombstones to delete a user's records on request. The immutability of the log complicates deletion (you cannot edit a record in place), which is why tombstones and compaction exist — they are the log-friendly way to express "this key is now deleted." Reasoning about retention thus involves not just storage cost but regulatory obligations, and getting it wrong can be a legal problem, not merely an operational one.

### 1.8 Backpressure and flow control

Because producers and consumers run at independent speeds, a broker must handle the case where records arrive faster than they can be consumed. **Backpressure** is the general mechanism by which a slow consumer (or a full buffer) *signals upstream to slow down*, preventing unbounded buffering that would exhaust memory or disk. The repo's conventions are emphatic on this point: never buffer unboundedly; always use bounded queues and apply backpressure. An unbounded buffer does not solve the speed mismatch — it merely defers the failure until memory runs out, converting a manageable slowdown into a crash.

Queues and logs apply backpressure differently, reflecting their models. In a **queue**, if the queue is bounded and full, the broker can *block or reject* the producer (or apply a flow-control signal), forcing the producer to slow down — the classic backpressure loop. If a consumer is slow, the queue grows toward its bound, and once full, the producer feels the pressure. In a **log**, backpressure is subtler because the log is durable and grows on disk: a slow consumer does not directly pressure the producer (the log just accumulates records the consumer has not yet read, increasing that consumer's *lag*). Instead, backpressure in a log system is usually about *bounding the consumer's own processing pipeline* — the consumer reads at a rate it can handle, and if downstream (a database it writes to) is slow, the consumer slows its reading, letting lag grow but never overrunning its own memory.

The concrete implementation of backpressure, per the repo's conventions, is *bounded buffers plus blocking or rejection*. A bounded channel of capacity N that blocks the sender when full is the simplest, most robust backpressure primitive: the producer literally cannot get ahead of the consumer by more than N items. Worker pools bounded by a semaphore serve the same role. The anti-pattern — an unbounded channel or queue that "never blocks" — is a memory leak waiting for a load spike; under sustained overload it grows until the process dies. The discipline is to *make the bound explicit and choose it deliberately*, so overload manifests as backpressure (senders slow down, latency rises visibly) rather than as an out-of-memory crash.

Backpressure also interacts with *what to do when you cannot keep up*. Bounded buffering with blocking is one strategy (slow the producer). *Load shedding* is another (drop or reject some messages when overloaded, protecting the rest — appropriate when loss is tolerable, e.g., metrics). *Spilling to disk* (as a log inherently does) is a third (accept the backlog durably and let the consumer catch up later). The right choice depends on whether the workload can tolerate loss, delay, or neither. A metrics pipeline might shed load; an order pipeline must not lose orders, so it buffers durably (a log) and lets consumers catch up. Reasoning explicitly about the overload strategy — block, shed, or spill — is a core part of designing a resilient messaging system, and it is a place where the queue/log choice again matters.

The log's inherent "spill to disk" behavior is a genuinely different overload posture from a queue's "block the producer," and understanding the difference clarifies when each fits. A log accepts writes durably to disk essentially without limit (bounded only by retention and disk/tiered-storage capacity), so a slow consumer does not pressure the producer at all — it simply falls behind, its lag growing, and catches up later when it can. This decouples producer health from consumer speed entirely, which is ideal when producers must never be blocked (a firehose of events you cannot slow). A queue, by contrast, propagates backpressure to the producer when full, which is ideal when you *want* the producer to slow down (a task submitter that should not outpace the workers). Neither is universally better; they encode different answers to "when the consumer is slow, should the producer slow too?" — and knowing which answer your workload needs is part of choosing between them.

A subtlety often missed is that a log does not eliminate the need for backpressure *within the consumer*. Even though the log itself absorbs the backlog, the consumer reading from it must still bound *its own* processing pipeline: if the consumer reads records faster than it can write them to a downstream database, it must slow its reading (letting lag grow) rather than buffering unbounded records in memory. The log moves the backlog to durable disk, but the consumer's internal buffers must still be bounded. So "use a log" does not mean "ignore backpressure"; it means "the backlog lives durably in the log, and the consumer applies backpressure to itself by reading at a sustainable rate." Forgetting this and reading unboundedly into memory reintroduces the OOM risk the log was supposed to avoid.

### 1.9 Dead-letter queues and poison messages

A **poison message** is one that a consumer cannot successfully process — malformed, referencing missing data, or triggering a bug — so that under at-least-once redelivery it fails, is retried, fails again, and loops indefinitely, blocking progress (file 02 §3.6). The standard remedy is a **dead-letter queue (DLQ)** (or dead-letter *topic* in a log): after a bounded number of failed attempts, the broker (or consumer) routes the poison message aside to the DLQ, *acks/advances past it on the main path*, and continues with the rest. The DLQ preserves the message (no data loss) while unblocking the main flow (no outage).

The DLQ embodies a three-way resolution of a genuine dilemma. Dropping a poison message would be *silent data loss*. Retrying it forever would *stall the pipeline*. The DLQ is the third option: *set it aside, preserved, while proceeding*. This is why the DLQ is essential to any at-least-once pipeline — without it, a single bad message becomes a total outage, and the reliability mechanism (redelivery) becomes the cause of the failure. In a log, the "DLQ" is often a separate dead-letter *topic*, and the consumer, after N failed attempts on a record, produces it to the dead-letter topic and *commits its offset past the poison record*, so the main partition proceeds.

Crucially, the DLQ is *data that must be handled*, not a place to forget messages. Messages in the DLQ represent real unprocessed work — perhaps a consumer bug (fixable, then reprocess from the DLQ), perhaps genuinely malformed input (needs correction or investigation). An unmonitored DLQ is silent data loss deferred: the messages are safe but ignored, and the work never happens. Mature teams *alert on DLQ depth*, have a *runbook* for inspecting and reprocessing DLQ contents, and treat a growing DLQ as a signal of an upstream problem. The DLQ is a first-class part of the pipeline, and forgetting about it is a common and damaging operational mistake.

Bounded retries feed the DLQ, and the retry policy matters. Retrying a *transient* failure (a momentary downstream outage) a few times with backoff often succeeds without ever hitting the DLQ. Dead-lettering a *permanent* failure (a malformed message) immediately, without wasteful retries, gets it out of the way fast. As in files 01 and 02, a clean transient/permanent error classification is what lets the consumer decide correctly. Some systems also use a *retry queue* (or delayed-retry topic) between the main queue and the DLQ: failed messages go to a retry queue with a delay, are retried later, and only after several delayed retries land in the DLQ — spreading retries over time (backoff) without blocking the main flow.

The retry-topic pattern deserves emphasis because it elegantly resolves a tension specific to logs: how to retry a failing record *without* blocking its partition. In a log, a partition is processed sequentially, so if you retry a failing record in place (blocking on backoff), you stall every record behind it — head-of-line blocking. The retry-topic pattern breaks this by *moving* the failing record off the hot partition to a separate retry topic (committing the main partition's offset past it), where a dedicated consumer retries it after a delay. The main partition flows unblocked; the failing record gets its retries elsewhere; and only after exhausting delayed retries does it reach the DLQ. This is the standard way to combine at-least-once retries with per-partition ordering without letting one slow record stall the stream — a concrete example of the ordering-vs-progress tension the log constantly navigates.

The DLQ's role as a diagnostic signal is as important as its role as a safety valve. A DLQ that is normally empty and suddenly fills is a *loud signal* that something changed — a bad deploy producing malformed messages, a downstream schema change, a dependency outage — and it is often the *earliest* and clearest indicator of a problem. Alerting on DLQ depth thus does double duty: it prevents silent data loss (unprocessed work piling up unnoticed) and it provides early warning of upstream problems. Teams that treat the DLQ as a monitored, alerted, first-class part of the pipeline catch problems fast; teams that treat it as an afterthought discover, weeks later, a mountain of unprocessed work and no idea when it started.

### 1.10 At-least-once vs. exactly-once in a log (Kafka's approach)

Logs default to **at-least-once**: producers retry on failure (possibly duplicating records in the log), and consumers commit offsets after processing (so a crash before commit reprocesses). As file 02 established, this means duplicates are guaranteed and consumers must be idempotent for effects that matter. But Kafka also offers stronger guarantees *within its boundary*, and understanding exactly what they cover — and do not — is essential to avoid the false-exactly-once trap of file 02 §3.8.

It is worth being clear about the *two independent sources* of duplicates in a log pipeline, because Kafka's features address them separately. The first source is *producer retries*: if a producer sends a record, does not get an ack, and resends, the record may be appended twice — a duplicate *in the log itself*. The second source is *consumer reprocessing*: a consumer crash or rebalance causes records to be re-read from the last committed offset — duplicate *processing* of records that are single copies in the log. Kafka's idempotent producer addresses the first (dedups producer retries so the log has no duplicate records); consumer idempotency addresses the second (dedups reprocessing so effects happen once). You need *both* to eliminate duplicate effects, and understanding that they are distinct sources — one at write time, one at read time — clarifies why enabling the idempotent producer alone does not make your consumer effectively-once.

Kafka's **idempotent producer** deduplicates producer *retries*: each producer has an ID and each record a sequence number per partition, so the broker recognizes and drops a duplicate caused by a producer retry. This eliminates the "producer retried and duplicated the record in the log" source of duplicates — but only that source, and only within the log. It does not make *consumers* exactly-once, and it does not cover effects outside Kafka. It is dedup-by-stable-identity (file 02 §1.6) implemented in the broker for the specific case of producer retries.

Kafka's **transactions** go further, enabling atomic writes across multiple partitions *and* atomic offset commits, which makes a *read-process-write* loop within Kafka effectively-once: a consumer can read from topic A, produce derived records to topic B, and commit its input offset — all atomically, so either everything happens or nothing does. This is genuinely powerful for Kafka-to-Kafka stream processing (Kafka Streams uses it), and it is what Kafka's "exactly-once semantics" (EOS) refers to. But — the critical caveat — it is scoped to *Kafka-to-Kafka*: the moment your consumer's effect leaves Kafka (writes to an external database, calls a payment API), the transaction cannot cover it, and you must re-establish idempotency at that boundary yourself (the inbox pattern, file 02 §5.7).

The honest summary, echoing file 02, is: *treat a log as at-least-once and make your consumers idempotent, using the log's exactly-once features as a helpful optimization within its boundary, never as a license to skip idempotency at external boundaries*. Kafka's EOS is a superbly-engineered instance of the effectively-once construction (at-least-once + dedup, scoped to a boundary), and it is honest about its scope. Reading it correctly — knowing what it covers (Kafka-to-Kafka) and what it does not (external effects) — is exactly the delivery-semantics literacy file 02 built, now applied to the most important log system in production.

A concrete way to see the boundary is to trace a common pipeline: read from topic A, transform, write to topic B, and *also* update a search index (external to Kafka). Kafka's transactions can make the "read A → write B → commit offset" part atomic and effectively-once — that is genuinely covered by EOS. But the search-index update is outside the transaction; a crash-and-reprocess will re-apply it unless the index update is itself idempotent. So the *same* consumer is effectively-once for its Kafka output and merely at-least-once for its search-index output, and it needs its own idempotency for the latter. This split — EOS for the Kafka part, do-it-yourself idempotency for the external part — is the typical real situation, and recognizing it is what separates correct pipelines from ones that quietly double-update external systems.

It is also worth noting *why* Kafka can offer transactions when cross-system exactly-once is impossible: transactions work because everything they cover is *inside Kafka's own consistency domain* — the writes to multiple partitions and the offset commit all go to Kafka brokers that coordinate a single atomic transaction. This is not cross-system atomicity (the impossible kind); it is *within-system* atomicity, the achievable kind, exactly analogous to how the outbox pattern (file 02) achieves atomicity by keeping everything inside one database transaction. Kafka's EOS and the outbox are the same insight — collapse the atomic operation into a single system's transaction — applied to different systems. Once you see that, Kafka's exactly-once stops seeming like a violation of the impossibility result and reveals itself as a careful application of the same within-a-boundary trick you already know.

---

## 2. Why does it matter?

If §1 answered "what is it," this section answers "why put a broker between your services at all, and why does the queue-versus-log choice matter so much." The reasons cluster around decoupling, scalability, resilience, and — for logs — the transformative power of durable, replayable history.

A theme unifies the reasons below: a broker *inserts a durable, decoupling layer* between producer and consumer, and that layer buys resilience (temporal decoupling), scalability (buffering and scale-out), and — uniquely for logs — new capabilities (replay, multi-consumer fan-out, event sourcing) that simply do not exist without it. The queue-versus-log choice then determines *which* of these benefits you get: a queue gives decoupling, buffering, and scale-out; a log gives all of those *plus* the transformative history-based capabilities. Understanding the reasons below is understanding both why to use a broker at all and why the log's extra capabilities so often justify choosing it over a queue.

### 2.1 It decouples producers from consumers in time

The most fundamental reason to use a queue or log is *temporal decoupling* (file 01 §1.2). With a synchronous RPC, the producer and consumer must both be alive and responsive at the same instant; if the consumer is down, the producer's call fails. With a broker in between, the producer deposits its message and moves on, and the consumer processes it whenever it is ready — even minutes or hours later. This means a consumer outage does not cause a producer failure; the work simply waits in the broker. Temporal decoupling is the single most powerful lever for resilience in distributed architecture, and it is why so many systems replace fragile synchronous call chains with durable messaging.

Temporal decoupling also decouples *deployment* and *evolution*, not just runtime availability. Because the producer and consumer communicate only through the broker, they can be deployed, restarted, scaled, and upgraded independently — the consumer can be taken down for a deploy while messages accumulate, then catch up when it returns. New consumers can be added without touching the producer. This organizational decoupling — teams shipping independently, connected only by an event contract — is one of the main reasons event-driven architectures scale to large engineering organizations, and it is a direct consequence of the temporal decoupling the broker provides. The broker is thus not just a runtime resilience tool but an organizational one.

### 2.2 It absorbs load and levels bursts

Real workloads are bursty — traffic spikes, batch jobs, flash sales. A broker acts as a *shock absorber*: incoming bursts pile up in the queue/log and are drained by consumers at a sustainable rate, protecting downstream systems from being overwhelmed. Without this buffer, a spike would hammer the consumers directly, causing timeouts, failures, and cascades. Load leveling lets you provision consumers for the *average* rate rather than the peak, saving cost, while the broker absorbs the difference. This is a concrete, everyday reason messaging infrastructure exists.

The economics of load leveling are significant. Without a buffer, you must provision enough consumer capacity to handle the *instantaneous peak* — the worst spike you will ever see — or fail during spikes. With a broker absorbing bursts, you provision for something closer to the *average* rate, and the broker holds the excess during spikes for consumers to drain afterward. For workloads with high peak-to-average ratios (a flash sale might be 10× the average), this is the difference between provisioning for 10× and provisioning for 1–2×, a large cost saving. The broker converts a *capacity* problem (handle the peak) into a *latency* problem (drain the backlog over time), which is almost always the better trade when the workload can tolerate the added delay during spikes.

### 2.3 It scales out work processing

Queues (competing consumers) and logs (consumer groups over partitions) both let you scale processing *horizontally*: add more consumers to process more messages in parallel. This is how a system handles growing load — not by making one consumer faster (vertical, limited) but by adding consumers (horizontal, elastic). The broker handles the distribution: a queue load-balances messages across competing consumers; a log assigns partitions to group members. This built-in scale-out is a major reason to use a broker rather than hand-rolling work distribution.

The two models scale in subtly different ways, and the difference matters when planning capacity. A queue scales *smoothly*: add a consumer and it starts pulling messages, sharing the load continuously with the others — there is no fixed ceiling from the broker's side (though downstream may bottleneck). A log scales in *discrete steps* bounded by partition count: adding a consumer helps only up to the number of partitions, beyond which extra consumers idle. This means log capacity planning must anticipate peak parallelism *when choosing the partition count*, because you cannot exceed it later without repartitioning. So "just add consumers" works differently for the two: unboundedly (up to downstream limits) for a queue, but capped at partition count for a log. Knowing this shapes how you provision each.

### 2.4 It enables multiple independent consumers (logs)

A log's retain-and-replay model lets *many independent consumers* each read the entire stream for their own purpose — analytics, search indexing, notifications, auditing — all from one source stream, each at its own pace, each with its own offset. This is transformative for system architecture: one team publishes events, and any number of other teams can consume them independently, now or in the future, without the producer knowing or caring. This *fan-out to independent consumers* is what makes event-driven, loosely-coupled architectures possible, and it is a capability a consume-and-delete queue fundamentally lacks. It is a primary reason to choose a log over a queue.

The "now or in the future" clause is doing heavy lifting and deserves emphasis. Because the log retains history, a consumer that *does not yet exist* can be added later and start from the beginning (or from any point), catching up on everything it missed. This means the producer need not anticipate all future consumers — it just publishes events, and whatever future systems need them can consume them whenever they are built. This future-proofing is impossible with a queue (whose messages are gone once consumed) and is one of the log's most strategically valuable properties: it turns the event stream into a durable, open-ended integration point that new systems can tap into indefinitely. Architects who understand this design event streams as first-class, long-lived assets rather than transient transport.

### 2.5 It enables replay, recovery, and reprocessing (logs)

Because a log retains records and consumers own their offsets, you can *replay*: rewind and reprocess. This is enormously valuable. Recovering from a consumer bug becomes "fix the code, reset the offset, reprocess" rather than "the data is gone." Bootstrapping a new downstream system becomes "start from offset zero and catch up." Rebuilding a corrupted derived view becomes "replay the source-of-truth log." Testing a new algorithm against real historical data becomes trivial. Replay turns the log from a transport into a *recoverable system of record*, and this capability alone justifies choosing a log for many systems.

Replay also changes the *risk profile* of shipping changes to derived data, which has organizational consequences. In a system where derived state is a pure function of a replayable log, deploying a new or changed projection is low-risk: if it is wrong, you fix it and replay — the source of truth is untouched and the derived state is regenerable. This encourages experimentation and rapid iteration on derived views (new analytics, new search indexes, new materializations) because mistakes are cheap to correct. In a system without replay, changing derived data is high-risk (a bug corrupts data with no clean recovery), which makes teams cautious and slow. So replay is not just a recovery mechanism; it is an *enabler of fearless iteration* on everything derived from the log, and that velocity benefit is easy to underestimate.

### 2.6 It provides ordering where you need it

A log's per-partition ordering, combined with keyed partitioning, gives you *ordered processing per entity* — all of one account's events in order — while retaining parallelism across entities. This is exactly the ordering guarantee most systems actually need (order within an entity, parallelism across entities), delivered efficiently. Getting this ordering from a broker, rather than building it yourself with sequence numbers and buffering, is a major convenience. And understanding that the ordering is *scoped to the partition* is what keeps you from the classic "assumed global order" bug.

The reason per-entity ordering is usually *sufficient* (and global ordering usually unnecessary) is worth appreciating, because it justifies the whole partitioned design. Most business logic cares about the order of events *for a given entity* — account A's deposits and withdrawals must be ordered relative to each other so the balance is correct — but does *not* care about the order of account A's events relative to account B's, since they are independent. Partitioning by entity delivers exactly this: order where it matters (per entity) and parallelism where order does not matter (across entities). Systems that genuinely need *global* order across all entities are rare and pay the consensus price for it (total-order broadcast, file 04). Recognizing that your ordering need is almost always per-entity, not global, is what lets you use the cheap, scalable partitioned log rather than reaching for expensive total ordering.

### 2.7 It is the foundation of event-driven architecture

Modern architectures increasingly communicate through *events*: services emit events about what happened, and other services react. This style — event-driven architecture, event sourcing, CQRS — rests entirely on durable, ordered, replayable event streams, i.e., logs. The log is the backbone: it is the source of truth, the integration point, and the audit trail. As systems shift from synchronous request/response toward asynchronous events, the log moves from useful to foundational, and understanding it becomes essential rather than optional. Much of Phase 7 (applied systems) builds on this.

The shift from request/response to events is not merely a technical preference; it reflects a change in how services relate. In the request/response world, service A *asks* service B to do something and waits — A knows about B, depends on B's availability, and is coupled to B's interface. In the event-driven world, A *announces* that something happened (emits an event) and moves on, and any interested service reacts — A does not know or care who consumes the event. This inverts the dependency: consumers depend on the event stream, not producers depend on consumers. That inversion is what enables the loose coupling, independent evolution, and open-ended extensibility of event-driven systems, and it is why the log — the durable, fan-out-capable event stream — is the natural backbone for this architectural style.

### 2.8 It unifies replication, recovery, and streaming

The deepest reason logs matter is that *the log is the same abstraction that underlies replication and consensus*. A replicated state machine is a log of commands applied in order (Phase 4). A database's write-ahead log is a log. Replication is shipping a log to replicas. Recovery is replaying a log. Change-data-capture is reading a database's log. Event sourcing is making the log the source of truth. Stream processing is transforming logs into logs. Once you see the log as the unifying abstraction — ordered, durable, replayable truth — a dozen distributed-systems mechanisms reveal themselves as variations on one idea, and that unification is one of the most powerful conceptual tools in the whole field.

This unification is not merely an aesthetic observation; it is practically empowering because *insights transfer* across the instances. Understanding that a replicated state machine is "agree on an ordered log, apply it in order" makes consensus (Phase 4) more approachable. Understanding that a database's durability is its WAL makes recovery and CDC obvious. Understanding that event sourcing is "the log is truth, state is derived" makes replay-based recovery natural. Each time you meet a new stateful mechanism, asking "where is the log, and what is derived from it?" gives you an immediate foothold. The log is the closest thing distributed systems has to a grand unifying abstraction, and internalizing it is one of the highest-leverage conceptual investments in the entire curriculum — which is precisely why this file emphasizes it so heavily.

---

## 3. What happens without it?

The value of queues and logs is clearest in their absence, or in their misuse. This section catalogues the concrete failures that follow from not using a broker where one is needed, from choosing the wrong kind, or from misunderstanding partitions, offsets, retention, and rebalancing.

### 3.1 The cascading failure from synchronous coupling

Without a broker, services call each other synchronously, and a slow or down consumer directly fails the producer (file 01 §3.2). Service A calls B synchronously; B is down; A's calls fail; A degrades; C, calling A, fails too — a cascade. The missing element is *temporal decoupling*: had A published to a queue instead of calling B directly, B's outage would merely grow the queue, and A would keep working. The absence of a broker turns an isolated consumer outage into a system-wide cascade. This is one of the most common motivations for introducing messaging.

### 3.2 The overwhelmed consumer from no load leveling

Without a buffer, a traffic burst hits consumers directly. A flash sale sends ten times the normal order rate straight at the order-processing service, which cannot keep up, times out, fails, and possibly crashes — and the burst is lost or causes errors. A queue/log would have absorbed the burst, letting consumers drain it at a sustainable rate. The absence of load leveling means the system is only as robust as its ability to handle the *peak* instantaneous rate, rather than the average — a far harder and more expensive bar.

### 3.3 The lost history from choosing a queue over a log

A team uses a consume-and-delete queue for order events, processing each once and discarding it. Months later, they want to add a new analytics consumer that needs the *historical* order stream — but the events are gone, consumed and deleted. Or a consumer bug corrupted derived data, and they want to reprocess — but the source events no longer exist. The queue's consume-and-delete model, chosen without foresight, has *destroyed the history* they now need. A log would have retained it, enabling the new consumer and the reprocessing. Choosing a queue where a log's replayability is needed is a common, hard-to-reverse mistake.

The insidious part is that the queue "worked perfectly" for months — it distributed the work correctly, and nothing seemed wrong. The cost of the choice was *invisible* until a new requirement (a new consumer, a reprocessing need) arose, at which point the lost history was simply gone with no recovery. This is the reversibility asymmetry of §1.1 made painful: choosing a log when you only needed a queue costs nothing, but choosing a queue when you later need a log's history is often unrecoverable. The lesson is to weigh *future* needs — "might we ever want to replay, add a consumer, or audit?" — when choosing, because the queue's consume-and-delete model forecloses those options permanently and silently.

### 3.4 The global-ordering corruption from partition misunderstanding

A team assumes a Kafka topic delivers events in global order, but events for one account are spread across partitions (because they keyed by random UUID instead of account ID). A consumer reading multiple partitions sees the account's events out of order — a deposit before the account-creation — and corrupts state. The ordering guarantee was *per-partition*, not global, and the team's key choice scattered related events across partitions. This "assumed global ordering from a partitioned log" is one of the most common and damaging log mistakes, and it stems directly from misunderstanding §1.4.

What makes this bug especially treacherous is that it is *intermittent and load-dependent*. With a single partition (a common test setup) or under light load where events happen to be processed quickly in produce order, the ordering appears correct — the bug is invisible. It only manifests under real load, with multiple partitions and concurrent processing, when an account's events genuinely arrive out of order. So the bug passes testing and surfaces in production, under exactly the conditions that make it hardest to reproduce and debug. The root cause — a partition-key choice that scatters related events — is a design decision made early and cheaply, but its consequences are expensive and late. This is why understanding partition ordering *before* choosing keys, rather than discovering it via a production incident, is so valuable.

### 3.5 The data loss from committing offsets too early

A consumer commits its offset *before* processing (or uses auto-commit on read). It crashes after committing but before processing a record. On restart, the committed offset has moved *past* the unprocessed record, so it is never re-read — silently lost. The team thought they had reliable consumption because "Kafka is durable," but by committing too early they got at-most-once and lost records on crashes. This is file 02's ack-timing bug, in the log's offset-commit form, and it is equally silent and equally common.

### 3.6 The stalled queue from a poison message

A malformed record cannot be processed; under at-least-once it is redelivered, fails, redelivered, forever — and because the consumer processes in order, it blocks every message behind it. The queue depth grows without bound, throughput drops to zero, and the system appears hung. The missing mechanism is a DLQ: after N failures, set the poison message aside and proceed. Without dead-letter handling, one bad message becomes a total outage — the reliability mechanism (redelivery) causing the failure.

In a log this failure is even more insidious than in a queue, because of per-partition sequential processing. A poison record blocks not just itself but *its entire partition* — every record behind it in that partition waits forever, while other partitions proceed normally. So the symptom is a *single partition's lag* climbing while the rest are healthy (§5.10) — a diagnostic signature that points directly at a stuck partition. The fix, as §5.7 details, is bounded retries plus routing the poison record to a dead-letter topic *and committing the offset past it*, unblocking the partition. Recognizing "one partition's lag is climbing" as the signature of a poison record (or a hot partition) is exactly the per-partition-lag diagnostic skill that keeps a log-based system healthy.

### 3.7 The out-of-memory crash from unbounded buffering

A team uses an unbounded in-memory queue "so we never block the producer." Under a sustained load spike, the consumer falls behind, the queue grows without limit, and the process runs out of memory and crashes — losing everything buffered. The unbounded buffer did not solve the speed mismatch; it deferred the failure into a catastrophic crash. A bounded queue with backpressure would have slowed the producer (visible, manageable) instead of crashing. Unbounded buffering is a memory leak waiting for a spike, and it violates the repo's explicit "never buffer unbounded" rule.

The seductive reasoning behind this mistake — "never block the producer" — is worth dismantling, because it sounds like good engineering. Blocking the producer feels bad; it seems like the buffer's job is to *prevent* blocking. But the truth is that under sustained overload, *something* must give: either the producer slows (bounded buffer, backpressure) or memory is exhausted (unbounded buffer, crash). There is no third option where the producer runs full-speed forever against a slower consumer without consequence — the mismatch has to be absorbed somewhere, and "somewhere" is either the producer's speed or the machine's memory. Choosing to block the producer is choosing the survivable failure; choosing to buffer unbounded is choosing the fatal one. "Never block the producer" is thus exactly backwards: blocking the producer *is* the graceful outcome, and the unbounded buffer that avoids it merely defers the mismatch into a crash.

### 3.8 The reprocessing storm from a rebalance loop

A group of consumers has aggressive session timeouts, so a brief GC pause makes a consumer miss a heartbeat and be considered dead, triggering a rebalance; the "dead" consumer recovers, rejoins, triggering another rebalance; and so on — a *rebalance storm* where the group spends all its time reassigning partitions and stops-the-world instead of processing. Throughput collapses. The cause is misconfigured timeouts causing spurious rebalances, compounded by the stop-the-world nature of (non-cooperative) rebalancing. Without understanding rebalancing's triggers and costs, teams configure themselves into these storms.

The rebalance storm is a *positive feedback loop*, which is what makes it so damaging. Each rebalance pauses processing, which can cause consumers to fall behind and miss heartbeats (because they are busy catching up or GC-ing), which triggers more rebalances, which cause more pauses — the storm feeds itself. Breaking it requires addressing the root: lengthen session timeouts to tolerate normal GC pauses and jitter (so live-but-slow consumers are not falsely declared dead), switch to cooperative rebalancing (so rebalances do not stop-the-world), and fix any genuinely flaky consumers. As with retry storms (files 01, 02), the pattern is a reliability mechanism (failure detection and reassignment) whose over-eagerness turns it into the cause of the failure — and the fix is to make the mechanism *less* trigger-happy, tolerating normal variability rather than reacting to it.

### 3.9 The storage blowup from no retention policy

A team runs a log with retention set to "forever" and no compaction, on expensive broker disks. Over months the log grows to terabytes, disk fills, and the brokers fail. The missing concept is a *retention policy* — time/size-based deletion for event streams, or compaction for changelogs, or tiered storage for cheap long retention. Without bounding the log's growth, the log's great strength (retention) becomes an operational disaster. Retention must be configured deliberately per topic, matched to what the topic represents.

This is a specific instance of the general principle from file 02 (§3.9 there): *correctness and capability mechanisms have operational costs that must themselves be bounded*. Retention is what makes replay possible (a great capability), but unbounded retention on expensive storage is an unbounded cost. The resolution is not to abandon retention but to bound it deliberately — by time for aging event streams, by key via compaction for changelogs, and by tiering to cheap storage when long retention is genuinely needed. "Forever with no policy" is the failure to bound; it treats retention as free when it is not. Whenever you rely on a mechanism that accumulates state (retention, dedup stores, DLQs), the question "how does this stay bounded?" must have a deliberate answer, or the mechanism will eventually become the problem it was meant to solve.

### 3.10 The silent divergence from double-processing on rebalance

A consumer processes a record, and before it commits the offset, a rebalance moves the partition to another consumer, which reprocesses the record from the last committed offset. If the processing is *not* idempotent, the effect happens twice — a double charge, a double increment. The rebalance triggered the at-least-once reprocessing (§1.6), and the non-idempotent consumer turned it into a duplicate effect. This is file 02's core failure, now triggered specifically by rebalancing, and it is why idempotency is non-negotiable for log consumers: rebalances *will* cause reprocessing.

The subtlety that catches teams is that they often reason "we never crash, so we won't reprocess" — forgetting that *rebalances happen routinely without any crash*. Every deploy that restarts consumers triggers rebalances. Every scale-up or scale-down triggers rebalances. Every transient network hiccup that causes a missed heartbeat triggers a rebalance. So reprocessing is not a rare crash-only event; it is a normal, frequent occurrence in any actively-operated consumer group. A consumer that is "idempotent enough to survive crashes" but was never actually made idempotent (because crashes seemed rare) will double-process on the very next deploy. This is why idempotency for log consumers is not a defensive nicety but a routine operational requirement — rebalances guarantee reprocessing far more often than crashes do.

---

## 4. Side-by-side comparison

The tables below compress the core decisions into scannable form. Read each as a decision aid: given a requirement, the table narrows your options and the prose explains which difference should drive the choice.

A framing to carry through the tables: the queue-vs-log choice (§4.1) is the *primary* decision, and the other tables (ordering, retention, commit timing, guarantees, real systems) are refinements *within* whichever model you chose. So read §4.1 first and most carefully; it determines which subsequent tables even apply (retention and offsets are log concerns; competing-consumer ordering is a queue concern). Treating §4.1 as the root and the rest as branches keeps the comparisons organized around the one distinction that matters most.

### 4.1 Queue vs. log (the central distinction)

| Property | Message queue (RabbitMQ) | Event log (Kafka) |
|---|---|---|
| Lifecycle | Consume-and-delete | Append-and-retain |
| After consumption | Message gone | Record kept (until retention) |
| Consumers per message | One (competing consumers) | Many independent groups |
| Replay | No | Yes (rewind offset) |
| Ordering | Weak under competing consumers | Strict per partition |
| Position tracking | Broker tracks per-message | Consumer tracks offset |
| System of record? | No | Yes |
| Best for | Work distribution, task queues | Event streams, sourcing, integration |

This table is the heart of the file. The deciding questions are: *do you need replay?* and *do multiple independent consumers each need all the messages?* If yes to either, you need a log. If you just need to distribute discrete tasks to a worker pool, each done once and forgotten, a queue is simpler and sufficient. The consume-and-delete vs. append-and-retain distinction (top rows) is the root from which every other difference flows; anchor your reasoning there.

Read the table top-down as a causal chain, not a flat list of features. The lifecycle (consume-and-delete vs. append-and-retain) *causes* the "after consumption" behavior (gone vs. kept), which *causes* the consumer-count and replay capabilities (one vs. many; no vs. yes), which *cause* the position-tracking model (broker-per-message vs. consumer-offset), which *cause* the "system of record" property. Every lower row is a consequence of the top row. This is why anchoring on the lifecycle distinction is so powerful: from that single root fact you can *derive* the rest of the table rather than memorizing it, and you can predict how a new capability would behave in each model by reasoning from the root.

### 4.2 Ordering guarantees compared

| Scope | Queue (competing consumers) | Log (single partition) | Log (multi-partition topic) |
|---|---|---|---|
| Within one consumer | Roughly FIFO | Strict order | Strict per partition |
| Across consumers | No order | N/A (one consumer) | No cross-partition order |
| Under retries | Reordered | Preserved (re-read in order) | Preserved per partition |
| Parallelism | High (many consumers) | None (one reader) | Up to partition count |

The key insight is the trade-off between ordering and parallelism. A single partition gives perfect order but no parallelism; many partitions give parallelism but only per-partition order; competing consumers on a queue give parallelism but weak order. To get *both* ordered-per-entity and parallel-across-entities, use a partitioned log keyed by entity — the standard pattern. There is no configuration that gives strict *global* order *and* parallelism; that would require total-order broadcast, which is consensus-priced (file 04).

The "under retries" row deserves special attention because it is where ordering guarantees are most often silently violated. Even a per-partition-ordered log preserves order under retries *only if* the consumer processes the partition sequentially and does not skip ahead past a failing record — which is why the retry-topic pattern (moving a failing record aside) is preferred over blocking-retry-in-place-then-skip. A queue with competing consumers, by contrast, reorders freely under retries (a retried message rejoins the pile and may be processed after later messages). So "ordered" is not just a property of the channel but of the *consumption discipline* interacting with retries: to actually get the ordering the table promises, you must consume in a way that respects it, which usually means sequential per-partition processing with careful retry handling.

### 4.3 Retention policies

| Policy | Keeps | Discards | Use for |
|---|---|---|---|
| Time-based | Records within window (7d) | Older than window | Event streams (clicks, telemetry) |
| Size-based | Up to size cap | Oldest beyond cap | Bounded-storage streams |
| Compaction | Latest record per key | Superseded same-key records | Changelogs, current-state |
| Tiered | All (local + object store) | Nothing (moves to cheap tier) | Long-retention system of record |
| Forever (no policy) | Everything | Nothing | Rarely correct; storage blowup |

Match retention to what the topic *represents*. An event stream (independent events that age out) wants time-based retention. A changelog (updates to keyed entities, only latest matters) wants compaction. A long-lived system of record wants tiered storage. "Forever with no policy" is almost always a mistake (§3.9). Many systems combine a full-history time-retained topic with a compacted current-state topic derived from it.

The retention policy also implicitly sets your *replay horizon*, which couples it to your recovery capabilities. With 7-day time-based retention, you can replay at most 7 days back — so if a consumer bug went unnoticed for 8 days, the source events needed to reprocess are already gone. This means retention is not only a storage-cost decision but a *recovery-window* decision: it bounds how far back a bug can be discovered and still fixed by replay. Teams that need long recovery windows (or regulatory retention) use longer retention or tiered storage; teams with short-lived data use short retention to save cost. Choosing retention therefore means asking both "how much storage can I afford?" and "how far back might I need to replay?" — and the tiered-storage option exists precisely to relax the tension between those two questions.

### 4.4 Offset-commit timing (delivery semantic)

| Commit timing | Crash window | Resulting semantic | Risk |
|---|---|---|---|
| Auto-commit on read | After commit, before process | At-most-once | Loss |
| Commit before processing | Same | At-most-once | Loss |
| Commit after in-memory process | Before durable flush | At-most-once-ish | Loss on crash |
| Commit after durable process | Before commit | At-least-once | Duplicate (safe if idempotent) |

This is file 02's ack-timing table in offset-commit form. The safe choice is the bottom row: commit only after durable processing, accept reprocessing on crash, and neutralize it with idempotency. Auto-commit is the log's equivalent of auto-ack — convenient but it silently gives at-most-once and loses records on crash. When configuring a consumer, the first question is "when does it commit its offset relative to the durable effect?"

Auto-commit deserves a specific warning because it is a common default that silently degrades safety. Many Kafka client libraries enable auto-commit by default, committing offsets periodically in the background regardless of whether the records they cover have been durably processed. This means a crash can commit offsets *past records the application had read but not yet processed*, losing them — at-most-once, silently, despite the developer believing the durable log guarantees delivery. The fix is to *disable auto-commit* and commit manually after durable processing. This is the single most important consumer configuration change for correctness, and it is exactly analogous to switching from auto-ack to manual-ack on a queue (file 02). The default is convenient; the correct setting requires a deliberate choice.

### 4.5 Kafka delivery guarantees

| Mechanism | What it guarantees | Scope | Still need idempotent consumer? |
|---|---|---|---|
| Default | At-least-once | End to end | Yes |
| Idempotent producer | Dedups producer retries | Producer → log | Yes (for consumer/external effects) |
| Transactions (EOS) | Atomic multi-partition write + offset commit | Kafka → Kafka | Yes, for effects outside Kafka |

The theme, echoing file 02: Kafka's stronger guarantees are real but *scoped* (to the producer, or to Kafka-to-Kafka), and *never remove the need for idempotent consumers at external boundaries*. Use them as optimizations within their scope; do not treat "EOS" as a license to skip idempotency for effects that leave Kafka. This table is the operational summary of §1.10, and it is the table to reread whenever you are tempted to trust a "exactly-once" configuration to cover your external side effects — it will not.

The rightmost column — "still need idempotent consumer?" answering "yes" in every row — is the single most important cell in this table. It says, bluntly, that no matter which of Kafka's delivery mechanisms you enable, you *still* need idempotent consumers for effects that matter, especially those that leave Kafka. The stronger mechanisms reduce the *sources* of duplicates (idempotent producer kills producer-retry duplicates; transactions make Kafka-to-Kafka atomic), but they never reach external effects, so the consumer's own idempotency remains the backstop. This is the delivery-semantics literacy of file 02 crystallized into one operational rule: assume you need idempotent consumers, and treat every Kafka delivery feature as a helpful reduction in duplicate sources rather than as their elimination.

### 4.6 Real systems compared

| System | Model | Ordering | Replay | Typical use |
|---|---|---|---|---|
| RabbitMQ | Queue (AMQP) | Per-queue-ish | No | Task queues, routing, RPC-over-AMQP |
| Apache Kafka | Log | Per-partition | Yes | Event streaming, sourcing, integration |
| AWS SQS | Queue | None (std) / group (FIFO) | No | Cloud task queues |
| AWS Kinesis | Log (shards) | Per-shard | Yes (24h–365d) | Cloud streaming |
| Apache Pulsar | Log + queue hybrid | Per-partition | Yes | Unified streaming + queuing |
| Redis Streams | Log (lightweight) | Per-stream | Yes (capped) | Lightweight streaming |

This table shows the queue/log distinction across the ecosystem. Note the hybrids (Pulsar) that blur the line by supporting both models, and the cloud managed services (SQS, Kinesis) that map to the queue/log split. When choosing, first decide queue vs. log by your replay and multi-consumer needs (§4.1), then pick the specific system by ecosystem fit, managed-vs-self-hosted, and operational familiarity.

The managed-vs-self-hosted axis deserves a note because it often dominates the specific-system choice once the queue/log decision is made. Self-hosting Kafka gives full control and can be cost-effective at scale, but it demands real operational expertise — managing brokers, partitions, replication, upgrades, and the failure modes this file describes. Managed services (Kinesis, managed Kafka, SQS, Pub/Sub) trade some control and per-unit cost for offloading that operational burden, which is often the right trade for teams without dedicated streaming-infrastructure expertise. So the practical decision sequence is: first, queue or log (by replay/multi-consumer needs); second, managed or self-hosted (by operational capacity and cost); third, the specific product (by ecosystem fit). Getting the first decision right is what this file is for; the latter two are pragmatic engineering-organization choices layered on top.

---

## 5. How it works — step by step

This section builds the mechanics of queues and logs with code and pseudocode: a bounded queue with backpressure, competing consumers, a partitioned log with keyed routing, offset-committed consumption, an idempotent log consumer, rebalancing behavior, DLQ handling, and compaction. Code favors Go (primary) and pseudocode for protocols, follows the repo's conventions (bounded buffers, context deadlines, wrapped errors, no unsynchronized shared state), and is written to be reasoned about under crashes, rebalances, and overload.

For each snippet, apply the crash-marker technique from file 02: place an imaginary crash at each line and ask whether the result is safe (a re-read or redelivery that idempotency neutralizes) or unsafe (a lost record or double effect). The snippets are constructed so the *safe* designs (commit after processing, bounded buffers, idempotent effects) put every crash window on the harmless side, while the *unsafe* variants (commit before processing, unbounded buffers) put a window on the dangerous side. Training your eye to spot which side a crash falls on is, as in the previous files, the essential skill.

A meta-point before the code: notice how the snippets progress from the *queue* model (bounded buffer, competing consumers, backpressure) to the *log* model (partitions, offsets, consumer groups, replay). This mirrors the file's central distinction, and building both in miniature makes the difference concrete: the queue code *removes* items on consumption; the log code *advances an offset* and leaves the records in place. That single implementation difference — delete versus advance-offset — is the seed of every higher-level distinction between the two models.

### 5.1 A bounded queue with backpressure

The simplest queue is a bounded buffer that blocks the producer when full — the essence of backpressure. A Go buffered channel is exactly this primitive.

```go
// boundedQueue is a bounded channel: sends block when full, giving
// backpressure. Never use an unbounded queue — it defers OOM under load.
type boundedQueue struct {
    ch chan Task
}

func newBoundedQueue(capacity int) *boundedQueue {
    return &boundedQueue{ch: make(chan Task, capacity)} // bounded!
}

// Enqueue blocks if the queue is full (backpressure) or until ctx is done.
func (q *boundedQueue) Enqueue(ctx context.Context, t Task) error {
    select {
    case q.ch <- t:
        return nil
    case <-ctx.Done():
        return fmt.Errorf("enqueue: %w", ctx.Err())
    }
}

// Dequeue blocks until a task is available or ctx is done.
func (q *boundedQueue) Dequeue(ctx context.Context) (Task, error) {
    select {
    case t := <-q.ch:
        return t, nil
    case <-ctx.Done():
        return Task{}, fmt.Errorf("dequeue: %w", ctx.Err())
    }
}
```

The single most important line is `make(chan Task, capacity)` with a *finite* capacity. When the buffer is full, `Enqueue` blocks on the channel send until a consumer makes room — this *is* backpressure, forcing the producer to slow to the consumer's pace. Contrast the anti-pattern of an unbounded queue (a slice that grows without limit): it never blocks the producer, so under sustained overload it grows until memory is exhausted and the process crashes, losing everything. The bounded channel converts overload from a catastrophic crash into a manageable slowdown (senders block, latency rises visibly), which is exactly the repo's "never buffer unbounded" rule made concrete.

Note also the `select` with `ctx.Done()` in both `Enqueue` and `Dequeue`: the blocking is *cancellable*. Without it, a producer blocked on a full queue during shutdown would hang forever, and a consumer blocked on an empty queue would never exit. By selecting on the context alongside the channel operation, both operations respect cancellation — the producer stops trying to enqueue and the consumer stops waiting when the context is done. This is the idiomatic Go pattern for *cancellable blocking*, and it is essential for clean shutdown: every blocking operation in a long-running service should be cancellable via context, or the service cannot shut down gracefully. Combining a bounded buffer (backpressure) with context-cancellable blocking (clean shutdown) is the complete, correct primitive, and it embodies two of the repo's core rules at once.

### 5.2 Competing consumers (work distribution)

A queue distributes work by having multiple consumers pull from it; each task goes to exactly one consumer. A bounded worker pool implements this.

```go
// runWorkers starts n bounded workers that compete for tasks from the
// queue. Each task is processed by exactly one worker. Context cancels all.
func runWorkers(ctx context.Context, q *boundedQueue, n int, handle func(context.Context, Task) error) error {
    g, ctx := errgroup.WithContext(ctx)
    for i := 0; i < n; i++ {
        workerID := i
        g.Go(func() error {
            for {
                task, err := q.Dequeue(ctx)
                if err != nil {
                    return err // ctx done: clean shutdown
                }
                if err := handle(ctx, task); err != nil {
                    // Log and continue, or route to DLQ (see 5.7).
                    // Do NOT return: one bad task shouldn't kill the worker.
                    logHandleError(workerID, task, err)
                }
            }
        })
    }
    return g.Wait()
}
```

This is the competing-consumers pattern: *n* workers each loop, dequeuing and processing tasks, and because each `Dequeue` removes one task from the shared queue, each task is handled by exactly one worker — the broker (here, the channel) load-balances automatically. Two disciplines matter. The worker count *n* is bounded (not one goroutine per task), respecting the "bound concurrency" rule. And a task handling error is logged-and-continued rather than returned, so one bad task does not kill the worker and stall the pool — a precursor to the DLQ handling of §5.7. This is how a queue scales work: add workers, and throughput rises up to the point where the shared resource (the queue, or downstream) becomes the bottleneck.

The bounded worker count is worth defending against the tempting alternative of spawning one goroutine per task. Unbounded goroutine-per-task looks appealing — infinite parallelism! — but it is a trap: under a burst, it spawns thousands of goroutines that all contend for the same downstream resource (a database, an API), overwhelming it exactly when it is already stressed, and consuming unbounded memory. A fixed pool of *n* workers caps the concurrency at a level the downstream can sustain, providing backpressure to the queue (tasks wait when all workers are busy) rather than a stampede to the downstream. This is the "bound concurrency, never spawn unbounded goroutines" rule in its natural habitat, and the worker-pool pattern is the idiomatic way to honor it while still processing tasks in parallel.

### 5.3 A partitioned log with keyed routing

A log routes each record to a partition by hashing its key, so same-key records land in the same partition and are ordered relative to each other.

```go
// partitionFor picks a partition by hashing the key, so records with the
// same key always go to the same partition (per-partition ordering).
func partitionFor(key string, numPartitions int) int {
    h := fnv.New32a()
    _, _ = h.Write([]byte(key))
    return int(h.Sum32() % uint32(numPartitions))
}

// Log is a toy partitioned append-only log.
type Log struct {
    mu         sync.Mutex
    partitions [][]Record // partitions[p] is an ordered slice of records
}

func newLog(numPartitions int) *Log {
    return &Log{partitions: make([][]Record, numPartitions)}
}

// Append routes by key and appends; returns the assigned (partition, offset).
func (l *Log) Append(key string, value []byte) (int, int) {
    p := partitionFor(key, len(l.partitions))
    l.mu.Lock()
    defer l.mu.Unlock()
    offset := len(l.partitions[p])          // offset = index in the partition
    l.partitions[p] = append(l.partitions[p], Record{Key: key, Value: value, Offset: offset})
    return p, offset
}
```

Two design points are the essence of the log. First, `partitionFor` uses `hash(key) % numPartitions` so that records with the *same key* always land in the *same partition* — the mechanism that gives per-key ordering (§1.4). Second, the offset is simply the record's *index within its partition*, assigned at append time and monotonically increasing per partition — the bookmark consumers will track (§1.5). Note that appending never removes anything (append-and-retain), unlike the queue's dequeue-and-delete; this is the implementation-level root of the log's replayability. A real log adds durability (fsync), replication, and segment files, but this captures the conceptual core: hash to a partition, append, return an offset.

Contrast this `Append` with the queue's `Dequeue` from §5.1: the queue *removes* an item (`<-q.ch`), while the log *adds* one and leaves everything in place. This single implementation difference — remove-on-consume versus append-and-leave — is the concrete root of every conceptual difference between the two models. Because the log never removes, offsets are meaningful (there is a stable sequence to bookmark), replay is possible (the records are still there), and multiple consumers are independent (each has its own bookmark into the same retained records). Seeing the difference at the code level, in these two tiny methods, makes the abstract queue-vs-log distinction concrete: it all comes down to whether consumption deletes or merely advances a position.

### 5.4 Offset-committed consumption (at-least-once)

A log consumer reads from its current offset, processes, and commits the new offset *after* processing — giving at-least-once.

```go
// consumePartition reads a partition from the committed offset, processes
// each record, and commits AFTER durable processing (at-least-once).
func consumePartition(ctx context.Context, l *Log, p int, offsets OffsetStore, handle func(context.Context, Record) error) error {
    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        default:
        }
        committed, err := offsets.Get(ctx, p) // last committed offset
        if err != nil {
            return fmt.Errorf("get offset p=%d: %w", p, err)
        }
        rec, ok := l.Read(p, committed) // read record at committed offset
        if !ok {
            time.Sleep(50 * time.Millisecond) // caught up; poll for new records
            continue
        }
        if err := handle(ctx, rec); err != nil {
            // Do NOT advance the offset: the record will be re-read (retry).
            logHandleError(p, rec, err)
            continue
        }
        // Commit AFTER durable processing: crash before commit => re-read.
        if err := offsets.Commit(ctx, p, committed+1); err != nil {
            return fmt.Errorf("commit offset p=%d: %w", p, err)
        }
    }
}
```

The correctness hinges on committing the offset *after* `handle` succeeds. If `handle` fails, the offset is *not* advanced, so the record is re-read on the next loop — a retry. If the consumer crashes after `handle` but before `Commit`, the record is re-read on restart from the last committed offset — reprocessing, i.e., at-least-once. This is exactly file 02's ack-after-durable-processing discipline in offset-commit form: the crash window falls on the *safe* (re-read) side, and idempotent processing neutralizes the resulting duplicate. Committing *before* processing would move the offset past unprocessed records, losing them on a crash (at-most-once) — the §3.5 bug.

A practical tuning note: this snippet commits after *every* record, which minimizes reprocessing on crash (you re-read at most one record) but maximizes commit overhead (a commit per record). Real consumers usually commit *periodically* — after a batch of records, or every few seconds — trading a bit more reprocessing on crash for far less commit overhead. The trade-off is exactly the one from §1.5: more frequent commits mean less replay on crash but more overhead; less frequent commits mean cheaper steady-state but more replay on crash. Because idempotency makes the replay harmless, most production consumers lean toward less-frequent (batched) commits for throughput, accepting that a crash replays the last batch. Understanding this knob — and that idempotency is what makes leaning toward cheaper commits safe — is part of tuning a log consumer for throughput.

### 5.5 An idempotent log consumer (effectively-once)

Because offset-committed consumption is at-least-once, the consumer must be idempotent for effects that matter — the inbox pattern of file 02, applied to a log.

```go
// handleIdempotent applies a record's effect exactly once per record identity
// (partition+offset), using a unique constraint, so reprocessing after a crash
// or rebalance is a safe no-op.
func handleIdempotent(ctx context.Context, db *sql.DB, p int, rec Record) error {
    tx, err := db.BeginTx(ctx, nil)
    if err != nil {
        return fmt.Errorf("begin: %w", err)
    }
    defer tx.Rollback()

    // Identity of a log record: (partition, offset) is unique and stable.
    recordID := fmt.Sprintf("%d:%d", p, rec.Offset)
    _, err = tx.ExecContext(ctx,
        `INSERT INTO processed (record_id) VALUES ($1)`, recordID)
    if isUniqueViolation(err) {
        return nil // already processed (crash/rebalance reprocess) — skip
    }
    if err != nil {
        return fmt.Errorf("record processed %s: %w", recordID, err)
    }
    if err := applyEffectTx(ctx, tx, rec); err != nil {
        return fmt.Errorf("apply %s: %w", recordID, err)
    }
    return tx.Commit() // effect + dedup record atomic
}
```

The natural stable identity for a log record is its `(partition, offset)` pair, which is unique and never changes — perfect for dedup. As in file 02 §5.5, recording that identity under a unique constraint *in the same transaction* as the effect makes processing idempotent and race-free: a reprocessed record (from a crash-and-restart or a rebalance) hits the unique-constraint violation and safely skips the effect. This is what makes at-least-once log consumption *effectively-once* for external effects. Because rebalances *will* cause reprocessing (§1.6), this idempotency is not optional for any log consumer whose effects matter.

A design choice here is *which* identity to dedup on. The `(partition, offset)` pair is convenient and always available, but it has a subtlety: if the same *logical* event is produced twice (e.g., the producer retried and, without idempotent-producer enabled, appended it to the log twice at two different offsets), then the two copies have *different* offsets and dedup-by-offset would *not* catch them — they look like distinct records. To dedup logical duplicates from the producer side, you must dedup on a *business* key or a producer-assigned message ID carried in the record, not on the offset. In practice, layering both — the idempotent producer to prevent log-level duplicates, plus business-key dedup in the consumer for logical duplicates — gives the strongest guarantee. Choosing the right dedup identity for the duplicates you actually face is a key design judgment.

### 5.6 Consumer group assignment and rebalancing (pseudocode)

Rebalancing reassigns partitions when group membership changes; the pseudocode shows the model and its correctness implications.

```text
CONSUMER GROUP LIFECYCLE (per consumer):

  join group -> coordinator assigns a subset of partitions
  loop:
    for each owned partition p:
        consume p from committed offset (idempotent, commit after process)
    heartbeat to coordinator   # "I'm alive"
    on assignment change (rebalance):
        REVOKE: stop consuming revoked partitions; commit their offsets
        ASSIGN: start consuming newly assigned partitions from committed offset

REBALANCE TRIGGERS:
  - a consumer joins (scale up)  -> partitions redistributed
  - a consumer leaves/crashes    -> its partitions reassigned to survivors
  - a consumer misses heartbeats -> considered dead -> reassigned

CORRECTNESS IMPLICATION:
  after a rebalance, the new owner resumes from the COMMITTED offset, so any
  records the previous owner processed but did not commit are REPROCESSED.
  => consumers MUST be idempotent (see 5.5).
```

The pseudocode captures why rebalancing both provides fault tolerance and demands idempotency. Fault tolerance: a crashed consumer's partitions are reassigned to survivors, so processing continues without operator intervention. The demand: because the new owner resumes from the *committed* offset, records processed-but-not-committed by the old owner are reprocessed — the at-least-once reprocessing of §1.5, now triggered by rebalancing. The `REVOKE` step (commit offsets before releasing a partition) minimizes reprocessing, but cannot eliminate it (a crash gives no chance to revoke cleanly). Hence idempotency is mandatory. The heartbeat mechanism is also the source of the rebalance-storm risk (§3.8): too-aggressive timeouts declare live-but-slow consumers dead, triggering spurious rebalances.

The `REVOKE` hook is a valuable place for cleanup beyond committing offsets, and using it well distinguishes robust consumers. When a partition is about to be revoked, a well-behaved consumer should flush any in-flight work, commit the offset for what it durably completed, and release any partition-scoped resources — all *before* releasing the partition, so the new owner starts from an accurate offset with minimal reprocessing. Consumers that ignore the revoke hook (or do no cleanup) leave more work to be reprocessed and may leak resources across rebalances. So the rebalance lifecycle is not just something that happens *to* your consumer; it offers hooks (`REVOKE`, `ASSIGN`) that a careful consumer uses to minimize disruption and reprocessing. Treating these hooks as first-class parts of consumer design, rather than ignoring them, is part of building a log consumer that survives the routine churn of scaling and deploys gracefully.

### 5.7 Dead-letter handling with bounded retries (pseudocode)

Poison messages must be bounded and routed to a DLQ, or they stall the consumer.

```text
CONSUMER WITH BOUNDED RETRIES AND DEAD-LETTER TOPIC:

  on record r at (p, offset):
    attempts = retryCount(r)   # tracked in a header or a side store
    if attempts >= MAX_ATTEMPTS:
        produce(r) -> dead_letter_topic   # preserve the poison record
        commit offset past r               # unblock the partition
        return
    try:
        handleIdempotent(r)                # dedup-safe effect
        commit offset past r
    except transient_error:
        # do NOT commit; optionally send to a delayed retry topic
        send(r) -> retry_topic(delay=backoff(attempts))
        commit offset past r               # move on; retry arrives later
    except permanent_error:
        produce(r) -> dead_letter_topic    # no point retrying
        commit offset past r
```

This loop applies file 02's DLQ discipline to a log. The critical detail specific to logs is *committing the offset past the poison record* once it is dead-lettered or sent to a retry topic — otherwise the consumer would re-read the same poison record forever, since offsets only advance on commit. The pattern of a separate *retry topic* with a delay (rather than blocking the main partition on backoff) is common in log systems: it moves the failing record off the hot partition, lets the partition proceed, and reprocesses the record later after a delay, spreading retries over time without head-of-line blocking. As always, the DLQ is data to be monitored and reprocessed, not forgotten.

The "commit past the poison record" detail is easy to get wrong and worth underlining, because it is the log-specific twist on DLQ handling. In a queue, dead-lettering a message removes it from the main queue. In a log, records are not removed — so after producing the poison record to the dead-letter topic, you must *advance the offset past it*, or the consumer will re-read the same record on its next loop and dead-letter it again, forever. Forgetting to commit past a dead-lettered record turns the DLQ mechanism into an infinite loop that both re-dead-letters the record and never makes progress. This is a concrete example of how the log's "consumption advances an offset, does not delete" model requires extra care that the queue's delete-on-consume model handles automatically.

### 5.8 Log compaction (pseudocode)

Compaction keeps only the latest record per key, turning the log into a replayable current-state store.

```text
LOG COMPACTION (background process per partition):

  goal: keep the LATEST record per key; discard superseded same-key records.

  build a map: key -> highest offset seen for that key (scan the partition)
  for each record r in the partition, oldest to newest:
      if offset(r) < latestOffsetForKey[key(r)]:
          discard r          # a newer record with this key exists
      else:
          keep r             # this is the latest for its key
  # tombstones: a record with value=null marks a key for deletion;
  # after a grace period, remove the key entirely.

RESULT:
  replaying the compacted partition yields each key's LATEST value exactly
  once -> a durable, replayable "current state per key" snapshot.
```

Compaction is what lets a log double as a durable key-value snapshot while remaining a replayable log. The classic use is a *changelog*: log every update to an entity's state keyed by entity ID, and compaction eventually keeps only the latest state per entity, so a new consumer can bootstrap the *current* state by replaying the compacted log (rather than replaying the entire history). *Tombstones* (null-valued records) handle deletion: they mark a key for removal and, after a grace period, the key is dropped entirely. Kafka uses compaction for its internal offset and metadata topics, and applications use it for current-state topics (current inventory, current config) that must be both replayable and compact.

An important subtlety: compaction preserves *ordering within a key* even as it discards superseded records. Because it keeps the latest record per key and those records retain their relative offsets, a consumer replaying a compacted log still sees each key's current value at a sensible position, and keys that are updated together roughly preserve their relationship. But compaction does *not* preserve the full *history* of a key — the intermediate values are gone — so a compacted log answers "what is the current value?" not "how did it get there?" This is exactly the right trade for a current-state topic and exactly the wrong one for an audit log. The grace period before tombstones fully remove a key exists so that consumers currently reading have a chance to observe the deletion (the tombstone) before the key vanishes entirely — a small but necessary detail for correct deletion propagation.

### 5.9 A Python queue consumer (secondary language)

For readers more comfortable with Python, here is a bounded work-queue consumer with graceful shutdown, mirroring §5.1–§5.2.

```python
from __future__ import annotations

import queue
import threading
from typing import Callable


def run_workers(
    q: queue.Queue,  # bounded: queue.Queue(maxsize=N)
    n_workers: int,
    handle: Callable[[dict], None],
    stop: threading.Event,
) -> list[threading.Thread]:
    """Start n bounded workers competing for tasks from a bounded queue."""

    def worker() -> None:
        while not stop.is_set():
            try:
                task = q.get(timeout=0.1)  # blocks; times out to check stop
            except queue.Empty:
                continue
            try:
                handle(task)  # process exactly once (this worker owns it)
            except Exception:  # noqa: BLE001 - log and continue, don't die
                _log_handle_error(task)
            finally:
                q.task_done()

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(n_workers)]
    for t in threads:
        t.start()
    return threads
```

The Python version shows the same competing-consumers pattern: a *bounded* `queue.Queue(maxsize=N)` (backpressure — `put` blocks when full), a fixed pool of *n* workers (bounded concurrency), and each task handled by exactly one worker via `q.get()`. The `stop` event provides graceful shutdown (the Python analogue of context cancellation), and the try/except-and-continue ensures one bad task does not kill a worker. The `task_done()`/`join()` mechanism lets the producer wait for all work to complete. The pattern is identical to the Go version; only the concurrency primitives differ, reinforcing that queues and their consumption patterns are language-agnostic concepts.

Note one Python-specific caveat that does not affect the *pattern* but affects *scaling*: because of the Global Interpreter Lock (GIL), CPU-bound work in these threads does not run truly in parallel on multiple cores — the threads take turns. For I/O-bound tasks (network calls, database writes, which dominate most queue work), this is fine, because threads release the GIL while waiting on I/O, and the pattern scales well. For CPU-bound tasks, you would use processes (a process pool) instead of threads to achieve real parallelism. This is a reminder that the *concurrency pattern* (bounded pool of competing consumers) is universal, but the *parallelism* it achieves depends on the runtime's threading model — a detail worth knowing when porting the pattern across languages.

### 5.10 Monitoring consumer lag (pseudocode)

In a log, the key health metric is *consumer lag* — how far each consumer's offset trails the partition's end.

```text
CONSUMER LAG (per partition, per group):

  lag(p, group) = logEndOffset(p) - committedOffset(p, group)

  interpretation:
    lag ~ 0        -> consumer is keeping up
    lag growing    -> consumer falling behind (slow processing / overload)
    lag huge/stuck -> consumer stalled (poison message? crashed? paused?)

  alert on:
    - total lag exceeding a threshold (falling behind)
    - lag not decreasing over time (stuck)
    - a single partition's lag dominating (hot partition / poison message)
```

Consumer lag is to a log what queue depth is to a queue: the primary health signal. Because a log only grows and consumers track their own offsets, "how much work is left for this consumer?" is precisely `logEndOffset - committedOffset` per partition. Rising lag means the consumer is falling behind (needs more capacity or is overloaded); stuck lag on one partition often signals a poison message blocking that partition or a crashed consumer; balanced low lag across partitions means healthy consumption. Monitoring lag per partition per group — and alerting on growth or stalls — is the essential operational practice for running a log-based system, and it is the diagnostic that surfaces most consumer problems early.

The *shape* of the lag across partitions is as informative as the total. Uniformly low lag across all partitions means healthy, balanced consumption. Uniformly *rising* lag across all partitions means the consumer group as a whole cannot keep up — add consumers (up to the partition count) or optimize processing. But *one* partition's lag dominating while others are fine is a specific and important signal: it usually means either a *hot partition* (a partition-key skew concentrating load) or a *poison record* blocking that one partition's sequential consumer. Diagnosing by the lag *distribution*, not just the total, quickly distinguishes "we're globally overloaded" (add capacity) from "one partition is stuck" (fix the key skew or the poison record) — two problems with very different fixes. This is why per-partition lag, not just aggregate lag, is the metric to watch.

---

## 6. Mental models / diagrams

The diagrams below are deliberately crude; the goal is a memorable picture. Redraw each from memory and annotate it. The most important are the queue-vs-log contrast and the partition/offset layout. If you can sketch the queue-vs-log contrast (§6.1) and the partition/offset layout (§6.2) on a whiteboard from memory, you have internalized the two ideas from which most of the file's practical guidance follows — the forget-vs-remember distinction and the per-partition ordering model.

### 6.1 Queue vs. log: forget vs. remember

```text
QUEUE (consume-and-delete):
  producers ──> [ t3 | t2 | t1 ] ──> worker A takes t1 (then t1 is GONE)
                    (pile)         ──> worker B takes t2 (then t2 is GONE)
  one task -> one worker -> deleted. No history. No replay.

LOG (append-and-retain):
  producers ──append──> [ e0 e1 e2 e3 e4 e5 ... ] (never deleted)
                          ^group A offset=2   ^group B offset=5
  each group has its OWN bookmark; both read ALL events at their own pace;
  either can rewind (replay). History retained until retention prunes the tail.
```

This is the single most important diagram in the file. The queue *distributes and forgets*: each task goes to one worker and is deleted. The log *records and remembers*: events are appended and retained, and multiple independent consumer groups each keep their own offset, reading everything at their own pace, able to rewind. The queue's arrow points to *one* worker and ends (deletion); the log's records persist while *bookmarks* move along them. If you internalize only one picture, make it this contrast — it explains replay, multi-consumer independence, and the whole queue-vs-log decision.

A useful way to test whether you have internalized the contrast is to predict, for any proposed feature, whether a queue or a log supports it. "Can two teams independently consume all events?" — log only (the queue would have one team's consumption delete the events). "Can I reprocess last week's data after a bug fix?" — log only (the queue deleted it). "Can I distribute tasks so each is done by exactly one worker?" — both, but the queue is simpler. "Can I add a brand-new consumer that reads history?" — log only. Running these predictions against the diagram builds the reflex of reaching for the right model, and it reveals that most of the "advanced" capabilities people associate with Kafka flow directly from the single fact that it remembers rather than forgets.

### 6.2 Partition and offset layout

```text
TOPIC "orders" with 3 partitions; producer keys by account_id:

  hash(acct=A7) % 3 = 0
  hash(acct=B2) % 3 = 1
  hash(acct=C9) % 3 = 2

  P0: [ o0  o1  o2  o3  o4 ]   <- all A7's events, IN ORDER
        ^offset 0    ^end=5
  P1: [ o0  o1  o2 ]           <- all B2's events, IN ORDER
  P2: [ o0  o1  o2  o3 ]       <- all C9's events, IN ORDER

  ORDER holds WITHIN a partition (per account), NOT across partitions.
  offset = index within a partition. consumer commits "up to offset N".
```

The diagram makes partitioning concrete. The topic is split into partitions; the producer's key (account ID) is hashed to choose a partition, so all of one account's events land in one partition and are strictly ordered there. Offsets are per-partition indices. The crucial takeaway is the ordering scope: order is guaranteed *within* a partition (down one column), *never across* partitions (between columns). This is why keying by the entity that needs ordering is essential, and why assuming topic-wide global order is the classic mistake.

Study the hashing lines at the top: `hash(A7) % 3 = 0` means account A7 *always* maps to partition 0, so every A7 event lands there, in order. This determinism is the whole mechanism — the same key always hashes to the same partition, guaranteeing co-location and thus ordering. It also reveals why *changing the partition count* is disruptive: if you go from 3 to 4 partitions, `hash(A7) % 4` may differ from `hash(A7) % 3`, so A7's *new* events go to a different partition than its *old* events, splitting its history across two partitions and breaking the ordering guarantee for the transition. This is the concrete reason partition count is a semi-permanent decision (§1.4): the modulo arithmetic that gives co-location also makes co-location fragile under repartitioning.

### 6.3 Consumer groups over partitions

```text
TOPIC with 3 partitions (P0, P1, P2):

  GROUP "billing" (3 consumers) — max parallelism:
    C1 -> P0     C2 -> P1     C3 -> P2      (each owns one partition)

  GROUP "analytics" (2 consumers) — independent, own offsets:
    D1 -> P0,P1     D2 -> P2                (D1 owns two partitions)

  Both groups read ALL records independently (own offsets).
  Within a group: each partition -> exactly one consumer (order + no overlap).
  If a group had 4 consumers for 3 partitions: the 4th sits IDLE.
```

This diagram shows the consumer-group model. Within a group, each partition is owned by exactly one consumer (giving per-partition order and no double-processing within the group), and consumers can own multiple partitions if there are fewer consumers than partitions. Different groups are fully independent — each reads all records with its own offsets — which is how a log serves multiple downstream systems from one stream. And a group cannot usefully have more consumers than partitions; extras idle. This picture explains scaling (add consumers up to partition count), independence (separate groups), and the partition-count ceiling on parallelism.

Notice the two different axes at play in the diagram, because conflating them is a common confusion. The *within-a-group* axis is about *sharing work*: the group's consumers divide the partitions among themselves so each record is processed once by the group. The *across-groups* axis is about *independent consumption*: each group gets its own complete copy of the stream. So "billing" and "analytics" each process every record (across-groups independence), while within the "billing" group the three consumers split the partitions to share billing's load (within-group work-sharing). Keeping these two axes distinct — groups are independent copies, consumers within a group share — is essential to reasoning about how a log scales and fans out simultaneously.

### 6.4 Offset-commit timing and the crash window

```text
        CRASH HERE →
  read(offset N) ──> [process + persist] ──> commit(N+1)
                     ↑                     ↑
     crash before commit                 crash after commit,
     => re-read N (at-least-once, SAFE)   before persist?
                                          (only if you commit too early)
                                          => record N LOST (at-most-once)

  RULE: commit AFTER durable processing. Every crash before commit is a
        safe re-read; idempotency makes the re-read harmless.
```

This is the log's version of file 02's ack-timing diagram. Committing after durable processing puts the crash window on the safe side (re-read the record), giving at-least-once, which idempotency renders harmless. Committing before processing (or auto-commit) puts the window on the loss side (record skipped), giving at-most-once. The offset commit is the log consumer's single most correctness-critical decision, exactly as ack timing is for a queue consumer.

The recurrence of this exact diagram across files 02 and 03 — ack timing for queues, offset-commit timing for logs — is itself instructive. It shows that "when do I record progress relative to the durable effect?" is a *universal* delivery-semantics question, whether the progress marker is a queue ack or a log offset. The answer is always the same: record progress *after* the durable effect, so that every crash window falls on the safe (redo) side rather than the unsafe (skip) side, and neutralize the redos with idempotency. Recognizing that queue acks and log offsets are two instances of one concept — the progress marker whose timing determines the delivery semantic — lets you transfer the discipline directly between the two models rather than relearning it.

### 6.5 Retention and compaction

```text
TIME-BASED RETENTION (event stream):
  [ e0 e1 e2 e3 e4 e5 e6 e7 ] ── after 7 days ──> [ e4 e5 e6 e7 ]
   (old events e0-e3 pruned; can only replay back to e4)

LOG COMPACTION (changelog, keep latest per key):
  before: [ (k1,v1) (k2,v9) (k1,v2) (k3,v5) (k1,v3) (k2,v8) ]
  after:  [                 (k3,v5) (k1,v3) (k2,v8) ]
           (only the LATEST record per key survives)
  replaying the compacted log gives each key's current value exactly once.
```

The diagram contrasts the two retention modes. Time-based retention prunes by age, bounding storage and replay window — right for event streams where old events age out. Compaction prunes by key, keeping only the latest value per key — right for changelogs where you want a compact, replayable current-state snapshot. Choosing the mode per topic, matched to whether the topic is an event stream or a changelog, is a core design decision, and many systems use both (full-history event topic plus compacted state topic).

The deciding question when choosing a retention mode is *what does this topic represent — a stream of things that happened, or the current state of things?* An "orders placed" topic is a stream of events, each independently meaningful and aging out over time — time-based retention. A "current inventory level per SKU" topic is the state of things, where only the latest value per SKU matters — compaction. If you find yourself wanting *both* the full history (for audit or reprocessing) and a fast current-state view (for bootstrapping), that is the signal to use two topics: a time-retained event log and a compacted state topic derived from it. Matching retention to the topic's meaning, and splitting into two topics when you need both, is the practical craft of retention design.

### 6.6 Backpressure: bounded vs. unbounded

```text
BOUNDED QUEUE (correct):
  fast producer ──> [ ■ ■ ■ ■ ] FULL ──X (producer BLOCKS: backpressure)
                     slow consumer drains ──> producer resumes
  overload => visible slowdown, bounded memory. SAFE.

UNBOUNDED QUEUE (wrong):
  fast producer ──> [ ■ ■ ■ ■ ■ ■ ■ ■ ■ ... grows forever ... ] ──> OOM CRASH
  overload => memory exhaustion, total loss. UNSAFE.
```

This diagram is the visual argument for the "never buffer unbounded" rule. A bounded queue, when full, blocks the producer — backpressure — so overload becomes a visible, bounded-memory slowdown. An unbounded queue never blocks, so overload grows the buffer until the process crashes, losing everything. The bounded version fails gracefully (slow down); the unbounded version fails catastrophically (crash). Always bound your buffers and let backpressure propagate the slowdown upstream.

The deeper principle is that *backpressure makes overload observable and controllable, while unbounded buffering makes it invisible until catastrophe*. With backpressure, overload manifests as rising latency and blocked producers — signals you can see, alert on, and respond to (add capacity, shed load). With unbounded buffering, everything looks fine (nothing blocks, no errors) right up until memory is exhausted and the process dies, taking all buffered data with it. The unbounded buffer does not remove the overload; it hides it and converts a gradual, manageable degradation into a sudden, total failure. This is why "just make the buffer bigger" or "use an unbounded queue so we never block" is such a seductive-but-wrong instinct: it trades a visible, survivable problem for an invisible, fatal one.

---

## 7. Code snippet

The complete, runnable-flavored Go example below implements a miniature partitioned log with keyed routing, consumer groups with offset tracking, at-least-once idempotent consumption, and replay — a working microcosm of Kafka's core concepts using only the standard library. It follows the repo's conventions (bounded work, context deadlines, wrapped errors, mutex-guarded shared state) and is written to be reasoned about under crashes and replay.

This example is worth studying as the file's synthesis: it composes partitioning, offsets, consumer groups, idempotent consumption, and replay into one working system, and demonstrates that these concepts interlock rather than standing alone. Read it as several cooperating pieces — the `Log` (append-and-retain, keyed partitioning), the `OffsetStore` (per-group, per-partition consumer-owned position), the `Seen` dedup (idempotent processing), and `ConsumeGroup`/`Replay` (the consumption loop and its superpower). The correctness of the whole — effectively-once processing with independent groups and replay — emerges from how these pieces combine, and the best way to convince yourself is to run it, crash it mid-processing, and watch idempotency and offset-recovery keep the results correct.

```go
// Package minilog is a teaching implementation of a partitioned, replayable
// log with consumer groups and offsets — Kafka's core concepts in miniature.
package minilog

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"time"
)

type Record struct {
	Key    string
	Value  []byte
	Offset int
}

// Log is a partitioned, append-only, retained log.
type Log struct {
	mu         sync.Mutex
	partitions [][]Record
}

func New(numPartitions int) *Log {
	return &Log{partitions: make([][]Record, numPartitions)}
}

func (l *Log) numPartitions() int { return len(l.partitions) }

func partitionFor(key string, n int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return int(h.Sum32() % uint32(n))
}

// Append routes by key, appends, and returns (partition, offset).
func (l *Log) Append(key string, value []byte) (int, int) {
	p := partitionFor(key, l.numPartitions())
	l.mu.Lock()
	defer l.mu.Unlock()
	off := len(l.partitions[p])
	l.partitions[p] = append(l.partitions[p], Record{Key: key, Value: value, Offset: off})
	return p, off
}

// Read returns the record at (partition, offset), or ok=false if none yet.
func (l *Log) Read(p, offset int) (Record, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if offset < 0 || offset >= len(l.partitions[p]) {
		return Record{}, false
	}
	return l.partitions[p][offset], true
}

// EndOffset returns the next-append offset for a partition (its length).
func (l *Log) EndOffset(p int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.partitions[p])
}

// OffsetStore tracks per-group, per-partition committed offsets.
type OffsetStore struct {
	mu      sync.Mutex
	offsets map[string]map[int]int // group -> partition -> committed offset
}

func NewOffsetStore() *OffsetStore {
	return &OffsetStore{offsets: make(map[string]map[int]int)}
}

func (s *OffsetStore) Get(group string, p int) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	if g, ok := s.offsets[group]; ok {
		return g[p]
	}
	return 0
}

func (s *OffsetStore) Commit(group string, p, offset int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.offsets[group]; !ok {
		s.offsets[group] = make(map[int]int)
	}
	s.offsets[group][p] = offset
}

// Seen provides idempotent dedup by record identity (partition:offset).
type Seen struct {
	mu   sync.Mutex
	seen map[string]bool
}

func NewSeen() *Seen { return &Seen{seen: make(map[string]bool)} }

// MarkIfNew atomically records the id and reports whether it was new.
func (s *Seen) MarkIfNew(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.seen[id] {
		return false // duplicate: already processed
	}
	s.seen[id] = true
	return true
}

// ConsumeGroup consumes assigned partitions for a group, at-least-once with
// idempotent processing (commit after process). Bounded by ctx.
func ConsumeGroup(
	ctx context.Context, l *Log, store *OffsetStore, seen *Seen,
	group string, partitions []int, handle func(context.Context, Record) error,
) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		progressed := false
		for _, p := range partitions {
			off := store.Get(group, p)
			rec, ok := l.Read(p, off)
			if !ok {
				continue // caught up on this partition
			}
			id := fmt.Sprintf("%s:%d:%d", group, p, rec.Offset)
			if seen.MarkIfNew(id) { // idempotent: skip if already processed
				if err := handle(ctx, rec); err != nil {
					// leave offset uncommitted -> re-read (retry)
					continue
				}
			}
			// commit AFTER processing (or after confirming duplicate skip)
			store.Commit(group, p, off+1)
			progressed = true
		}
		if !progressed {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond): // poll for new records
			}
		}
	}
}

// Replay resets a group's offset for a partition, enabling reprocessing.
func Replay(store *OffsetStore, group string, p, toOffset int) {
	store.Commit(group, p, toOffset) // e.g., toOffset=0 to replay from start
}
```

Study this as a microcosm of a real log. `Append` routes by key hash to a partition and returns an offset — keyed partitioning and per-partition ordering. The `OffsetStore` tracks per-group, per-partition offsets — consumer-owned position and group independence. `ConsumeGroup` reads from the committed offset, processes with idempotent dedup (`Seen.MarkIfNew` under a lock, the in-memory analogue of the inbox unique constraint), and commits *after* processing — at-least-once made effectively-once. `Replay` resets an offset to reprocess — the log's superpower. Note the disciplines: mutex-guarded shared state (race-free under `-race`), context-bounded loops (clean shutdown, no leaked goroutines), and bounded polling. A production log adds durability, replication, and real rebalancing, but the concepts — partitions, offsets, groups, idempotent consumption, replay — are all here.

The gaps between this microcosm and a production log are themselves instructive, because they map to concerns discussed elsewhere. This version keeps records in memory (a real log persists to disk with fsync and replicates across brokers for durability — the durability and replication of Phase 3). It has no real rebalancing (a real log's coordinator reassigns partitions on membership change — §1.6, §5.6). It uses an in-memory `Seen` set for dedup (a real consumer uses a durable unique constraint — the inbox pattern, file 02 §5.5). And it has no retention or compaction (a real log prunes by time or key — §1.7). Seeing the *concepts* cleanly here, and knowing which production concerns wrap around them, is exactly the decomposition that lets you understand a real Kafka deployment: it is this core plus durability, replication, rebalancing, durable dedup, and retention layered on.

---

## 7b. Worked example (trace, step by step)

Let us trace events through the mini-log across keyed partitioning, two independent consumer groups, a consumer crash causing reprocessing, and a replay — showing per-partition ordering and effectively-once processing. Use a logical time *t*.

The trace is designed to exercise the log's five defining behaviors in one narrative — keyed partitioning, per-partition ordering, multi-consumer independence, effectively-once under crash reprocessing, and replay — so that by the end you have seen each concept in action and how they combine. Follow along with the §6.2 partition diagram and the §6.4 offset-commit diagram in mind, tracking which partition each event lands in and where each group's offset sits after each step.

**Setup.** A log with 2 partitions. Two consumer groups: `billing` and `analytics`, each with its own offsets. A shared `Seen` store for idempotent dedup. We produce events for two accounts, `A` and `B`. Assume `hash(A) % 2 = 0` and `hash(B) % 2 = 1`.

**t=0 — Produce account A's events.** `Append("A", "created")` → partition 0, offset 0. `Append("A", "deposit 100")` → partition 0, offset 1. `Append("A", "withdraw 30")` → partition 0, offset 2. All three land in partition 0 (same key A), strictly ordered: created(0), deposit(1), withdraw(2).

**t=1 — Produce account B's events, interleaved.** `Append("B", "created")` → partition 1, offset 0. `Append("B", "deposit 50")` → partition 1, offset 1. These land in partition 1. Note the *global* append order was A-created, A-deposit, A-withdraw, B-created, B-deposit — but the log does *not* preserve that global order; it preserves per-partition order only. A's events are ordered in P0; B's are ordered in P1; there is no cross-partition order.

**t=2 — Billing group consumes.** `billing` owns both partitions (say one consumer). It reads P0 offset 0 (A-created), dedup id `billing:0:0` is new, processes it (create account A), commits P0 offset 1. Reads P0 offset 1 (A-deposit), processes (balance A = 100), commits P0 offset 2. Reads P0 offset 2 (A-withdraw), processes (balance A = 70), commits P0 offset 3. Then P1: A-created... no, P1 offset 0 is B-created, processes (create account B), commits P1 offset 1. Reads P1 offset 1 (B-deposit), processes (balance B = 50), commits P1 offset 2. Billing has now processed everything in per-partition order: A's three in order, B's two in order. Balances: A=70, B=50.

**t=3 — Analytics group consumes independently.** `analytics` has its *own* offsets, starting at 0 for both partitions. It reads the *same* events (they were retained, not deleted by billing's consumption) and processes them for a different purpose (say, counting events per account), with its own dedup ids `analytics:0:0`, etc. This demonstrates multi-consumer independence: two groups read all events independently, each with its own offsets, because the log retains records. A queue could not do this — billing's consumption would have deleted the events.

**t=4 — Billing consumer crashes mid-processing (reprocessing).** Suppose during t=2, after processing A-deposit (balance A=100) but *before* committing P0 offset 2, the billing consumer crashed. On restart, it resumes from the last *committed* offset, P0 offset 1 (A-deposit) — reprocessing A-deposit. It reads A-deposit again, checks dedup id `billing:0:1` — *already seen* (marked during the first processing) — so it *skips the effect* (balance A stays 100, not 200) and commits P0 offset 2. This is effectively-once via idempotency: the reprocessing caused by the crash was neutralized by the dedup. Had the consumer not been idempotent, A's balance would be 200 — a double-deposit bug.

**t=5 — Replay for a bug fix.** Suppose analytics had a bug that miscounted events, now fixed. To reprocess, call `Replay(store, "analytics", 0, 0)` and `Replay(store, "analytics", 1, 0)` — resetting analytics' offsets to 0 for both partitions. On the next loop, analytics re-reads *all* events from the beginning (they are still retained) and reprocesses them with the fixed code. (For a clean replay, the dedup ids would be reset or namespaced by a replay epoch so the reprocessing is not skipped as duplicates.) This is the log's superpower: a bug in a derived view is fixed by replaying the retained source-of-truth log — impossible with a consume-and-delete queue, which would have destroyed the events.

**Outcome.** The trace demonstrates the log's defining behaviors: keyed partitioning (A's events in P0, B's in P1), per-partition ordering (each account's events in order, no cross-account order), multi-consumer independence (billing and analytics both read all events with separate offsets), effectively-once processing (the crash-induced reprocessing neutralized by idempotency), and replay (analytics reprocessed from offset 0 after a fix). Every one of these — independence, replay, per-partition order — is a direct consequence of append-and-retain plus consumer-owned offsets, and none is possible in a consume-and-delete queue.

Trace the counterfactual to feel the queue's limitation. Had this been a queue: billing's consumption of each event would have *deleted* it, so at t=3 analytics would find *nothing* to consume — the events are gone. There would be no replay at t=5 — the source events analytics needs to reprocess no longer exist. And the crash reprocessing at t=4 would look different, because a queue redelivers unacked messages rather than re-reading from an offset. The queue simply cannot support two independent consumers or replay, because it forgets. The trace thus does double duty: it shows the log working *and* implicitly shows why a queue could not do the same job, making the queue-vs-log distinction concrete through a single worked example.

---

## 7c. Real-world case studies

Theory becomes convincing when it drives systems that matter. Each case maps to a concept in this file; try to name it before reading.

The five cases deliberately span both models and their range of uses — Kafka's origin as a unifying log, event sourcing as the log-as-truth architecture, CDC as the log inside every database, hyperscale stream processing, and RabbitMQ as the enduring queue for work distribution. Together they show that the queue/log distinction and the log-as-unifying-abstraction insight are not academic; they shape how the largest and most demanding systems in the industry are actually built.

### Case study 1 — LinkedIn, Kafka, and "the log" as a unifying abstraction

Apache Kafka was created at LinkedIn to solve an integration nightmare: dozens of systems (databases, search, analytics, monitoring) each needed data from many others, producing an O(N²) tangle of point-to-point pipelines. The insight, articulated in Jay Kreps's essay "The Log," was to make *the log* the central integration abstraction: every system *produces* its changes to a shared, durable, replayable log, and every system that needs those changes *consumes* from the log independently. This collapsed O(N²) bespoke pipelines into O(N) produce/consume connections to a central log. It is the purest demonstration of §2.4 (independent consumers) and §2.8 (the log as unifying abstraction): the log became LinkedIn's central nervous system, and Kafka became the industry-standard event-streaming platform. The lesson — that a durable, replayable log is the right integration point for many systems — reshaped how the industry builds data infrastructure.

The O(N²)-to-O(N) collapse is worth dwelling on because it is a general architectural principle, not just a Kafka story. Any time N systems each need to integrate with M others via bespoke point-to-point connections, the number of connections (and the coupling, and the operational burden) grows multiplicatively. Introducing a *shared integration medium* that everyone produces to and consumes from turns the multiplicative tangle into an additive one: each system connects once to the medium, not once per peer. The log is a particularly good integration medium because it is durable (consumers can be down and catch up), replayable (new consumers get history), and ordered (per-key), but the deeper lesson is the value of a shared medium over point-to-point spaghetti. This is why "put an event bus in the middle" is such a common and effective architectural move.

### Case study 2 — Event sourcing at financial and audit-heavy systems

Banks, trading systems, and audit-heavy applications increasingly use *event sourcing*: the append-only log of events (deposits, trades, orders) *is* the system of record, and all current state (balances, positions) is *derived* by replaying the log. This leans entirely on the log's retention and replay (§2.5): because the full event history is retained, you can rebuild any view, audit exactly what happened and when, and recover from bugs by replaying with fixed code. The immutability of the log provides a natural audit trail (nothing is overwritten, only appended), which is invaluable for compliance. Event sourcing is delivery-semantics and log discipline elevated to an architectural foundation (file 02 §7c), and it works precisely because the log retains ordered, replayable truth from which everything else is derived.

Event sourcing also demonstrates the compaction-plus-full-history pattern in practice. Auditors need the *full* history (every deposit and withdrawal ever), so the event log uses long or infinite retention (increasingly via tiered storage). But operational queries need the *current* balance fast, so a compacted "current balance per account" topic (or a materialized database view) is derived from the event log for quick access. The same source-of-truth log thus feeds both the compliance need (full history) and the operational need (current state), each with the appropriate retention mode. This dual use — full-history event log plus derived compact current-state view — is the canonical event-sourcing architecture, and it directly exercises the retention-vs-compaction distinction of §1.7.

### Case study 3 — Change-data-capture (CDC) and database replication

Every relational database maintains a *write-ahead log* (WAL) or binlog of its changes for its own crash recovery — an internal append-only log. Change-data-capture tools (Debezium, and the internals of database replication) *read that log* and publish the changes to Kafka, so downstream systems can react to database changes in real time without polling. This is a beautiful illustration of §2.8: the database's WAL *is* a log, replication *is* shipping that log to replicas, and CDC *is* exposing that log to the wider system. It also underpins the transactional outbox (file 02 §7c): the outbox table's inserts flow through the WAL to CDC to Kafka, giving atomic, at-least-once event publishing. CDC makes vivid that the log abstraction is not unique to Kafka — it is already inside every database, and Kafka simply makes it a first-class, shareable citizen.

The realization that "the WAL is already a log" often changes how engineers think about their databases. A database is, from one angle, a *materialized view over its own write-ahead log* — the log is the truth, and the tables are a query-optimized projection of it. This is exactly the event-sourcing insight, hiding inside every relational database. CDC simply *exposes* the log that was always there, turning the database's private recovery mechanism into a public event stream. Once you see this, the boundary between "database" and "event log" blurs: a database is a log with a query engine on top, and an event log is a database with the projection left to the consumer. This blurring is why "database" systems and "streaming" systems keep converging (materialized views over streams, streaming queries over tables), and it is one of the most intellectually satisfying consequences of the log-as-unifying-abstraction idea.

### Case study 4 — Uber, Netflix, and large-scale stream processing

Companies like Uber and Netflix run enormous Kafka deployments — trillions of messages per day — as the backbone of real-time data pipelines: ride matching, pricing, fraud detection, recommendations, and monitoring all consume event streams. These systems exercise every concept in this file at extreme scale: thousands of partitions for parallelism (§1.4), consumer groups for scale-out processing (§1.6), careful partition-key design for per-entity ordering, tiered storage for long retention, and idempotent consumers for effectively-once processing under inevitable rebalances. The operational disciplines — monitoring consumer lag (§5.10), handling rebalances without storms (§3.8), managing retention and partition counts — are matters of daily practice at this scale. These deployments demonstrate that the log's concepts scale to the largest systems on Earth, and that mastering the subtleties (partitioning, offsets, rebalancing, lag) is what makes that scale reliable.

At this scale, the subtleties this file emphasizes stop being academic and become the difference between a working system and a costly outage. A poorly-chosen partition key that creates a hot partition can bottleneck a pipeline processing millions of events per second, because one partition's single consumer cannot keep up while others sit idle. A rebalance storm from mistuned timeouts can stall a critical fraud-detection pipeline, letting fraudulent transactions through during the pause. An unmonitored consumer lag can let a pipeline fall hours behind before anyone notices, making its output stale. These are not hypotheticals; they are the daily operational reality of large streaming deployments, and they are precisely why the "advanced" subtleties (key design, rebalance tuning, lag monitoring) are core competencies rather than optional polish for anyone operating logs at scale.

### Case study 5 — RabbitMQ for task queues and work distribution

Not everything should be a log; RabbitMQ remains the right tool for classic *work distribution*, and its widespread use validates the queue model. Countless systems use RabbitMQ (or SQS, Celery-backed queues, etc.) for background jobs: send this email, resize this image, process this upload, run this report. Each task must be done once by some worker, history is not needed, and the flexible AMQP routing (exchanges, bindings) directs tasks to the right worker pools. This is the competing-consumers pattern (§1.2, §5.2) in production: the queue distributes tasks across workers, absorbs bursts (load leveling), and forgets each task once done. The lesson is that the queue/log choice is not "logs are better"; it is "match the tool to the need." For fire-and-forget task distribution, a queue is simpler and sufficient; reaching for a log there would add replay and retention machinery you do not need. Choosing correctly between the two models is the practical payoff of understanding their difference.

RabbitMQ's routing model also showcases a strength queues have that logs lack: *flexible, content-based routing*. AMQP exchanges (direct, topic, fanout, headers) let one publish be routed to different queues by rules — a "topic" exchange can route `order.eu.priority` to some queues and `order.us.standard` to others based on pattern matching. This rich routing is natural for task distribution where different tasks go to different specialized worker pools. Logs, by contrast, route by partition key (for ordering, not for content-based dispatch), and consumers filter for themselves. So the queue-vs-log choice is not only about retention; it is also about routing style — content-based dispatch (queue exchanges) versus consume-and-filter (log topics). For workloads that need sophisticated routing to heterogeneous workers, the queue model's exchanges can be a decisive advantage.

---

## 8. Common pitfalls & gotchas

The mistakes below are ordered roughly from most common to most subtle. Many produce silent data loss, corruption, or outages rather than clean errors. Notice how many trace to misunderstanding the queue/log distinction, partition ordering, offset timing, or retention.

A pattern runs through these pitfalls, and naming it helps: most are *scope violations* — treating a scoped guarantee as if it were broader than it is. Assumed global ordering (the guarantee is per-partition). Assumed exactly-once across boundaries (the guarantee is Kafka-to-Kafka). Assumed infinite replay (the guarantee is bounded by retention). Assumed a rebalance is instant and free (it pauses and reprocesses). In each case, the bug is believing a guarantee extends further than its actual scope. The remedy, echoing files 01 and 02, is to *know the exact scope of every guarantee you rely on* — and this file has been at pains to state those scopes precisely (per-partition order, at-least-once delivery, Kafka-to-Kafka EOS, retention-bounded replay) so you can respect them.

1. **Assuming global ordering from a partitioned log.** Ordering is per-partition, not topic-wide. Key by the entity that must be ordered; never assume cross-partition order.

2. **Choosing a queue when you need replay.** Consume-and-delete destroys history. If you might need reprocessing, new consumers, or an audit trail, use a log — the choice is hard to reverse.

3. **Committing offsets before processing (or auto-commit).** Moves the offset past unprocessed records; a crash loses them (at-most-once). Commit after durable processing.

4. **Non-idempotent log consumers.** Rebalances and crashes *will* cause reprocessing (at-least-once). A non-idempotent consumer double-applies effects. Make consumers idempotent (dedup by partition:offset).

5. **Unbounded buffering.** An unbounded queue defers OOM under load. Always bound buffers and apply backpressure; never "never block the producer" via unbounded growth.

6. **No dead-letter handling.** A poison record under at-least-once blocks its partition forever. Bound retries and route to a DLQ, committing the offset past the poison record.

7. **No retention policy (or "forever").** The log grows without bound and fills disk. Set time/size retention for event streams, compaction for changelogs, or tiered storage for long retention.

8. **Too few partitions.** Caps consumer parallelism (a group cannot exceed partition count). Provision enough partitions for future peak parallelism; increasing later is disruptive.

9. **Too coarse a partition key (hot partitions).** Few distinct keys concentrate load on a few partitions, creating hot spots and limiting parallelism. Choose a key with enough cardinality to spread load while preserving needed ordering.

10. **Changing partition count breaks key→partition mapping.** `hash(key) % num` changes when `num` changes, so a key's partition moves, breaking "same key, same partition" for historical data. Plan partition count ahead; use sticky/custom partitioning if you must change it.

11. **Aggressive session timeouts causing rebalance storms.** Too-short heartbeat/session timeouts declare live-but-slow consumers dead, triggering spurious rebalances that stall the group. Tune timeouts to tolerate GC pauses and normal jitter.

12. **Ignoring consumer lag.** Rising or stuck lag signals a falling-behind or stalled consumer. Monitor lag per partition per group and alert on growth or stalls; it is the log's primary health metric.

13. **Trusting Kafka "exactly-once" across external boundaries.** EOS is Kafka-to-Kafka; external effects (DB writes, API calls) need your own idempotency. Never skip idempotent consumers for effects that leave Kafka.

14. **Forgetting the DLQ is data.** DLQ contents are unprocessed work. Monitor DLQ depth, have a reprocessing runbook, and treat a growing DLQ as an upstream problem — not a place to forget messages.

15. **Head-of-line blocking on a slow record.** In a single-partition-per-consumer log, one slow record blocks everything behind it. Use a retry topic to move failing records off the hot partition, or partition to isolate slow work.

16. **Not committing offsets past dead-lettered records.** After sending a poison record to the DLQ, you must commit the offset past it, or the consumer re-reads it forever. Advance the offset when you dead-letter.

17. **Assuming a rebalance is instant and free.** Non-cooperative rebalances stop-the-world (pause all consumers) and cause reprocessing. Prefer cooperative/incremental rebalancing and design for the pauses and reprocessing they cause.

18. **Using compaction where you need full history (or vice versa).** Compaction discards superseded records, so you lose history — wrong for an audit log. Time retention keeps history but not a compact current-state view — wrong for a bootstrap-current-state topic. Match retention mode to the topic's purpose.

---

## 9. Best practices & when to use vs. not

Good practice reduces to a few disciplines: choose queue vs. log by your replay and multi-consumer needs; key partitions for the ordering you need; commit offsets after durable processing and make consumers idempotent; bound buffers and handle poison messages; and set retention deliberately per topic.

The lists below are decision aids to consult at design time. The single most important decision — and the first to make — is queue versus log, driven by whether you need replay or multiple independent consumers. Almost everything else (partition keys, retention, commit timing) follows from that choice, so anchor on it first and let the rest fall into place.

### 9.1 Use a queue when...
- You need to distribute discrete tasks to a pool of interchangeable workers (each done once)
- History and replay are not needed; consume-and-delete is fine
- You need flexible routing of tasks to worker pools (AMQP exchanges)
- You want simple load leveling for background jobs (email, resize, reports)

### 9.2 Use a log when...
- Multiple independent consumers each need all the messages (integration, fan-out)
- You need replay: reprocessing, new consumers from history, audit trail, recovery
- You need per-entity ordering with parallelism across entities (keyed partitions)
- The event stream is (or should be) a durable system of record (event sourcing)
- You are building event-driven architecture, CQRS, or stream processing

The lists below separate log-specific from queue-specific practices, but the deepest rules are shared across both (and with files 01–02): record progress after the durable effect, make consumers idempotent, bound buffers and concurrency, and handle poison messages. If you internalize those four shared rules, the model-specific items are refinements on top of a sound foundation. Read the shared rules as non-negotiable and the model-specific ones as the additional care each model demands.

### 9.3 Always, for logs
- **Key partitions by the entity that needs ordering**, with enough cardinality to spread load.
- **Commit offsets after durable processing**; never auto-commit for effects that matter.
- **Make consumers idempotent** (dedup by partition:offset or business key); rebalances cause reprocessing.
- **Provision partitions for future peak parallelism**; increasing later is disruptive.
- **Set retention deliberately** per topic (time for events, compaction for changelogs, tiered for long-lived).
- **Monitor consumer lag** per partition per group; alert on growth and stalls.
- **Tune session/heartbeat timeouts** to tolerate GC pauses; prefer cooperative rebalancing.

### 9.4 Always, for queues
- **Bound the queue** and apply backpressure; never buffer unbounded.
- **Ack after durable processing**; never auto-ack for work that matters.
- **Make consumers idempotent** (at-least-once redelivery causes duplicates).
- **Bound retries and use a DLQ**; monitor and reprocess DLQ contents.
- **Size the worker pool** deliberately (bounded concurrency, not one goroutine per task).

### 9.5 A decision checklist
The checklist below is worth walking at design time for any message flow, because the decisions it surfaces (queue vs. log, partition key, commit timing, idempotency, retention) are the ones that are cheap to get right up front and expensive to change later. In particular, the queue-vs-log choice and the partition-count decision are semi-permanent, so spending a few minutes on them before coding pays off disproportionately.

When you design a message flow, walk this checklist. First, *do multiple independent consumers each need all the messages, or do I need replay?* If yes → log; if no → a queue may suffice. Second, *does order matter, and at what scope?* Key partitions accordingly. Third, *when do I commit/ack relative to the durable effect?* After it, always. Fourth, *is my consumer idempotent?* It must be (reprocessing is guaranteed). Fifth, *what bounds my buffers and handles poison messages?* Bounded queues + DLQ. Sixth, *what is my retention policy per topic?* Match it to the topic's purpose. Answering these six before coding prevents the majority of pitfalls in §8.

### 9.6 Reading the health back
After deploying, monitor the signals that reveal problems early. For a queue: queue depth (rising = falling behind), DLQ depth (rising = poison messages or bugs), and consumer count/health. For a log: consumer lag per partition per group (rising = behind, stuck = stalled/poison), rebalance frequency (frequent = storm risk), partition skew (one hot partition = key problem), and disk usage vs. retention. These signals are the operational equivalent of the correctness reasoning in §9.5 — they catch at runtime the problems your design should have prevented, and they surface new problems (load growth, hot keys) as they emerge.

A useful discipline is to map each signal to the *specific problem it detects and the action it implies*, so that an alert is actionable rather than just noisy. Rising aggregate lag → the group cannot keep up → add consumers (up to partition count) or optimize processing. One partition's lag climbing → hot partition or poison record → fix key skew or dead-letter the poison. Rising DLQ depth → a bug or bad input started → investigate the upstream change. Frequent rebalances → storm risk → tune timeouts, switch to cooperative rebalancing. Disk approaching retention limit → adjust retention or add capacity. When each signal is pre-mapped to a diagnosis and an action, on-call response becomes fast and mechanical; when signals are just numbers on a dashboard with no attached meaning, response is slow guesswork. Building this signal-to-action map is part of operationalizing a messaging system responsibly.

---

## 10. Glossary

The terms below recur across queue and log systems. Attach a concrete scenario to each; a term you can only recite but not situate is not yet yours.

| Term | Definition |
|---|---|
| **Message queue** | A broker that delivers each message to one consumer and deletes it on ack (consume-and-delete) |
| **Event log / stream** | An append-only, retained, replayable ordered sequence of records (Kafka) |
| **Broker** | The intermediary server that stores and delivers messages |
| **Producer** | A client that sends/appends messages |
| **Consumer** | A client that receives/reads messages |
| **Competing consumers** | Multiple consumers on one queue, each message going to one of them |
| **Partition** | An independent, ordered sub-log of a topic; the unit of parallelism and ordering scope |
| **Topic** | A named stream, composed of one or more partitions |
| **Partition key** | The value hashed to choose a record's partition; same key → same partition |
| **Offset** | A consumer's position in a partition; the index of the next record to read |
| **Consumer group** | A set of consumers sharing a topic's partitions; each partition to one member |
| **Rebalancing** | Redistributing partitions among a group's consumers on membership change |
| **Consumer lag** | logEndOffset − committedOffset; how far a consumer trails the partition's end |
| **Retention** | Policy for how long records are kept (time/size-based) |
| **Log compaction** | Key-aware retention keeping only the latest record per key |
| **Tombstone** | A null-valued record marking a key for deletion under compaction |
| **Tiered storage** | Moving old log segments to cheap object storage while keeping them consumable |
| **Backpressure** | A slow consumer signaling upstream to slow down, via bounded buffers |
| **Dead-letter queue (DLQ)** | A side channel for messages that repeatedly fail processing |
| **Poison message** | A message that always fails processing, blocking progress if not dead-lettered |
| **Idempotent producer** | A producer whose retries the broker deduplicates (Kafka) |
| **Transactions (EOS)** | Atomic multi-partition writes + offset commits (Kafka-to-Kafka effectively-once) |
| **Changelog** | A log of updates to keyed entities, typically compacted to current state |
| **Replay** | Rewinding a consumer's offset to reprocess retained records |
| **Write-ahead log (WAL)** | A database's internal append-only log of changes; the log abstraction inside a DB |
| **Change-data-capture (CDC)** | Reading a database's WAL to publish its changes as a stream |

---

## 11. Further reading

- **Kreps (2013), "The Log: What every software engineer should know about real-time data's unifying abstraction"** — The essay that reframed the log as a foundational abstraction. Essential.
- **Kreps, Narkhede & Rao (2011), "Kafka: a Distributed Messaging System for Log Processing"** — The original Kafka paper.
- **Kleppmann (2017), *Designing Data-Intensive Applications*, Chapter 11 ("Stream Processing")** — The best textbook treatment of logs, streams, and their semantics.
- **Apache Kafka documentation** — Especially the design section on partitions, consumer groups, and delivery semantics.
- **Confluent, "Exactly-Once Semantics in Apache Kafka"** — Honest explanation of what Kafka's EOS covers.
- **RabbitMQ documentation and tutorials** — The AMQP model: exchanges, bindings, queues, and competing consumers.
- **Narkhede, Shapira & Palino, *Kafka: The Definitive Guide*** — Comprehensive practical coverage of Kafka operations.
- **Martin Fowler, "Event Sourcing" and "CQRS"** — The architectural patterns that logs enable.

A few notes on using this list. Read Kreps's "The Log" essay first, even before any documentation — it is the single best thing for understanding *why* logs matter, and it will make everything else click into place. Then *DDIA* Chapter 11 for the rigorous treatment of stream semantics. The Kafka documentation and *Definitive Guide* are your operational references for partitions, groups, and tuning. The RabbitMQ tutorials are the fastest way to internalize the queue/competing-consumers model. Fowler's event-sourcing and CQRS articles connect the log to the architectural patterns it enables. For hands-on reinforcement, build the mini-log in §7 and extend it (persistence, rebalancing, compaction) — implementing the concepts is the fastest route to owning them.

---

## 12. Test your understanding

Work these without looking back first, then check yourself. Difficulty increases from conceptual to interview to advanced. The conceptual questions test the queue/log distinction and its consequences; the applied questions test partition, offset, and ordering reasoning; the interview questions rehearse design explanations; the advanced questions stretch toward the deeper connections. The single most valuable question to answer fluently is the first — the queue/log distinction — because, as throughout this file, nearly every other insight follows from understanding consume-and-delete versus append-and-retain. Resist peeking at the answers until you have committed to your own.

If you can answer the first conceptual question fluently — the queue/log distinction and what it unlocks — you have the file's core, because every other question builds on that foundation. A good test of mastery is being able to *derive* the answers to the applied and interview questions from the single root fact of consume-and-delete versus append-and-retain, rather than recalling them independently.

### Conceptual questions
1. What is the fundamental difference between a message queue and an event log, and what capabilities does it unlock?

<details><summary>Answer</summary>
A queue is consume-and-delete: each message goes to one consumer and is removed on ack. A log is append-and-retain: records are kept for a retention period, and consumers track their own offsets. The append-and-retain model unlocks replay (rewind offsets to reprocess), multiple independent consumers (each group reads all records with its own offsets), and the log as a system of record (state derived by replaying). A queue can do none of these.
</details>

2. Why is ordering "per-partition" rather than global in a log, and how do you get ordered processing per entity?

<details><summary>Answer</summary>
Each partition is an independent ordered sub-log, and partitions are consumed in parallel with no cross-partition coordination, so there is no global order — only order within a partition. To get per-entity ordering, key records by the entity (e.g., account ID) so all of one entity's records hash to the same partition and are strictly ordered there, while different entities spread across partitions for parallelism.
</details>

3. How does offset-commit timing determine the delivery semantic?

<details><summary>Answer</summary>
Committing the offset before processing (or auto-commit) moves the offset past unprocessed records, so a crash loses them — at-most-once. Committing after durable processing means a crash re-reads from the last committed offset — at-least-once (safe with idempotency). It is exactly file 02's ack-timing rule in offset form: commit after durable processing.
</details>

4. Why must a log consumer be idempotent even if it never crashes?

<details><summary>Answer</summary>
Because rebalancing causes reprocessing: when group membership changes, partitions are reassigned, and the new owner resumes from the last committed offset, reprocessing records the previous owner processed but had not committed. Rebalances happen routinely (scaling, deploys, transient slowness), so a log consumer will reprocess records regardless of crashes, and must be idempotent to avoid double effects.
</details>

### Applied questions
5. You key a topic by random UUID and events for one account end up on different partitions, arriving out of order. What went wrong and how do you fix it?

<details><summary>Answer</summary>
Keying by random UUID spreads an account's events across partitions (hash of different UUIDs → different partitions), so there is no ordering among them. Fix: key by account ID, so all of one account's events hash to the same partition and are strictly ordered, while different accounts spread for parallelism.
</details>

6. Your consumer group has 3 partitions and you add a 4th consumer to increase throughput, but throughput does not improve. Why?

<details><summary>Answer</summary>
A partition is owned by exactly one consumer in a group, so with 3 partitions only 3 consumers can be active; the 4th sits idle with no partition to own. Parallelism is capped at the partition count. To increase throughput beyond 3 consumers, you must increase the partition count (which is disruptive) — so provision enough partitions up front.
</details>

7. A single poison record is blocking a partition, stalling all records behind it. How do you resolve it without losing the record?

<details><summary>Answer</summary>
After a bounded number of failed attempts, produce the poison record to a dead-letter topic (preserving it), then commit the offset *past* it so the partition proceeds. Optionally use a delayed retry topic for transient failures. Monitor and reprocess the DLQ. This unblocks the partition (no outage) while preserving the record (no loss).
</details>

### Interview questions
8. Design an event-driven order pipeline where the order service emits events consumed independently by billing, shipping, and analytics, with per-order ordering and no double effects.

<details><summary>Answer</summary>
Use a log (Kafka). The order service produces order events to an `orders` topic, keyed by order ID so all events for one order land in one partition and are strictly ordered. Billing, shipping, and analytics are *separate consumer groups*, each reading all events independently with its own offsets. Each consumer commits offsets after durable processing (at-least-once) and is idempotent (dedup by order ID + event type, or by partition:offset) so rebalance/crash reprocessing causes no double effects. Provision enough partitions for peak parallelism; monitor lag per group; use a DLQ for poison records; set time-based retention (plus a compacted current-state topic if needed). This gives independent fan-out, per-order ordering, replay, and effectively-once processing.
</details>

9. Explain the difference between time-based retention and log compaction, and when to use each.

<details><summary>Answer</summary>
Time-based retention keeps records for a window (e.g., 7 days) then deletes the oldest — for event streams where old events age out (clicks, telemetry). Log compaction keeps only the latest record per key, discarding superseded ones — for changelogs where only current state per key matters (current inventory, config). Use time-based for full event history / replay; compaction for a compact, replayable current-state snapshot (fast bootstrap). Many systems use both.
</details>

### Advanced / stretch questions
10. Explain why "the log" unifies replication, consensus, event sourcing, and CDC, and what this implies for understanding distributed systems.

<details><summary>Answer</summary>
All four are the same abstraction — an ordered, append-only sequence that is the source of truth, from which state is derived. Replication ships a log of changes to replicas that apply it in order. Consensus (Raft) agrees on an ordered log of commands (a replicated state machine). Event sourcing makes the event log the system of record, deriving views by replay. CDC reads a database's write-ahead log (already a log) to publish changes. The implication: once you recognize the log as ordered, durable, replayable truth, these seemingly-separate mechanisms reveal themselves as one idea, and reasoning about any of them transfers to the others. The log is the unifying abstraction of stateful distributed systems.
</details>

---

## 13. Hands-on exercises

Reading builds recognition; implementing builds understanding. Do these in Go (primary) or Python, run concurrency code under `-race`, and treat surprises as puzzles. The exercises progress from a bounded queue to a full event-sourced ledger with replay and compaction, and each note connects it to real practice. As with the previous files, the highest-value habit these exercises build is *deliberately reproducing the failure modes* — hot partitions, out-of-order events, crash reprocessing, poison messages — because the log's guarantees are defined by behavior under exactly these conditions, and a test that only exercises the happy path proves nothing about them.

### Exercise 1 — Starter: bounded queue with backpressure
Implement the bounded queue and competing-consumers worker pool from §5.1–§5.2. Then run a fast producer against slow consumers and confirm the producer *blocks* when the queue is full (backpressure) rather than growing unbounded. Replace the bounded channel with an unbounded slice-backed queue and observe memory grow under sustained overload — the anti-pattern made visible.

*Why this matters:* backpressure is the concrete mechanism behind the "never buffer unbounded" rule. Watching a bounded queue block the producer (safe) versus an unbounded one grow toward OOM (unsafe) makes the rule viscerally real and teaches you to reach for bounded buffers reflexively.

### Exercise 2 — Intermediate: partitioned log with keyed ordering
Implement the mini partitioned log from §5.3. Produce events for several keys and verify that all events for one key land in the same partition and are read in order, while different keys spread across partitions. Deliberately key by a random value and observe an entity's events scatter across partitions, losing order — the §3.4 bug reproduced.

*Why this matters:* per-partition ordering and keyed partitioning are the log's most misunderstood features. Building them and watching ordering hold within a partition but break across partitions cements the "ordering is scoped" lesson and the importance of key choice.

### Exercise 3 — Intermediate: offset-committed idempotent consumption
Implement the offset-tracking idempotent consumer from §5.4–§5.5. Simulate a crash by resetting the in-memory offset to the last committed value mid-processing, and confirm the record is re-read and reprocessed — but that idempotency (dedup by partition:offset) makes the reprocessing a safe no-op. Then move the commit to *before* processing and observe records being lost on the simulated crash (at-most-once).

*Why this matters:* this is the log's version of file 02's effectively-once core. Watching commit-after-process give safe reprocessing versus commit-before-process give loss teaches the single most correctness-critical decision in log consumption.

### Exercise 4 — Advanced: consumer groups, rebalancing, and replay
Extend the mini-log with consumer groups and a simple rebalancing mechanism (reassign partitions when a consumer joins/leaves). Demonstrate that (a) two groups read all records independently, (b) adding a consumer up to the partition count increases parallelism while extras idle, (c) a rebalance causes reprocessing that idempotency neutralizes, and (d) resetting an offset replays retained records.

*Why this matters:* consumer groups, rebalancing, and replay are the log's defining operational features. Building them makes the scaling model, the rebalance-triggered reprocessing, and the replay superpower concrete, and it directly reproduces the real behaviors you will manage in production.

### Exercise 5 — Project: an event-sourced ledger with replay and compaction
Build a small event-sourced account ledger on the mini-log: account events (created, deposit, withdraw) keyed by account ID, an idempotent consumer that maintains balances (derived state), replay to rebuild balances from scratch after a "bug fix," and a compacted current-balance topic. Add a DLQ for invalid events (e.g., withdraw exceeding balance) and monitor per-partition consumer lag. Drive it with a deterministic, seeded event schedule and assert balances are correct after crashes, reprocessing, and replay.

*Why this matters:* this capstone integrates every concept — keyed partitioning, offsets, idempotent consumption, replay, compaction, DLQ, lag monitoring — into an event-sourced system you could defend in a design review. Rebuilding balances by replay after a fix, and seeing compaction produce a current-state snapshot, makes the log's role as a replayable system of record tangible. The deterministic fault schedule is the professional way to prove correctness under crashes and reprocessing.

---

## 14. Common misconceptions

Each misconception below trips up even experienced practitioners because a half-truth is more dangerous than an obvious falsehood. Read slowly; if a "wrong" version sounds reasonable, that is the belief most worth correcting. The recurring root of these misconceptions is over-generalizing a scoped guarantee (global order, whole-pipeline exactly-once) or conflating the two models (queue and log are interchangeable). Correcting them is largely a matter of internalizing the precise scope of each guarantee and the precise difference between consume-and-delete and append-and-retain.

### Misconception 1: A log guarantees global ordering
- ❌ **Wrong:** Records in a Kafka topic are delivered in the global order they were produced.
- ✅ **Right:** Ordering is guaranteed only *within a partition*, never across partitions. A multi-partition topic has no total order. Key by the entity that needs ordering so its records share a partition; assuming global order is a classic corruption bug.

### Misconception 2: A message queue and an event log are interchangeable
- ❌ **Wrong:** Kafka and RabbitMQ are just two message brokers; pick either.
- ✅ **Right:** They have fundamentally different models — consume-and-delete (queue) vs. append-and-retain (log). A log supports replay and multiple independent consumers; a queue does not. Choose by whether you need replay and multi-consumer independence, not by familiarity.

### Misconception 3: More partitions always means more throughput
- ❌ **Wrong:** Just add partitions to scale throughput indefinitely.
- ✅ **Right:** Partitions cap consumer parallelism (a group can't exceed partition count) and enable it, but too many partitions add overhead (more files, longer rebalances, more open connections), and changing the count later breaks key→partition mapping. Provision thoughtfully for future peak, not maximally.

### Misconception 4: Kafka's "exactly-once" means my whole pipeline is exactly-once
- ❌ **Wrong:** Enabling Kafka EOS makes my external database writes and API calls exactly-once too.
- ✅ **Right:** EOS is scoped to Kafka-to-Kafka (transactions across partitions + offset commits). Effects that leave Kafka — external DB writes, payment APIs — are *not* covered and need your own idempotency (inbox pattern). Never skip idempotent consumers for external effects.

### Misconception 5: Consuming a message removes it (in a log)
- ❌ **Wrong:** Once my consumer reads a record, it's gone from the log.
- ✅ **Right:** In a log, consumption does *not* remove records — it only advances the consumer's offset. Records stay until retention prunes them, which is exactly why replay and multiple independent consumers are possible. (This *is* true of a queue, which is the source of the confusion — the two models differ precisely here.)

---

## 15. Summary and connections

Message queues and event logs are both durable intermediaries that decouple producers from consumers, but they differ at the root: a **queue** *consumes-and-deletes* (distributing discrete work to a pool of consumers, then forgetting it), while a **log** *appends-and-retains* (recording an ordered, durable, replayable stream that multiple independent consumers can each read at their own pace). This single distinction — forget vs. remember — governs everything: replay, multi-consumer independence, ordering model, and operational posture. Queues excel at work distribution and load leveling; logs excel at event streaming, event sourcing, integration, and anything needing replay or multiple consumers. The log, in particular, is far more than a messaging tool — it is the unifying abstraction beneath replication, consensus, event sourcing, and change-data-capture, which is why understanding it pays off across the entire field.

The log's power rests on a handful of concepts that must be understood together: **partitions** (parallel sub-logs, each strictly ordered, giving per-partition ordering and capping parallelism), **partition keys** (hashed to route same-key records to the same partition, the lever on the ordering-vs-parallelism trade-off), **offsets** (per-consumer, per-partition bookmarks that make replay and multi-consumer independence possible, and whose commit timing determines the delivery semantic), **consumer groups** (sets of consumers sharing partitions, enabling scale-out and per-partition ordering), **rebalancing** (redistributing partitions on membership change, providing fault tolerance but causing reprocessing that mandates idempotency), **retention and compaction** (bounding growth by age or by keeping the latest per key), and **backpressure and DLQs** (bounding buffers and handling poison messages). Master these and you can reason correctly about any log system.

If you take away a single organizing principle, let it be: *choose forget-vs-remember deliberately, then respect the scope of every guarantee.* Choose a queue when you need to distribute work and forget it; choose a log when you need to remember, replay, or fan out to independent consumers. Then, whichever you choose, respect the scopes: ordering is per-partition (not global), delivery is at-least-once (so be idempotent), the exactly-once feature is bounded (so re-establish idempotency at external boundaries), and retention bounds replay. Nearly every log bug is a scope violation — assumed global order, assumed exactly-once, assumed infinite replay — and internalizing the scopes is most of what it takes to use these systems correctly.

Notice, too, how much of this file simply *applies* the disciplines of files 01 and 02 to the specific setting of durable brokers. The ambiguous timeout and idempotency of file 01, the at-least-once-plus-dedup and ack-timing of file 02 — these reappear here as offset-commit timing, idempotent log consumers, and the log's exactly-once boundary. This is not repetition; it is *reinforcement*, showing that the same small set of principles governs message passing at every level, from a raw RPC to a hyperscale event log. If you have internalized "assume at-least-once, record progress after the durable effect, make effects idempotent, respect every scope," you already know most of what queues and logs demand; this file just showed you where those principles live in the specific machinery of brokers, partitions, and offsets.

These ideas connect in every direction. Backward, they build on file 01's temporal decoupling (the broker is what enables it) and file 02's delivery semantics (queues and logs *implement* at-least-once, and their commit/ack timing *is* the semantic; their exactly-once features *are* the effectively-once construction, scoped). They rest on Phase 2's ordering (per-partition order is scoped FIFO) and preview Phase 3's replication (a partition is replicated across brokers). Forward, they underpin file 04's pub/sub (topics are the fan-out mechanism) and broadcast (total order is the strongest log guarantee, consensus-equivalent), Phase 4's consensus (a replicated log is a state machine kept consistent by consensus), and Phase 7's applied systems (event-driven architecture, CQRS, stream processing all rest on logs). The log is genuinely the connective tissue of stateful distributed systems, and seeing it everywhere is one of the field's great "aha" moments.

A final habit to cultivate: when you encounter any stateful distributed mechanism, *ask where the log is.* A database's durability? Its WAL — a log. A replicated service's consistency? A replicated command log. An event-driven integration? A shared event log. A recovery mechanism? Replaying a log. This "find the log" habit reveals the shared skeleton beneath a huge range of systems, and it turns the queue-vs-log distinction you learned here into a lens for understanding distributed systems as a whole.

---

## 16. Notation / quick reference

Consistent vocabulary prevents confusion; the conventions used throughout this file are collected here. The two terms to internalize above all are *queue* (consume-and-delete) and *log* (append-and-retain); nearly every other term is a concept that exists to make the log model work at scale (partitions, offsets, consumer groups, retention, rebalancing).

Beyond the vocabulary, carry away the *shapes* of the core mechanisms. A partition is an ordered sub-log — the unit of both ordering and parallelism. An offset is a consumer's bookmark — commit it after the durable effect. A consumer group is a set of consumers sharing partitions — independent from other groups. Retention is a bound on the log's growth — matched to whether the topic is an event stream or a changelog. These shapes transfer across every log system (Kafka, Kinesis, Pulsar); the specific APIs differ, but a partition is always an ordered sub-log and an offset is always a bookmark. Internalizing the shapes, not the APIs, is what makes the knowledge portable.

- **Queue** — consume-and-delete broker; each message to one consumer, then gone.
- **Log** — append-and-retain broker; records kept, consumers track offsets, replayable.
- **Partition** — an ordered sub-log; the ordering scope and unit of parallelism.
- **Offset** — a consumer's position in a partition; commit after durable processing.
- **Consumer group** — consumers sharing a topic's partitions; each partition to one member.
- **Lag** — logEndOffset − committedOffset; the log's primary health metric.
- **Retention** — time/size deletion (event streams) or compaction (changelogs, keep latest per key).
- **Rebalance** — partition reassignment on membership change; causes reprocessing → be idempotent.
- **DLQ** — dead-letter queue/topic for poison messages after bounded retries.

**Queue vs. log in one line each.**
- Queue: distribute discrete work to a pool, done once, then forgotten. Task queues.
- Log: record an ordered, retained, replayable stream for many independent consumers. Event streaming.

**Quick decision rules.**
- Need replay or multiple independent consumers? → log. Just distributing tasks? → queue.
- Order matters? → key partitions by the entity that must be ordered.
- Commit/ack? → after durable processing, always; and make consumers idempotent.
- Buffers? → bounded, with backpressure; never unbounded.
- Poison messages? → bounded retries + DLQ; commit past the dead-lettered record.
- Retention? → time for events, compaction for changelogs, tiered for long-lived; never "forever" by default.
- "Exactly-once" broker feature? → scoped (Kafka-to-Kafka); still be idempotent at external boundaries.

**The find-the-log habit.** Beyond queues and logs as messaging tools, carry away the habit of *finding the log* in any stateful distributed system. A database's durability is its write-ahead log. A replicated service's consistency is a replicated command log. An event-driven integration is a shared event log. A recovery mechanism is replaying a log. This habit reveals the shared skeleton beneath a huge range of systems and turns the queue-vs-log distinction into a lens for understanding distributed systems as a whole — arguably the single most valuable conceptual takeaway of the file.

**The one-line summary.** A queue distributes and forgets; a log records and remembers — choose forget-vs-remember deliberately, key partitions for the ordering you need, commit after durable processing with idempotent consumers, bound your buffers, dead-letter your poison, and retain deliberately, and you will wield the most important abstraction in distributed systems correctly.

## 17. Quick self-assessment checklist

Before considering this topic mastered, confirm you can do each of the following from memory. If any is shaky, revisit the section in parentheses.

- Explain the consume-and-delete vs. append-and-retain distinction and what each unlocks (§1.1, §6.1).
- Describe partitions, partition keys, and why ordering is per-partition not global (§1.4, §6.2).
- Explain offsets, replay, and how commit timing determines the delivery semantic (§1.5, §6.4).
- Describe consumer groups, the partition-count parallelism ceiling, and rebalancing (§1.6, §6.3).
- Explain why log consumers must be idempotent (rebalances cause reprocessing) (§1.6, §5.5).
- Distinguish time-based retention from compaction and when to use each (§1.7, §6.5).
- Explain backpressure and why buffers must be bounded (§1.8, §6.6).
- Describe DLQ handling for poison messages, including committing past them (§1.9, §5.7).
- Evaluate Kafka's exactly-once claim, identifying its Kafka-to-Kafka scope (§1.10, §4.5).
- Explain why "the log" unifies replication, consensus, event sourcing, and CDC (§2.8, §15).

If you can walk a colleague through every item with both a concrete scenario and the corresponding design choice, you have achieved the "choose forget-vs-remember, respect every scope" fluency this file set out to build.

(End of file)
