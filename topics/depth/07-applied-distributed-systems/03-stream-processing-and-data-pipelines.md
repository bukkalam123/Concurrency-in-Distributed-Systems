# 03 — Stream Processing and Data Pipelines

> **Mental model:** Think of a stream processor as a *tireless assembly line built on a river that never stops flowing*. Batch systems are warehouses: you wait until a truckload of goods (a day's data) has piled up, then you process the whole pile at once and ship a report. A stream processor instead stands at the riverbank and works on each item the instant it drifts past — but the river is mischievous. Items arrive out of order, some are delayed for minutes by an upstream eddy, a few are duplicated when a pump hiccups and re-pushes them, and the flow never has a natural "end" at which you can declare the answer final. The entire discipline of stream processing is the art of producing *correct, timely, and durable* answers over this restless, unbounded, unreliable flow — deciding *when* an answer is complete enough to emit, *how* to keep just enough memory of the past to compute it, and *how* to survive a crash without double-counting or losing what you already saw.

> **A second analogy:** Imagine you are scoring a live sports event where reporters phone in plays from stadiums around the world. Each report carries the *time the play actually happened* (event-time) — but reports arrive at your desk (processing-time) in a jumbled order, delayed by however long each phone call took. To publish the score for the first quarter, you cannot wait forever; you must decide "I have probably heard about every play from the first quarter now" and close the books. That decision is a **watermark** — a moving assertion that event-time has progressed past some point, so results up to that point can be finalized. If a very late report trickles in after you closed the quarter, you must choose: quietly amend the published score (allowed lateness), file it in a "corrections" pile (a side output), or drop it. And if your desk catches fire mid-shift, you must be able to resume from a saved snapshot of the scoreboard without re-tallying every play from the start of the game (checkpointing). Watermarks, windows, late-data handling, and checkpoints are the four pillars of this entire chapter.

### Prerequisites
- Concurrency foundations: goroutines, channels, `context.Context`, bounded queues and backpressure
- Message passing and delivery semantics: at-most-once, at-least-once, and the meaning of "exactly-once"
- Logical time and ordering: why wall-clock time is untrustworthy across nodes (Lamport clocks, causality)
- Idempotency and deduplication as tools for safe retries under at-least-once delivery
- Basic replication and durability: write-ahead logs, snapshots, and crash-recovery reasoning
- Familiarity with a partitioned, replayable log (Kafka-style topics with offsets)

### Builds toward
- Exactly-once (effectively-once) end-to-end pipelines combining transactional sources, processors, and sinks
- Real-time analytics: sessionization, fraud detection, metrics aggregation, and alerting
- Event-driven microservice architectures and change-data-capture (CDC) pipelines
- The Lambda and Kappa architectures and the unification of batch and streaming
- Stateful services backed by materialized views and changelog-compacted topics
- Distributed snapshotting via Chandy–Lamport / asynchronous barrier checkpointing

This chapter is longer and denser than most because stream processing is genuinely a *synthesis* topic — it does not introduce one new primitive but rather weaves together many primitives from earlier chapters into a working system, and the weaving is where the difficulty and the interest lie. Expect to read it more than once: a first pass to acquire the vocabulary (event-time, watermarks, windows, checkpointing, effectively-once) and a second pass, after the concepts have settled, to appreciate how they interlock. The worked examples and the hand-trace in §7b are the load-bearing pedagogy; if you internalize nothing else, internalize the trace, because it makes the temporal machinery mechanical and predictable rather than mysterious.

Stream processing sits at the confluence of nearly every idea in this repository. It needs *ordering* (because event-time is not processing-time), it needs *fault tolerance* (because the river never stops and crashes are inevitable), it needs *coordination* (because a distributed snapshot requires all operators to agree on a consistent cut), and it needs *delivery-semantics discipline* (because replay after a crash reintroduces duplicates). If earlier chapters gave you the primitives — logical clocks, quorums, idempotency, snapshots — this chapter is where those primitives assemble into a working, production-grade machine. Read it as the place the theory finally earns its keep.

---

## 1. What is it?

### 1.1 Definition and scope

**Stream processing** is a paradigm of computation in which a program consumes an *unbounded, continuously arriving sequence of records* and produces results incrementally, ideally with low latency, rather than waiting for a complete dataset to be available before computing. A **data pipeline** is the end-to-end assembly of such computations — sources that ingest events, a directed graph of operators that transform, aggregate, join, and enrich them, and sinks that publish or persist the results. The defining tension of the field is that the input has no natural end: there is never a moment when you can say "I have all the data; compute the final answer." Every answer is therefore provisional in principle, and the engineering challenge is to decide *when* a provisional answer is trustworthy enough to emit, and *how* to keep the machine correct across failures, restarts, and the perverse arrival patterns of real-world data.

A recurring theme worth naming at the outset is the fundamental tension between **latency, correctness, and cost** — the three quantities a stream processor perpetually balances. Latency is how quickly a result appears after the events it summarizes; correctness is how faithfully the result reflects the true events despite reordering, lateness, and failures; cost is the compute, memory, and operational effort to produce it. These three pull against one another: waiting longer for late events improves correctness but worsens latency; keeping more state to enable corrections improves correctness but raises cost; firing results early lowers latency but yields provisional, less-correct answers. Nearly every design decision in this chapter — the watermark slack δ, the allowed lateness L, the window size, the checkpoint frequency, the choice of guarantee — is a point chosen on this three-way trade-off surface. There is no universally optimal point; there is only the point appropriate to a given application's tolerance for latency, its demand for correctness, and its budget. Internalizing that these three are in tension, and that every knob moves you along the surface rather than to a free lunch, is the mindset that separates thoughtful streaming design from cargo-cult configuration.

To situate the subject precisely, it helps to contrast it with its older sibling, **batch processing**. Batch processing operates over a *bounded* dataset — a file, a table, a day's worth of logs — that is available in its entirety before the job starts. Because the dataset is finite and static, a batch job can read it in any order, make multiple passes, and produce a single definitive output when it finishes. Stream processing dissolves both of those luxuries: the data is unbounded, so there is no "finish," and it arrives in real time, so you generally get one pass over each record as it flows by. Remarkably, the modern view — crystallized in Google's *Dataflow Model* paper (Akidau et al., 2015) — is that batch is merely a *special case* of streaming: a bounded dataset is just an unbounded stream that happens to end. This unification is not academic hair-splitting; it is the intellectual foundation on which systems like Apache Beam, Apache Flink, and Spark Structured Streaming are built, and it is why the concepts in this chapter apply equally to a nightly report and a millisecond-latency fraud detector.

It is helpful, before descending into mechanisms, to fix the *shape* of a canonical streaming problem in your mind, because almost every real pipeline is a variation on it. Events flow in from some source — a message log, a socket, a change-data-capture feed. Each event is a small, immutable, timestamped fact: "user 42 clicked product 99 at time τ." The pipeline transforms these events (enriching, filtering, reshaping), groups related events together (by key, by window), aggregates each group into a result (a count, a sum, a detected pattern), and emits those results to a sink (a database, a dashboard, another log). The whole thing runs *forever*, producing a never-ending sequence of results as the never-ending sequence of events flows through. Every concept in this chapter attaches to some part of this shape: windows govern the grouping, watermarks govern when a group's result is final, state holds the in-progress aggregates, and checkpointing keeps the whole running machine recoverable. Holding this canonical shape in mind gives every subsequent concept a place to attach.

A second orienting observation: stream processing inherits *all* the difficulties of distributed systems and adds *time* as a first-class complication. A batch job over a single file avoids most distributed-systems pain — no partial failure, no reordering, no clock skew. A streaming pipeline, by contrast, runs across many machines, so it faces partial failure (some operators crash while others run), message reordering and duplication (the network is unreliable), and clock skew (no two machines agree on the time) — and *on top of* all that, it must reason about *when events happened* versus *when they arrived*, a temporal dimension that batch simply does not have. This is why stream processing is one of the most demanding subfields of distributed systems: it is the place where the discipline's hardest problems (consensus for consistent snapshots, ordering under unreliability, idempotency for retries) all converge on a single continuously-running artifact. If you find the material demanding, that is because it genuinely is — it sits at the intersection of everything hard.

The word "processing" in *stream processing* covers a wide spectrum of computations, and it is worth being explicit about the range. At the simplest end sit **stateless** transformations — a `map` that reshapes each record, a `filter` that drops records failing a predicate, a `flatMap` that expands one record into several. These require no memory of the past; each record is handled in isolation, which makes them trivially parallelizable and trivially recoverable. At the more demanding end sit **stateful** computations — counting events per key, computing running averages, joining two streams, detecting patterns across a sequence of events, or sessionizing a user's activity. Stateful operators must remember something about records they have already seen, and that memory (the *state*) is precisely what makes stream processing hard: it must be partitioned across machines, kept consistent under concurrency, checkpointed for fault tolerance, and bounded so it does not grow without limit. The bulk of this chapter is really about *stateful* stream processing, because that is where all the deep problems live.

It is worth dwelling on *why* the historical separation between batch and streaming existed at all, because understanding the separation illuminates the value of its dissolution. In the early era of "big data," batch systems like MapReduce were built first because bounded processing is simply *easier*: with the whole dataset in hand, you can sort, shuffle, and re-read at will, and correctness is straightforward because there is no ambiguity about completeness. Streaming systems came later and were initially *approximate* — they traded correctness for latency, producing fast-but-rough answers that a slower batch layer would later correct. The entire Lambda architecture (§4) was a monument to this compromise: run both, trust the batch, tolerate the streaming approximation in the meantime. The intellectual breakthrough of the Dataflow Model was to show that streaming need not be approximate — that with event-time, watermarks, and consistent checkpointing, a streaming system can be *both* fast *and* correct, dissolving the very reason the two-stack compromise existed. Every concept in this chapter is, in a sense, a piece of that proof.

There is also a spectrum of *latency requirements* that determines how much of this machinery you actually need, and being honest about where a given problem sits on that spectrum prevents over-engineering. At one extreme, a nightly financial close genuinely tolerates 24-hour latency, and a batch job is the correct, simplest tool. In the middle, a business dashboard refreshed every few minutes can be served by micro-batching or a lightly-tuned streaming job. At the extreme of milliseconds — fraud scoring in the authorization path, real-time bidding, algorithmic trading — only true record-at-a-time streaming with carefully bounded state and aggressive checkpointing suffices. The cost and complexity of a pipeline rise steeply as the latency target falls, so the first design question for any real-time problem is not "how do I stream this?" but "what latency does the business actually require, and what is the simplest architecture that meets it?" Treating streaming as a default rather than a considered choice is a common and expensive mistake.

Finally, a note on what stream processing is *not*. It is not merely "fast batch," and it is not a message queue. A message queue (Kafka, RabbitMQ, Pulsar) is the *transport* — the pipes that carry events from producers to consumers with certain durability and delivery guarantees. A stream *processor* is the *computation* that sits on top of those pipes, maintaining state and emitting derived results. The two are complementary: Kafka Streams and Flink both consume from Kafka topics, but Kafka is the log and the processor is the brain. Confusing the transport with the computation is one of the most common conceptual errors newcomers make, and keeping them mentally separate — pipes versus brains — will pay off repeatedly as we discuss checkpointing, transactions, and exactly-once semantics.

### 1.2 Bounded versus unbounded data

The single most important distinction in this entire field is between **bounded** and **unbounded** data, because almost every other design decision cascades from it. Bounded data is a finite, complete dataset with a known beginning and end — the classic example is a file or a database table. Unbounded data is an infinite, ever-growing sequence with a known beginning but no end — the classic example is a live feed of user clicks, sensor readings, financial trades, or application logs. The names "batch" and "stream" are sometimes used as synonyms for "bounded" and "unbounded," but the Dataflow Model deliberately separates these axes: *boundedness* is a property of the data, while *batch* and *streaming* are properties of the execution engine. You can process bounded data with a streaming engine (it simply terminates when the input ends) and you can process unbounded data by chopping it into bounded chunks (micro-batching). Keeping the data property distinct from the engine property is the key to understanding why the two worlds have converged.

Unboundedness forces three uncomfortable realities that bounded processing never has to confront. First, **you cannot wait for completeness**. With bounded data, a `GROUP BY` can scan the entire dataset and emit each group's aggregate exactly once, knowing no more rows will arrive. With unbounded data, "the count of events per user" is a moving target that never stops changing; you must decide to emit *partial* answers over *slices* of the stream, which is exactly what windowing (§1.5) provides. Second, **you cannot store everything**. A batch job can hold its input in memory or re-read it from disk; an unbounded stream would, over time, exhaust any finite storage, so state must be *bounded* — old, no-longer-relevant state must be aged out (via window expiry or TTL), or the pipeline will eventually run out of memory. Third, **you cannot assume order**. Bounded data can be sorted before processing; unbounded data arrives in whatever order the network, partitioning, and upstream systems deliver it, which is generally *not* the order in which the events actually occurred.

The three realities of unboundedness — cannot wait for completeness, cannot store everything, cannot assume order — are not independent; they reinforce one another into the characteristic difficulty of streaming. Because you cannot wait for completeness, you must emit provisional results, which means you must decide when a result is trustworthy (watermarks). Because you cannot store everything, you must bound state, which means you must decide what to forget and when (window expiry, TTL). Because you cannot assume order, you must reason about event-time rather than arrival order, which means you must attach and track timestamps. And these three interlock: the watermark that decides "trustworthy enough" is also what triggers "safe to forget," and both operate on the event-time axis that the ordering problem forces you to adopt. The elegance of the streaming model is that a small set of mechanisms — event-time, watermarks, windows, state expiry — jointly resolve all three realities at once, which is why they always appear together.

Consider a concrete example to make the distinction visceral. Suppose you want to compute "the number of purchases per hour." As a batch job over yesterday's completed log, this is trivial: read the file, bucket each purchase into its hour, count, and emit 24 numbers. As a streaming job over a live purchase feed, the same question explodes into a thicket of sub-questions. Which "hour" — the hour the purchase *happened* or the hour your system *received* it? When can you declare the 2–3 PM bucket final and emit its count, given that a purchase timestamped 2:59 PM might arrive at 3:04 PM because of a mobile client that was briefly offline? If your process crashes at 3:30 PM, how do you resume the 3–4 PM count without either losing the purchases you already counted or double-counting them on replay? Every one of these questions is a direct consequence of unboundedness, and every one has a named solution in the pages that follow: event-time, watermarks, allowed lateness, and checkpointing, respectively.

A further consequence of unboundedness that deserves emphasis is its effect on *testing and reasoning*. With bounded data, you can assert a definitive expected output for a given input and check equality — the classic unit test. With unbounded, out-of-order, replay-prone data, "the expected output" is itself a subtle notion: it depends on the watermark policy, the allowed lateness, the order of arrival, and whether a crash occurred mid-stream. This is why the project's testing conventions emphasize *deterministic simulation* — injecting a virtual clock and a controllable network so that reordering, duplication, and crashes become reproducible rather than flaky. You cannot meaningfully test a streaming pipeline by feeding it a nicely-ordered file and checking the output; you must feed it the *adversarial* arrival patterns (out-of-order, duplicated, delayed, interrupted by simulated crashes) that production will inflict, and assert that the *invariants* hold — no data lost beyond the side output, no double-counting after recovery, state stays bounded. Unboundedness thus reshapes not only how you compute but how you verify.

> **Key insight:** Boundedness is a property of the *data*; batch versus streaming is a property of the *engine*. The modern unification treats bounded data as a stream that ends, which is why one API (Beam/Flink) can express both. When you find yourself asking "is this a batch or a streaming problem?", the more precise question is usually "is my data bounded or unbounded, and what latency does the business require?"

### 1.3 Stateful stream processing

The distinction between stateless and stateful processing is the most important architectural fault line in stream processing, dividing the easy from the hard as cleanly as any boundary in the field. Everything that is *pleasant* about stream processing — trivial parallelism, effortless recovery, free rescaling — lives on the stateless side. Everything that is *difficult* — partitioning, checkpointing, boundedness, exactly-once — lives on the stateful side. A pipeline's operational complexity is very nearly proportional to how much stateful processing it does, which is why the recurring best practice is to keep the stateful surface minimal and push work into stateless stages wherever possible. When you look at any streaming pipeline, the first question that reveals its true complexity is "which stages are stateful, and how much state do they hold?" — because that, more than the number of stages or the throughput, determines how hard it is to operate correctly.

A **stateless** operator computes its output for each record purely from that record; a **stateful** operator additionally consults and updates some accumulated memory called **state**. State is what lets a stream processor answer questions that span multiple records: "how many times has this user logged in today?", "what is the running average temperature for this sensor?", "does this transaction match a fraud pattern established over the last ten transactions?", "join this order event with the customer record I saw an hour ago." Without state, a stream processor is little more than a parallel `map`; with state, it becomes a general-purpose engine for continuous computation over time. The management of that state — how it is keyed, partitioned, stored, checkpointed, scaled, and expired — is the central engineering concern of every serious stream processing system. It is no exaggeration to say that if you understand state deeply — its partitioning, durability, boundedness, and consistency under failure — you understand stream processing, because every other topic in this chapter (windows, watermarks, checkpointing, exactly-once) is ultimately in service of managing state correctly over an unbounded stream. Windows are a way of *scoping* state to finite intervals; watermarks are a way of deciding *when state can be finalized and released*; checkpointing is a way of making state *durable*; exactly-once is a way of keeping state *consistent* under replay. State is the sun around which the other concepts orbit.

There is a second, less-discussed kind of state besides keyed state: **operator state**, which belongs to an operator *instance as a whole* rather than to any particular key. The canonical example is a source operator's set of read offsets — the source must remember "I have read up to offset 2000 on partition 3" — which is not associated with any data key but with the operator's own progress. Operator state is checkpointed and redistributed differently from keyed state (it is typically split or merged across instances on rescaling rather than reassigned by key-group), and confusing the two leads to subtle rescaling bugs. Most application logic uses keyed state; operator state is mostly the province of connectors (sources and sinks) tracking their position. Knowing that both exist, and that they have different lifecycles and rescaling semantics, rounds out the picture of what "state" encompasses.

State in modern systems is almost always **keyed state**: the stream is partitioned by some key (user ID, sensor ID, session ID), and each parallel instance of an operator owns a disjoint subset of keys, holding independent state for each. This is the streaming analogue of sharding, and it is what makes stateful processing scale horizontally: because keys are disjoint across parallel instances, each instance can update its own state without coordinating with the others, eliminating cross-instance contention entirely. The partitioning is typically done by hashing the key, exactly as in a distributed hash table, and the *same* hashing must be used consistently so that all records for a given key always land on the same instance that holds that key's state. When you see `keyBy(userID)` in Flink or a `KTable` keyed by user in Kafka Streams, this is precisely the mechanism at work: it is establishing the key-to-partition mapping that co-locates records with their state.

The lifecycle of state raises questions that stateless processing never poses. **Where does the state live?** In memory for speed, on local disk (often via an embedded key-value store like RocksDB) for capacity beyond RAM, and durably in remote storage (a distributed file system or object store) for fault tolerance. **How is it made durable?** Through periodic *checkpoints* or *snapshots* that capture a globally consistent view of all operators' state, so that after a crash the pipeline can restore to a known-good point (§5.7). **How is it kept bounded?** Through window expiry (window state is discarded once the window is materialized and no longer needs updating) and through explicit **time-to-live (TTL)** on state entries, so that state for keys that have gone quiet is eventually reclaimed rather than accumulating forever. **How is it rescaled?** By repartitioning the keyed state across a new number of instances when the parallelism changes — a delicate operation that systems solve by organizing state into key-groups that can be reassigned as units.

A useful way to categorize state is by *what it remembers and for how long*. **Window state** remembers the partial aggregate of an in-flight window and is discarded once the window is finalized — its lifetime is bounded by the watermark, which is what keeps it finite. **Join state** buffers records from one or both sides of a stream-stream join, waiting for matching records to arrive within a time bound; it is bounded by that time bound plus a TTL for records that never match. **Deduplication state** remembers the identifiers of records already processed so replays can be filtered; it is bounded by a TTL after which a duplicate is deemed impossible. **Aggregation state** (per-key counters, sums, sketches) is the most dangerous because it has no natural expiry — a per-user lifetime total wants to live forever — so it *must* be given an explicit TTL or it will grow without bound. Recognizing which category a piece of state falls into immediately tells you what bounds it, and if you cannot name the bound, you have found a state leak waiting to happen.

The interaction between state and *concurrency* is the reason keyed partitioning is such an elegant design. Because each key's state is owned by exactly one operator instance, and records for a key are always routed to that instance, there is *never* concurrent access to a single key's state — the partitioning eliminates data races by construction, not by locking. This is a direct application of the project's "share memory by communicating" principle: rather than protecting shared aggregation state with a mutex (which would serialize all updates and destroy scalability), the system *shards* the state so no sharing occurs at all, and communicates records to the owning shard via the network or a channel. The Go pipeline in §5.1 demonstrates this in miniature — each windowing goroutine owns a hash partition of keys, so the hot path has no locks and the race detector stays clean. When you understand *why* keyed state needs no locks, you understand the deepest reason stream processing scales horizontally.

> **Formal framing.** Model a stateful operator as a function `(state, record) → (state', outputs)`. This is precisely a *state machine* in the sense used in replicated state machine theory: given the same initial state and the same ordered sequence of records, it produces the same final state and the same outputs. This determinism is the linchpin of fault tolerance — if we can restore the state to a checkpoint and replay the records that followed it, we recompute exactly the same result. Every exactly-once mechanism in this chapter ultimately rests on this "deterministic state machine + durable log + consistent snapshot" foundation, the same foundation Raft and Paxos use for replicated state machines.

### 1.4 The dataflow model

The dataflow model is the organizing abstraction that turns "a bunch of concurrent computations passing messages" into a coherent, reasoned-about program, and adopting it is a genuine shift in how you think about computation. In imperative programming you think in terms of a single thread of control moving through statements; in the dataflow model you think in terms of *data moving through a fixed graph of transformations*, with the control flow emerging from where the data goes rather than from an explicit sequence of instructions. This inversion — data flows through a static topology rather than control flowing through code — is what makes streaming computations naturally parallel and naturally distributable, because a graph of operators has obvious places to split work (across operators, across partitions) that a sequential program does not. Learning to *think in dataflow graphs* rather than in loops and function calls is a prerequisite for designing streaming systems well, and it transfers to many other parallel and reactive programming models.

The **dataflow model** conceptualizes a streaming computation as a **directed acyclic graph (DAG)** of *operators* connected by *streams* (edges), where records flow along the edges and each operator transforms the records passing through it. A source operator ingests external events into the graph; intermediate operators (`map`, `filter`, `keyBy`, `window`, `join`, `aggregate`) transform them; and sink operators emit results to external systems. It is worth distinguishing the *shape-preserving* operators from the *shape-changing* ones, because the distinction affects parallelism. Operators like `map` and `filter` are *one-to-one or one-to-fewer* and preserve partitioning — they can run at the same parallelism as their input with no data movement, and are often *chained* into the upstream operator to avoid serialization. Operators like `keyBy` introduce a *shuffle* — they repartition the data by key, forcing a network exchange so that all records for a key converge on one instance — which is expensive but necessary for keyed aggregation. Recognizing which operators trigger a shuffle (any that regroup data: keying, some joins, some aggregations) versus which are shuffle-free (element-wise transforms) tells you where the network cost and the partitioning boundaries lie, which is essential for reasoning about performance.

A source operator ingests external events into the graph; intermediate operators (`map`, `filter`, `keyBy`, `window`, `join`, `aggregate`) transform them; and sink operators emit results to external systems. This graph is the program: you describe *what* transformations to apply and how they connect, and the execution engine figures out *how* to run them — how to parallelize each operator, how to partition data between stages, how to distribute the operators across a cluster, and how to checkpoint them for fault tolerance. Thinking in terms of a dataflow DAG is the mental shift that separates stream-processing fluency from thinking in imperative loops.

The dataflow abstraction is powerful partly because it *separates specification from execution*. When you write a dataflow program, you describe the *logical* graph — sources, transformations, sinks, and how they connect — without specifying how it maps onto physical machines. The execution engine then performs *logical-to-physical* translation: it decides how many parallel instances each operator gets, how records are partitioned between stages (forward, hash-partitioned, broadcast, or rebalanced), which operators to *chain* together into a single task to avoid serialization overhead, and how to place tasks across the cluster. This separation is what lets the same logical program run at one machine's parallelism on a laptop and at a thousand machines' parallelism in production, with no code change — the engine re-plans the physical execution for the available resources. It is the streaming analogue of a SQL query optimizer translating declarative SQL into a physical execution plan, and appreciating the separation clarifies why you tune *parallelism* and *partitioning* as deployment concerns distinct from the business logic.

Two forms of parallelism live inside a dataflow DAG, and distinguishing them clarifies how these systems scale. **Task parallelism** (also called pipeline parallelism) runs *different* operators concurrently: while the `map` operator processes record 100, the downstream `window` operator can simultaneously process record 99 that `map` already emitted. This is exactly the concurrency you get from chaining channel stages in Go — each stage is a goroutine, and they run in a pipeline, so the throughput is bounded by the slowest stage rather than the sum of all stages. **Data parallelism** runs *multiple copies of the same* operator, each handling a disjoint partition of the data: ten parallel instances of a keyed aggregation, each owning a tenth of the keys. Real systems combine both — the DAG is task-parallel across stages and data-parallel within each stage — and the total parallelism is the product, which is how a Flink job can spread across hundreds of cores. When you set an operator's *parallelism* in Flink or the number of *stream threads* in Kafka Streams, you are dialing the data parallelism of that stage.

The Dataflow Model paper distills the entire design space of streaming computations into four questions, and internalizing them gives you a checklist for reasoning about any pipeline. **(1) *What* results are being computed?** — the transformations and aggregations (sums, counts, joins, custom logic). **(2) *Where* in event-time are results computed?** — the windowing, which slices the unbounded stream into finite chunks over which aggregation makes sense (§1.5). **(3) *When* in processing-time are results materialized?** — the triggering, governed by watermarks and by explicit trigger policies that decide when to emit a window's current value, including early (speculative) and late (updated) firings. **(4) *How* do refinements of results relate?** — the accumulation mode, which specifies whether a later firing of the same window *replaces*, *accumulates onto*, or *retracts-and-restates* the earlier result. These four questions — What, Where, When, How — are not merely a pedagogical device; they map directly onto the API surface of Beam and Flink, and holding them in mind turns "I have no idea how to express this" into a systematic decomposition.

It is illuminating to see how the four questions map onto a concrete example, because the mapping is what makes the framework usable rather than merely elegant. Suppose the requirement is: "For each product, compute the total revenue in each one-hour period, emit a preliminary result every ten minutes as data accumulates, correct it for up to one hour if late sales arrive, and have each correction replace the previous figure." Decompose it: *What* is being computed — a per-product sum of revenue (the aggregation). *Where* in event-time — one-hour tumbling windows keyed by product. *When* are results materialized — an early trigger every ten minutes of processing-time (speculative firings), an on-time trigger when the watermark passes the hour's end, and late triggers as late sales arrive within the allowed lateness. *How* do refinements relate — accumulating-and-replacing mode, so each firing emits the current total that replaces the prior emission. Notice how the vague English requirement decomposes cleanly into four orthogonal decisions, each corresponding to a specific API surface. This decomposition discipline — always ask What, Where, When, How — is the single most practically useful habit the Dataflow Model teaches, and it turns "I don't know how to express this" into a systematic four-step derivation.

The separation of *When* (triggering) from *Where* (windowing) is subtle and worth a second pass, because conflating them is a common source of confusion. Windowing decides *which events belong together* (all sales in the 2 PM hour); triggering decides *when to emit the current answer for that group* (once at hour's end, or repeatedly as data arrives). A single window can fire *multiple times* — an early speculative firing before the watermark arrives, an on-time firing when it does, and late firings as stragglers appear — and each firing is governed by the trigger policy, not by the window definition. This is why "the window fired" and "the window closed" are different events: a window fires whenever its trigger says to emit, but it only *closes* (discards state) when the watermark passes its end plus allowed lateness. Keeping windowing and triggering mentally distinct is essential to reasoning about speculative and late results.

The DAG being *acyclic* is a deliberate and important restriction. Cycles in a dataflow graph create feedback loops that complicate both scheduling and, critically, checkpointing — the Chandy–Lamport snapshot algorithm (§5.7) is far easier to reason about on an acyclic graph where markers flow strictly downstream. Systems that support iterative computation (for machine learning or graph algorithms) handle cycles with special constructs and additional bookkeeping precisely because the general acyclic assumption is what makes the common case tractable. For the vast majority of pipelines — ETL, analytics, enrichment, alerting — the DAG is naturally acyclic, and you can rely on the clean properties that acyclicity provides.

### 1.5 Event-time, processing-time, and ingestion-time

Time is the concept that most sharply distinguishes stream processing from every other kind of computation, and getting time right is more than half the battle in building correct pipelines. In ordinary programming, "the time" is unambiguous — you call a clock and get the current moment. In stream processing, "the time" fractures into multiple distinct notions that a single record simultaneously possesses, and the entire correctness of a pipeline hinges on consistently using the *right* one for each purpose. The confusion is natural because in everyday life these times nearly coincide (things happen and we notice them almost immediately), but in a distributed system they diverge by amounts large enough to invert results. Devoting real effort to keeping the time notions straight — which clock, on which axis, for which purpose — pays off more than almost any other conceptual investment in the subject.

A single record in a stream can be stamped with several different notions of "time," and confusing them is the root cause of a startling fraction of streaming bugs. **Event-time** is the time at which the event *actually occurred in the real world*, as recorded by the device or application that produced it — the instant a user clicked, a sensor sampled, or a trade executed. It is embedded in the record itself as a timestamp field. **Processing-time** is the wall-clock time on the machine of whichever operator happens to be handling the record *right now* — it depends entirely on when the record arrived at that operator, which in turn depends on network latency, queueing, buffering, backpressure, and how far behind the pipeline is running. **Ingestion-time** is a middle ground: the wall-clock time at which the record first *entered* the streaming system (was read by the source operator), assigned once at the boundary and then carried along like an event-time stamp.

To make the three time notions unmistakable, imagine a single click event and follow its clocks. The user clicks at 2:00:00.000 PM local — that instant, stamped into the event by the client, is its *event-time*, fixed forever. The click travels over a flaky mobile connection and reaches the ingestion service at 2:00:03.500 PM — that arrival at the system boundary is its *ingestion-time*. It then queues behind other work and is finally handled by the windowing operator at 2:00:04.200 PM — that moment on the operator's wall clock is its *processing-time* at that stage, and it would be *different* at a later stage, and *different again* on a replay. One event, three (really, many) timestamps, only one of which (event-time) is stable and reflects reality. Carry this three-clock picture of a single event through everything that follows, and the otherwise-slippery time distinctions stay firmly anchored.

The gap between event-time and processing-time — the **event-time skew** — is the fundamental source of difficulty in stream processing, and it is never zero and never constant. A mobile app that buffers events while offline and flushes them when connectivity returns can produce a skew of *hours*. A well-behaved server-side event pipeline might have a skew of milliseconds most of the time, punctuated by occasional multi-second spikes when a garbage-collection pause or a network blip delays a batch. Because the skew is variable and unbounded in the worst case, *you cannot use processing-time as a proxy for event-time and get correct results*. If you bucket purchases into hours by processing-time, a purchase that happened at 2:59 PM but arrived at 3:04 PM lands in the 3 PM bucket — the answer is simply wrong with respect to the question "how many purchases happened in the 2 PM hour." This is not a rare edge case; it is the *normal* behavior of any real distributed system, and designing around it is the whole game.

Why, then, does anyone ever use processing-time? Because it has one enormous virtue: **it requires no waiting and no watermarks**. Processing-time windows fire on a simple wall-clock schedule, so they are trivial to implement and have deterministic, low latency — a processing-time tumbling window of one minute simply emits its accumulated result once a minute, no matter what. This makes processing-time perfectly appropriate for questions that are genuinely *about* the pipeline itself rather than about the real world: "how many records did this operator handle in the last minute?" (a throughput monitor), "is the pipeline keeping up?" (a lag alarm), or coarse rate-limiting. The rule of thumb is crisp: use **event-time** whenever the *answer's correctness depends on when things really happened* (analytics, billing, fraud, SLAs), and reserve **processing-time** for operational metrics about the pipeline where approximate, order-dependent answers are acceptable. Mixing them up — using processing-time for a correctness-sensitive business metric — is misconception #1 in §14, and it is the streaming bug that most often ships to production undetected.

A practical complication is that event-time is only trustworthy if the *producer's clock* is trustworthy, and in a distributed system producer clocks are not synchronized. A sensor with a drifting clock, a mobile device whose user set the wrong date, or a server whose NTP synchronization failed will all stamp events with skewed event-times, and the streaming system has no way to detect or correct this from the timestamp alone. This is a genuine limitation of event-time: it inherits the correctness of whatever clock stamped the event. Systems mitigate it by stamping event-time as close to the true source as possible, by validating timestamps against plausible ranges, and — where feasible — by using *hybrid logical clocks* (HLC) that combine physical time with a logical counter to preserve causality even under clock skew. But the deeper lesson, consistent with this repository's insistence on not trusting wall-clock time across nodes, is that event-time is a *best available* notion of when things happened, not an infallible one; a well-designed pipeline treats grossly-implausible timestamps as suspect data rather than gospel.

It is worth stating plainly why processing-time, despite its dangers, is not simply "the wrong clock to be abolished" — it has a legitimate and irreplaceable role, just a narrow one. Processing-time is the *only* clock that reflects the *pipeline's own tempo*: how fast it is consuming, how far behind it is running, how much it has done in the last minute. Any question genuinely about the *machinery* rather than the *data* — throughput, lag, resource utilization, rate limiting — is correctly answered in processing-time, and using event-time for such questions would be as wrong as using processing-time for business metrics. So the rule is not "never use processing-time" but "use processing-time only for questions about the pipeline itself." Both clocks are correct for their proper domain; the error is only in cross-applying them, using one clock's answer to a question that belongs to the other clock's domain.

Ingestion-time occupies its useful middle ground precisely because it sidesteps the untrustworthy-producer-clock problem: it is stamped by the *source operator* of the streaming system, on a machine you control, so it is consistent and monotonic within the system even if producer clocks are chaotic. The trade-off is that ingestion-time still does not reflect *when the event truly happened* — an event that was buffered on a device for an hour is stamped with the ingestion moment, an hour late, so ingestion-time windows misattribute such events just as processing-time would, only less severely. Ingestion-time is therefore a reasonable choice when producer clocks are unreliable *and* buffering delays are small, giving you deterministic, replay-stable timestamps without the full complexity of trusting embedded event-times. It is a pragmatic compromise, not a correctness win, and knowing when it is "good enough" is a real engineering judgment.

One more subtlety: because event-time is embedded in the record and carried unchanged through the pipeline, it is **stable across replay**, whereas processing-time is not. If you crash and reprocess a batch of records, each record's event-time is exactly what it was before — so event-time windows produce *identical* results on replay, which is essential for the deterministic-replay property that effectively-once depends on. Processing-time, by contrast, is different on replay (the records arrive at different wall-clock moments the second time), so processing-time windows produce *different* results on replay, breaking determinism. This replay-stability is a decisive, often-overlooked reason to prefer event-time for anything that must survive recovery: it is not merely more *correct* with respect to reality, it is more *reproducible* with respect to the pipeline's own failures.

> **A vivid way to remember it:** event-time is the timestamp *stamped on the letter by the sender*; processing-time is *when the mail carrier finally hands it to you*; ingestion-time is *when it first reached your local post office*. If you sort your mail by when the carrier delivered it, you will conclude that a birthday card mailed a week early "happened" today — which is obviously wrong. Event-time is the only clock that reflects reality; the others reflect the vagaries of the delivery system.

### 1.6 Windows: slicing the unbounded

Windowing is arguably the most *conceptually novel* idea a batch programmer encounters when moving to streaming, because in batch there is no such thing — the "window" is implicitly the whole dataset, and grouping is done by explicit key with no temporal dimension. The realization that over an unbounded stream you must *additionally* group by *time* (in one of several ways) before any aggregation makes sense is the mental hurdle. Once cleared, windowing reveals itself as simply "grouping along the time axis," complementary to the familiar "grouping along the key axis." A helpful consequence of this framing is that it clarifies what a *windowed keyed aggregation* — the most common stateful streaming operation — actually is: a two-dimensional GROUP BY over `(key, time-window)`, where the key dimension groups by identity and the window dimension groups by time. The result is one aggregate per `(key, window)` cell, exactly as the code examples index their state. Once you see windowed aggregation as a two-dimensional grouping, its state layout (`map[(key, windowStart)]accumulator`), its firing behavior (each cell finalized when the watermark passes its window's end), and its expiry (each cell discarded when the watermark clears the window plus lateness) all follow naturally from the single unifying picture of grouping along two axes at once. A windowed keyed aggregation groups along *both* axes — by key *and* by time window — which is why its state is indexed by `(key, window)` pairs, as the code examples show. Seeing windowing as the temporal counterpart of keying, rather than as some exotic streaming-only construct, is the fastest way to make it feel natural.

Because an unbounded stream never ends, aggregations like "sum," "count," and "average" have no meaning over the *entire* stream — the sum of an infinite sequence is not a useful number, and you can never emit it because it is never final. **Windowing** solves this by dividing the stream into finite, bounded slices — *windows* — over which aggregation is well-defined and can be finalized and emitted. A window is defined in terms of **event-time** (usually) and is associated with a half-open interval `[start, end)` on the event-time axis. Every record whose event-time falls within a window's interval is *assigned* to that window and contributes to its aggregate. There are three canonical window types, and choosing among them is one of the "Where" decisions from the Dataflow Model.

The three window types below span the space of common windowing needs, and it is useful to see them as points on a spectrum of *flexibility versus simplicity*. Tumbling windows are the simplest and least flexible — a rigid non-overlapping grid. Sliding windows add overlap for smoother results at proportional cost. Session windows abandon the fixed grid entirely for fully data-driven boundaries, the most flexible and most complex. As you move along this spectrum toward flexibility, state cost and implementation complexity rise, so the practical guidance is to choose the *least* flexible window that still answers your question — a discipline that keeps pipelines simple and cheap. The temptation to reach for the most flexible option "just in case" is a common source of unnecessary complexity and cost.

A **tumbling window** partitions event-time into fixed-size, non-overlapping, contiguous intervals — for example, one window per minute: `[12:00, 12:01)`, `[12:01, 12:02)`, and so on. Every record belongs to *exactly one* tumbling window, determined solely by its timestamp. Tumbling windows are the natural choice for periodic, non-overlapping reports: "purchases per hour," "errors per minute," "revenue per day." Their defining property — each event in exactly one window — makes them the simplest to reason about and the cheapest in state, because a record contributes to only one accumulator. Formally, an event with timestamp τ and a window size `w` (with an optional offset `o`) is assigned to the window whose start is `⌊(τ − o) / w⌋ · w + o`; this is just integer division, and it is why tumbling-window assignment is O(1) per record.

One further nuance of tumbling windows concerns *timezones and alignment*, which trips up more pipelines than one might expect. Because tumbling windows align to a fixed grid anchored at the epoch by default, a "daily" window computed naively aligns to UTC midnight, which may not match the business's notion of a day (local midnight in some timezone). The `offset` parameter shifts the grid to align to the desired boundary, but the deeper subtlety is that timezones with daylight-saving transitions have days that are 23 or 25 hours long, so a truly correct "local calendar day" window is not a fixed-size tumbling window at all. Getting daily and monthly windows right for a business spanning multiple timezones is a recurring source of off-by-one-hour bugs in revenue and usage reports, and the lesson is that "a day" is a business concept requiring explicit timezone handling, not a naive `86_400_000`-millisecond tumbling window. When correctness matters, always ask "aligned to which timezone's boundaries?"

The half-open interval convention `[start, end)` — including the start, excluding the end — is a small detail with outsized importance, because it is what makes windows *tile* the time axis without gaps or overlaps. If windows were closed on both ends `[start, end]`, an event exactly at a boundary would belong to two adjacent windows, double-counting it; if open on both ends `(start, end)`, a boundary event would belong to neither, dropping it. The half-open convention assigns each boundary instant to exactly one window (the one it starts), guaranteeing every event lands in precisely one tumbling window. This is the same convention used for array slicing and range iteration in most languages for the same reason — it composes cleanly — and adopting it consistently across all window arithmetic prevents a whole class of off-by-one, double-count, and dropped-boundary-event bugs. Always write and reason about windows as half-open intervals.

A **sliding window** also has a fixed size but *advances by a slide interval smaller than its size*, so consecutive windows overlap and each record belongs to *multiple* windows simultaneously. A window of size 10 minutes sliding every 1 minute produces windows `[12:00, 12:10)`, `[12:01, 12:11)`, `[12:02, 12:12)`, and so on; an event at 12:05 belongs to all ten windows that cover that instant. Sliding windows are the tool for *smoothed, continuously updated* aggregates: "the average request latency over the last 10 minutes, refreshed every minute" or "the number of failed logins in any 5-minute span." The cost is proportional to the overlap factor (size ÷ slide): a record in the size-10/slide-1 configuration is counted ten times, so the state and computation are roughly ten times that of a tumbling window of the same size. This overlap-driven cost is a real budget item and a common source of surprise when a sliding window is configured with a tiny slide.

A useful mental exercise is to ask, for any given business question, *which window type is implied by the question itself*, because the natural phrasing usually reveals the answer. "How many X per hour?" implies a tumbling window (fixed, non-overlapping periods). "What is the average X over the trailing N minutes, updated continuously?" implies a sliding window (fixed span, frequent refresh). "How long was each user's visit?" or "how many events in each burst of activity?" implies a session window (activity-driven boundaries). When the phrasing does not obviously map to one type, that is often a sign the requirement is under-specified, and clarifying it — "do you want fixed hourly buckets or a rolling average?" — resolves both the ambiguity and the window choice simultaneously. Window selection is thus not an arbitrary implementation detail but a faithful translation of what the stakeholder actually wants.

There is also a category of windows worth naming even though it is less common: the **global window**, which places *all* events into a single, never-ending window and relies entirely on custom triggers and state eviction to produce results. Global windows are the escape hatch for computations that do not fit the fixed-time or session mold — for example, "emit a result every time a per-key count crosses a threshold, regardless of time." They shift the burden of deciding *when* to fire and *what* to retain entirely onto the trigger and state-TTL logic, which makes them powerful but easy to misuse: without a carefully designed trigger and eviction policy, a global window is the fastest route to unbounded state. Most pipelines should reach for tumbling, sliding, or session windows first, and treat the global window as a deliberate, well-understood exception.

A **session window** is fundamentally different: it has *no fixed size or boundaries* and is instead defined by *periods of activity separated by gaps of inactivity*. A session window groups events that arrive within a specified **session gap** of one another and closes the window when no new event arrives for longer than that gap. If the gap is 30 minutes, then a user's clicks form one session as long as consecutive clicks are less than 30 minutes apart; the moment 30 minutes pass with no activity, the session ends, and the next click starts a fresh session. Session windows are *data-driven* rather than clock-driven — their boundaries depend on the actual arrival pattern of events, so different keys have different, dynamically-sized windows. They are the canonical way to model user sessions on a website, bursts of sensor activity, or any "activity followed by silence" pattern. Sessions are also the most complex to implement, because a late event arriving between two existing sessions can *merge* them into one — a subtlety we return to in §5.4.

### 1.7 Watermarks: reasoning about completeness

Watermarks are, for many learners, the single hardest concept in stream processing to grasp intuitively, so it is worth approaching them from several angles until one clicks. One angle: a watermark is the streaming system's *estimate of how far it has caught up in event-time*, a moving "you-are-here" marker on the event-time axis that lags behind the newest data by however cautious the estimate is. Another angle: a watermark is a *promise with a deadline* — "I promise I have seen everything up to time W, and I am willing to act on that promise by finalizing windows before W, accepting that rare violations will be handled as late data." A third angle: a watermark is the mechanism that converts an *inherently unanswerable* question ("is this window complete?") into a *decidably-answerable* one ("has my catch-up marker passed this window's end?"), trading perfect knowledge for a bounded, tunable risk. If one of these framings resonates more than the others, anchor on it; they all describe the same object.

If windows tell you *how to slice* event-time, **watermarks** tell you *when a slice is complete enough to finalize*. A watermark is a special marker injected into the stream that carries a single event-time value `W(t)` and asserts: *"as of this point in the stream, I believe no more events with an event-time earlier than `W(t)` will arrive."* When a watermark with value `W = 12:01:00` flows past a windowing operator, that operator concludes that the window `[12:00, 12:01)` has received all the events it is going to receive, so it can compute and emit that window's final aggregate and then discard the window's state. Watermarks are thus the mechanism that transforms the impossible question "have I seen *all* events for this window?" (unanswerable over an unbounded, out-of-order stream) into the tractable heuristic "has event-time, as tracked by the watermark, advanced past this window's end?"

It bears emphasizing that watermarks are the mechanism by which a streaming system makes *progress* — without them, an event-time pipeline would wait forever, unable to ever conclude that any window is complete, since it can never prove it has seen every event. Watermarks are thus the source of *liveness* in an event-time pipeline: they are the assertions that let results actually be emitted rather than waited on indefinitely. This framing explains why watermark *stalls* (from idle partitions or stuck generators, §8) are so damaging — a stalled watermark is a loss of liveness, freezing all downstream progress even though the pipeline is otherwise healthy. Seeing watermarks as the liveness mechanism, and watermark stalls as liveness failures, connects them to the safety/liveness framing that pervades distributed systems: windows firing correctly is a *safety* property (nothing wrong is emitted), and windows firing *eventually* is a *liveness* property (something is eventually emitted), with watermarks the linchpin of the latter.

The crucial and often-misunderstood point is that **watermarks are a heuristic, not a guarantee**. Because event-time skew is unbounded in the worst case, no watermark can be *both* prompt *and* perfectly correct — there is an irreducible trade-off. A common strategy is **bounded out-of-orderness**: assume events are at most `δ` late (say, 5 seconds), and generate a watermark of `W(t) = (max event-time seen so far) − δ`. This says "I have seen an event at time T, and I assume nothing more than δ older than T will arrive, so I declare event-time to have reached T − δ." The parameter δ is a *policy knob* that directly encodes the latency/completeness trade-off: a large δ makes the watermark lag further behind, so windows fire later (more latency) but capture more out-of-order events (fewer dropped as late); a small δ makes windows fire promptly (low latency) but risks declaring completeness before slow events arrive, causing them to be treated as *late data*. There is no universally correct δ; it is tuned to the observed skew distribution of your specific source.

The interaction between δ and the *shape* of the lateness distribution is worth one more remark, because it reveals when the bounded-out-of-orderness model works well and when it does not. If your source's lateness is *light-tailed* — most events arrive within a small, predictable delay and almost none are wildly late — then a modest δ covers nearly everything and the model works beautifully. If your source's lateness is *heavy-tailed* — most events are prompt but a meaningful fraction are dramatically late (the offline-mobile-device pattern) — then no reasonable δ covers the tail, and you *must* rely on allowed lateness and side outputs for the stragglers rather than trying to inflate δ to cover them. Diagnosing which regime your source is in, by measuring the actual lateness distribution, tells you whether δ alone suffices or whether the late-data machinery must carry more of the load. Applying the light-tailed strategy (large δ) to a heavy-tailed source is a classic mis-tuning that either adds enormous latency or drops the tail.

Watermarks propagate through the dataflow DAG in a specific and important way. A source operator generates watermarks based on its knowledge of the events it emits. As watermarks flow downstream, an operator with *multiple* input streams (a join, or a keyed operator fed by several upstream partitions) must take the **minimum** of the watermarks across all its inputs as its own current watermark — because event-time completeness is only as advanced as the *slowest* input. If nine input partitions have advanced to 12:05 but one straggler is stuck at 12:01, the operator's watermark is 12:01, and no window past that point can safely fire. This "minimum across inputs" rule is why a single slow or *idle* partition can stall the entire pipeline's event-time progress — a partition that receives no data emits no watermark advancement, dragging the minimum down. Production systems address idle partitions with an *idleness timeout* that lets an operator temporarily exclude a silent input from the minimum, trading a small correctness risk for restored liveness.

It is worth building intuition for *how* watermarks get generated in the first place, because the source of the watermark determines its quality. In the simplest and most common case — a source with no external knowledge of completeness — the watermark is *inferred* from the data itself via the bounded-out-of-orderness heuristic (§5.5): the source watches the event-times flowing through and asserts `W = maxSeen − δ`. But some sources can do far better because they have *perfect* information: a Kafka partition read in offset order, where each record's event-time is monotonically non-decreasing within the partition, can emit a *perfect* watermark equal to the last event-time seen, with no slack needed, because it *knows* no earlier event will follow. This "per-partition perfect watermark, minimum across partitions" pattern is how well-designed sources achieve both promptness and correctness — the out-of-orderness lives only in the *interleaving across* partitions, not within each partition, so δ need only cover cross-partition skew. Recognizing when your source can provide perfect per-partition watermarks is a significant optimization, because it lets you shrink δ dramatically.

The interplay between watermarks and partitioning also explains a phenomenon that surprises newcomers: adding more parallelism can *worsen* watermark behavior. When you increase the number of source partitions, you increase the number of inputs whose *minimum* watermark the downstream operator must take, and the probability that at least one partition is momentarily slow or idle rises with the count. So a highly-parallel source is more prone to watermark stalls from a single straggler than a less-parallel one, all else equal. This does not mean you should avoid parallelism — you need it for throughput — but it does mean that watermark liveness (idleness timeouts, straggler mitigation) becomes *more* important, not less, as you scale out. The tension between throughput parallelism and watermark liveness is a real operational balance that large deployments tune carefully.

Watermarks also interact with *joins* in a way that repays careful thought. A stream-stream join over event-time windows must buffer records from both sides until the watermark guarantees no more matching records can arrive, at which point it can emit unmatched records (for an outer join) and evict buffered state. The join's watermark is the minimum across *both* input streams, so a slow side stalls the join's ability to finalize and evict — meaning join state can balloon if one side lags. This is why event-time joins always come with a *join window* bounding how far apart in event-time two records can be and still match: the bound is what lets the watermark eventually clear the buffer and keep join state finite. A join without such a bound is a classic unbounded-state trap (§8).

> **Formal statement.** A watermark `W(t)` is a monotonically non-decreasing function of processing-time whose value is an event-time. Its meaning is the *assertion* (not the guarantee) that all events with event-time ≤ `W(t)` have been observed. A window `[a, b)` is *triggered* to fire when `W(t) ≥ b`. Because the assertion can be violated by an unexpectedly late event, watermarks are paired with a late-data policy (§1.8). Monotonicity matters: a watermark must never go backward, or downstream operators could re-open already-finalized windows into an inconsistent state.

### 1.8 Late data, allowed lateness, and side outputs

Late data is not a rare pathology to be engineered away; it is a *permanent structural feature* of any event-time streaming system, and accepting this is a milestone in streaming maturity. Because the watermark is a heuristic and event-time skew is unbounded, there will *always* be some events that arrive after their watermark — the only questions are how many and how you handle them. A team that treats late data as an exceptional error to be eliminated will chase an impossible goal (a perfectly-correct-and-prompt watermark) and be perpetually surprised; a team that treats late data as expected, measures its volume, and has a deliberate policy (allowed lateness plus side output plus monitoring) will build robust pipelines. The shift from "late data is a bug" to "late data is a first-class input requiring a policy" is one of the most important attitude changes in the whole subject, and the mechanisms below are the vocabulary for expressing that policy.

Because a watermark is a heuristic, some events inevitably arrive *after* the watermark has already passed their window's end — these are **late events**, and every serious streaming system must have a deliberate policy for them. An event is *late* if, when it arrives, the current watermark is already greater than the end of the window the event belongs to; by the watermark's own assertion, that window was supposed to be complete, yet here is a straggler that belongs to it. There are three broad policies, and the right choice depends on how much correctness you are willing to trade for simplicity and bounded state.

The relationship between allowed lateness and *state retention* is direct and worth making explicit as a formula you can reason about: a window's state must be retained from its creation until the watermark exceeds `end + L`, so the total state a windowed operator holds at any instant is proportional to the number of windows whose `end + L` has not yet been passed by the watermark — roughly, the windows spanning an event-time interval of length `L` behind the watermark, times the number of active keys. This makes `L` a direct, quantifiable multiplier on state size, which is why "just set allowed lateness very high to be safe" is not free: it linearly increases retained state and thus memory. The disciplined approach is to set `L` to the smallest value that captures the bulk of realistically-late events (from the measured distribution), accepting the side output for the rare stragglers beyond it, so that state is retained only as long as it is genuinely likely to be useful.

Choosing among the three late-data policies is itself a small design exercise governed by the same latency/correctness/cost tension that pervades the chapter. Dropping is cheapest and lowest-latency but sacrifices completeness — appropriate only when the occasional lost event genuinely does not matter and you have measured that the lost fraction is acceptable. Allowed lateness buys completeness for mildly-late events at the cost of retained state and downstream complexity (handling updates). Side outputs buy completeness for *all* events at the cost of an out-of-band reconciliation path. Most robust production pipelines combine them precisely because no single policy is right for the whole lateness distribution: the bulk of mildly-late events are handled cheaply by a modest allowed lateness, the rare severely-late events are captured by a side output rather than dropped, and the truly-negligible tail (if any) may be dropped with monitoring. Designing the *composite* policy across the lateness distribution, rather than picking one policy globally, is the mark of a mature pipeline.

The first policy is **drop the late event**. This is the default in many systems: once a window has fired and its state discarded, a subsequently-arriving event for that window is simply ignored. Dropping is simple and keeps state strictly bounded (window state lives only until the watermark passes), but it silently loses data, which may be unacceptable for billing, compliance, or any use case where every event must be accounted for. The danger is that dropped-late-data is *invisible* unless you explicitly measure it — a too-tight watermark can quietly discard a meaningful fraction of your events, and you will only discover it if you instrument a counter. This is why measuring the volume of late/dropped events is a non-negotiable operational practice.

The second policy is **allowed lateness**: keep a window's state alive for an extra grace period `L` *beyond* the watermark passing its end, and if a late event arrives within that grace period, *re-fire* the window with an updated result. Under allowed lateness, the window fires once when the watermark first passes its end (the "on-time" firing) and then potentially *again* each time a late event arrives before the grace period `L` expires (the "late firings"), each late firing emitting a corrected, updated aggregate. This gives downstream consumers a fast initial answer plus progressively refined corrections — but it requires the sink and downstream logic to handle *updates* to previously-emitted results (the "How" accumulation-mode question from §1.4: does the new firing replace, accumulate, or retract-and-restate?). Allowed lateness bounds the extra state: the window's state is finally discarded only when the watermark exceeds `window.end + L`, so `L` is a direct knob on the memory-versus-correctness trade-off.

The choice of accumulation mode under allowed lateness deserves its own careful treatment, because it determines whether downstream consumers can even make sense of the corrections. In **accumulating** mode, each late firing emits the *new complete total* for the window (count = 4, replacing the previous count = 3), so the sink must *replace* the prior value — an idempotent upsert keyed by window is the natural fit. In **accumulating-and-retracting** mode, each late firing emits *both* a retraction of the old value (−3) *and* the new value (+4), so a downstream sum-of-windows aggregation stays correct even if it cannot replace in place. In **discarding** mode, each firing emits only the *delta* since the last firing (+1), which is efficient but requires the sink to *add* deltas and is fragile under duplication. The mode you choose must match what your sink can do: a replace-capable sink wants accumulating mode; an append-only downstream aggregation wants retracting mode. Mismatching them — say, emitting deltas to a sink that treats each firing as a replacement — silently corrupts results, which is why the "How" question of the Dataflow Model is not academic but a concrete correctness constraint linking the window operator to its sink.

A frequently-overlooked aspect of late-data handling is that **measuring it is mandatory**, not optional. Because dropped and side-outputted events are invisible in the main result, a pipeline can be quietly discarding a meaningful fraction of its data — 2%, 5%, more — and no one notices until totals are questioned. Every production pipeline should therefore emit metrics for the count of on-time events, late-but-within-lateness events, and too-late-side-output events, and alert if the late fractions exceed expectations. These metrics are also the *feedback signal* for tuning δ and `L`: a rising late fraction means δ is too tight or upstream latency has grown; a side-output volume near zero means `L` might be safely reduced to reclaim state sooner. Without this instrumentation you are flying blind, tuning the most consequential knobs in the pipeline by guesswork.

The third policy is a **side output** (also called a "dead-letter" or "late" stream): route late events that fall outside the allowed-lateness grace period to a *separate* output stream rather than dropping them, so they can be handled by a slower, out-of-band process — logged, reprocessed in batch, or used to trigger a correction. Side outputs are the "don't lose data, but don't gum up the fast path either" compromise: the main pipeline stays low-latency and bounded, while a secondary path ensures no event is silently discarded. In practice, robust pipelines often combine all three: a reasonable allowed lateness `L` for the common case of mildly-late events, a side output for the rare severely-late events, and monitoring on both so operators can tune δ and `L` based on observed reality. We trace this exact flow end-to-end in the worked example of §7b.

### 1.9 Delivery and processing guarantees

The final foundational concept is the *guarantee* a pipeline provides about how many times each event affects the result. A crucial framing before the definitions: these guarantees describe the *net effect on the result*, not the number of times a record physically traverses the network — a distinction that clears up much confusion. A record can be *delivered* multiple times (retried after a timeout) yet *affect the result* exactly once (if the consumer is idempotent); conversely a record delivered once can affect the result zero times (if lost before processing). So when we say "exactly-once," we mean the *observable effect* is as if each event were incorporated once, regardless of the underlying delivery churn. Keeping "delivery count" and "effect count" mentally separate is the key to not being confused by the fact that effectively-once systems cheerfully deliver records more than once under the hood.

The final foundational concept is the *guarantee* a pipeline provides about how many times each event affects the result. There are three classical delivery semantics, and precisely stating which one a pipeline achieves — and where — is essential to reasoning about correctness. These three form a strict hierarchy of *strength* and an inverse hierarchy of *cost*: at-most-once is weakest and cheapest, at-least-once is stronger and costlier, effectively-once is strongest and costliest. Importantly, they are not three arbitrary points but the three *meaningful* combinations of the two binary properties "can it lose data?" and "can it duplicate?" — at-most-once may lose but never duplicates, at-least-once never loses but may duplicate, and effectively-once neither loses nor (in net effect) duplicates. The fourth logical combination, "may both lose and duplicate," is simply the absence of any guarantee and is never a design goal. Understanding the semantics as a small, principled matrix over two properties, rather than as a list of jargon, makes it easy to reason about which one a given mechanism provides.

There are three classical delivery semantics, and precisely stating which one a pipeline achieves — and where — is essential to reasoning about correctness. **At-most-once** means each event is processed zero or one times: on failure, in-flight events may be lost and never reprocessed. It is the weakest and cheapest guarantee (no retries, no dedup, no acknowledgement bookkeeping) and is acceptable only when occasional loss is tolerable, such as sampling metrics. **At-least-once** means each event is processed one or more times: on failure, events are replayed to ensure none is lost, but this replay can cause *duplicates* — the same event processed twice, potentially double-counting in an aggregate. At-least-once is the workhorse default of most messaging systems because it is achievable with acknowledgements and retries, but the duplicates it introduces must be dealt with somewhere.

The choice among these semantics is not merely technical but *economic*, and framing it that way clarifies the decision. Stronger guarantees cost more — in latency (waiting for acknowledgements and checkpoints), in throughput (transactional overhead, alignment pauses), in memory (dedup state, checkpointed state), and in operational complexity (running the checkpointing and transaction machinery correctly). Weaker guarantees are cheaper but push the cost of their imperfection onto someone: at-most-once pushes the cost of lost data onto whoever needed that data; at-least-once pushes the cost of duplicates onto the consumer who must dedup. The right guarantee is therefore the *weakest one whose imperfection your application can genuinely tolerate*, and honestly assessing that tolerance is the crux. Metrics that are sampled and approximate genuinely tolerate at-most-once; many analytics tolerate at-least-once with occasional double-count; but anything involving money, compliance, or user-visible correctness demands effectively-once. Overpaying (effectively-once for a throwaway metric) wastes resources; underpaying (at-least-once for billing) corrupts data. Matching the guarantee to the actual tolerance is a core engineering judgment.

**Exactly-once** means each event affects the result exactly one time — no loss and no duplication — as if every event were processed precisely once despite failures, retries, and replays. This is the gold standard, and it is also the most misunderstood term in all of stream processing. The critical nuance is that *exactly-once is generally impossible to achieve for arbitrary side effects*; you cannot un-send an email or un-charge a credit card, so "exactly-once delivery" to an arbitrary external system is a fiction. What real systems provide is **exactly-once *processing semantics*** — also more honestly called **effectively-once** — which means the *state* of the streaming computation and the *emitted results* reflect each event exactly once, achieved through a combination of at-least-once delivery, deterministic replay, consistent checkpointing of state, and *idempotent or transactional* sinks that absorb the inevitable duplicates so their external effect happens once. The distinction between "exactly-once delivery" (impossible in general) and "exactly-once processing / effectively-once" (achievable) is the single most important clarification in this chapter, and misunderstanding it is misconception #4 in §14.

It is worth being precise about *where* along a pipeline a guarantee applies, because "the pipeline is exactly-once" is almost always an oversimplification. A realistic pipeline has several boundaries — source-to-processor, processor-to-processor, processor-to-state-backend, and processor-to-external-sink — and the guarantee can differ at each. The internal boundaries (processor state, Kafka-to-Kafka) can genuinely achieve exactly-once processing via snapshots or transactions. The *external* sink boundary can only achieve effectively-once *if the sink cooperates* (idempotency or 2PC). And the source boundary requires the source to be *replayable* (rewindable offsets), because a non-replayable source (a UDP feed, say) cannot support any recovery better than at-most-once no matter what the processor does. So the honest statement is never "this pipeline is exactly-once" but rather "this pipeline is effectively-once *from the replayable source through the state to the idempotent sink*," with each qualifier earned by a specific mechanism. Training yourself to speak this precisely prevents the single most common exactly-once misunderstanding.

It is worth pausing to appreciate how much rides on the humble word "replayable" in the first pillar. A replayable source is one you can *rewind* to a past position and re-read the same records in the same order — precisely what a durable, offset-addressable log like Kafka provides and what a fire-and-forget UDP feed does not. Without replayability, a crash means the in-flight records are simply gone, and no amount of downstream cleverness can reconstruct them; the best achievable guarantee collapses to at-most-once. This is why the *choice of source technology* is a correctness decision, not merely a performance one: adopting a replayable log as the ingestion substrate is the foundational commitment that makes every stronger guarantee *possible*. Organizations that put a durable log (Kafka, Pulsar, Kinesis) at the front of their architecture are, whether they articulate it or not, purchasing the option to achieve effectively-once downstream; those that ingest from non-replayable sources have foreclosed that option at the very first step.

There is a subtle but important distinction between **deterministic** and **non-deterministic** processing that affects whether effectively-once is even achievable. The replay-based recovery argument rests on the assumption that reprocessing the same records from a snapshot yields the *same* results — the deterministic state-machine property. But if your processing logic consults *external* mutable state (a database lookup that changes over time), calls a non-deterministic function (a random number, the current wall-clock time, a UUID generator), or depends on the *arrival order* of records that can be reordered on replay, then reprocessing may produce *different* outputs, and effectively-once quietly breaks — the recovered result no longer matches the pre-crash result. This is why streaming best practice discourages non-determinism in processing logic: seed randomness deterministically, use event-time rather than wall-clock time, make enrichment lookups against immutable snapshots, and design logic to be order-independent where possible. Determinism is not a nicety; it is a *precondition* of the whole effectively-once edifice.

The mechanisms that deliver effectively-once fall into two broad families, both of which we examine in detail in §5. The first is **consistent checkpointing via distributed snapshots** — Flink's asynchronous barrier snapshotting, a variant of the Chandy–Lamport algorithm (1985), which periodically captures a globally consistent snapshot of *all* operator state plus the source offsets, so that after a crash the entire pipeline rewinds atomically to a coherent point and replays from there, with the durable state ensuring no double-counting. The second is **transactions** — Kafka Streams' read-process-write transactions, which atomically commit the consumer's input offsets, the processor's state changes, and the producer's output records as a single unit, so that either an entire processing step is visible or none of it is. Both families rely on the same conceptual pillars: *replayable input* (a durable log you can rewind), *deterministic processing* (the state-machine property from §1.3), *consistent state snapshots or transactional atomicity*, and *idempotent or transactional sinks* to make the external world agree with the internal state. Hold these four pillars in mind; they recur constantly.

> **The four pillars of effectively-once, restated for emphasis:** (1) a *replayable source* so lost work can be redone; (2) *deterministic processing* so redoing it yields the same result; (3) a *consistent snapshot or transaction* so state and offsets advance atomically together; and (4) an *idempotent or transactional sink* so duplicates from replay do not double-apply externally. Remove any one pillar and effectively-once collapses into at-least-once — which is why sink idempotency is not optional decoration but a load-bearing requirement.

---

## 2. Why does it matter?

Stream processing matters for a cluster of interlocking reasons — latency, cost, architectural simplification, and its role as the substrate of event-driven systems — but underneath all of them lies a single shift in worldview: the recognition that *data is not a static thing you occasionally query, but a continuous flow you continuously react to*. The traditional database-centric worldview treats data as a lake — a large static body you dip into with queries when you have a question. The streaming worldview treats data as a river — a continuous current from which value is extracted as it flows past, before it drifts downstream and its freshness decays. This is not merely a technical preference; it is a different mental model of what data *is*, and organizations that internalize it build fundamentally more responsive systems. The specific benefits catalogued below all flow from this one shift, so read them as consequences of the river worldview rather than as an unrelated list.

Stream processing matters because the world it models is the world we actually live in: events happen continuously, and the value of acting on them decays with every second of delay. A fraud-detection system that flags a stolen card *ten minutes* after the fraudulent purchase is nearly useless; one that flags it in *fifty milliseconds* can decline the transaction before the goods ship. A recommendation engine that incorporates what you clicked *yesterday* is stale; one that reacts to what you clicked *thirty seconds ago* feels alive. An infrastructure alerting system that tells you a service degraded *at the end of the batch window* has let the outage run for an hour; one that fires on a streaming anomaly detector catches it as it begins. The recurring theme is that **latency is a business quantity**, and for an enormous and growing class of applications, the difference between real-time and after-the-fact is the difference between value and waste. Stream processing exists to compress that latency from hours to milliseconds while preserving correctness.

A concrete way to feel the value of latency is to imagine the same computation at three latencies and ask what each enables. At 24-hour latency, "purchases per product" supports next-day inventory reordering — useful, but reactive. At 5-minute latency, the same metric supports intraday merchandising decisions and catching a viral product while it is still trending — considerably more valuable. At sub-second latency, it supports real-time personalization ("customers viewing this also bought...") and dynamic pricing that responds to demand as it forms. The *computation* is identical across all three; only the latency differs, and the business value grows non-linearly as latency shrinks. This thought experiment — hold the computation fixed and vary the latency — is a useful discipline for deciding how much latency-reduction machinery a given metric justifies, because it forces an explicit judgment about what each latency tier is actually worth rather than assuming faster is always proportionally better.

The urgency of low latency is not uniform across applications, and it is worth cataloguing the spectrum because it clarifies *when* the investment in streaming pays off. Some decisions are *time-critical in the loop*: declining a fraudulent card, serving a personalized ad in a real-time auction, applying a circuit breaker when a service degrades — here the answer must arrive in milliseconds or it is worthless, and only true streaming suffices. Other decisions are *operationally time-sensitive*: alerting an on-call engineer, updating a live dashboard, throttling an abusive client — seconds matter but milliseconds do not, and near-real-time streaming (or fine micro-batching) is ample. Still others are *time-valuable but not time-critical*: refreshing a recommendation model, updating aggregate reports — minutes or hours are fine, and batch may be the wiser, simpler choice. Placing a given problem correctly on this spectrum is the first and most consequential design decision, because it determines whether the substantial machinery of this chapter is *necessary* or merely *fashionable*. Streaming is a powerful tool, but its cost is justified only where latency has genuine, quantifiable value.

The second reason it matters is **cost and freshness at scale**. Re-running a full batch job over the entire dataset every time you want a fresh answer is enormously wasteful: to know "purchases in the last hour," a naive batch approach might re-scan the whole day's log, doing the same work over and over. Incremental stream processing computes each new answer from *only the new data* plus a small amount of retained state, so the marginal cost of freshness is proportional to the rate of new events, not the size of history. This is the same efficiency argument that motivates materialized-view maintenance in databases, and it is why streaming is often *cheaper* than repeated batch for continuously-refreshed results, not merely faster. As data volumes grow, the gap widens: re-scanning a petabyte to update an hourly count is absurd, but folding a few million new events into a running aggregate is trivial.

A related dimension of the cost argument is *resource smoothing*. A batch job that runs once a day must process the entire day's data in one burst, requiring a large cluster provisioned for the peak of that burst and idle the rest of the time — or a long-running job that ties up resources for hours. A streaming pipeline spreads the same total work evenly across the day, processing each event as it arrives, so its resource footprint is smoother and lower-peak. This smoothing can substantially reduce the peak capacity you must provision (and pay for), especially in elastic cloud environments where you pay for peak allocation. The economic comparison between batch and streaming is therefore not only about freshness but about the *shape* of resource consumption over time — bursty and high-peak for batch, smooth and lower-peak for streaming — and for steady event flows the streaming shape is often the more economical, contrary to the intuition that "always-on" must cost more than "occasional."

The third reason is **architectural simplification and unification**. Historically, organizations ran two entirely separate stacks: a batch stack for correct-but-slow historical analytics and a streaming stack for fast-but-approximate real-time views, then struggled to reconcile the two (the Lambda architecture, §4). The modern streaming model — event-time semantics, watermarks, and exactly-once processing — makes it possible to get *both* correctness *and* low latency from a *single* pipeline (the Kappa architecture, §4). Because a bounded dataset is just a stream that ends, the *same* code can reprocess history and process live data, eliminating the notorious problem of keeping two implementations of the same business logic in sync. This unification, championed by the Dataflow Model and realized in Beam and Flink, is not merely elegant; it removes a whole category of "the batch and streaming numbers disagree" incidents that plagued the two-stack era.

A less obvious but increasingly important reason stream processing matters is **observability and operational intelligence** of the systems we build. Modern distributed systems emit torrents of telemetry — logs, metrics, traces, spans — and the value of that telemetry is almost entirely a function of how quickly it can be turned into insight. A streaming pipeline that aggregates error rates, detects anomalies, and correlates traces *as the events arrive* can surface a degradation within seconds, whereas a batch approach would let the incident run until the next scheduled analysis. In this sense stream processing is not merely an application-level tool but a foundational capability of running any large system reliably: the feedback loop that lets operators (and increasingly, automated remediation) react to problems in real time is itself a streaming computation over the system's own event exhaust. The faster and more correct that loop, the more resilient the system it observes.

Stream processing also matters because it enables a fundamentally different *style* of building applications: **reactive** rather than request-driven. In the traditional request/response model, a client asks a question and a server computes the answer synchronously, coupling the two in time and requiring the server to be available exactly when asked. In the reactive model, state changes flow as events, and derived views update themselves continuously in the background, so that when a client asks, the answer is *already computed* and simply read from a materialized view. This inversion — precompute continuously rather than compute on demand — trades some storage and background compute for dramatically lower query latency and looser coupling, and it is the architectural engine behind everything from live-updating dashboards to collaborative applications to recommendation feeds. Stream processing is the machinery that maintains those materialized views correctly and incrementally, which is why it has become central to how responsive modern applications are built.

Finally, stream processing matters because it is the **substrate of event-driven architecture**, which has become the dominant paradigm for building responsive, decoupled, scalable systems. When services communicate by emitting and consuming events on a durable log rather than by synchronous request/response, the log becomes the source of truth, and stream processors become the engines that maintain derived state, materialized views, and reactions. Change-data-capture pipelines stream a database's write-ahead log into downstream systems; microservices publish domain events that other services react to; analytical materialized views are kept fresh by streaming aggregations. In this world, stream processing is not a niche analytics tool — it is the connective tissue of the entire architecture, the mechanism by which a fleet of independent services stays consistent and reactive without tight coupling. Understanding it is therefore foundational to modern distributed systems design, not an optional specialization.

---

## 3. What happens without it?

To appreciate what stream processing buys you, it is instructive to walk through the specific pathologies that arise when you *lack* its core ideas and try to solve real-time problems with cruder tools. The failures are not hypothetical; they are the concrete, recurring incidents that pushed the industry toward the machinery this chapter describes.

Before the specific failures, note a meta-point: the value of studying "what happens without it" is that each streaming concept was *invented in response to a specific pain*, and understanding the pain is the surest way to remember why the concept exists and when it applies. Concepts learned as abstract features are easily forgotten or misapplied; concepts learned as *cures for named diseases* stick, because you recognize the disease when it appears and reach for the cure. The four (now six) failures below are the diseases; the chapter's concepts are the cures. Read this section as the motivation that gives every mechanism its purpose.

**Batch-only latency.** The most obvious failure of a batch-only world is that fresh answers are structurally impossible below the batch cadence. If your pipeline runs nightly, the freshest a number can ever be is "as of last midnight," and no amount of hardware fixes that — the latency floor is the batch interval itself. Shrinking the interval (micro-batching every few minutes) reduces but never eliminates the floor and drives up overhead, because each mini-batch pays fixed startup and coordination costs. The business consequences are direct: fraud runs unchecked until the next batch, dashboards show yesterday's reality, and alerts arrive after the incident is over. Stream processing removes the floor by computing incrementally as events arrive, decoupling answer-freshness from any fixed schedule.

It is worth quantifying just how bad the batch-only latency floor can be in practice, because the abstract "latency floor" undersells the operational reality. Consider a "daily" batch pipeline: an event that occurs at 12:01 AM on Monday is not processed until Monday's batch runs — typically overnight *Tuesday*, after Monday is complete — so the result reflecting that event does not appear until Wednesday morning, nearly 48 hours after the event. Even an "hourly" batch has a floor closer to 2 hours than 1, once you account for the batch not starting until the hour is complete plus the batch's own runtime. For anything where staleness has a cost — a fraud window, an inventory count driving purchasing decisions, an alert — this multi-hour-to-multi-day lag is not a minor inconvenience but a fundamental unfitness for purpose. The batch floor is worse than it first appears, and that gap between "the interval" and "the actual end-to-end lag" is a common source of disappointment when teams try to make batch "near real-time" by shrinking the interval.

**Incorrect results under reordering.** Suppose you dodge the latency problem with a naive real-time approach that buckets events by *arrival* time (processing-time) rather than event-time. The moment your data arrives out of order — which, as §1.5 established, is the *normal* state of any distributed source — your aggregates become wrong. A purchase that happened at 2:59 PM but arrived at 3:04 PM is counted in the wrong hour; a sliding average is skewed by events that "teleported" across window boundaries; a sessionization that relies on arrival order splits or merges sessions incorrectly. These errors are insidious because the pipeline does not crash or complain — it cheerfully produces plausible-looking but wrong numbers. Without event-time semantics and watermarks, there is simply no principled way to attribute an event to the time it actually occurred, so any time-based aggregate is at the mercy of network jitter. This is the failure that event-time processing exists to prevent.

**Silent data loss from at-most-once shortcuts.** A tempting shortcut in a naive real-time system is to skip acknowledgements and retries entirely — fire events into the processor and move on — which yields at-most-once delivery. Under normal operation this looks fine, but the first time a processor restarts, a network blip occurs, or a buffer overflows, the in-flight events are simply gone, and because nothing tracked them, no one knows they were lost. The loss is *invisible*: totals are quietly low, and there is no error, no gap marker, nothing to alert on. For metrics where sampling is acceptable this is tolerable, but for anything where every event matters it is a silent corruption that erodes trust the moment it is discovered. This is the failure that at-least-once delivery (acknowledgements plus retries plus a replayable source) exists to prevent, and it is why serious pipelines never rely on at-most-once for data that matters.

**Duplicates on replay.** Now suppose you build a real-time aggregator with at-least-once delivery (the pragmatic default) but *without* idempotent sinks or consistent checkpointing. Everything works fine until the first crash. On recovery, the system replays the events it had not confirmed as processed — correctly ensuring nothing is lost — but because your counter is not idempotent and your state was not checkpointed atomically with your offsets, the replayed events are counted *again*. Your revenue total is inflated, your event counts are wrong, and worst of all the corruption is permanent and silent: there is no error, just a number that is quietly too high. Every crash makes it worse. Without the exactly-once machinery — consistent snapshots or transactions plus idempotent/transactional sinks — at-least-once delivery *guarantees* eventual double-counting, because crashes are not rare events but certainties over a long-running pipeline. This is the failure that checkpointing and transactional sinks exist to prevent.

**Loss of ordering guarantees within a key.** A more subtle failure of ad-hoc real-time approaches is the loss of *per-key ordering*, which many computations quietly depend on. Consider maintaining a per-account balance by applying deposit and withdrawal events: if these events for a single account are processed out of order — because they were spread across partitions, or because a naive fan-out to worker goroutines reordered them — the balance can transiently or permanently go wrong (a withdrawal applied before its deposit could trip an overdraft check that should never have fired). Correct stream processing preserves order *within a partition/key* precisely so that stateful per-key logic sees events in a consistent order, and it achieves this by routing all of a key's events through a single ordered path. An ad-hoc approach that shards a key's events across parallel workers for throughput, without preserving per-key order, silently breaks any order-dependent computation. This is the failure that keyed partitioning with in-order per-partition delivery exists to prevent, and it is why "just add more workers" is not a safe way to scale a stateful stream.

**Unbounded state.** Finally, suppose you build a stateful aggregator — say, a per-user running count — without any notion of windows, watermarks, or state TTL. For a while it works. But state grows with the number of distinct keys, and in the real world keys are often unbounded: new users, new session IDs, new device fingerprints arrive forever, and old ones go quiet but are never cleaned up. Over days or weeks, the state grows without limit until the process exhausts memory and crashes, then crashes again on restart because the restored state is still too large. This "state leak" is one of the most common and most painful streaming production failures, and it is a direct consequence of lacking a discipline for *bounding* state — window expiry driven by watermarks, or explicit TTL on idle keys. Without a principled way to forget, an unbounded stream inevitably produces unbounded state, and unbounded state inevitably kills the process. This is the failure that window expiry and state TTL exist to prevent.

There is a fifth, more insidious failure that emerges specifically from the *Lambda-era* attempt to bolt a fast approximate layer onto a slow correct one: **the two systems disagree, and no one can tell which is right.** When the same business logic is implemented twice — once in a batch job for correctness and once in a streaming job for speed — the two implementations inevitably drift. A subtle difference in how each handles a null value, a timezone, a late event, or a deduplication rule produces divergent numbers, and because both are "official," downstream consumers get conflicting answers and lose trust in the data entirely. Reconciling the two becomes a perpetual, thankless engineering tax, and the drift is often silent until a stakeholder notices the dashboard and the report disagree by 3%. This failure mode is precisely what motivated the Kappa architecture (§4): if a single streaming implementation can be *both* fast *and* correct, the entire class of "the two layers disagree" incidents vanishes. The pain of dual-implementation drift is one of the strongest practical arguments for the event-time-plus-effectively-once machinery that makes single-pipeline correctness achievable.

A sixth failure worth naming is **the silent correctness regression under load.** A streaming pipeline that behaves perfectly in testing and light production can begin producing subtly wrong results when traffic spikes, precisely because higher load increases queueing, widens event-time skew, and pushes more events past a watermark that was tuned for lighter conditions. The pipeline does not crash — it just starts dropping or side-outputting a larger fraction of events, and its totals quietly sag. Because the regression is proportional to load and invisible without late-event metrics, it can persist through an entire peak season undetected. This failure is the direct consequence of treating watermark and lateness parameters as static rather than as quantities that must be validated against the *actual* skew distribution under *peak* load — and it is why the monitoring emphasized throughout this chapter is not optional polish but a core correctness mechanism.

Taken together, these failures — latency floors, reordering errors, replay duplicates, unbounded state, dual-implementation drift, and load-induced regressions — are not independent quirks but the *predictable* consequences of attacking an unbounded, out-of-order, failure-prone stream with tools designed for bounded, ordered, reliable data. Each of the core concepts in §1 is precisely the antidote to one of these failures, which is why they are not optional refinements but the irreducible core of the discipline.

---

## 4. Side-by-side comparison

The following tables crystallize the distinctions that the prose has developed. Read them not as isolated fact sheets but as decision aids: each row is a lever you will actually pull when designing a real pipeline. A caution before diving in: comparison tables necessarily flatten nuance into cells, and the real decisions always depend on context the table cannot capture — your latency budget, your team's operational maturity, the systems you already run, the correctness your domain demands. Use the tables to *frame* the trade-offs and to remember the axes that matter, then reason about your specific situation in prose. A table tells you *what* the dimensions are; only judgment tells you *where on each dimension your problem sits*.

It is also worth noting that these dimensions are not independent — they interact, sometimes surprisingly. Choosing event-time (Table 4.2) commits you to watermarks, which commits you to a late-data policy (Table 4.3's session-merge complexity is amplified under event-time), which interacts with your guarantee choice (Table 4.4's effectively-once needs replay-stable event-time). Choosing a streaming engine (Table 4.6) constrains which architecture (Table 4.5) is practical. The tables are best read *together*, tracing how a decision in one cascades into the others, rather than as a menu from which to pick each cell independently. This cascading interdependence is exactly why streaming design rewards holistic reasoning over checklist-following.



**Table 4.1 — Batch versus stream processing.**

| Dimension | Batch processing | Stream processing |
|---|---|---|
| Input data | Bounded, complete, static | Unbounded, continuous, growing |
| Latency | High (minutes to hours) | Low (milliseconds to seconds) |
| Completeness | Full dataset available up front | Never complete; use watermarks |
| Passes over data | Multiple passes possible | Typically single pass per record |
| Ordering | Can sort before processing | Arrives out of order; must handle |
| State | Recomputed from scratch each run | Maintained incrementally, checkpointed |
| Failure recovery | Re-run the job | Restore snapshot + replay from offset |
| Cost of freshness | Re-scan whole dataset | Proportional to new-event rate |
| Typical use | Nightly reports, ETL, training | Fraud, alerting, live dashboards, CDC |

**Table 4.2 — Event-time versus processing-time versus ingestion-time.**

| Property | Event-time | Ingestion-time | Processing-time |
|---|---|---|---|
| Source of timestamp | Producing device/app | Source operator on entry | Operator's wall clock now |
| Reflects reality? | Yes — when it truly happened | Approximately (entry to system) | No — when it happened to arrive |
| Deterministic on replay? | Yes | Mostly (fixed at entry) | No — depends on timing |
| Needs watermarks? | Yes | Yes (simpler) | No |
| Latency | Higher (waits for watermark) | Medium | Lowest (no waiting) |
| Correct under reordering? | Yes | Partially | No |
| Best for | Analytics, billing, fraud, SLAs | Coarse event-time approximation | Pipeline throughput/lag metrics |

**Table 4.3 — Tumbling versus sliding versus session windows.**

| Property | Tumbling | Sliding | Session |
|---|---|---|---|
| Size | Fixed | Fixed | Variable (data-driven) |
| Overlap | None | Yes (size > slide) | None (gap-separated) |
| Records per window | Each event in exactly one | Each event in size/slide windows | Each event in exactly one session |
| Boundaries | Aligned, fixed grid | Aligned grid, overlapping | Dynamic, depend on activity |
| State cost | Lowest | Higher (× overlap factor) | Medium; can merge |
| Merges on late data? | No | No | Yes — sessions may merge |
| Canonical use | Per-hour reports | Rolling averages | User sessions, activity bursts |

**Table 4.4 — Delivery / processing guarantees.**

| Guarantee | Loss? | Duplicates? | Cost/complexity | How achieved | Typical use |
|---|---|---|---|---|---|
| At-most-once | Possible | No | Lowest | Fire-and-forget, no retry | Sampled metrics, best-effort |
| At-least-once | No | Possible | Medium | Acks + retries + replay | Default messaging; needs dedup |
| Exactly-once (delivery) | — | — | Impossible in general | N/A for arbitrary side effects | (a common misnomer) |
| Effectively-once (processing) | No | No net effect | Highest | Snapshots/txns + idempotent sinks | Billing, counting, fraud |

**Table 4.5 — Lambda versus Kappa architecture.**

| Dimension | Lambda | Kappa |
|---|---|---|
| Pipelines | Two: batch + speed layers | One: streaming only |
| Code paths | Duplicated logic (batch + stream) | Single codebase |
| Correctness source | Batch layer recomputes truth | Streaming with event-time + exactly-once |
| Reprocessing | Re-run batch job | Replay the log from the beginning |
| Operational burden | High (keep two in sync) | Lower (one system) |
| Prerequisite | Tolerates dual maintenance | Durable, replayable log; event-time engine |
| Best when | Legacy batch is authoritative | Streaming engine is mature enough for truth |

**Table 4.6 — Flink versus Kafka Streams versus Spark Structured Streaming.**

| Dimension | Apache Flink | Kafka Streams | Spark Structured Streaming |
|---|---|---|---|
| Execution model | True streaming (record-at-a-time) | True streaming (library) | Micro-batch (+ continuous mode) |
| Deployment | Cluster (JobManager/TaskManagers) | Embedded library in your app | Cluster (driver/executors) |
| State backend | Heap / RocksDB + checkpoints | RocksDB + changelog topics | State store + checkpoint to DFS |
| Exactly-once | Barrier snapshots (Chandy–Lamport) | Kafka transactions (read-proc-write) | Checkpoint + idempotent/txn sinks |
| Event-time & watermarks | First-class, rich | First-class | First-class |
| Source coupling | Many sources | Kafka-only | Many sources |
| Latency | Very low | Very low | Higher (batch interval) |
| Best fit | Complex stateful streaming at scale | Kafka-centric apps, microservices | Unified batch+stream on Spark |

These comparisons will recur implicitly throughout the rest of the chapter. In particular, Table 4.4 is the one to internalize most deeply: almost every design conversation about a streaming pipeline eventually reduces to "which guarantee do we need here, and what does it cost?" — and the honest answer for correctness-critical work is nearly always *effectively-once*, achieved by the four-pillar recipe rather than by wishing for true exactly-once delivery.

---

## 5. How it works — step by step

This section builds the machinery incrementally through a series of worked examples. The examples are ordered deliberately: they start with the plumbing (a bounded, backpressured pipeline), add the temporal logic (window assignment for each window type), add the completeness reasoning (watermark generation and late-data handling), and culminate in the fault-tolerance machinery (checkpointing, transactions, idempotent sinks, state backends). This progression mirrors how you would actually build a stream processor from scratch — you cannot reason about late data before you have windows, and you cannot reason about exactly-once before you have a pipeline to make exactly-once. Read them in order, and notice how each example assumes the ones before it, so that by the end the pieces have assembled into the complete effectively-once pipeline that §7 presents whole.

This section builds the machinery incrementally through a series of worked examples. The code is idiomatic Go: channels for stream stages, bounded buffers for backpressure, `context.Context` for cancellation, and no unbounded goroutine spawning — in keeping with the project's engineering conventions. The prose around each example does the real teaching; the code is a concrete anchor, not the lesson itself.

### 5.1 A source → map → keyBy → window → sink pipeline with backpressure

This first example establishes the skeleton on which everything else hangs, so it is worth reading slowly even though it contains no windowing or watermark logic yet. Everything sophisticated in later examples — window assignment, watermark generation, late-data handling, checkpointing — is inserted *into* stages of this pipeline shape, so a solid grasp of the skeleton makes the later additions feel like natural extensions rather than new constructs. The skeleton also embodies, in its plainest form, the project's core concurrency conventions: bounded channels for backpressure, `context` for cancellation, one goroutine per operator, and partitioning for lock-free state. If you internalize how these conventions manifest in this simple pipeline, you will recognize them throughout the more elaborate examples.

The foundational shape of every stream processor is a *pipeline of stages connected by channels*, where each stage is a goroutine consuming from an input channel and producing to an output channel. The channels are **bounded** (they have a fixed capacity), and this bound is not a mere implementation detail — it is the mechanism of **backpressure**. When a downstream stage is slow, its input channel fills up; once full, the upstream stage's send *blocks*, which in turn causes *its* input to fill, and the blocking propagates all the way back to the source, which slows its ingestion. Backpressure is thus an emergent, self-regulating property of bounded channels: the whole pipeline naturally throttles itself to the speed of its slowest stage, with no explicit rate-limiting code, and — crucially — with *bounded memory*, because nothing can buffer without limit. An unbounded channel would let a fast source pile up gigabytes of records ahead of a slow sink until memory is exhausted; the bound is what prevents this.

The `map` stage in the pipeline represents the broad family of *stateless* transformations, and it is worth appreciating how much of real pipeline work is stateless even though the interesting difficulty lives in the stateful parts. Parsing raw bytes into structured events, filtering out malformed or irrelevant records, projecting out unneeded fields, enriching each event with a lookup, reshaping formats — all of this is stateless per-record work that dominates the *volume* of pipeline code even if it does not dominate the *conceptual* difficulty. Stateless stages are a joy operationally: they parallelize freely (no partitioning constraint), recover trivially (no state to restore), and rescale without state redistribution. A good architectural instinct is to push as much work as possible into stateless stages and to keep the stateful stages as small and focused as possible, because state is where all the operational cost and risk concentrate. Minimizing the stateful surface area is a recurring best practice.

The keying stage (`keyBy`) is the point at which the stream is partitioned so that all records for a given key are routed to the same downstream instance holding that key's state. In a single-process Go pipeline we model this by hashing the key to select one of N downstream channels, each consumed by a dedicated windowing goroutine. This is a faithful miniature of what Flink does across machines: the hash of the key determines the partition, the partition determines which parallel operator instance handles the record, and that instance owns the state for those keys exclusively — so no two goroutines ever touch the same key's state, eliminating races by *construction* rather than by locking.

```go
// Package pipeline sketches a bounded, backpressured source→map→keyBy→window→sink
// dataflow. Channels are the edges; goroutines are the operators. All buffers are
// bounded so a slow sink applies backpressure all the way back to the source.
package pipeline

import (
	"context"
	"hash/fnv"
)

type Event struct {
	Key       string
	Value     int
	EventTime int64 // milliseconds since epoch (event-time, not wall clock)
}

// source emits events into a bounded channel until ctx is cancelled or in ends.
func source(ctx context.Context, in <-chan Event, out chan<- Event) {
	defer close(out)
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-in:
			if !ok {
				return
			}
			select {
			case out <- e: // blocks when out is full -> backpressure
			case <-ctx.Done():
				return
			}
		}
	}
}

// mapStage applies a stateless transform; here it normalizes Value.
func mapStage(ctx context.Context, in <-chan Event, out chan<- Event) {
	defer close(out)
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-in:
			if !ok {
				return
			}
			e.Value *= 1 // placeholder transform; stateless, race-free
			select {
			case out <- e:
			case <-ctx.Done():
				return
			}
		}
	}
}

// keyBy fans records out to one of n partitions by hashing the key. Each partition
// is owned by exactly one downstream goroutine, so per-key state needs no locking.
func keyBy(ctx context.Context, in <-chan Event, partitions []chan Event) {
	defer func() {
		for _, p := range partitions {
			close(p)
		}
	}()
	n := uint32(len(partitions))
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-in:
			if !ok {
				return
			}
			h := fnv.New32a()
			_, _ = h.Write([]byte(e.Key))
			idx := h.Sum32() % n
			select {
			case partitions[idx] <- e:
			case <-ctx.Done():
				return
			}
		}
	}
}
```

Before examining the code's disciplined choices, it is worth articulating *why channels are the right primitive* for modeling a dataflow in Go, because the mapping is unusually clean. A stream edge in a dataflow DAG is a FIFO conduit carrying records from one operator to the next, with a bounded capacity that provides backpressure — and a buffered Go channel is *exactly* that: a FIFO conduit with a fixed capacity whose send blocks when full. An operator is a unit of computation that consumes from its inputs and produces to its outputs — and a goroutine looping over `<-in` and sending to `out` is *exactly* that. The end-of-stream signal that tells a downstream operator "no more records are coming" maps to closing the channel and the comma-ok idiom. This near-perfect correspondence is why Go is such a pleasant language for prototyping stream processors: the language's concurrency primitives were designed around the same CSP (Communicating Sequential Processes) model that dataflow embodies, so the mental model and the code converge rather than fight each other.

The bounded capacity deserves one more emphasis because it is the crux of memory safety. In a real distributed stream processor the "channel" between operators is often a network buffer or an in-memory queue, and if that buffer were unbounded, a burst of input or a slow downstream operator would cause it to grow until the process is killed by the out-of-memory reaper — the classic unbounded-buffer failure the project's conventions forbid. Bounding the buffer converts a *memory* problem into a *latency* problem: instead of buffering without limit, the pipeline slows down (backpressure propagates), which is almost always the preferable failure mode because a slow pipeline recovers when load subsides, whereas a crashed one does not. The single line where a channel's capacity is chosen is therefore one of the most consequential in the whole program, encoding the trade-off between throughput smoothing (larger buffers absorb bursts) and memory footprint plus backpressure responsiveness (smaller buffers react faster and use less memory).

Notice several disciplined choices in the code above that reflect the project's conventions. Every blocking send is wrapped in a `select` that also watches `ctx.Done()`, so cancellation is prompt and no goroutine leaks by blocking forever on a full channel after the consumer has gone away. Every stage `defer`-closes its output channel so downstream stages observe a clean end-of-stream via the `ok` idiom. And the `keyBy` stage uses a stable hash so that a given key deterministically maps to the same partition every run — determinism that is essential for the replay-based recovery discussed later. The bounded capacity of the channels (set where they are created) is the single knob controlling how much in-flight buffering the pipeline tolerates before backpressure kicks in.

### 5.2 Tumbling-window assignment

With records now routed to per-key windowing goroutines, the windowing stage must assign each record to its window and accumulate. Window assignment — deciding which window(s) each event belongs to — is the first genuinely stateful operation in the pipeline, and its efficiency matters because it runs on every single event. The three window types differ dramatically in assignment cost: tumbling is O(1) (one division), sliding is O(w/s) (one accumulator per overlapping window), and session is O(log n) or worse (finding and merging overlapping sessions). This cost hierarchy directly informs window choice at high throughput: if you are processing millions of events per second, the per-event assignment cost is multiplied by that rate, so a sliding window with a large overlap factor or a session window with many open sessions per key can become a bottleneck that a tumbling window would not. The assignment logic below for each type makes these costs concrete, and keeping the per-event cost in mind is part of choosing windows responsibly rather than by default.

For a **tumbling** window of size `w` milliseconds, assignment is pure arithmetic: the window that contains event-time τ starts at `⌊τ / w⌋ · w` and ends at `start + w`, giving the half-open interval `[start, end)`. Because every event belongs to exactly one tumbling window, the operator keeps a map from `windowStart → accumulator` and folds each event into the correct bucket. The state for a window is retained only until the watermark passes its end (§5.5), at which point it is emitted and deleted — this is what keeps tumbling-window state bounded even over an unbounded stream. This deletion-on-fire behavior is the concrete answer to "what bounds tumbling-window state?": at any instant, the operator holds accumulators only for windows the watermark has not yet passed (plus any within allowed lateness), which is a bounded set proportional to the event-time range currently in flight times the number of active keys — not the whole history. It is the marriage of windowing (which scopes state to finite intervals) and watermarks (which decide when an interval's state can be released) that jointly bounds the state, and this is why the two concepts are inseparable partners rather than independent features.

```go
// windowStart returns the start of the tumbling window of size w (ms) containing t.
func windowStart(t, w int64) int64 { return (t / w) * w }

// tumbling accumulates per-window sums keyed by window start. Bounded because
// windows are emitted and deleted once the watermark passes their end (see 5.5).
type tumbling struct {
	size int64
	acc  map[int64]int // windowStart -> running sum
}

func newTumbling(sizeMillis int64) *tumbling {
	return &tumbling{size: sizeMillis, acc: make(map[int64]int)}
}

func (t *tumbling) add(e Event) {
	ws := windowStart(e.EventTime, t.size)
	t.acc[ws] += e.Value
}
```

A worked numerical example makes the arithmetic concrete. Suppose `w = 60000` (one-minute windows in milliseconds) and an event arrives with `τ = 3_725_000` (which is 62 minutes and 5 seconds after the epoch, for illustration). Then `windowStart = ⌊3_725_000 / 60_000⌋ × 60_000 = 62 × 60_000 = 3_720_000`, and the window is `[3_720_000, 3_780_000)` — the 62nd minute. Any event with `τ` in that half-open interval, whether it arrives early, on time, or late, is deterministically assigned to that same window by the same arithmetic, which is precisely the *determinism* that makes replay reproduce identical windowing. Contrast this with a processing-time approach, where the same event would be assigned to whichever minute it *happened to arrive* — a value that differs between the original run and any replay. The integer-division assignment is thus not just fast; it is the concrete mechanism by which event-time windowing achieves replay-stability.

The elegance of tumbling assignment is that it requires *no search and no comparison* — a single integer division locates the window in O(1). This is why tumbling windows are the cheapest window type and the right default whenever your reporting cadence is a fixed, non-overlapping interval. The `offset` parameter mentioned in §1.6 (`⌊(τ − o)/w⌋·w + o`) shifts the grid so that, for example, daily windows can align to a particular timezone's midnight rather than UTC midnight; it changes nothing about the O(1) cost.

### 5.3 Sliding-window assignment

A **sliding** window of size `w` advancing by slide `s` assigns each event to *every* window whose interval covers the event's timestamp — there are `⌈w / s⌉` such windows. Assignment therefore emits the event into multiple accumulators. The set of windows covering τ can be enumerated by finding the latest window start that is ≤ τ and walking backward by `s` until the window no longer covers τ. This multiplicity is the source of the sliding window's higher state and compute cost: with `w=10min, s=1min`, each event lands in ten accumulators, so both memory and per-event work are roughly ten times a tumbling window of the same size.

```go
// slidingWindows returns the starts of all size-w, slide-s windows covering t.
func slidingWindows(t, w, s int64) []int64 {
	// Latest window start <= t, aligned to the slide grid.
	last := (t / s) * s
	var starts []int64
	for ws := last; ws > t-w; ws -= s {
		if ws <= t && t < ws+w {
			starts = append(starts, ws)
		}
	}
	return starts
}
```

There is a clever optimization for sliding-window aggregation that is worth knowing because it turns the naive per-window cost into something far cheaper for a large class of aggregations. Rather than maintaining `w/s` overlapping accumulators and re-summing, you can maintain fine-grained *panes* (sub-windows of size `s`, the slide) and compute each sliding window as the combination of the `w/s` panes it spans. Because adjacent sliding windows share all but one pane, updating them as time advances means dropping the oldest pane and adding the newest — an incremental update rather than a full recomputation. This "paned" or "slicing" technique works for aggregations that are *associative* (sums, counts, min/max), reducing the effective cost dramatically. Not all aggregations decompose this way (medians and exact distinct-counts do not, though approximate sketches often do), so knowing which of your aggregations are pane-decomposable is a useful piece of streaming craft that can rescue an otherwise-expensive sliding-window job.

The judgment call with sliding windows is the *overlap factor* `w/s`. A large factor gives a very smooth, frequently-updated aggregate but multiplies cost; a factor of 1 degenerates into a tumbling window. When someone configures a 24-hour window sliding every minute (overlap factor 1440), they have — perhaps unknowingly — asked the system to keep every event in 1440 accumulators, which is a common cause of unexpected memory blowups. The lesson is to treat `w/s` as an explicit cost budget, not an afterthought.

### 5.4 Session-window assignment with a gap, and merging

Session windows model a phenomenon so common in human and machine behavior — bursts of activity punctuated by quiet — that they merit their own careful treatment despite their complexity. Think of how you actually use a website: a flurry of clicks over a few minutes, then nothing for an hour, then another flurry. Neither a fixed hourly bucket nor a rolling average captures "that was two distinct visits"; only a gap-based session does. The same pattern appears in IoT sensors that report during events and sleep otherwise, in trading activity clustered around news, and in log lines that cluster around incidents. Session windows are the tool purpose-built for "group the activity, split on the silence," and their data-driven boundaries are exactly what make them fit these irregular patterns that fixed grids cannot. The implementation cost — merging — is the price of that expressive fit, and it is usually worth paying when the phenomenon is genuinely session-shaped.

A **session** window is defined by a gap `g`: events belong to the same session as long as consecutive events are less than `g` apart in event-time. Unlike tumbling and sliding windows, session boundaries are *data-driven* and only known after the fact, which introduces a unique complication: **merging**. Each incoming event provisionally creates a session `[τ, τ + g)`; if this provisional session overlaps existing sessions for the same key, they must all be merged into a single session spanning the union. Because events arrive out of order, an event that lands *between* two previously-separate sessions can bridge them, forcing a merge — so session state must support combining accumulators, not just adding to one.

```go
// session is a per-key set of open sessions. Each add may merge overlapping
// sessions into one. gap is the max inactivity (ms) that keeps a session alive.
type sessionWin struct {
	start, end int64
	sum        int
}

type session struct {
	gap  int64
	open []sessionWin // kept sorted by start; small per active key
}

func (s *session) add(e Event) {
	cand := sessionWin{start: e.EventTime, end: e.EventTime + s.gap, sum: e.Value}
	merged := []sessionWin{}
	for _, w := range s.open {
		// Overlap (with gap tolerance) -> merge into cand.
		if w.start <= cand.end && cand.start <= w.end {
			if w.start < cand.start {
				cand.start = w.start
			}
			if w.end > cand.end {
				cand.end = w.end
			}
			cand.sum += w.sum
		} else {
			merged = append(merged, w)
		}
	}
	merged = append(merged, cand)
	s.open = merged
}
```

Session windows also interact with allowed lateness in a uniquely tricky way that is worth flagging: because a late event can *merge* previously-fired sessions, a late firing may need to *retract* two separately-emitted session results and emit one merged result in their place. This is why session windows, more than any other type, benefit from an accumulation mode that supports retraction (§5.6), and why session sinks must be prepared not just to update a value but to *combine* two prior results into one. A sink that can only upsert individual session results, without the ability to retract-and-merge, will leave orphaned entries for the sessions that got merged away. Handling session merges correctly all the way through to the sink is one of the more advanced challenges in streaming, and it is a good stress test of whether a pipeline's late-data and accumulation machinery is truly complete rather than merely handling the simple tumbling-window case.

A concrete merging scenario illuminates why sessions demand mergeable accumulators. Suppose the gap is `g = 300` (units) and, for one key, two sessions already exist: `S1 = [100, 500)` with sum 10, and `S2 = [900, 1300)` with sum 20 — separated because the 400-unit gap between 500 and 900 exceeds `g`. Now a late event arrives at `τ = 600`, creating a provisional session `[600, 900)`. This provisional session *touches* `S1` (since `S1.end = 500` and `600 ≤ 500 + g`? actually the overlap test with gap tolerance bridges them) and *touches* `S2` (since `S2.start = 900` and `900 ≤ 600 + g = 900`), so it bridges the previously-separate `S1` and `S2` into a single merged session `[100, 1300)` with sum `10 + 20 + 1 = 31`. A single late event has retroactively merged two sessions into one — which is impossible to express without an accumulator that supports *combining*, not just *adding*. This is the defining complication of session windows and the reason they cannot be finalized eagerly: any not-yet-seen in-window event might still trigger a merge.

Session merging is why sessions are the most intricate window type and why systems like Flink implement dedicated *merging window* machinery. The correctness subtlety is that a late event can retroactively reshape session boundaries, which means a session cannot be finalized until the watermark has passed `session.end` for a session that *cannot* be extended or merged by any future in-order event — i.e., once the watermark exceeds the session's end plus the gap's implications. Sessions also illustrate a broader principle about *data-driven* versus *time-driven* structure. Tumbling and sliding windows impose a *predetermined* grid on the stream — the windows exist independent of the data, and events merely fall into them. Sessions instead let the *data define the structure* — the windows do not exist until events create them, and their boundaries shift as more events (including late ones) arrive. This data-driven flexibility is exactly what makes sessions the right model for genuinely irregular phenomena like human activity, but it is also what makes them stateful in a more demanding way: the operator must retain enough information to reshape and merge windows retroactively, which fixed-grid windows never need. Whenever a requirement says "group things that happen close together, with the grouping determined by the gaps," you are in session territory, and you should expect the extra complexity of merging as the price of that expressiveness.

Session windows are the clearest illustration of why event-time, watermarks, and windowing are inseparable: the window's very shape depends on completeness reasoning that only watermarks can provide.

### 5.5 Watermark generation with bounded out-of-orderness

A watermark generator observes the event-times flowing through it and periodically emits a watermark asserting how far event-time has advanced. Where the generator *sits* in the pipeline matters: the earlier (closer to the source) it observes event-times, the more accurate its assertion, because it sees the events before any downstream reordering or dropping. This is why watermark generation is typically attached at or very near the source, often per-partition, so that each partition's watermark reflects that partition's actual event-time frontier. Placing watermark generation too late — after several stages of transformation and shuffling — risks the generator seeing a reordered or filtered view of event-times, producing a less accurate watermark. The general principle is "assign timestamps and generate watermarks as early as possible," close to the ground truth of when events happened, before the pipeline's own machinations obscure it.

A watermark generator observes the event-times flowing through it and periodically emits a watermark asserting how far event-time has advanced. The **bounded out-of-orderness** strategy tracks the maximum event-time seen so far and subtracts a fixed slack `δ`: `W = maxSeen − δ`. This encodes the assumption "events may be up to δ out of order, but no more." The watermark must be **monotonic** — it may only increase — so the generator clamps it to never go backward even if a temporary lull would otherwise lower `maxSeen − δ`. Watermarks are typically interleaved into the record stream as a distinct kind of element so that downstream operators receive them in-band and in order relative to the data.

```go
// Elem is either a data event or a watermark flowing through the same channel.
type Elem struct {
	Ev     Event
	IsWM   bool
	WMTime int64
}

// watermarkGen emits a watermark every `every` data records using
// W = maxEventTime - delta, clamped monotonic. delta = bounded out-of-orderness.
func watermarkGen(ctx context.Context, in <-chan Event, out chan<- Elem, delta, every int64) {
	defer close(out)
	var maxSeen, lastWM int64 = 0, -1 << 62
	var count int64
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-in:
			if !ok {
				return
			}
			if e.EventTime > maxSeen {
				maxSeen = e.EventTime
			}
			out <- Elem{Ev: e}
			if count++; count%every == 0 {
				wm := maxSeen - delta
				if wm > lastWM { // enforce monotonicity
					lastWM = wm
					out <- Elem{IsWM: true, WMTime: wm}
				}
			}
		}
	}
}
```

The frequency of watermark emission is a secondary but real tuning parameter, distinct from δ. Emitting a watermark on *every* record maximizes promptness — windows fire the instant event-time crosses their end — but adds per-record overhead and floods downstream operators with watermark elements to process. Emitting a watermark only periodically (every N records, or every few hundred milliseconds of processing-time) amortizes that overhead at the cost of a small delay in window firing, since a window whose end was crossed just after the last watermark waits until the next one. The example above uses "every N records," which is simple but can stall if the stream goes quiet (no records means no watermarks); production systems usually emit watermarks on a *processing-time* schedule instead, so event-time can advance even during lulls (paired with idleness handling). The interplay of "advance event-time based on data seen, but emit the watermark on a wall-clock cadence" is a subtle but standard pattern worth recognizing.

There is a deep and slightly paradoxical point hiding in watermark design: a watermark uses *processing-time* (a wall clock) to decide *when to emit* an *event-time* assertion — yet the assertion itself is about event-time and is what drives correctness. This is legitimate precisely because the watermark's *value* (event-time) is what feeds window firing, while its *emission schedule* (processing-time) affects only latency, not correctness. In other words, if you emit watermarks late, windows fire late, but they fire with the *right* results; the wall clock influences *when* you learn the answer, never *what* the answer is. This clean separation — wall clock for timing, event-time for correctness — is exactly the discipline the project's conventions demand ("never trust wall-clock time for correctness ordering"), and watermarks are a textbook illustration of honoring it: the wall clock is allowed to schedule, but never to decide.

A practical technique for adaptive watermarking deserves mention, because a fixed δ is a compromise that a smarter generator can improve upon. Instead of a constant δ, a *heuristic* watermark generator can track the observed lateness distribution in a sliding window of recent history and set δ dynamically to cover, say, the recent 99th percentile — tightening δ when the stream is well-behaved (low latency) and loosening it when lateness spikes (higher latency but fewer dropped events). This adaptive approach automatically follows changing conditions (diurnal traffic patterns, load spikes) that a static δ would handle poorly, at the cost of added complexity and the risk of the estimate lagging a sudden change. Whether to use adaptive watermarking is a judgment call — static δ is simpler and often sufficient — but knowing the option exists, and that δ need not be a hardcoded constant, expands your design space when a fixed value proves inadequate.

The choice of `δ` is the central watermark tuning decision, and it is fundamentally a *statistical* one: you should measure the actual distribution of event-time lateness at your source and pick a `δ` that covers, say, the 99th percentile, accepting that the last 1% will be handled as late data. Too-tight `δ` (§14, misconception on watermarks) prematurely fires windows and drops or side-outputs a meaningful fraction of events; too-loose `δ` adds latency to *every* window because everything waits for the pessimistic watermark. There is no free lunch — the watermark *is* the latency/completeness dial made concrete.

### 5.6 Handling late data: allowed lateness and side outputs

Handling late data correctly is the operation that most clearly separates a serious stream processor from a naive one, because it is the point where the pipeline confronts the gap between its watermark's *assertion* of completeness and the *reality* of stragglers. A naive implementation fires a window when the watermark passes and immediately forgets it, silently dropping anything that arrives afterward. A serious implementation, shown below, retains the window for a grace period, updates it on late arrivals, and captures the truly-late remainder rather than losing it. The extra machinery — the `fired` map, the grace-period discard condition, the side-output routing — is not gratuitous; each piece handles a specific reality of out-of-order data. Study how the three arrival cases (on-time, within-lateness, too-late) map to the three code branches, because that mapping *is* the late-data policy made executable.

When a window fires because the watermark passed its end, we do not necessarily discard its state immediately. Under **allowed lateness** `L`, we keep the window's accumulator alive until the watermark exceeds `window.end + L`; any late event arriving in that grace period updates the accumulator and triggers a *late firing* with the corrected value. Events arriving after `end + L` are routed to a **side output** stream rather than dropped, so no data is silently lost. The windowing operator therefore emits three kinds of output: an on-time firing when `W ≥ end`, zero or more late firings for events in `(end, end + L]`, and a side-output record for events beyond `end + L`.

```go
// windowOp accumulates tumbling windows, firing on watermark advance, supporting
// allowed lateness L and routing over-late events to a side output. Single
// goroutine owns all state for its key partition -> no locks, no races.
func windowOp(ctx context.Context, in <-chan Elem, main chan<- Result, side chan<- Event, size, lateness int64) {
	defer close(main)
	defer close(side)
	acc := map[int64]int{}   // windowStart -> sum
	fired := map[int64]bool{} // windowStart -> already fired on-time
	var wm int64 = -1 << 62
	for {
		select {
		case <-ctx.Done():
			return
		case el, ok := <-in:
			if !ok {
				return
			}
			if el.IsWM {
				wm = el.WMTime
				for ws, sum := range acc {
					end := ws + size
					if wm >= end && !fired[ws] {
						main <- Result{WindowStart: ws, Sum: sum, Late: false}
						fired[ws] = true
					}
					if wm >= end+lateness { // grace expired: discard state (bounded!)
						delete(acc, ws)
						delete(fired, ws)
					}
				}
				continue
			}
			e := el.Ev
			ws := windowStart(e.EventTime, size)
			end := ws + size
			switch {
			case wm >= end+lateness: // too late -> side output, never dropped silently
				side <- e
			case wm >= end: // within allowed lateness -> update + late firing
				acc[ws] += e.Value
				main <- Result{WindowStart: ws, Sum: acc[ws], Late: true}
			default: // on time -> accumulate normally
				acc[ws] += e.Value
			}
		}
	}
}

type Result struct {
	WindowStart int64
	Sum         int
	Late        bool
}
```

A subtle correctness detail in the operator above is the *order* in which the watermark branch processes windows: it iterates over all accumulators, fires those the watermark has now passed, and separately discards those whose grace period has expired. Because a single watermark can leap forward past several windows at once (if the stream had a burst of high-timestamp events), one watermark may fire *multiple* windows in a single pass — a "catch-up" that is entirely correct but worth anticipating, since it means a quiet period followed by a jump can produce a flurry of window firings all at once. Robust downstream consumers must tolerate this bursty firing pattern rather than assuming windows fire one at a time on a smooth schedule. This is another instance of the general truth that event-time progress is *event-driven*, not clock-driven: nothing happens until an event (or watermark) arrives to advance it, and then potentially a lot happens at once.

Note also that the operator never touches shared state — it owns the `acc` and `fired` maps for its key partition exclusively, updated only from its single goroutine — so it is race-free *by construction* without any mutex, exactly as the keyed-partitioning design of §5.1 promised. This is the payoff of "share memory by communicating": the windowing logic, which is the most state-intensive part of the pipeline, needs no locking on its hot path because the architecture guarantees no concurrent access. When you review streaming code, the presence of a mutex around per-key aggregation state is often a *smell* suggesting the partitioning is wrong — correctly-partitioned keyed state should not need one.

This single operator embodies the entire late-data policy from §1.8, and it does so while keeping state *bounded*: window accumulators are deleted once the watermark clears `end + L`, so memory tracks the active event-time frontier rather than the whole history. The `Late` flag on `Result` is important — it tells the downstream sink "this is a correction to a value I emitted before," which the sink must handle idempotently (§5.9) so that the correction *replaces* rather than *adds to* the earlier emission.

### 5.7 Chandy–Lamport / Flink barrier checkpointing

Checkpointing is where stream processing draws most directly on the deep theory of distributed systems, and it rewards careful study because the ideas are both beautiful and broadly applicable beyond streaming. The problem of taking a consistent snapshot of a *distributed* computation while it keeps running was solved in 1985 by Chandy and Lamport, and Flink's **asynchronous barrier snapshotting** (Carbone et al., 2015) is a direct adaptation of their algorithm to the acyclic dataflow setting. The goal is to capture a *globally consistent* snapshot — a set of operator states and channel contents that together represent a state the system *could* have been in at a single logical instant — so that after a crash, restoring every operator to its snapshotted state and rewinding sources to their snapshotted offsets reconstructs a coherent point from which to replay. The genius of the approach is that it achieves this *without stopping the pipeline*: processing continues while the snapshot is being taken.

It is worth stating explicitly what "consistent global state" means in this context, because the word "consistent" is overloaded across distributed systems. Here it means a *causally consistent cut*: a snapshot such that if the effect of some record is included in an operator's snapshotted state, then that record was processed *before* the cut everywhere it flowed, so there is no "orphan" effect (an effect present downstream but whose cause is absent upstream) and no "missing" effect (a record processed upstream before the cut whose downstream effect is not yet in the snapshot). A consistent cut represents a state the system *could actually have been in* at some logical instant, even though no single wall-clock instant corresponds to it. This is exactly the notion Chandy and Lamport formalized, and it is what makes recovery sound: restoring a consistent cut and replaying forward reproduces a legal execution, whereas restoring an *inconsistent* cut would replay from a state the system never legitimately occupied, producing corruption.

The mechanism is a special marker called a **checkpoint barrier**, tagged with a checkpoint ID, that the source operators inject into the data stream at the coordinator's request. Barriers flow downstream *with* the data, never overtaking or being overtaken by records, thus cleanly partitioning the stream into "records before the barrier" (which belong to this checkpoint) and "records after the barrier" (which belong to the next). When an operator with a *single* input receives the barrier, it snapshots its current state and forwards the barrier downstream. When an operator with *multiple* inputs receives a barrier on one input, it performs **barrier alignment**: it stops consuming from that input (buffering any post-barrier records) and waits until it has received the barrier on *all* inputs, at which point it snapshots and forwards the barrier. Alignment guarantees the snapshot reflects exactly the state after all pre-barrier records and before all post-barrier records — a consistent cut.

```
Barrier flow through an acyclic dataflow DAG (checkpoint id = 42):

  Source ──[r r r | B42 | r r]──▶  Map ──[...| B42 |...]──▶  Window ──▶ Sink
     │ snapshot offset             │ snapshot state          │ align inputs,
     │ then inject B42             │ then forward B42         │ snapshot, forward
     ▼                             ▼                          ▼
   offset=1000                  map state                  window state + acked
```

```go
// Barrier is a control element carrying a checkpoint id, injected by sources and
// forwarded downstream. Data and barriers travel the same ordered channel so the
// barrier cleanly separates "before" from "after" this checkpoint.
type Barrier struct{ CheckpointID int64 }

// alignAndSnapshot models a two-input operator performing barrier alignment.
// It blocks a channel once its barrier arrives, buffering later records, until the
// barrier has arrived on BOTH inputs, then snapshots and forwards.
func alignAndSnapshot(cpID int64, seen map[int]bool, input int, total int,
	snapshot func(), forward func(Barrier)) (ready bool) {
	seen[input] = true
	if len(seen) == total { // all inputs' barriers received -> consistent cut
		snapshot()                 // persist state asynchronously
		forward(Barrier{CheckpointID: cpID})
		for k := range seen {      // reset for next checkpoint
			delete(seen, k)
		}
		return true
	}
	return false
}
```

It is worth pausing on *why this problem is hard enough to have needed a famous 1985 paper to solve*, because the difficulty is not obvious until you try to do it naively. The naive approach — "pause the whole system, snapshot everyone, resume" — is correct but catastrophic for a low-latency streaming system, because pausing every operator across a cluster to take a synchronized snapshot would introduce large, coordinated latency spikes and would not scale. The alternative naive approach — "let each operator snapshot itself whenever it feels like it" — produces an *inconsistent* global state, because operator A might snapshot after processing record 100 while downstream operator B snapshots before receiving record 100's effect, so record 100 is either lost or double-counted on recovery. The genius of Chandy–Lamport is that it achieves a *consistent* snapshot *without* a global pause, by using the barrier's position in the data stream as a distributed agreement on "where the cut is" — each operator snapshots at the moment the barrier passes it, and because barriers travel with the data and preserve order, all these local snapshots taken at different wall-clock moments nonetheless compose into one coherent global state. This is a beautiful example of using *logical* ordering (the barrier's position in the stream) rather than *physical* time (a synchronized clock) to coordinate a distributed operation — exactly the discipline this repository preaches everywhere.

The relationship between checkpointing frequency and recovery cost is a tunable trade-off that every operator must understand. Checkpoint *more often* and each checkpoint captures less new work, so recovery after a crash rewinds less far and replays fewer records — but frequent checkpointing consumes more I/O and CPU and, if aligned, causes more frequent brief alignment pauses. Checkpoint *less often* and steady-state overhead drops, but a crash rewinds further and replays more, lengthening recovery and increasing the window of reprocessing. The right frequency balances steady-state overhead against recovery-time objective, and it interacts with state size: large state makes each checkpoint expensive, which is why incremental checkpointing (snapshotting only the changed portion of RocksDB) exists — it decouples checkpoint cost from total state size, letting you checkpoint frequently even with terabytes of state. These are not exotic tuning knobs; they are the daily bread of operating a stateful streaming job at scale.

The two-phase nature of completing a checkpoint — first every operator acknowledges its local snapshot is durable, then the coordinator marks the global checkpoint complete — is itself a small consensus-like protocol, and it must be robust to failures *during* checkpointing. If an operator crashes before acknowledging, the checkpoint is aborted and the previous complete checkpoint remains the recovery point; the pipeline never advances to a half-formed checkpoint. This all-or-nothing completion is essential: a checkpoint that recorded some operators' state but not others' would be inconsistent, so the coordinator only "commits" the checkpoint once *all* acknowledgements arrive, exactly as a two-phase commit only commits once all participants have voted yes. Recognizing the checkpoint-completion protocol as a distributed-agreement problem — with the same failure-handling discipline as any commit protocol — connects it to the broader theory and explains why checkpoint coordination is a carefully-designed protocol rather than a simple "save everything" operation.

Once the barrier reaches the sinks and every operator has acknowledged that its state snapshot is durably persisted, the checkpoint coordinator marks checkpoint 42 **complete**. This completed checkpoint is now a recovery point: it contains every operator's state *and* the source offsets, all consistent as of the barrier. On failure, the entire job is rolled back — every operator restores its state from the latest complete checkpoint, and the sources rewind to the offsets recorded in that checkpoint — and processing resumes. Because the source offsets and the operator state advanced *atomically together* at the barrier, replay from the restored offsets reproduces exactly the state that existed, with no gaps and no double-application internally: this is the state-side half of effectively-once. The "asynchronous" in the name refers to the fact that the actual writing of state to durable storage happens in the background *after* the barrier passes, so the pipeline is not stalled waiting for I/O — only the brief alignment causes any pause.

A point that often confuses newcomers is the relationship between a checkpoint and the *outputs already emitted* between checkpoints. Between checkpoint 42 and the crash, the pipeline may have emitted many output records to downstream systems. On recovery to checkpoint 42, the pipeline will *re-emit* those same outputs as it reprocesses — which is exactly why the sink must be idempotent or transactional (§5.9). The checkpoint makes the *internal* state consistent, but the *external* re-emission is unavoidable, and reconciling it is the sink's job. This is the precise seam where "exactly-once processing" (internal, guaranteed by checkpointing) meets "effectively-once end-to-end" (external, guaranteed by the sink) — and understanding that the checkpoint alone does *not* prevent external re-emission is the key to not being surprised by duplicates after a recovery. The checkpoint bounds *how much* is re-emitted (everything since the last checkpoint) but the sink is what makes the re-emission harmless.

The role of *source offsets in the checkpoint* is the linchpin that ties everything together, and it repays a careful statement. When the barrier is injected, the source records *its current read offset* as part of the checkpoint — "I had read up to offset 2000 when I injected barrier 42." Because this offset is snapshotted atomically with all the downstream state that resulted from processing records up to that offset, recovery can rewind the source to exactly offset 2000 and know that the restored state reflects precisely the records up to 2000 and no further. Replaying from 2000 then reprocesses exactly the records whose effects were lost in the crash, with no gap (nothing before 2000 is replayed, because it is already in the state) and no internal double-count (nothing after 2000 was ever in the state). This atomic coupling of *offset* and *state* is the entire trick; break the atomicity — commit the offset separately from the state — and you get either lost data (offset ahead of state) or duplicates (state ahead of offset).

> **Why alignment matters.** Without alignment, a fast input's post-barrier records could be folded into the snapshot while a slow input's pre-barrier records are not yet included, producing an *inconsistent* cut that double-counts on recovery. Alignment is the price of consistency. Flink also offers *unaligned* checkpoints that snapshot in-flight buffers instead of waiting, trading larger snapshots for lower latency under backpressure — a useful escape hatch when alignment stalls (§8), but the aligned version is the conceptual baseline and the faithful Chandy–Lamport realization.

### 5.8 Kafka Streams transactions (read-process-write)

Kafka Streams achieves effectively-once through a different but equally rigorous mechanism: **transactions** spanning the entire read-process-write cycle. The philosophical difference from Flink's approach is that Kafka Streams makes the *broker* the transactional coordinator rather than a separate checkpoint coordinator, which is possible precisely because everything — input, state changelog, and output — lives in Kafka. This is an elegant consequence of the "the log is the source of truth" worldview: if all your data is in the log, and the log system supports transactions, then exactly-once processing reduces to using those transactions correctly, with no external snapshotting machinery required. The trade-off is that this elegance holds only within the Kafka ecosystem; the moment you need to read from or write to a non-Kafka system with the same guarantee, you are back to idempotent or transactional connectors. Within its domain, though, the Kafka-transaction approach is beautifully economical, reusing one mechanism (Kafka transactions) for all three of the atomicity requirements.

Kafka Streams achieves effectively-once through a different but equally rigorous mechanism: **transactions** spanning the entire read-process-write cycle. The core insight is that a stream processor's work on each batch of input consists of three effects that must be *atomic together*: (1) the input offsets it consumed must be marked as processed, (2) the state it updated (stored in a Kafka-backed *changelog* topic) must be persisted, and (3) the output records it produced must be published. If these three happen non-atomically — say, outputs are written but the crash occurs before offsets are committed — then on restart the same inputs are reprocessed, the same outputs re-emitted, and the result is corrupted by duplicates.

The prerequisite that makes Kafka transactions possible is the **idempotent producer**, which is worth understanding on its own because it solves a smaller but essential problem: exactly-once *within a single producer's writes to a single partition*, even across retries. Each idempotent producer is assigned a unique producer ID, and it tags every record with a monotonic per-partition sequence number; the broker tracks the last sequence number it accepted per producer per partition and rejects (as a harmless duplicate) any record whose sequence number it has already seen. So when a producer retries a send after a network timeout (not knowing whether the original succeeded), the broker deduplicates the retry, guaranteeing the record is appended exactly once despite the at-least-once retry behavior. This idempotent-producer foundation is what lets the transactional layer above it safely retry its own operations, and it is another instance of the universal "at-least-once + dedup = effectively-once" pattern — here implemented at the broker via sequence numbers rather than at an application sink via idempotency keys.

Kafka's transactional producer solves this by wrapping all three effects in a single transaction: the output records *and* the consumer offset commits *and* the changelog writes are committed atomically via `sendOffsetsToTransaction` followed by `commitTransaction`. Downstream consumers configured with `isolation.level=read_committed` see only the outputs of *committed* transactions, never those of aborted or in-flight ones. Combined with the transactional producer's *idempotence* (each producer has a unique ID and a per-partition sequence number, so the broker deduplicates retried sends), this yields exactly-once *processing* across the Kafka-to-Kafka boundary.

```
// Pseudocode for the Kafka Streams read-process-write transaction loop.
producer.initTransactions()               // fence out zombie producers via txn id
loop:
    records   = consumer.poll()           // read
    producer.beginTransaction()
    for r in records:
        out = process(r)                  // update local state (changelog-backed)
        producer.send(out)                // write outputs (buffered in txn)
    offsets = consumer.currentOffsets()
    producer.sendOffsetsToTransaction(offsets, consumerGroupId)  // offsets IN txn
    producer.commitTransaction()          // atomically: outputs + offsets + changelog
    // On any failure before commit: producer.abortTransaction() and reprocess.
```

It is instructive to contrast the two effectively-once mechanisms — Flink's barrier snapshots and Kafka Streams' transactions — because they solve the *same* problem with *different* trust boundaries, and the contrast clarifies both. Flink's approach makes *the streaming engine itself* the coordinator of consistency: it snapshots all operator state and source offsets to durable storage under its own control, and it can drive transactional sinks to external systems via two-phase commit. Kafka Streams' approach instead leans entirely on *Kafka* as the coordinator: state lives in changelog topics, offsets live in Kafka, outputs go to Kafka, and Kafka's transaction protocol makes all three atomic — so the effectively-once boundary is naturally "Kafka in, Kafka out." Flink is more general (it can span arbitrary sources and sinks) at the cost of running a cluster; Kafka Streams is simpler to operate (just a library) at the cost of being Kafka-centric. Neither is universally better; the right choice depends on whether your data lives in Kafka and whether you want to operate a separate cluster. But both rest on the identical four pillars, which is the deeper point: the pillars are invariant, and the systems merely differ in *who* provides each pillar.

A practical caution about Kafka transactions is that they are not free — they add latency and throughput overhead, because each transaction involves coordinating a commit across the brokers, and the `read_committed` isolation level means consumers wait for transactions to commit before seeing their outputs. This transactional overhead is the concrete cost of the effectively-once guarantee in the Kafka Streams model, and it is a real consideration when latency is tight: some pipelines deliberately choose at-least-once with idempotent downstream consumers instead, trading the broker-coordinated transaction for cheaper per-record processing plus dedup at the edges. The choice between "transactions for exactly-once" and "at-least-once plus idempotency" is a genuine engineering trade-off within the Kafka ecosystem, not a settled default, and understanding the transactional overhead is what lets you make it deliberately rather than by habit.

The changelog-based state model that Kafka Streams uses is worth understanding in its own right because it is a beautiful application of the **stream-table duality**. A table (a map from key to latest value) and a stream of updates to that table are two views of the same information: you can *materialize* a table by replaying its update stream, and you can *derive* an update stream by capturing a table's changes. Kafka Streams exploits this by storing every state update as a record in a compacted changelog topic — the update stream — while keeping a local RocksDB materialization for fast reads. On failure or partition reassignment, the local materialization is *rebuilt* by replaying the changelog, and log compaction ensures the changelog retains only the latest value per key, so its size tracks live keys rather than total updates. This duality is not merely an implementation trick; it is a profound conceptual insight that unifies databases and stream processing, and understanding it makes concepts like materialized views, change-data-capture, and event sourcing click into place as facets of the same idea.

The subtle but essential part is `sendOffsetsToTransaction`: it makes the *consumer's* offset commit part of the *producer's* transaction, so the "I consumed these inputs" fact and the "I produced these outputs" fact commit or abort together. Without this, offsets and outputs could diverge and reprocessing would duplicate. The zombie problem that fencing solves is worth understanding in its own right, because it is a manifestation of a general distributed-systems hazard: a process that is *presumed dead* but is actually merely *slow* (paused by a long garbage-collection cycle, a network partition, or a scheduling stall) can wake up and continue acting as if nothing happened, colliding with the replacement that was started in its stead. In streaming, a zombie processor could commit stale outputs or offsets, corrupting the exactly-once guarantee. Fencing defeats this by assigning each logical processor a stable identity (the `transactional.id`) and having the broker reject writes from any but the *latest* incarnation of that identity — so when the replacement initializes, the zombie is fenced out and its stale writes bounce. This is precisely the same problem, and the same solution, as fencing tokens for distributed locks elsewhere in this repository: identity plus monotonic epoch, with stale epochs rejected. Recognizing the zombie-fencing pattern as universal across distributed systems, not specific to Kafka, deepens the connection between streaming and the broader field.

The mechanism also handles the *zombie* problem — a stalled instance that resumes after being replaced — through **fencing**: each transactional instance uses a stable `transactional.id`, and when a new instance initializes with the same id, the broker fences out (rejects) the old one's writes, so a resurrected zombie cannot corrupt the stream. Fencing here plays exactly the role that fencing tokens play for distributed locks elsewhere in this repository.

### 5.9 Idempotent and transactional sinks

Sinks are the most under-appreciated part of a streaming pipeline, and yet they are where correctness most often quietly fails, so they deserve disproportionate attention. It is tempting, having built an elaborate exactly-once pipeline with checkpointing, to treat the final write as an afterthought — "just insert the result into the database." That afterthought is precisely where the hard-won internal guarantee leaks away. The discipline is to treat the sink as a *first-class* part of the correctness story, designed with the same care as the checkpointing: every sink must have an explicit, documented answer to "what happens to this write when the pipeline recovers and re-emits it?" If the answer is "it duplicates," the pipeline is at-least-once end-to-end no matter how careful the internals. This section covers the two ways to make the answer be "it happens once," but the meta-lesson is to *ask the question at all* — many pipelines are broken simply because no one asked it about the sink.

The mechanisms of §5.7 and §5.8 make the *internal* state and Kafka-to-Kafka outputs effectively-once, but the moment the pipeline writes to an *external* system — a database, a search index, a cache, a downstream service — that guarantee is only as strong as the sink's ability to absorb duplicates. Because recovery replays records, the sink *will* occasionally receive the same logical output more than once, and it must ensure that the *external effect* happens exactly once regardless. There are two standard techniques.

Before the two techniques, it helps to appreciate *why the sink is the hardest boundary* to make effectively-once, because the difficulty is fundamental rather than incidental. Inside the pipeline, the engine controls everything — state, offsets, ordering — so it can arrange for them to advance atomically. At the sink boundary, control is *split* between the pipeline and an external system the pipeline does not own, and making two independent systems agree that "this output happened exactly once" is the classic distributed-agreement problem. You cannot atomically "write the output *and* record that you wrote it" across two systems without either a distributed transaction (2PC, which many external systems do not support) or a scheme that makes re-writing harmless (idempotency). This is why the sink boundary is where effectively-once is won or lost, and why the two techniques below are the *only* two fundamental options: make the two systems commit together (transactional) or make double-writes not matter (idempotent). Every real solution reduces to one of these.

An **idempotent sink** makes repeated application harmless by construction. The canonical pattern is an *upsert keyed by a deterministic identifier*: instead of `INSERT` (which duplicates) or `counter += x` (which double-counts), the sink issues `UPSERT (key, value)` where `key` is derived deterministically from the event (or the window) so that reapplying the same output simply overwrites with the identical value. Another idempotent pattern is a *dedup table*: the sink records each output's unique ID and skips outputs whose ID it has already seen. The beauty of an idempotent sink is that it makes the pipeline's guarantee *robust to a whole class of bugs* beyond crash recovery: any source of duplication — a retried RPC, a misconfigured consumer that reads a partition twice, an operator restarted by an orchestrator — is absorbed harmlessly, because reapplying the same output simply reconverges on the same state. This defense-in-depth quality is a strong argument for making sinks idempotent even in pipelines that believe they have exactly-once internals: the idempotent sink is a safety net that catches duplicates from *any* cause, not just the anticipated ones, converting a fragile "everything must be perfect upstream" assumption into a robust "duplicates are harmless" invariant. Idempotency at the boundary is thus not merely a component of effectively-once but a general hardening technique that makes the whole pipeline more forgiving of the many ways duplication sneaks in.

Idempotent sinks are the pragmatic realization of the project's "at-least-once + dedup = effectively-once" principle, and they are usually simpler and more portable than transactional sinks.

```go
// idempotentUpsert writes a window result keyed deterministically by (key, windowStart)
// so replays overwrite rather than accumulate. Reapplying the same result is a no-op.
func idempotentUpsert(ctx context.Context, db Store, key string, r Result) error {
	id := fmt.Sprintf("%s#%d", key, r.WindowStart) // deterministic idempotency key
	// UPSERT semantics: identical replays converge to the same row/value.
	return db.Upsert(ctx, id, r.Sum)
}
```

Idempotent sinks are so central to real-world effectively-once that it is worth cataloguing the common idempotent patterns beyond the basic keyed upsert, because different sinks afford different techniques. A *keyed upsert* (INSERT ... ON CONFLICT UPDATE, or a key-value PUT) is the workhorse, converging on the same value under replay. A *dedup table* records processed IDs and skips seen ones, useful when the operation is not naturally an upsert. *Conditional writes* (compare-and-set on a version or timestamp) reject stale or duplicate updates. *Deterministic partition/offset embedding* writes the source offset alongside the data so a consumer can detect and skip re-processed ranges. And for append-only stores, writing to a *deduplicated, deterministically-named* location (an object whose name is derived from the content or the window) makes a re-write overwrite the same object. Recognizing which of these your target sink supports is the key practical skill, since not every sink supports every pattern, and the choice of sink technology should itself be influenced by which idempotency pattern it makes easy.

The choice of the *idempotency key* is where idempotent sinks succeed or fail, and it demands care. The key must be *deterministic* — computable identically on the original run and on any replay — and *unique per logical output*, so that a replayed output collides with (and overwrites) its original rather than creating a new row. For a windowed aggregation, `(key, windowStart)` is a natural idempotency key because both components are deterministic functions of the event data and the window arithmetic. For a per-event transformation, a deterministic event ID (assigned by the producer, or derived from immutable event fields) serves. The failure mode to avoid is using a *non-deterministic* key — a random UUID generated at sink time, or a wall-clock timestamp — because such a key differs on replay, so the replayed output does *not* collide with the original and you get duplicates despite the "upsert." A deterministic idempotency key is thus the linchpin of the entire idempotent-sink strategy, and getting it wrong silently reintroduces the very duplicates the strategy was meant to eliminate.

It is worth connecting this to the broader repository principle that "at-least-once delivery plus idempotent consumers yields effectively-once." The idempotent sink is the *consumer* end of that principle applied to the pipeline's *output* boundary: the pipeline delivers each output at-least-once (because replay re-delivers), and the sink's idempotency absorbs the duplicates so the external effect happens once. This is the same pattern used throughout distributed systems — deduplicating retried RPCs, idempotent REST endpoints (`PUT` rather than `POST`), idempotent database migrations — and recognizing it as *one pattern with many instances* rather than a streaming-specific trick is a mark of maturity. The streaming pipeline is not special; it is just another producer whose retries must be absorbed by an idempotent consumer, and the sink is where that absorption happens.

A **transactional sink** goes further, committing the pipeline's output *and* its progress marker (offset or checkpoint id) in a single atomic transaction against the external system, using a two-phase-commit protocol coordinated with the checkpoint. Flink's `TwoPhaseCommitSinkFunction` implements exactly this: outputs are *pre-committed* (written but not yet visible) when a checkpoint barrier passes, and *committed* (made visible) only when the checkpoint completes, so external visibility is tied to the same consistent snapshot as internal state. Transactional sinks give the strongest guarantee but demand that the external system support transactions or 2PC, which many do not — hence idempotent sinks remain the more broadly applicable tool. The decision between them is a §9 best-practice: prefer idempotent upserts when a natural deterministic key exists, and reserve transactional 2PC sinks for systems that support it and where idempotency is genuinely impossible.

### 5.10 The state backend: keyed state, RocksDB, and changelogs

The state backend is where the abstract notion of "state" meets the concrete realities of memory, disk, and I/O, and understanding it demystifies much of a stream processor's performance and operational behavior. Every design tension in a state backend is a version of the classic memory-hierarchy trade-off: fast-but-small (RAM) versus slow-but-large (disk) versus durable-but-remote (object store). A stream processor must serve reads and writes on the hot path fast enough to keep up with the input rate, hold state larger than RAM when key cardinality is high, and make state durable so a machine failure does not lose it — three requirements that no single storage tier satisfies, which is why real backends layer them (memory cache over local disk over remote durable copy). Recognizing the state backend as a purpose-built solution to the memory-hierarchy problem for streaming state, rather than as an opaque implementation detail, lets you reason about why it behaves as it does under different state sizes and access patterns.

Underlying every stateful operator is a **state backend** — the storage subsystem that holds keyed state, serves reads and writes during processing, and participates in checkpointing. The simplest backend keeps state as in-memory hash maps on the JVM/heap: fast, but capped by RAM and vulnerable to garbage-collection pauses when state is large. The workhorse backend for large state is an *embedded, on-disk key-value store*, typically **RocksDB**, a log-structured merge-tree (LSM) store that keeps recent writes in memory and flushes sorted runs to local disk, allowing state far larger than RAM at the cost of some read/write latency. RocksDB's LSM structure is well suited to the write-heavy, range-scan-friendly access pattern of keyed streaming state, and its ability to take consistent on-disk snapshots dovetails with the checkpointing machinery.

Durability of state across machine failures is provided differently by the two ecosystems, illustrating two philosophies. Flink checkpoints the *entire* state backend (or, with incremental checkpoints, just the RocksDB SST files changed since the last checkpoint) to durable remote storage as part of the barrier snapshot; recovery reads state back from that remote copy. Kafka Streams instead treats state as a *materialized view of a changelog topic*: every state update is also written to a compacted Kafka topic, so the state store is a local cache that can be *rebuilt* by replaying its changelog after a failure or when a partition is reassigned to a new instance. Log compaction ensures the changelog retains only the latest value per key, so its size tracks the number of live keys rather than the number of updates — the same bounding principle that keeps state finite.

```
State backend layering (keyed, RocksDB-style, with changelog durability):

   process(record)
        │  read/modify/write keyed state (O(1)/O(log n))
        ▼
   ┌──────────────┐   flush    ┌──────────────┐
   │ MemTable (RAM)│ ─────────▶ │ SST files    │  local disk (LSM tree)
   └──────────────┘            │ (sorted runs)│
        │                      └──────────────┘
        │ mirror every update            │ periodic snapshot
        ▼                                ▼
   ┌──────────────────┐          ┌──────────────────────┐
   │ Changelog topic  │          │ Checkpoint to remote  │
   │ (compacted, Kafka)│         │ storage (DFS/object)  │
   └──────────────────┘          └──────────────────────┘
   recovery = replay changelog     recovery = restore snapshot
```

The serialization format of state is a quietly consequential decision that beginners overlook. State stored in RocksDB (or checkpointed to remote storage) must be serialized to bytes, and the choice of serializer affects both performance and — critically — *schema evolution*. When you deploy a new version of your pipeline that changes the shape of your state (adds a field to an aggregation record, say), the new code must be able to read state serialized by the old code, or recovery from an existing checkpoint fails. This is the streaming analogue of database schema migration, and it is why production streaming systems care deeply about *evolvable* serialization formats (Avro, Protobuf with careful field management) and why a naive serializer (Java's default, or Go's `gob` without care) can trap you: you cannot restore your state after a code change. Anticipating state schema evolution from the start — using a forward/backward-compatible serialization format — saves an eventual painful migration or, worse, a situation where you cannot upgrade without losing state.

Closely related is the question of *savepoints* versus *checkpoints*, a distinction Flink makes that clarifies two different purposes for snapshots. A *checkpoint* is an automatic, frequent, engine-managed snapshot optimized for fast recovery and typically retained only briefly (you keep the last few). A *savepoint* is a manual, deliberate, self-contained snapshot taken for *operational* reasons — upgrading the pipeline code, migrating to a new cluster, rescaling, or reprocessing — and is retained as long as you need it, in a stable, documented format. The two use the same underlying snapshot machinery but serve different lifecycles: checkpoints are for surviving *unplanned* failures, savepoints are for executing *planned* changes. Confusing them — for example, relying on an ephemeral checkpoint to survive a deliberate upgrade — is a common operational stumble. Understanding that a snapshot can serve both crash-recovery and controlled-evolution purposes, with different retention and format guarantees, is part of operating a stateful pipeline responsibly.

The performance characteristics of an LSM-based state backend like RocksDB are worth understanding because they shape how you design keyed access. Writes are cheap: a write appends to an in-memory memtable and is eventually flushed to an immutable sorted file (an SST), so write amplification is deferred and batched. Reads can be more expensive: a point lookup may have to check the memtable and several SST levels, mitigated by bloom filters that quickly rule out files not containing the key. Range scans over keys are efficient because SSTs are sorted, which is why streaming state that needs range access (e.g., iterating all windows for a key, or all keys in a key-group) fits the LSM model well. Compaction — the background merging of SST files to reclaim space from overwritten and deleted keys — runs continuously and consumes I/O, which is why a state backend under heavy update load can experience compaction-induced latency spikes. Understanding this LSM behavior explains many streaming performance mysteries: why write-heavy stateful jobs are usually fine, why point-lookup-heavy enrichment can be slow, and why compaction tuning matters for large state.

The way state participates in checkpointing also differs meaningfully between *full* and *incremental* checkpoints, and the distinction has real operational weight. A full checkpoint copies the *entire* state to durable storage each time, so its cost scales with total state size — fine for small state, ruinous for terabytes. An incremental checkpoint (natural for LSM stores) copies only the SST files created since the last checkpoint, so its cost scales with the *change rate* rather than the total size, decoupling checkpoint duration from state volume and enabling frequent checkpoints even for enormous state. The trade-off is that recovery from incremental checkpoints must reassemble state from a *chain* of incremental deltas rather than a single snapshot, making recovery somewhat more complex and potentially slower, and requiring careful retention so that no incremental delta in the chain is prematurely deleted. For large stateful jobs, incremental checkpointing is essentially mandatory, and understanding its delta-chain nature explains why checkpoint retention policies and recovery times behave as they do.

Two operational realities round out the picture. First, **state must be bounded**, and the tools are window expiry (window state deleted once the watermark clears its end plus allowed lateness, as in §5.6) and explicit **TTL** on keyed state so that keys which have gone silent are eventually reclaimed — without TTL, an unbounded key space produces unbounded state (§3). Second, **rescaling** the parallelism of a stateful operator requires redistributing keyed state; systems solve this by grouping keys into a fixed number of *key-groups* that are the atomic unit of reassignment, so changing parallelism reshuffles whole key-groups rather than individual keys. Both realities reflect the same overarching truth: state is the hard part of stream processing, and every serious design decision — backend choice, checkpointing strategy, TTL, key-grouping — is ultimately about keeping state correct, durable, and bounded.

---

## 6. Mental models / diagrams

Diagrams make the temporal reasoning of stream processing concrete. Study each until you can redraw it from memory; the ability to sketch these five pictures is a reliable proxy for genuine understanding of the field. Streaming is a fundamentally *temporal* subject, and temporal reasoning is notoriously hard to do in prose alone — the interplay of two clocks (event-time and processing-time), moving frontiers (watermarks), and overlapping intervals (windows) overwhelms working memory when held only as sentences. A diagram externalizes the temporal structure onto the page, letting you *see* relationships that are exhausting to track verbally. This is why practitioners who reason well about streaming almost always sketch — on whiteboards, on napkins — when debugging a windowing or watermark problem; the drawing is not a communication aid but a *thinking* aid. Cultivate the habit of sketching these pictures whenever a streaming question stumps you.



**Diagram 6.1 — Event-time versus processing-time skew.** The horizontal axis is processing-time (when things arrive); each point plots an event's event-time (when it happened). In a perfect world the points would lie on the diagonal (arrive the instant they happen). In reality they scatter *below* the diagonal — events arrive later than they happened — and the vertical gap is the skew. The watermark is a line that trails the frontier of observed event-times by δ.

```
event-time
   ▲
   │                                         ● (arrived late, big skew)
   │                             ●   ●
   │                    ●   ●            ● ← watermark frontier (maxSeen − δ)
   │            ●   ●        · · · · · · · · · · · · · · ·
   │      ●   ·                (ideal diagonal: arrive == happen)
   │  ● ·
   │··
   └───────────────────────────────────────────────▶ processing-time
   The vertical distance from a point to the diagonal is that event's skew.
   Skew is variable and unbounded; that is why processing-time ≠ event-time.
```

**Diagram 6.2 — Watermark advancing and closing windows.** As the watermark `W` sweeps rightward across the event-time axis, each tumbling window whose end it passes *fires* and is finalized. Events landing left of `W` after firing are "late."

```
event-time axis (tumbling windows of size 1 unit):
   [0,1)   [1,2)   [2,3)   [3,4)
   │███│   │███│   │██ │   │   │
        ▲
        W=1.4  → window [0,1) FIRED (W ≥ 1), [1,2) still open
   ─────────────────────────────────────▶
        ▲
        W=2.7  → window [1,2) FIRED, [2,3) still open
   A record with event-time 0.9 arriving now (W=2.7) is LATE for [0,1).
```

**Diagram 6.3 — Tumbling vs sliding vs session window layouts.** The same event stream (marked `x`) sliced three ways.

```
events (by event-time):   x    x  x        x       x  x x        x
                          |----|--|--------|-------|--|-|--------|

TUMBLING (size 4):        [   w1   ][   w2   ][   w3   ][   w4   ]
                          each x in exactly one window

SLIDING (size 4, slide 2):[  a  ]
                              [  b  ]
                                  [  c  ]     ...overlapping; each x in ~2 windows

SESSION (gap 3):          [ s1  ]      [   s2   ]        [ s3 ]
                          activity   gap>3 ends s1   gap>3 ends s2
                          boundaries are data-driven, not a fixed grid
```

**Diagram 6.4 — Chandy–Lamport barrier flowing through the DAG.** Barrier `B` for checkpoint 42 injected by the source, flowing downstream, with alignment at the two-input join.

```
                       ┌────────── B42 aligns here ──────────┐
 SourceA ─ r r B42 r ─▶│                                     │
                       │ Join: got B42 on A, BLOCK A input,  │─ r B42 ─▶ Sink
 SourceB ─ r r r B42 ─▶│ buffer A, wait for B42 on B, then   │           (ack)
                       │ snapshot state, forward B42          │
                       └─────────────────────────────────────┘
 Consistent cut = "all records before B42 included, none after."
```

**Diagram 6.5 — Checkpoint + recovery timeline.** Checkpoints taken periodically; a crash rolls back to the last complete checkpoint and replays.

```
processing-time ──────────────────────────────────────────────▶
   CP41✓            CP42✓            CP43(in progress)   💥crash
   │                │                │                    │
   offset=1000      offset=2000      offset=2900          offset=3100(lost)
   state snapshot   state snapshot   (not yet durable)    (in memory only)
                    ▲
   RECOVERY: restore state from CP42, rewind source to offset=2000,
   replay 2000→crash. Because offsets+state advanced atomically at CP42,
   replay reproduces exactly the lost work — no gaps, no double-count.
```

A recurring difficulty in *reading* these diagrams is keeping straight which axis is event-time and which is processing-time, because the two are constantly interleaved in streaming reasoning. Diagram 6.1 plots one against the other explicitly. Diagrams 6.2 and 6.3 are drawn on the *event-time* axis — windows are intervals of event-time, and the watermark is a marker *on* that axis whose *position* advances as processing-time elapses. Diagrams 6.4 and 6.5, by contrast, are drawn on the *processing-time* axis — barriers flow and checkpoints occur as wall-clock time passes. A reliable habit when analyzing any streaming behavior is to first ask "which clock is this axis?" — because a statement that is obvious on one axis (windows are contiguous in event-time) can be confusing if mistakenly read on the other (window firings are *not* evenly spaced in processing-time, since they depend on when watermarks arrive). Labeling the axis before reasoning prevents a large fraction of streaming confusions.

The watermark's dual nature — a *value* in event-time whose *position advances* in processing-time — is the single most important thing these diagrams teach, so it bears restating in visual terms. Picture the watermark as a vertical line standing on the event-time axis (Diagram 6.2); as processing-time ticks forward, that line slides rightward across event-time, and each window whose right edge it crosses fires. The *speed* at which the line slides is not constant — it lurches forward when high-timestamp events arrive and stalls when the stream goes quiet or a partition idles — which is why window firings are bursty and event-driven rather than smoothly periodic. Holding this image of a lurching, event-driven line sweeping across event-time and knocking down windows as it passes is, for many practitioners, the "aha" that finally makes watermarks intuitive rather than abstract.

Each diagram isolates one temporal mechanism, but in a running pipeline they operate simultaneously: watermarks advance (6.2) despite skew (6.1) to close windows of whatever type you chose (6.3), while barriers periodically thread through the same DAG (6.4) to create the recovery points that make crashes survivable (6.5). Holding all five in mind at once is what it means to "think in streams."

---

## 7. Code snippet

The example that follows is deliberately self-contained and single-process, which is a pedagogical choice worth explaining. A real distributed stream processor spreads its operators across machines connected by a network, with all the attendant complications of serialization, network failure, and distributed checkpointing. Compressing that into a single Go process — where "the network" is a channel and "an operator instance" is a goroutine — strips away the distribution machinery to expose the *logic* of event-time windowing and watermarks clearly. Every concept in the single-process version has a faithful distributed counterpart (channels become network streams, goroutines become operator instances on TaskManagers, the in-memory maps become RocksDB-backed keyed state), so what you learn here transfers directly; the single-process framing simply lets you see the algorithm without the distribution noise. Read the code as a *specification of the logic* that a distributed engine implements at scale.

Below is a complete, runnable Go program implementing an **event-time tumbling-window word count with watermarks** over a channel-based pipeline. It is race-free (each windowing goroutine owns its key partition exclusively), uses **bounded channels** for backpressure, and shuts down cleanly via `context` cancellation. Run it with `go run main.go`; run the tests that matter for such code with `go test -race ./...`.

```go
// Event-time tumbling-window word count with watermarks over a bounded,
// backpressured, context-cancellable channel pipeline. Race-free by design:
// records are partitioned by key so each window goroutine owns disjoint state.
package main

import (
	"context"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
	"time"
)

type Rec struct {
	Word      string
	EventTime int64 // ms
}

type Elem struct {
	Rec    Rec
	IsWM   bool
	WMTime int64
}

type WinResult struct {
	Word        string
	WindowStart int64
	Count       int
	Late        bool
}

const (
	windowSize   = 1000 // 1s tumbling windows
	delta        = 300  // bounded out-of-orderness: 300ms
	lateness     = 500  // allowed lateness: 500ms
	numParts     = 4    // data parallelism of the window stage
	chanCap      = 16   // bounded buffer -> backpressure
	wmEveryNRecs = 3    // emit a watermark every 3 records
)

func winStart(t int64) int64 { return (t / windowSize) * windowSize }

func partition(word string, n int) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(word))
	return int(h.Sum32() % uint32(n))
}

// source emits a fixed, deliberately out-of-order batch, then closes.
func source(ctx context.Context, out chan<- Rec) {
	defer close(out)
	batch := []Rec{
		{"a", 100}, {"b", 250}, {"a", 900},
		{"a", 1200}, {"b", 1500}, {"a", 800}, // 800 is out of order
		{"b", 2100}, {"a", 400}, // 400 arrives very late
	}
	for _, r := range batch {
		select {
		case <-ctx.Done():
			return
		case out <- r:
		}
	}
}

// watermarkGen interleaves monotonic watermarks (maxSeen - delta) into the stream.
func watermarkGen(ctx context.Context, in <-chan Rec, out chan<- Elem) {
	defer close(out)
	var maxSeen int64
	var lastWM int64 = -1 << 62
	var count int
	emit := func() {
		wm := maxSeen - delta
		if wm > lastWM {
			lastWM = wm
			select {
			case out <- Elem{IsWM: true, WMTime: wm}:
			case <-ctx.Done():
			}
		}
	}
	for {
		select {
		case <-ctx.Done():
			return
		case r, ok := <-in:
			if !ok {
				emit()
				out <- Elem{IsWM: true, WMTime: 1 << 61} // flush all windows at EOS
				return
			}
			if r.EventTime > maxSeen {
				maxSeen = r.EventTime
			}
			select {
			case out <- Elem{Rec: r}:
			case <-ctx.Done():
				return
			}
			if count++; count%wmEveryNRecs == 0 {
				emit()
			}
		}
	}
}

// keyBy fans elements to per-partition channels; watermarks are broadcast to all
// partitions so every window operator advances its event-time frontier.
func keyBy(ctx context.Context, in <-chan Elem, parts []chan Elem) {
	defer func() {
		for _, p := range parts {
			close(p)
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case el, ok := <-in:
			if !ok {
				return
			}
			if el.IsWM {
				for _, p := range parts { // broadcast watermark
					select {
					case p <- el:
					case <-ctx.Done():
						return
					}
				}
				continue
			}
			idx := partition(el.Rec.Word, len(parts))
			select {
			case parts[idx] <- el:
			case <-ctx.Done():
				return
			}
		}
	}
}

// windowOp counts words per tumbling window, fires on watermark, supports allowed
// lateness, and side-outputs over-late records. Owns its partition's state alone.
func windowOp(ctx context.Context, in <-chan Elem, results chan<- WinResult,
	side chan<- Rec, wg *sync.WaitGroup) {
	defer wg.Done()
	type key struct {
		word string
		ws   int64
	}
	acc := map[key]int{}
	fired := map[key]bool{}
	var wm int64 = -1 << 62
	for {
		select {
		case <-ctx.Done():
			return
		case el, ok := <-in:
			if !ok {
				return
			}
			if el.IsWM {
				wm = el.WMTime
				for k, c := range acc {
					end := k.ws + windowSize
					if wm >= end && !fired[k] {
						results <- WinResult{k.word, k.ws, c, false}
						fired[k] = true
					}
					if wm >= end+lateness {
						delete(acc, k)
						delete(fired, k)
					}
				}
				continue
			}
			r := el.Rec
			ws := winStart(r.EventTime)
			k := key{r.Word, ws}
			end := ws + windowSize
			switch {
			case wm >= end+lateness:
				select {
				case side <- r:
				case <-ctx.Done():
					return
				}
			case wm >= end:
				acc[k]++
				results <- WinResult{k.word, k.ws, acc[k], true}
			default:
				acc[k]++
			}
		}
	}
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	recCh := make(chan Rec, chanCap)
	elemCh := make(chan Elem, chanCap)
	parts := make([]chan Elem, numParts)
	for i := range parts {
		parts[i] = make(chan Elem, chanCap)
	}
	results := make(chan WinResult, chanCap)
	side := make(chan Rec, chanCap)

	go source(ctx, recCh)
	go watermarkGen(ctx, recCh, elemCh)
	go keyBy(ctx, elemCh, parts)

	var wg sync.WaitGroup
	for i := 0; i < numParts; i++ {
		wg.Add(1)
		go windowOp(ctx, parts[i], results, side, &wg)
	}
	go func() { wg.Wait(); close(results); close(side) }()

	var out []WinResult
	var lateRecs []Rec
	done := make(chan struct{})
	go func() {
		for r := range side {
			lateRecs = append(lateRecs, r)
		}
		close(done)
	}()
	for r := range results {
		out = append(out, r)
	}
	<-done

	sort.Slice(out, func(i, j int) bool {
		if out[i].WindowStart != out[j].WindowStart {
			return out[i].WindowStart < out[j].WindowStart
		}
		return out[i].Word < out[j].Word
	})
	fmt.Println("=== window results (event-time tumbling counts) ===")
	for _, r := range out {
		tag := ""
		if r.Late {
			tag = " (LATE update)"
		}
		fmt.Printf("window[%d,%d) word=%q count=%d%s\n",
			r.WindowStart, r.WindowStart+windowSize, r.Word, r.Count, tag)
	}
	fmt.Println("=== side output (too-late records, never dropped) ===")
	for _, r := range lateRecs {
		fmt.Printf("late word=%q eventTime=%d\n", r.Word, r.EventTime)
	}
}
```

A few design decisions in this program merit explanation because they recur in real systems. Watermarks are *broadcast* to all partitions in the `keyBy` stage rather than sent to a single partition, because event-time progress is a *global* property of the stream that every keyed operator must observe — a partition that never received a watermark would never fire its windows. Data records, by contrast, are *routed* to exactly one partition by hash, because each record belongs to exactly one key's state. This asymmetry — broadcast the control signal, route the data — is a standard pattern: control elements (watermarks, barriers) fan out to all downstream instances, while data elements fan out by partition. The end-of-stream handling injects a maximal watermark to flush all remaining open windows, which is how a streaming engine cleanly terminates over bounded input, embodying the "batch is a stream that ends" principle in a single line.

The program is also deliberately structured to be *race-free without locks on the hot path*, which is worth verifying mentally. Each `windowOp` goroutine owns its partition's `acc` and `fired` maps exclusively; no other goroutine reads or writes them. The only shared destinations are the `results` and `side` channels, and channels are safe for concurrent send by construction. The result-collection goroutine and the side-collection goroutine each own their own slice. Thus there is no shared mutable state accessed concurrently anywhere, which is exactly why `go test -race` on such a design stays clean. If you were to "optimize" by having all partitions share one accumulator map guarded by a mutex, you would both reintroduce a race risk (if you forgot the lock somewhere) and destroy the scalability that partitioning provides — a concrete illustration of why the keyed-partition architecture is superior to shared-state-plus-locking.

The program demonstrates every core idea in miniature: **event-time** windows (`winStart` uses the record's timestamp, never the wall clock), **watermarks** with bounded out-of-orderness, **allowed lateness** with late firings, a **side output** for over-late records, **data parallelism** across partitioned window operators that never share state (so it is race-free without a single mutex on the hot path), **bounded channels** for backpressure, and **context cancellation** for clean shutdown. The out-of-order record at event-time 800 (arriving after 1200) is folded correctly into window `[0,1000)` if the watermark has not yet passed, and the very late record at 400 exercises the allowed-lateness or side-output path depending on how far the watermark has advanced when it is processed.

---

## 7b. Worked example (trace, step by step)

Tracing a pipeline by hand is the single most effective way to convert a fuzzy sense of "watermarks close windows somehow" into a precise, mechanical understanding, so this section is worth working through with pencil and paper rather than merely reading. The discipline of tracing forces you to compute, at each step, the exact values the operator computes — `maxSeen`, the watermark, the comparisons `W ≥ end` and `W ≥ end + L` — and it is in performing those computations that the concepts cement. Many learners believe they understand watermarks until they attempt a trace and discover they cannot predict whether a given out-of-order event will be on-time or late; the trace exposes exactly which part of the mental model is shaky. Treat the trace below as a worked example to imitate, then invent your own arrival sequences and predict the outcomes before checking.

Let us trace the pipeline of §7 by hand to see watermarks advance, a window fire, and a late event routed to an update or a side output. We use `windowSize = 1000`, `delta = 300`, `lateness = 500`, and a watermark emitted every 3 records. Consider a single key `"a"` with this arrival sequence (arrival order left to right; each carries its event-time τ):

`a@100, a@900, a@1200, a@800, a@2100, a@400`

We track `maxSeen`, the emitted watermark `W = maxSeen − δ` (monotonic), and the state of window `[0,1000)` and `[1000,2000)`.

| Step | Arrives | maxSeen | Watermark W | Action | Window state |
|---|---|---|---|---|---|
| 1 | a@100 | 100 | — (not yet 3 recs) | assign to `[0,1000)` | `[0,1000)`: count 1 |
| 2 | a@900 | 900 | — | assign to `[0,1000)` | `[0,1000)`: count 2 |
| 3 | a@1200 | 1200 | W=1200−300=900 | assign to `[1000,2000)`; emit WM=900 | `[0,1000)`: 2 (W<1000, still open); `[1000,2000)`: 1 |
| 4 | a@800 | 1200 | 900 | W=900 < end(1000): **on-time** add to `[0,1000)` | `[0,1000)`: 3 |
| 5 | a@2100 | 2100 | — | assign to `[2000,3000)` | `[2000,3000)`: 1 |
| 6 | a@400 | 2100 | (EOS flush) | see below | — |

Let us walk the interesting moments in prose. **At step 3**, the third record triggers a watermark of `W = 1200 − 300 = 900`. This is *below* 1000, so window `[0,1000)` is **not** yet fired — the watermark's assertion is only "no events earlier than 900 will arrive," which does not yet cover the whole `[0,1000)` window. This is exactly why the out-of-order `a@800` at **step 4** is still accepted as an *on-time* contribution: `W=900 < end=1000`, so the window is open and the count rises to 3. Had δ been smaller (say δ=50), the watermark at step 3 would have been 1150 ≥ 1000, prematurely firing `[0,1000)` at count 2 and then treating `a@800` as late — a concrete demonstration of how the δ knob decides whether an out-of-order event is captured on-time or handled as late.

Now suppose the next watermark (emitted after step 6, or at end-of-stream) advances to, say, `W = 2100 − 300 = 1800`. Since `1800 ≥ 1000`, window `[0,1000)` **fires** with its final count of 3 and is marked fired. Its state is retained because `1800 < end + lateness = 1000 + 500 = 1500`? No — `1800 ≥ 1500`, so the grace period has already expired and the window's state is *discarded*. This sets up the drama of the final record.

**At step 6, `a@400` arrives** — an event belonging to the already-fired-and-discarded window `[0,1000)`. The operator computes `end = 1000`, `end + lateness = 1500`, and compares to the current watermark. If the watermark is `1800`, then `W ≥ end + lateness` (1800 ≥ 1500) is true: the record is **too late**, so it is routed to the **side output** rather than dropped silently — it appears in the "side output" section of the program's output as `late word="a" eventTime=400`, available for out-of-band reconciliation. If, however, the watermark had only advanced to `1200` when `a@400` arrived, then `end ≤ W < end + lateness` (1000 ≤ 1200 < 1500) would hold: the record would be within *allowed lateness*, so the window would be *re-opened* to count 4 and a **late firing** emitted — `window[0,1000) word="a" count=4 (LATE update)` — instructing the idempotent sink to *replace* the previously-emitted count of 3 with 4.

This single trace exhibits the entire late-data decision tree from §1.8 and §5.6: the same physical event (`a@400`) is handled three different ways — on-time, late-update, or side-output — depending purely on where the watermark stands when it arrives, which in turn depends on δ and on the arrival timing. Internalizing this trace is the fastest route to genuinely understanding watermarks and late data, because it forces you to compute the exact comparisons the operator makes rather than reasoning vaguely about "lateness."

To drive the point home, consider how the *same* input sequence would be handled under a *processing-time* windowing scheme, so the contrast with event-time is unmistakable. Under processing-time, each record is bucketed by *when it arrives*, so `a@800` (arriving fourth, after `a@1200`) would be placed in whatever wall-clock minute the operator processed it — likely the *same or later* bucket as `a@1200`, not the `[0,1000)` event-time bucket it truly belongs to. The out-of-order arrival, which event-time correctly attributes to the early window, processing-time misattributes to a later one. Worse, on a replay after a crash, the arrival timing would differ, so `a@800` might land in yet another bucket — the results would not even be reproducible. This side-by-side makes concrete why event-time is not a stylistic preference but a correctness requirement: only event-time attributes `a@800` to `[0,1000)` *consistently*, on the original run and every replay, regardless of the arrival jitter that processing-time is at the mercy of.

It is also instructive to trace what the *watermark* is doing throughout, because the watermark is the quiet protagonist of the whole story. At step 3 it reaches 900 — not yet enough to fire `[0,1000)`, which is exactly why the out-of-order `a@800` is still welcomed on-time at step 4. Had we chosen a smaller δ, the watermark would have crossed 1000 earlier and slammed the window shut before `a@800` arrived, converting a clean on-time contribution into a late-data problem. Had we chosen a larger δ, the window would have stayed open even longer, tolerating even-later stragglers at the cost of delaying the window's firing. The single parameter δ thus silently determined whether `a@800` was easy (on-time) or hard (late), which is the most concrete possible demonstration that δ *is* the latency/completeness dial and that its value should be derived from how out-of-order your real events actually are.

> **Takeaway from the trace:** the fate of an out-of-order event is decided by three numbers — its window's `end`, the allowed lateness `L`, and the current watermark `W` — via two comparisons: `W ≥ end` (fire) and `W ≥ end + L` (discard). Everything about δ tuning is ultimately about *when* `W` crosses those thresholds relative to your events' actual arrival distribution.

---

## 7c. Real-world case studies

The systems below are best understood not as competitors to be ranked but as different points in the same design space, each embodying the same core concepts (event-time, windows, watermarks, checkpointing, effectively-once) with different trade-offs in latency, operational model, and ecosystem. Reading about several of them, and noticing how the *same* ideas recur under different names and implementations, is one of the fastest ways to move from understanding streaming abstractly to understanding it as it is actually practiced. The concepts are invariant; the systems are variations on how to realize them.

**Apache Flink.** Flink is the canonical true-streaming engine and the reference implementation of most concepts in this chapter; if you study one system deeply to ground the ideas here, make it Flink, because its abstractions most directly match the vocabulary this chapter uses. Its execution model processes records one at a time (not micro-batches), giving very low latency, and its event-time and watermark support is first-class and richly configurable. Flink's exactly-once processing rests on **asynchronous barrier snapshotting** (Carbone et al., 2015), the Chandy–Lamport adaptation described in §5.7: the JobManager periodically triggers checkpoints, barriers flow through the operator DAG, operators align and snapshot their state (heap or RocksDB backend) to durable storage, and on failure the whole job rolls back to the last complete checkpoint with sources rewound to the recorded offsets. Flink pairs this with `TwoPhaseCommitSinkFunction` for transactional sinks and with incremental RocksDB checkpoints for large state. It also pioneered *unaligned checkpoints* to avoid alignment stalls under heavy backpressure, and *savepoints* — manually-triggered, portable checkpoints used for upgrades and reprocessing. Flink's combination of low latency, robust event-time semantics, and mature state management makes it the default choice for complex, large-scale stateful streaming, and studying its documentation is one of the best ways to deepen the understanding this chapter begins.

Flink's savepoint feature deserves a final word because it embodies a capability that distinguishes mature streaming platforms: the ability to *stop a running stateful job, change it, and resume without losing state*. A savepoint captures the full state in a stable, versioned format; you can then deploy new code (with compatible state schema), possibly at different parallelism, and restore from the savepoint, continuing exactly where you left off. This makes stateful streaming jobs *operable* like ordinary services — you can upgrade, rescale, and migrate them — rather than fragile artifacts you dare not touch for fear of losing accumulated state. The savepoint capability, more than raw performance, is often what makes a streaming platform viable for long-lived production use, and its presence or absence is a key criterion when evaluating engines.

**Kafka Streams.** Kafka Streams takes a deliberately different architectural stance: it is a *library* embedded in your ordinary application rather than a cluster you submit jobs to, which makes it exceptionally easy to deploy and operate for Kafka-centric services. It achieves effectively-once via **read-process-write transactions** (§5.8): the Kafka transactional producer atomically commits output records, consumer offsets (`sendOffsetsToTransaction`), and state changelog writes, while downstream `read_committed` consumers see only committed results and producer fencing prevents zombie duplicates. State lives in local RocksDB stores backed by compacted *changelog topics*, so a failed instance's state can be rebuilt by replaying its changelog and partitions can migrate between instances. Its `KStream`/`KTable` duality — the stream-table duality that treats a changelog as a table and a table's updates as a stream — is a beautiful conceptual contribution and a practical tool for building materialized views and joins. Kafka Streams is the pragmatic choice when your data already lives in Kafka and you want stateful stream processing without operating a separate cluster.

**Google Dataflow / Apache Beam and the Dataflow Model.** Google's *Dataflow Model* paper (Akidau et al., 2015) is arguably the most influential document in modern stream processing; it reframed the whole field around the four questions — *What, Where, When, How* — and argued convincingly that batch and streaming are the same computation over bounded versus unbounded data. **Apache Beam** is the open-source SDK realizing this model: you write a pipeline once in Beam's unified API and run it on any of several *runners* (Google Cloud Dataflow, Flink, Spark, and others), decoupling the business logic from the execution engine. Beam's abstractions — windows, triggers (including early/late/speculative firings), watermarks, and accumulation modes — are the direct API embodiment of the four questions, and its "windowing and triggering" model is more general than most engines expose natively. Reading the Dataflow paper alongside Beam's programming guide is the fastest way to acquire the conceptual vocabulary the rest of the industry has adopted.

**Apache Samza and the "database inside-out" idea.** Samza, developed at LinkedIn alongside Kafka, deserves mention for crystallizing the philosophy that a streaming system is, in effect, a database turned inside-out: instead of a monolithic database that owns both storage and query processing, you decompose it into a durable log (Kafka), stateful stream processors that maintain local materialized views, and change streams that keep everything consistent. Samza's tight integration of local state (RocksDB) with a Kafka-backed changelog for fault tolerance directly inspired patterns that appear in Kafka Streams and elsewhere. Studying Samza's design and Martin Kleppmann's "Turning the database inside-out" talk is a superb way to grasp *why* the log-plus-materialized-view architecture is so powerful and how it generalizes the ideas of this chapter beyond any single vendor's product.

**Spark Structured Streaming.** Spark took a different path historically: its streaming model is fundamentally **micro-batch**, chopping the stream into small bounded batches processed by the mature Spark batch engine, which yields higher latency than true streaming but reuses Spark's optimized execution and unifies batch and streaming code under the same DataFrame API. Structured Streaming added first-class event-time and watermark support, stateful operators with checkpointing to a distributed file system, and — for lower latency — an experimental *continuous processing* mode that approaches record-at-a-time execution. Its exactly-once story combines checkpointed offsets and state with idempotent or transactional sinks. Spark Structured Streaming is the natural choice for organizations already invested in Spark for batch analytics who want to add streaming with minimal new operational surface and can tolerate its higher latency floor.

**Change-data-capture (CDC) pipelines.** A hugely important real-world application of stream processing is change-data-capture: streaming a database's write-ahead log (or binlog) as a sequence of insert/update/delete events into downstream systems. Tools like Debezium read the transaction log of a source database and publish each row change as an event to Kafka, from which stream processors maintain search indexes, caches, analytics stores, and other materialized views kept continuously in sync with the source of truth. CDC is the mechanism that lets an organization have *one* authoritative operational database and *many* derived, specialized views without dual writes (which are notoriously unreliable). It is also a beautiful illustration of the stream-table duality (§5.8): the database *table* and its *change stream* are two views of the same data, and CDC turns the table into a stream that downstream processors turn back into (different) tables. The correctness concerns of this chapter — ordering (changes must apply in log order per key), effectively-once (a replayed change must not double-apply), and bounded state — all apply directly, which is why CDC pipelines are a demanding and instructive proving ground for the concepts here.

**Fraud detection and real-time ML feature pipelines.** At the low-latency extreme, stream processing powers fraud detection and real-time machine-learning feature computation, where the value of an answer decays in milliseconds. A fraud pipeline consumes transaction events, maintains stateful per-account features (recent transaction velocity, geographic dispersion, deviation from historical patterns) in keyed state, scores each transaction against a model, and emits a decision fast enough to block a fraudulent charge before authorization completes. These pipelines stress every concept in this chapter simultaneously: event-time (to reason about transaction timing correctly despite reordering), bounded keyed state with TTL (per-account features for millions of accounts), low-latency windows and watermarks (velocity over trailing windows), and effectively-once (a double-counted transaction could falsely trigger or suppress a fraud alert). The engineering blogs of payment and fintech companies are a rich source of real-world war stories about tuning watermarks and bounding state for exactly this use case, and they consistently confirm that the theoretical machinery is what makes millisecond-latency correctness achievable.

**Netflix and LinkedIn pipelines.** The largest streaming deployments illustrate the concepts operating at extreme scale, and their public engineering writing is an unusually valuable resource precisely because these organizations were forced to confront every subtlety this chapter describes, at a scale where getting it wrong is catastrophic. Where a small pipeline might get away with a mis-tuned watermark or an unbounded state leak for months before anyone notices, a trillion-events-per-day pipeline surfaces such flaws within hours, so the operators of these systems have accumulated hard-won, specific wisdom about watermark tuning, state bounding, backpressure handling, and exactly-once sinks. Reading their blogs is like reading the field's collective bug reports and post-mortems, and it consistently validates that the abstractions in this chapter are the ones that matter in practice — the same handful of concepts recur in every large deployment's war stories.

A closing observation on all these case studies: notice how the *same small vocabulary* — event-time, watermarks, windows, checkpointing, effectively-once, replayable log — appears across every system and every organization, from a research paper to a payments company's incident report. This convergence is not coincidence but evidence that the field has genuinely identified the *right* abstractions, the ones that carve the problem at its natural joints. When a set of concepts recurs independently across many systems built by many teams solving many problems, that recurrence is the strongest available signal that the concepts are fundamental rather than incidental. That is precisely why this chapter organizes itself around those concepts: they are not one vendor's framing but the field's hard-won consensus about what stream processing fundamentally *is*. LinkedIn *invented Kafka* to solve exactly the "reliable, replayable, partitioned log" substrate that every effectively-once design requires, and its Samza stream processor and later Kafka-based pipelines process trillions of events per day for metrics, notifications, and standardization. Netflix runs enormous streaming pipelines (built on Flink and Kafka) for real-time personalization, operational insight, and their *Keystone* data pipeline, which routes and processes hundreds of billions of events daily; their engineering blogs are a masterclass in the operational realities of watermark tuning, state size management, backpressure, and exactly-once sinks at scale. Both organizations' public writings repeatedly return to the same themes this chapter emphasizes: event-time correctness, bounded state, effectively-once via idempotency, and the criticality of a durable replayable log — strong confirmation that the concepts here are not academic but the daily bread of production streaming.

---

## 8. Common pitfalls & gotchas

Streaming failures are rarely dramatic crashes; more often they are quiet correctness bugs that ship undetected because the pipeline keeps running and the numbers look plausible. The pitfalls below are the ones that recur across teams and systems, and recognizing them early saves enormous debugging pain. A unifying observation before the specifics: nearly every streaming pitfall shares the property of being *silent* — the pipeline does not error, it just produces subtly wrong results, or it slowly leaks memory, or it drops a growing fraction of data without complaint. This silence is what makes streaming bugs uniquely insidious compared to, say, a crashing web server, and it is why *instrumentation* is not a nice-to-have but a core correctness mechanism: the metrics (late-event counts, state size, checkpoint duration, end-to-end lag) are often the *only* signal that a silent pitfall is occurring. Treat the absence of those metrics as itself a pitfall.



**Forgetting that the pipeline itself can be the bottleneck that widens skew.** A self-reinforcing pitfall worth naming: when a pipeline falls behind (because of a load spike, a slow sink, or insufficient parallelism), its processing-time lag grows, which — if watermarks are derived with any processing-time component, or if downstream stages buffer — can *widen* the effective event-time skew the downstream operators observe, causing *more* events to appear late, triggering more late-firing work, which slows the pipeline further. This feedback loop can turn a transient hiccup into a sustained degradation. Breaking it requires enough headroom (parallelism, buffer sizing) that transient spikes are absorbed rather than amplified, plus backpressure that slows *ingestion* rather than letting the internal lag balloon. The lesson is that a streaming pipeline is a dynamical system with feedback, not a static function, and its stability under load is a property you must design for, not assume.

**Mixing event-time and processing-time.** The most common and most damaging mistake is using processing-time (or ingestion-time) for a computation whose correctness depends on when events *actually happened*. It is seductive because processing-time windows require no watermarks and never wait, so they are easier to write and lower latency. But the moment your data arrives out of order — which is always — processing-time aggregates attribute events to the wrong buckets, producing wrong-but-plausible numbers. The insidious part is that the bug is invisible in testing (where data often arrives in order) and only manifests in production under real network conditions. The discipline is absolute: if a business metric asks "how many X happened during time period Y," it *must* use event-time. Reserve processing-time strictly for metrics *about the pipeline itself* (throughput, lag), where order-dependence is acceptable.

**Watermarks too tight (dropping data) or too loose (adding latency).** The δ in bounded out-of-orderness is a genuine trade-off with no free setting. Too *tight* a δ makes the watermark advance aggressively, firing and closing windows before slow events arrive, so those events become late — dropped or side-outputted, silently losing data unless you measure it. Too *loose* a δ makes the watermark pessimistically lag, so *every* window waits longer than necessary, injecting latency into results that are already complete. The failure mode of "too tight" is especially dangerous because dropped-late data is invisible without an explicit counter; many teams discover a too-tight watermark only when someone notices totals are mysteriously low. Always instrument the volume of late and dropped events, and tune δ from the *observed* lateness distribution rather than guessing.

**Assuming state fits in memory forever.** A specific and common form of the unbounded-state trap is designing and testing with a small key space, where all state comfortably fits in memory, and never revisiting that assumption as the key space grows in production. The pipeline runs beautifully in staging with a thousand test users and then, months into production with ten million real users, begins swapping, garbage-collecting furiously, and eventually crashing — a failure that testing never surfaced because testing never approached the production key cardinality. The remedy is to *estimate the production key cardinality up front*, multiply by the per-key state size, and confirm the total is bounded and fits the chosen backend (moving to a disk-backed backend if not), plus set TTLs so that dead keys are reclaimed. State sizing is a capacity-planning exercise that must use production-scale numbers, not staging-scale ones, because the failure mode appears only at scale.

**Unbounded state from unmatched keys.** Stateful operators leak memory when the key space grows without bound and old keys are never reclaimed. A per-user counter with no TTL grows forever as new users arrive; a stream-stream join that buffers one side waiting for a match accumulates unmatched records indefinitely if some never match; a session store that never expires idle sessions retains them forever. The result is steady memory growth culminating in an out-of-memory crash — and then repeated crashes on restart because the restored state is still too large. The antidotes are window expiry (window state deleted once the watermark clears end + allowed-lateness) and explicit **state TTL** so quiet keys are eventually reclaimed. Never build a stateful operator without an answer to "what bounds this state?"

**Confusing the changelog/output ordering under keyed processing.** A subtle pitfall arises when downstream consumers assume a *global* ordering of a stream processor's outputs that the system only guarantees *per key*. Because keyed processing partitions work across instances, outputs for *different* keys can be interleaved arbitrarily, and only outputs for the *same* key preserve their relative order. A consumer that, say, expects all of user A's events before all of user B's — or that maintains a global counter assuming total order — will misbehave, not because the pipeline is wrong but because the consumer assumed a stronger ordering than was provided. The remedy is to document each stream's ordering guarantee explicitly (typically "FIFO per key, unordered across keys") and to design downstream logic to depend only on the guaranteed order. Assuming a total order where only a per-key order exists is a recurring integration bug at the boundary between a stream processor and its consumers.

**Non-idempotent sinks under replay.** Because recovery replays records, any sink that is not idempotent will double-apply on replay: `INSERT` creates duplicate rows, `counter += x` double-counts, sending an email sends it twice. Teams that carefully implement checkpointing for internal exactly-once often forget that the guarantee stops at the pipeline boundary — the *external* effect is only effectively-once if the sink absorbs duplicates. The fix is an idempotent upsert keyed by a deterministic identifier, a dedup table, or a transactional sink. The failure is particularly nasty because it only manifests *after a crash and recovery*, which may not happen for weeks, so it survives testing and ambushes you in production during the very incident (a crash) when you most need correctness.

**Treating the watermark as exact.** A conceptual pitfall underlying several others is quietly believing, in the back of one's mind, that the watermark *is* a guarantee of completeness rather than a heuristic — and therefore that once a window fires, it is truly, permanently complete. This belief leads to designs with no late-data handling ("windows fire when complete, so there is nothing to handle afterward"), which silently drop every straggler. The corrective is to hold, at all times, the mental posture that a fired window is *provisionally* complete and that stragglers are expected, so that late-data handling is designed in from the start rather than bolted on after the first "why are our totals low?" incident. The watermark buys you a *reasonable moment to act*, not certainty; internalizing that distinction is what makes an engineer design robust late-data policies instead of assuming they are unnecessary.

**Checkpoint alignment stalls and backpressure.** Aligned barrier checkpointing (§5.7) requires a multi-input operator to wait for the barrier on all inputs before snapshotting. Under heavy backpressure or with a slow input, alignment can stall — the operator blocks the fast inputs while waiting for the slow one, and if the slow input is slow *because* of backpressure, checkpoints take longer and longer, sometimes timing out and failing repeatedly. This is a real operational headache at scale, and it manifests as growing checkpoint durations and eventually failed checkpoints, which means recovery would rewind further and reprocess more. Mitigations include increasing buffer sizes, reducing checkpoint frequency, addressing the root-cause skew, or switching to *unaligned* checkpoints that snapshot in-flight buffers instead of waiting — trading larger snapshots for freedom from alignment stalls.

**"Exactly-once" misunderstood.** Perhaps the most pervasive conceptual pitfall is believing a system's "exactly-once" label means the external world is magically guaranteed to see each effect once, for arbitrary side effects. It does not — exactly-once *delivery* to arbitrary external systems is impossible (you cannot un-send an email), and every real "exactly-once" is exactly-once *processing* (effectively-once) that requires *your* sink to be idempotent or transactional to extend the guarantee externally. Teams that trust the label without implementing sink idempotency get duplicates on the first crash and are baffled because "the docs said exactly-once." The mental correction is to always ask, for any exactly-once claim, "exactly-once *where* — internal state only, Kafka-to-Kafka, or truly end-to-end to my external sink? — and what did *I* have to do at the sink to earn the end-to-end version?"

**Reprocessing that changes results because logic is non-deterministic.** A pitfall that surfaces during reprocessing (replaying history through updated code, or recovering from a checkpoint) is that the pipeline produces *different* results the second time because the processing logic is non-deterministic. Common culprits are calling `time.Now()` inside processing (use event-time instead), generating random values or UUIDs without a deterministic seed, performing enrichment lookups against a mutable external store whose contents changed between runs, or relying on the arrival order of records that reorder on replay. The symptom is baffling: recovery "works" but the numbers do not match, or a reprocessed backfill disagrees with the original run. The fix is to make processing deterministic — a precondition of effectively-once, not an optional nicety — by eliminating wall-clock and random dependencies, snapshotting enrichment data, and designing logic to be order-independent. Non-determinism does not announce itself; it silently voids the replay guarantee, so it must be hunted proactively.

**Small-files and state-explosion from over-fine windows.** A configuration pitfall is choosing windows so fine that the *number* of windows explodes: sub-second tumbling windows over a high-cardinality key space produce an enormous number of tiny window states and, at the sink, a flood of tiny outputs (the "small files problem" when writing to a file/object store). Each window carries fixed per-window overhead, so millions of near-empty windows waste memory and I/O disproportionate to the data they hold. The remedy is to size windows to the actual granularity the question needs (rarely finer than seconds for most business metrics), to consider pre-aggregation, and at the sink to batch small outputs. This pitfall is the mirror image of the sliding-window overlap trap: both stem from configuring the *time* dimension without accounting for its multiplicative effect on state and output volume.

**Out-of-order watermarks and idle partitions.** Both of these liveness bugs share a common signature — the pipeline is healthy and receiving data, yet results stop appearing — which makes them especially confusing to diagnose because nothing has obviously failed. The key diagnostic is to *monitor the watermark itself* as a first-class metric: if the watermark has stopped advancing while data keeps flowing, you have a liveness bug (idle partition, stuck generator, or backward-watermark guard blocking progress), not a data problem. Exposing the current watermark per operator, and alerting when it stalls despite active input, is the single most valuable observability investment for catching these liveness failures early. A pipeline that reports "input flowing, watermark frozen, no windows firing" has diagnosed itself; without the watermark metric, the same situation presents as a baffling "why did the dashboard stop updating?" with no obvious cause.

Two related liveness bugs deserve mention. First, if any code path allows a watermark to move *backward*, downstream operators may re-open finalized windows into inconsistent state — watermarks must be strictly monotonic. Second, because an operator takes the *minimum* watermark across its inputs, a single *idle* input partition (receiving no data, hence emitting no watermark advancement) drags the minimum down and stalls the entire pipeline's event-time progress, so windows never fire even though most partitions have plenty of data. The fix is an *idleness timeout* that lets an operator temporarily exclude a silent input from the minimum — a small, deliberate correctness compromise in exchange for restored liveness.

---

## 9. Best practices & when to use vs. not

The following guidance distills the chapter into actionable decisions. Treat it as a decision guide, not dogma; every real system has context that shifts the balance. Best practices in streaming are unusually consequential because, as §8 emphasized, the failures are silent — a violated best practice does not announce itself with an error but with slowly-corrupting data or slowly-growing memory. This makes the practices below less like style preferences and more like safety procedures: skipping them rarely fails immediately, which is precisely what makes skipping them dangerous, because the failure arrives later, disconnected from the omission that caused it. Read each practice with the question "what silent failure does following this prevent?" — the answer, given in each case, is what makes the practice worth the discipline it demands.

Before the specific decisions, one meta-principle governs all streaming design: **make correctness explicit and measurable, then optimize for latency and cost within that envelope.** It is tempting to chase low latency first and bolt on correctness later, but the failure modes of streaming (silent reordering errors, invisible dropped data, replay duplicates) are precisely the kind that do not announce themselves, so a "fast but subtly wrong" pipeline can run for months before anyone notices — by which time the corrupted data has propagated everywhere. The disciplined order is: first decide the required guarantee (which usually means event-time plus effectively-once for business-critical work), then instrument the correctness signals (late-event counts, checkpoint durations, state size, end-to-end lag), and only then tune δ, window sizes, parallelism, and checkpoint frequency for latency and cost *within* the correctness envelope you have made visible. Correctness you cannot measure is correctness you do not have.

**Lambda versus Kappa: choosing an architecture.** The Lambda-versus-Kappa debate is really a debate about *trust*: do you trust your streaming layer to be the authoritative, correct answer, or do you keep a batch layer as a safety net that recomputes the truth? Framing it as a trust question clarifies why the industry has moved toward Kappa over time — as streaming engines matured to provide event-time correctness and effectively-once processing, the streaming layer *earned* the trust that Lambda withheld, making the batch safety net redundant maintenance overhead. But the trust must be genuinely earned in your specific deployment: a streaming pipeline with mis-tuned watermarks, non-idempotent sinks, or untested recovery is *not* trustworthy, and for such a pipeline a Lambda safety net may be prudent until the streaming layer is hardened. The architecture choice thus tracks the maturity of your streaming implementation, not merely a preference for one diagram over another.

Reach for **Kappa** (a single streaming pipeline that serves as the source of truth, with reprocessing done by replaying the log) when your streaming engine is mature enough to be authoritative — meaning it provides event-time correctness, effectively-once processing, and durable replayable input — because Kappa eliminates the duplicated-logic maintenance burden of Lambda. Reach for **Lambda** (parallel batch and speed layers, batch being authoritative) when you have a large existing batch investment you trust, when regulatory or auditing requirements demand a separately-computed batch "book of record," or when your streaming layer is not yet trusted for correctness. The industry trend is decisively toward Kappa as streaming engines matured, but Lambda remains legitimate where a batch source of truth is genuinely required. The decisive question is: "can my streaming pipeline be *the* correct answer, or do I need batch to check its work?"

**Start simple and add sophistication only when justified.** A pervasive best practice, easy to state and hard to follow, is to begin with the simplest configuration that could possibly work and add complexity only in response to a demonstrated need. Start with the coarsest windows the question tolerates, a conservative-but-not-paranoid watermark, a modest allowed lateness, and an idempotent sink; deploy; *measure* the late-event fraction, the state size, the latency, and the checkpoint durations; and then adjust the specific knob that the measurements show is wrong. The opposite approach — configuring elaborate multi-trigger, tightly-tuned, sliding-window sophistication up front — produces pipelines that are hard to reason about, hard to operate, and usually mis-tuned because the tuning was done without data. Streaming systems have many knobs precisely so that you *can* tune them to reality, but the tuning must be driven by measurement, not by anticipatory cleverness.

**State backend selection.** Choose the state backend to match your state size and latency needs. A heap/in-memory backend is fastest and simplest but caps state at available RAM and suffers garbage-collection pauses as state grows — appropriate for small state and lowest latency. A RocksDB (LSM, on-disk) backend supports state far larger than RAM at some read/write latency cost and pairs with incremental checkpointing to keep checkpoint durations manageable — the default for large stateful jobs. In the Kafka Streams world, the equivalent decision is trusting local RocksDB backed by changelog topics for rebuildability. The mistake to avoid is running large state on a heap backend and being surprised by GC pauses and out-of-memory failures; when state grows beyond a few gigabytes, move to a disk-backed backend deliberately rather than waiting for the crash that forces the issue.

**Choosing a window type.** Use **tumbling** windows for periodic, non-overlapping reports where each event belongs to exactly one period — hourly revenue, daily counts, per-minute error rates. Use **sliding** windows for smoothed, continuously-refreshed aggregates — rolling averages, "in any N-minute span" alerts — but budget for the state cost, which scales with the overlap factor `size/slide`. Use **session** windows for activity-driven grouping where the boundaries depend on the data — user sessions, bursts of sensor activity, "activity followed by silence" — accepting the extra complexity of session merging. When in doubt, prefer the simplest window that answers the question, because simpler windows use less state and are easier to reason about; escalate to sliding or session only when the question genuinely demands it.

**Event-time versus processing-time, decisively.** Since this is the most consequential single decision, restate it as a rule with no exceptions for correctness-sensitive work: if the *correctness* of a result depends on *when events actually occurred*, use event-time; otherwise, and only for metrics *about the pipeline's own operation*, processing-time is acceptable. When in doubt, use event-time — the cost is some added latency and the machinery of watermarks, but the alternative is silently-wrong results under the reordering that production guarantees. The rare legitimate uses of processing-time (throughput counters, lag alarms, coarse rate limits) are all cases where you are genuinely asking about the *pipeline*, not the *world*. Train yourself to reflexively ask "is this question about the world or about the pipeline?" — the answer dictates the clock, and getting the clock right is the foundation on which all other correctness rests.

**Watermark strategy.** Derive δ from *measured* lateness, not intuition: instrument the distribution of event-time skew at your source and set δ to cover a high percentile (e.g., p99), accepting that the remaining tail is handled as late data. Pair every watermark with a deliberate late-data policy: a modest **allowed lateness** `L` for the common case of mildly-late events, plus a **side output** for the rare severely-late events so nothing is silently dropped, plus **monitoring** of both so you can retune. Handle **idle partitions** with an idleness timeout to preserve liveness. And never let a watermark move backward. The overarching principle: watermarks are the latency/completeness dial, so tune them consciously against real data rather than leaving them at a default.

**State TTL and bounding.** Every stateful operator must have an explicit answer to "what bounds this state?" For windowed state, the bound is window expiry driven by the watermark (state deleted once `W ≥ end + L`). For non-windowed keyed state (per-key counters, join buffers, dedup tables), set an explicit **TTL** so idle keys are reclaimed, and choose the TTL from how long a key can plausibly stay relevant. Size your state backend accordingly — RocksDB for large state that exceeds RAM, heap for small fast state — and use incremental checkpoints for large RocksDB state to keep checkpoint durations manageable. Treat state size as a first-class SLO with alerting, because unbounded state is one of the most common production killers (§3, §8).

**Sink idempotency.** Treat sink idempotency as a *non-negotiable requirement* for any correctness-sensitive pipeline, on par with checkpointing itself, because the two together are what deliver end-to-end effectively-once — checkpointing handles the internal state, the idempotent sink handles the external effect, and neither alone suffices. Make every sink either idempotent or transactional, because at-least-once delivery plus replay *guarantees* duplicates and only the sink can absorb them. Prefer an **idempotent upsert** keyed by a deterministic identifier (e.g., `key#windowStart`) whenever a natural deterministic key exists — it is simpler, more portable, and works against systems that lack transactions. Use a **transactional / two-phase-commit sink** only when idempotency is genuinely impossible and the external system supports transactions coordinated with checkpoints. Either way, remember that the pipeline's internal exactly-once guarantee extends to the external world *only* through this sink discipline; without it, you have at-least-once no matter how carefully you checkpoint.

**Parallelism and partitioning.** Choose the parallelism (number of parallel instances) of each stateful operator based on throughput needs, but remember that keyed state is partitioned by key, so parallelism is effectively capped by key cardinality — you cannot usefully have more parallel instances than distinct keys, and skewed key distributions (a few "hot" keys receiving most of the traffic) can bottleneck a single instance regardless of total parallelism. Address hot keys with techniques like key-salting (splitting a hot key into sub-keys aggregated in a second stage) or local pre-aggregation before the keyed shuffle. Also anticipate *rescaling*: if you expect to change parallelism over the operator's life, understand that keyed state must be redistributed via key-groups, which is a heavyweight operation, so choose an initial parallelism and a maximum parallelism (key-group count) thoughtfully rather than repeatedly rescaling. Partitioning decisions made early are expensive to change later.

**Testing streaming pipelines.** Because "the expected output" of a streaming pipeline depends on ordering, watermarks, lateness, and crashes (§1.2), test with *deterministic simulation*: inject a virtual clock and a controllable source so you can feed exactly-controlled arrival orders, then assert *invariants* rather than exact outputs — no data lost beyond the side output, no double-counting after a simulated crash-and-recover, state remains bounded, results are identical across replays. Run everything concurrency-sensitive under the race detector. Deliberately inject the adversarial conditions production will inflict: out-of-order arrival, duplicates, delayed and idle partitions, and crashes at every point in the checkpoint cycle. A streaming pipeline tested only on nicely-ordered, crash-free input is essentially untested for the conditions that matter, so invest in the simulation harness early; it is the single highest-leverage testing investment in the whole discipline.

**Monitoring and observability.** Because streaming failures are silent (§8), a streaming pipeline without thorough observability is a pipeline you cannot trust, so treat monitoring as part of the pipeline, not an afterthought. At minimum, expose and alert on: the current watermark per operator (to catch liveness stalls), end-to-end lag (event-time now minus watermark, to catch falling behind), the counts of on-time / late / dropped events (to tune δ and L and catch data loss), state size per operator (to catch unbounded-state leaks before they crash the process), and checkpoint duration and success rate (to catch alignment stalls and growing recovery windows). Each of these metrics maps directly to a specific silent failure this chapter has described, and together they convert the pipeline from an opaque box that "seems fine until it isn't" into an instrument that reports its own health. The presence of this monitoring is one of the clearest signals distinguishing a hobby pipeline from a production-grade one.

**When *not* to use stream processing.** Streaming is not free — it adds operational complexity (checkpointing, watermarks, state management, exactly-once plumbing) that a simple batch job avoids. If your latency requirement is genuinely "once a day is fine," a batch job is simpler, cheaper to operate, and easier to reason about, and you should use it. If your data is naturally bounded and you need multiple passes or complex joins over the whole dataset, batch is often a better fit. If your team lacks the operational maturity to run a stateful streaming system (monitoring, on-call, state size management), the complexity may outweigh the latency benefit. Use streaming when low latency is a *real* business requirement, when incremental computation is genuinely cheaper than repeated batch, or when you are building event-driven architecture where the stream is the source of truth — and be honest when those conditions do not hold.

---

## 10. Glossary

The vocabulary of stream processing is unusually precise, and using terms correctly is itself a mark of understanding — "exactly-once" versus "effectively-once," "window fired" versus "window closed," "event-time" versus "ingestion-time" are distinctions that carry real technical weight, not synonyms. The glossary below defines each term as it is used in this chapter and, where relevant, notes the distinction that the term is meant to preserve. When you read a system's documentation, cross-referencing its terminology against these definitions is a reliable way to detect where that system's usage differs from the general model — differences that often reveal important design choices.

- **Stream processing** — computation over an unbounded, continuously-arriving sequence of records, producing results incrementally with low latency.
- **Data pipeline** — the end-to-end assembly of sources, transforming operators, and sinks that move and process data.
- **Bounded data** — a finite, complete dataset with a known end (e.g., a file); the domain of batch processing.
- **Unbounded data** — an infinite, ever-growing sequence with no end (e.g., a live event feed); the domain of streaming.
- **Stateless operator** — computes each output solely from the current record (map, filter, flatMap); trivially parallel and recoverable.
- **Stateful operator** — consults and updates accumulated state across records (count, aggregate, join, sessionize).
- **Keyed state** — state partitioned by a key so each parallel operator instance owns a disjoint subset of keys and their state.
- **Dataflow model** — the conceptualization of a streaming program as a directed acyclic graph of operators connected by streams.
- **DAG** — directed acyclic graph; the shape of a dataflow topology, whose acyclicity simplifies scheduling and checkpointing.
- **Task (pipeline) parallelism** — running different operators concurrently as a pipeline of stages.
- **Data parallelism** — running multiple copies of the same operator, each on a disjoint data partition.
- **Event-time** — the time an event actually occurred in the real world, stamped by the producer; the clock for correctness.
- **Processing-time** — the wall-clock time on the operator handling a record now; depends on arrival timing, not reality.
- **Ingestion-time** — the wall-clock time a record first entered the streaming system, assigned once at the source.
- **Event-time skew** — the variable, potentially unbounded gap between when an event happened and when it arrives.
- **Window** — a finite slice of event-time (or activity) over which an aggregation is well-defined and can be finalized.
- **Tumbling window** — fixed-size, non-overlapping, contiguous windows; each event in exactly one.
- **Sliding window** — fixed-size windows advancing by a slide smaller than the size, so they overlap; each event in multiple.
- **Session window** — data-driven, variable-size windows separated by gaps of inactivity; may merge on late data.
- **Session gap** — the maximum inactivity period that keeps a session window open.
- **Watermark** — a marker asserting that event-time has advanced past a value `W`, so no earlier events are expected.
- **Bounded out-of-orderness** — a watermark strategy `W = maxSeen − δ` assuming events are at most δ out of order.
- **Late event** — an event arriving after the watermark has passed the end of the window it belongs to.
- **Allowed lateness (L)** — a grace period beyond the watermark during which late events still update and re-fire a window.
- **Side output** — a separate stream to which over-late (or otherwise special) records are routed instead of being dropped.
- **Trigger** — a policy deciding when to materialize a window's current result (on-time, early/speculative, late).
- **Accumulation mode** — how a re-firing relates to prior results: replace, accumulate, or retract-and-restate.
- **At-most-once** — each event processed zero or one times; may lose data, never duplicates.
- **At-least-once** — each event processed one or more times; never loses data, may duplicate.
- **Exactly-once (processing) / effectively-once** — each event affects state and results once, via replay + snapshots/transactions + idempotent sinks.
- **Checkpoint / snapshot** — a globally consistent capture of all operator state plus source offsets, used for recovery.
- **Checkpoint barrier** — a marker injected by sources that flows through the DAG to delimit a consistent snapshot.
- **Barrier alignment** — a multi-input operator waiting for the barrier on all inputs before snapshotting, ensuring a consistent cut.
- **Chandy–Lamport algorithm** — the 1985 distributed snapshot algorithm underlying Flink's asynchronous barrier snapshotting.
- **Read-process-write transaction** — Kafka Streams' atomic commit of outputs, consumer offsets, and state changelog together.
- **Fencing (zombie fencing)** — rejecting a resurrected stale processor instance's writes via a stable transactional id.
- **Idempotent sink** — a sink whose repeated application has the same effect as a single application (e.g., keyed upsert).
- **Transactional sink** — a sink that commits outputs and progress markers atomically, often via two-phase commit tied to checkpoints.
- **State backend** — the storage subsystem holding keyed state (heap or RocksDB) and participating in checkpointing.
- **Changelog topic** — a compacted Kafka topic mirroring state updates so state can be rebuilt by replay.
- **State TTL** — a time-to-live on keyed state entries so idle keys are reclaimed, bounding state.
- **Backpressure** — the propagation of slowness upstream via bounded buffers, self-throttling the pipeline to its slowest stage.
- **Lambda architecture** — parallel batch (authoritative) and speed (low-latency) layers computing the same results.
- **Kappa architecture** — a single streaming pipeline as source of truth, with reprocessing via log replay.
- **Stream-table duality** — the equivalence between a changelog stream and a table it materializes (Kafka Streams' KStream/KTable).

---

## 11. Further reading

The literature on stream processing is unusually rich and unusually readable; the following works are the canon, and reading even three or four of them will transform your understanding from operational to foundational. A suggested reading order for someone starting fresh: begin with Akidau's "Streaming 101/102" for accessible intuition, then read the Dataflow Model paper for the formal framework, then Kleppmann's DDIA Chapter 11 for the systems context, then the Flink and Chandy–Lamport papers for the checkpointing mechanics, and finally Kreps's essays for the architectural philosophy. Each builds on the vocabulary and intuition of the previous, and the sequence takes you from "what are windows and watermarks" to "why the log is the unifying abstraction of data systems" in a coherent arc.

- **Carbone, Katsifodimos, Ewen, Markl, Haridi, Tzoumas — "Apache Flink: Stream and Batch Processing in a Single Engine" (2015)** and the companion **"Lightweight Asynchronous Snapshots for Distributed Dataflows" (Carbone et al., 2015).** These papers describe Flink's architecture and its asynchronous barrier snapshotting — the practical Chandy–Lamport adaptation at the heart of §5.7. Essential reading for understanding how consistent snapshots are taken without stopping a running dataflow.
- **Akidau, Bradshaw, Chambers, Chernyak, Fernández-Moctezuma, Lax, McVeety, Mills, Perry, Schmidt, Whittle — "The Dataflow Model: A Practical Approach to Balancing Correctness, Latency, and Cost in Massive-Scale, Unbounded, Out-of-Order Data Processing" (2015).** The single most influential streaming paper; it introduces the What/Where/When/How framing, the unification of batch and streaming, and the formal treatment of windows, triggers, watermarks, and accumulation modes. Read it slowly; every paragraph earns its place.
- **Tyler Akidau — "Streaming 101" and "Streaming 102" (O'Reilly Radar blog posts), later expanded into the book "Streaming Systems" (Akidau, Chernyak, Lax, 2018).** The most accessible on-ramp to event-time, watermarks, windows, and triggers, written by one of the Dataflow authors. "Streaming 101/102" are the recommended first read for anyone new to the field; the book is the definitive deep treatment.
- **Chandy, Lamport — "Distributed Snapshots: Determining Global States of Distributed Systems" (1985).** The foundational algorithm for capturing a consistent global snapshot of a running distributed computation via markers, without freezing the system. Every checkpointing mechanism in this chapter traces back to this paper; reading the original clarifies *why* barrier alignment produces a consistent cut.
- **Kleppmann — "Designing Data-Intensive Applications" (2017), especially Chapter 11 ("Stream Processing") and Chapter 12 ("The Future of Data Systems").** The best textbook treatment of streaming in the broader context of data systems, covering event logs, change-data-capture, stream-table duality, exactly-once, and the Lambda/Kappa debate with characteristic clarity and balance. If you read only one book alongside this chapter, make it this one.
- **Kreps — "The Log: What every software engineer should know about real-time data's unifying abstraction" (2013) and "Questioning the Lambda Architecture" (2014).** Jay Kreps (co-creator of Kafka) makes the case for the log as the universal substrate and articulates the Kappa architecture as an alternative to Lambda. These essays are the intellectual origin of much modern streaming practice.
- **Apache Kafka documentation — "Exactly Once Semantics" and the transactional producer/consumer design.** The authoritative description of Kafka's transactions, idempotent producer, `read_committed` isolation, and zombie fencing that underpin §5.8. The KIP (Kafka Improvement Proposal) documents for exactly-once are unusually detailed and worth reading for the design rationale.
- **Apache Beam Programming Guide.** The practical API embodiment of the Dataflow Model; its sections on windowing, triggers, and watermarks are the best hands-on complement to the theory in this chapter.

---

## 12. Test your understanding

Work these in order; the later questions integrate multiple concepts and mirror the kind of reasoning asked in system-design interviews for streaming roles. Attempt each answer *before* expanding the solution — the act of formulating your own answer, even a wrong one, engages the reasoning far more deeply than reading a correct answer passively. If your answer disagrees with the given one, treat the disagreement as the most valuable part of the exercise: it points precisely at a misconception worth correcting, which is exactly the sort of misconception that would otherwise ship to production.

**1. (Conceptual)** Explain the difference between event-time and processing-time, and give one metric for which each is the *correct* clock.

<details><summary>Answer</summary>
Event-time is when an event actually occurred (stamped by the producer); processing-time is the wall-clock time when an operator handles it (depends on arrival timing). Use event-time for correctness-sensitive business metrics like "purchases per hour" — the answer must reflect when purchases really happened regardless of network delay. Use processing-time for pipeline-operational metrics like "records processed per second by this operator" — here you genuinely care about the pipeline's throughput now, and order-dependence is acceptable.
</details>

**2. (Conceptual)** Why is a watermark called a *heuristic* rather than a *guarantee*? What is the consequence of this for pipeline design?

<details><summary>Answer</summary>
Because event-time skew is unbounded in the worst case, no watermark can be both prompt and perfectly correct — it *asserts* completeness up to `W` but can be violated by an unexpectedly late event. The consequence is that every watermark must be paired with a deliberate late-data policy (drop, allowed lateness with late firings, or side output) plus monitoring, because some fraction of events will inevitably arrive after their watermark and must be handled explicitly rather than assumed away.
</details>

**3. (Applied)** A window has `end = 5000` (ms), allowed lateness `L = 1000`. An event for this window arrives when the current watermark is `W = 5500`. What happens to it? What if `W = 6200`?

<details><summary>Answer</summary>
With `W = 5500`: since `end ≤ W < end + L` (5000 ≤ 5500 < 6000), the event is within allowed lateness, so it updates the window's accumulator and triggers a *late firing* emitting the corrected value. With `W = 6200`: since `W ≥ end + L` (6200 ≥ 6000), the grace period has expired and the window's state was discarded, so the event is *too late* and is routed to the **side output** (not silently dropped). This is exactly the two-comparison decision tree: `W ≥ end` (fire) and `W ≥ end + L` (discard/side-output).
</details>

**4. (Applied)** You configure a sliding window of size 1 hour sliding every 10 seconds and are shocked by the memory usage. Explain why, and what you would change.

<details><summary>Answer</summary>
The overlap factor is `size/slide = 3600s / 10s = 360`, so *every event is assigned to 360 overlapping windows*, meaning both state and per-event compute are ~360× that of a single tumbling window of the same size. To fix it: increase the slide (accepting coarser refresh), reduce the window size if the question allows, or reconsider whether a sliding window is truly needed versus a tumbling window plus a separate rolling computation. The lesson is that `size/slide` is an explicit cost budget, not a free parameter.
</details>

**5. (Conceptual)** What does "exactly-once" actually guarantee in a system like Flink, and what must *you* still do to make an external database sink correct?

<details><summary>Answer</summary>
Flink's "exactly-once" guarantees exactly-once *processing semantics*: internal operator state and source-offset advancement are consistent (via barrier snapshots), so on recovery the internal computation reflects each event once. It does *not* magically make arbitrary external side effects happen once. To make an external database sink correct, *you* must make it idempotent (e.g., an upsert keyed by a deterministic id like `key#windowStart`) or transactional (two-phase commit tied to checkpoints), so that duplicates from replay do not double-apply. Without sink discipline, the external effect is only at-least-once.
</details>

**6. (Applied)** In barrier checkpointing, why must a two-input operator *align* barriers before snapshotting? What goes wrong without alignment?

<details><summary>Answer</summary>
Alignment ensures the snapshot represents a *consistent cut*: all records before the barrier are included in the snapshot and none after it. Without alignment, a fast input's post-barrier records could be folded into the state while a slow input's pre-barrier records are not yet processed, producing an inconsistent cut. On recovery from such a snapshot, the fast input's post-barrier records would be reprocessed (double-counted) because their offset was rewound but their effect was already in the snapshot. Alignment is the price of a consistent snapshot; the trade-off is that it can stall under backpressure, which is why unaligned checkpoints exist as an alternative.
</details>

**7. (Interview)** Design the delivery semantics for a billing pipeline that reads purchase events from Kafka and writes per-user monthly totals to a database. What guarantee do you need and how do you achieve it end-to-end?

<details><summary>Answer</summary>
Billing demands effectively-once (no lost or double-counted charges). Achieve it with the four pillars: (1) a *replayable source* — Kafka with committed offsets you can rewind; (2) *deterministic processing* — event-time windowing by month, keyed by user, in a stateful operator; (3) *consistent snapshots or transactions* — checkpoint the aggregation state atomically with the source offsets (Flink barrier snapshots or Kafka Streams read-process-write transactions); and (4) an *idempotent sink* — write monthly totals via an upsert keyed by `(userId, month)` so replays overwrite rather than add. Use event-time (a purchase timestamped on the last day of the month that arrives on the 1st must count in the correct month), a watermark tuned to observed lateness, allowed lateness plus a side output for stragglers, and state TTL so old months are eventually reclaimed. Monitor late/dropped events since billing cannot silently lose data.
</details>

**8. (Interview / stretch)** Your streaming pipeline's event-time watermark has stopped advancing even though most partitions are receiving data, and no windows are firing. What is the most likely cause and the fix?

<details><summary>Answer</summary>
The most likely cause is an *idle partition*: because an operator takes the *minimum* watermark across all inputs, a single partition receiving no data emits no watermark advancement and drags the minimum down, stalling event-time progress and preventing any window from firing. The fix is an *idleness timeout* that lets the operator temporarily exclude a silent input from the minimum-watermark computation, restoring liveness at the cost of a small, deliberate correctness risk if that partition later resumes with old-timestamped data. Secondary suspects: a watermark generator that stopped advancing due to a stuck `maxSeen`, or a source connector not emitting watermarks at all.
</details>

### Advanced / stretch questions

1. Prove informally that barrier alignment on an acyclic DAG produces a consistent global snapshot in the Chandy–Lamport sense, and explain why cycles complicate the argument.
2. Show how the stream-table duality lets you implement a windowed aggregation as a continuously-updated table, and relate the table's changelog to allowed-lateness late firings.
3. Given a measured event-time lateness distribution, derive a principled procedure for choosing δ (watermark slack) and `L` (allowed lateness) to hit a target on-time completeness while bounding state.
4. Explain why exactly-once *delivery* is impossible for arbitrary side effects but effectively-once *processing* is achievable, and identify precisely which of the four pillars each impossibility/possibility hinges on.

---

## 13. Hands-on exercises

Reading builds recognition; implementing builds understanding. Each exercise includes a "why this matters" note connecting it to real practice. Do them in Go, run `go test -race ./...` on anything concurrent, and inject faults (reordering, duplicates, crashes) to stress your assumptions. A meta-instruction that applies to all five: after each exercise works on well-behaved input, *deliberately break the assumptions* — feed out-of-order events, duplicate records, crash the process mid-stream, starve a partition — and observe what happens. The gap between "works on the happy path" and "works under adversarial conditions" is precisely the gap between a toy and a real stream processor, and closing it by hand is where the deep learning happens. Treat every green test as an invitation to find the input that turns it red.

### Exercise 1 — Starter: Tumbling-window counter with event-time
Implement a single-key tumbling-window counter that assigns records to windows by event-time and emits each window's count when a watermark passes its end. Feed it deliberately out-of-order records and verify counts land in the correct windows.

*Why this matters:* this is the atom of all stateful streaming. Building it forces you to internalize that window assignment is pure event-time arithmetic (`⌊τ/w⌋·w`) independent of arrival order, and that the watermark — not the arrival of the "next" record — is what triggers a window to fire. When your out-of-order records still land in the right windows, you will have proven to yourself that event-time semantics actually work.

### Exercise 2 — Intermediate: Watermark generator with bounded out-of-orderness
Implement a monotonic watermark generator using `W = maxSeen − δ`, interleaving watermarks into a record stream. Then build a small harness that measures, for a given δ and a given lateness distribution, what fraction of events end up "late." Plot late-fraction versus δ.

*Why this matters:* this exercise turns the abstract latency/completeness trade-off into a curve you can see. Watching the late-fraction fall as δ grows (and latency rises) makes the watermark's fundamental tension concrete, and the harness is exactly the tool you would use in production to tune δ from real data rather than guessing — the single most valuable watermark skill.

### Exercise 3 — Intermediate: Allowed lateness and side outputs
Extend Exercise 1 to support allowed lateness `L`: keep window state alive until `W ≥ end + L`, re-firing on late events within the grace period, and routing over-late events to a side-output channel. Verify that the same late event is handled as an on-time add, a late update, or a side-output depending on watermark position (replicate the §7b trace).

*Why this matters:* late-data handling is where streaming correctness is won or lost, and the three-way fate of a late event (on-time / late-update / side-output) is the crux. Implementing it — and reproducing the §7b trace with your own code — cements the two-comparison decision tree (`W ≥ end`, `W ≥ end + L`) that governs every late event in every real system.

### Exercise 4 — Advanced: Barrier checkpointing and recovery in a simulated DAG
Build a small in-memory dataflow of two sources → a join → a sink. Implement checkpoint barriers with alignment at the join, snapshot operator state to a map, and simulate a crash (drop all in-memory state) followed by recovery from the last complete checkpoint with sources rewound to snapshotted offsets. Verify that recovery reproduces the exact pre-crash result with no gaps or duplicates.

*Why this matters:* this is Chandy–Lamport made tangible. Implementing alignment and watching a crash-and-recover cycle reproduce the correct answer is the most convincing possible demonstration of *why* consistent snapshots plus offset rewind yield effectively-once internal state. Then deliberately *break* alignment and observe the double-count — the fastest way to understand why alignment is non-negotiable.

### Exercise 5 — Project: An effectively-once pipeline end-to-end
Build a complete pipeline: a replayable source (an in-memory log with offsets you can rewind), an event-time tumbling-window aggregation with watermarks and allowed lateness, consistent checkpointing of state-plus-offsets, and an idempotent sink (an upsert into a map keyed by `key#windowStart`). Then run a chaos harness that randomly crashes and recovers the pipeline, duplicates and reorders records, and verify the final sink state is identical to a single clean run.

*Why this matters:* this capstone integrates every concept in the chapter — replayable source, event-time, watermarks, late data, consistent checkpointing, and idempotent sinks — into the four-pillar effectively-once recipe. The chaos harness is the real test: if your sink state survives random crashes, duplicates, and reordering unchanged, you have *built* effectively-once rather than merely read about it, and you will understand viscerally why each pillar is load-bearing (try removing sink idempotency and watch the totals inflate on the first crash).

---

## 14. Common misconceptions

Each misconception below is a half-truth that trips up even experienced engineers. Read the ✅ correction slowly; if the ❌ version sounds reasonable to you, that is precisely the belief most worth fixing. What makes these particular beliefs dangerous is that each is *approximately* true in benign conditions — processing-time really is close to event-time when the network is fast; a system labeled exactly-once really does handle many cases correctly — so they survive casual testing and only fail under the adversarial conditions (load, reordering, crashes) that production eventually supplies. The correction in each case is not to reject the intuition entirely but to understand its precise limits and the machinery that exists to handle the cases where it breaks.

### Misconception 1: Processing-time is a fine approximation of event-time
- ❌ **Wrong:** "Events usually arrive quickly, so bucketing by arrival time (processing-time) is close enough to bucketing by when they happened."
- ✅ **Right:** Event-time skew is variable and unbounded — a mobile client offline for hours flushes events with huge skew, and even server pipelines have multi-second spikes under GC or network blips. Processing-time buckets attribute out-of-order events to the wrong time period, producing wrong-but-plausible results. Any correctness-sensitive time metric *must* use event-time with watermarks; processing-time is only for pipeline-operational metrics.

### Misconception 2: "Exactly-once" means each external effect happens exactly once
- ❌ **Wrong:** "If the system says exactly-once, my database writes / emails / API calls will each happen exactly one time automatically."
- ✅ **Right:** Exactly-once *delivery* to arbitrary external systems is impossible (you cannot un-send an email). Real systems provide exactly-once *processing* (effectively-once): internal state and source offsets advance consistently, but the external effect is only once if *your sink* is idempotent or transactional. Without sink discipline, the first crash produces duplicates despite the "exactly-once" label.

### Misconception 3: A bigger watermark slack (δ) is always safer
- ❌ **Wrong:** "To avoid ever dropping late data, just set a very large δ so the watermark waits a long time."
- ✅ **Right:** A large δ makes the watermark lag, which delays *every* window's firing — you pay latency on all your results, including the vast majority that were already complete, to accommodate a rare tail. The right approach is to set δ from the measured lateness distribution (covering, say, p99) and handle the remaining tail with allowed lateness plus a side output, rather than inflating δ to cover the worst case at everyone's expense.

### Misconception 4: Stateful operators can just remember everything
- ❌ **Wrong:** "State is cheap; I'll keep a running value per key and never worry about cleaning it up."
- ✅ **Right:** Over an unbounded stream with an unbounded key space (new users, sessions, device IDs forever), unmanaged state grows without limit until the process runs out of memory — and then crashes repeatedly on restart because the restored state is still too large. Every stateful operator needs a bound: window expiry driven by the watermark, or explicit state TTL for idle keys. "What bounds this state?" is a mandatory design question.

### Misconception 5: Kafka (the log) *is* the stream processor
- ❌ **Wrong:** "We use Kafka, so we're doing stream processing — Kafka handles windows, watermarks, and exactly-once for us."
- ✅ **Right:** Kafka is the *transport* — a durable, partitioned, replayable log that carries events. Stream *processing* (windowing, watermarks, stateful aggregation, exactly-once semantics) is done by a *processor* on top of the log: Kafka Streams, Flink, Spark, etc. Kafka provides the crucial replayable-log substrate that effectively-once depends on, but the windowing and state machinery is the processor's job, not the broker's. Confusing the pipes with the brain leads to expecting guarantees Kafka alone does not provide.

---

## 15. Summary and connections

Stream processing rewards a particular way of thinking that is worth naming as the chapter closes: *think in flows and frontiers rather than snapshots and queries*. A batch mindset asks "what is the answer right now, given all the data?"; a streaming mindset asks "how does the answer evolve as data flows, and how do I know when each piece of it is trustworthy?" The frontier — the watermark — is the streaming mindset's central object, because it is the moving boundary between "still accumulating" and "safe to finalize." Once you habitually reason about where the frontier is, what state lives behind it (finalized) versus ahead of it (in-progress), and how failures rewind it, the pieces of streaming stop being a bag of tricks and become a coherent way of seeing. This shift — from snapshot-and-query to flow-and-frontier — is the deepest thing the chapter has to teach, and it transfers to any streaming system you will ever use.

Stream processing is the discipline of producing correct, timely, and durable answers over an unbounded, out-of-order, failure-prone flow of events. Everything hard about it descends from a single fact — the data never ends and never arrives in order — and everything useful about it descends from a small set of ideas that tame that fact. Windows slice the endless stream into finite chunks over which aggregation makes sense. Event-time gives those chunks meaning by attributing events to when they *really happened* rather than when they *happened to arrive*. Watermarks convert the unanswerable question "have I seen everything?" into the tractable heuristic "has event-time advanced past this window's end?" — at the cost of a latency/completeness trade-off dialed by δ. Late-data policies (allowed lateness, side outputs) handle the events the watermark heuristic inevitably misses. And checkpointing plus idempotent sinks make the whole machine survive the crashes that a long-running pipeline is guaranteed to suffer, delivering effectively-once results through the four pillars: replayable source, deterministic processing, consistent snapshots or transactions, and idempotent or transactional sinks.

Consider how the three closing questions — completeness, boundedness, recoverability — recur at every level of scale, from the toy Go pipeline in §7 to a thousand-node Flink cluster. In the toy pipeline, completeness is the watermark comparison `W ≥ end`, boundedness is the `delete(acc, ws)` that reclaims expired windows, and recoverability is (in a fuller version) the checkpoint of the per-partition maps plus source offsets. In the production cluster, completeness is a sophisticated multi-source watermark with idleness handling, boundedness is RocksDB with incremental checkpoints and state TTL, and recoverability is asynchronous barrier snapshotting to durable storage with exactly-once sinks. The *mechanisms* differ by orders of magnitude in sophistication, but the *three questions they answer* are identical. This scale-invariance of the core questions is why the small examples in this chapter genuinely teach the large systems: master the questions on the toy, and the production system is a matter of more robust answers to the same questions, not a different subject.

The connections to the rest of this repository are deep and pervasive, and recognizing them turns isolated facts into a unified understanding. The *deterministic state machine* at the core of every stateful operator is the same abstraction that replicated state machines (Raft, Paxos) rely on: given the same log and the same initial state, you recompute the same result — which is precisely why replay-based recovery works. The *consistent snapshot* of barrier checkpointing is Chandy–Lamport, the same distributed-snapshot algorithm used far beyond streaming to capture global states of running distributed systems. The *fencing* that protects Kafka transactions from zombie producers is the same fencing-token idea that makes distributed locks safe under GC pauses. The insistence on *idempotency* to make at-least-once behave as effectively-once is the same principle that makes retries safe everywhere in distributed systems. And the refusal to trust *wall-clock time* for correctness ordering, using event-time and watermarks instead, is the streaming instantiation of the logical-clock discipline that pervades this entire subject. Stream processing is not a separate island; it is where the whole toolkit of distributed systems assembles into a working machine.

Stepping back, the arc of this chapter traces a single idea from problem to solution. The problem is that the world produces an unbounded, out-of-order, unreliable flow of events, and we want correct, timely, durable answers over it. The solution assembles in layers: represent time honestly (event-time), slice the endless flow into finite pieces (windows), decide when a piece is complete (watermarks), handle the pieces the completeness heuristic misses (late data), keep only the state you need (bounding via expiry and TTL), and survive failure without corrupting results (checkpointing plus idempotent sinks). Each layer addresses a specific consequence of unboundedness, and together they form a complete, coherent system. That coherence — the way the concepts fit together into one machine rather than scattering into unrelated techniques — is the deepest reward of studying the subject thoroughly.

If you take away a single organizing principle, let it be this: *decide when an answer is complete enough to emit, keep only the state you need to compute it, and make every effect survivable under replay.* Windows and watermarks answer "when is it complete enough"; state TTL and window expiry answer "how much do I keep"; checkpointing and idempotent sinks answer "how do I survive replay." Master those three questions — completeness, boundedness, and recoverability — and you can reason about any streaming pipeline, in any engine, at any scale. The specific systems (Flink, Kafka Streams, Beam, Spark) are different embodiments of the same small set of answers, and once you see the answers behind the APIs, switching between systems becomes a matter of translation rather than relearning.

It is also worth reflecting on how streaming reframes the very notion of a "database" and a "computation," because that reframing is the intellectual payoff of the whole subject. In the classical view, a database is a *place where state lives* and a computation is a *query that reads that state at a moment in time*. The streaming view inverts this: the *log of changes* is primary and authoritative, the *state* is merely a materialized view of the log up to some point, and a *query* is a standing computation that keeps its answer continuously fresh as new changes arrive. This is the stream-table duality writ large — a table is a snapshot of a stream, a stream is the derivative of a table — and once you see it, event sourcing, change-data-capture, materialized views, and streaming aggregations all reveal themselves as facets of one idea. The log is the truth; everything else is a view. This perspective, championed by Kreps and Kleppmann, is arguably the most durable conceptual takeaway of the field, outlasting any particular system.

Another connection worth making explicit is to the *impossibility results and trade-offs* that pervade distributed systems. The watermark's fundamental limitation — it cannot be both prompt and perfectly correct over an unbounded, unboundedly-skewed stream — is a streaming instance of the recurring distributed-systems truth that you cannot have everything at once (echoing CAP and FLP in spirit if not in letter). The exactly-once-delivery impossibility for arbitrary side effects is another such boundary, dissolved not by defeating it but by *redefining the goal* (effectively-once via idempotency) — a move that recurs throughout the field, where impossible strong guarantees are replaced by achievable weaker ones plus a compensating mechanism. Recognizing streaming's trade-offs as instances of the discipline's deeper laws, rather than as isolated quirks, is what turns a collection of techniques into genuine understanding.

A final piece of advice: build the four-pillar habit deliberately. Every time you design a streaming computation, force yourself to name the source's replayability, the processing's determinism, the snapshot or transaction that advances state and offsets atomically, and the sink's idempotency — out loud, explicitly, every time. The engineers who ship correct streaming systems are the ones for whom "effectively-once" is not a hopeful label on a config flag but a checklist of four things they personally verified. That habit is not innate; it is the accumulated result of repeatedly asking the four questions until asking them becomes automatic.

---

## 16. Notation / quick reference

Consistent notation prevents confusion; the conventions used throughout this chapter are collected here. The recurring theme in this notation is the strict separation of *event-time* quantities (τ, window bounds, watermark values, allowed lateness) from *processing-time* quantities (the schedule on which watermarks are emitted and checkpoints taken) — a separation that mirrors the chapter's central discipline of never letting the wall clock decide correctness. When you see a symbol, first ask which clock it lives on; that single question resolves most notational ambiguity in streaming literature.

- **τ (tau)** — an *event-time* timestamp: the time an event actually occurred, carried in the record.
- **`W(t)`** — the *watermark* as a function of processing-time `t`; its value is an event-time, asserting all events with event-time ≤ `W(t)` have been observed. Monotonically non-decreasing.
- **δ (delta)** — the *bounded out-of-orderness* slack: `W = maxSeen − δ`. The latency/completeness dial.
- **maxSeen** — the maximum event-time observed so far by a watermark generator.
- **`[start, end)`** — a *window* as a half-open interval on the event-time axis; includes `start`, excludes `end`.
- **`w`** — window *size* (duration); for tumbling, `windowStart(τ) = ⌊τ/w⌋·w`.
- **`s`** — window *slide* for sliding windows; overlap factor is `w/s`, the per-event window multiplicity and cost.
- **`g`** — session *gap*: maximum inactivity keeping a session open; provisional session for event τ is `[τ, τ + g)`.
- **`o`** — window *offset*: shifts the tumbling grid, e.g., to align to local midnight: `⌊(τ − o)/w⌋·w + o`.
- **L** — *allowed lateness*: grace period beyond the watermark during which late events update and re-fire a window. Window state discarded when `W ≥ end + L`.
- **Fire condition** — a window fires (materializes) when `W ≥ end`.
- **Discard condition** — a window's state is reclaimed when `W ≥ end + L`; later events go to the side output.
- **checkpoint id** — a monotonically increasing identifier tagging each barrier and its resulting consistent snapshot; recovery restores from the latest *complete* checkpoint.
- **offset** — a source's read position, snapshotted atomically with operator state at each checkpoint so replay is gapless and duplicate-free internally.
- **R, W, N** — (from the broader repository's replication conventions) read/write/replica quorum sizes; relevant when a streaming sink writes to a quorum-replicated store and you reason about read-your-write via `R + W > N`.
- **Guarantee shorthand** — *at-most-once* (≤1), *at-least-once* (≥1), *effectively-once* (net effect = 1 via replay + snapshots/txns + idempotent sinks).

When reading papers and system docs, be alert that different systems name these concepts differently — Flink's "allowed lateness" is Beam's "allowed lateness" but its trigger vocabulary differs, and "exactly-once" is used loosely across the industry to mean effectively-once. Translating an unfamiliar system's terminology into the vocabulary above is a reliable first step toward understanding it.

(End of file)
